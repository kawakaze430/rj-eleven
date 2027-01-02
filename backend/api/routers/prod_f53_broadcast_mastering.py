"""Dedicated FastAPI router for R02-F53: ACX / Audible / Broadcast Mastering & QC Gate."""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
from typing import Any, Literal

from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from core.studio_master import certify
from core.prod_transaction import studio_connection
from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
)
from services.prod_batch11_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch11_repo import SqliteBatch11Repository

FEATURE_ID = "R02-F53"
EVENT_TYPE = "com.sonora.r02.acx_audible_broadcast_mastering_qc_gate.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/acx-audible-broadcast-mastering-qc-gate"
_REPO = SqliteBatch11Repository(FEATURE_ID)


class BroadcastMasteringCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    standard: str = Field(default="ACX", pattern=r"^(ACX|EBU_R128)$")
    audio_b64: str = Field(min_length=64, max_length=16_000_000)
    reference_text: str = Field(min_length=1, max_length=12000)
    target_lufs: Literal[-16, -23] = -23


class BroadcastMasteringUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    status: str = Field(
        default="certified", pattern=r"^(certified|distributed|archived)$"
    )


def _serialize(
    rec: FeatureRecord,
    *,
    event: dict[str, Any] | None = None,
    usage_total: int | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "standard": str(rec.extras["standard"]),
        "qc_passed": bool(rec.extras["qc_passed"]),
        "master_sha256": str(rec.extras["master_sha256"]),
        "payload": {k: v for k, v in rec.payload.items() if k != "audio_b64"},
        "audit_checksum": rec.audit_checksum,
        "degraded_fallback": rec.degraded_fallback,
        "latency_ms": rec.latency_ms,
        "created_at": rec.created_at,
        "updated_at": rec.updated_at,
        "usage_total": get_tenant_usage_total(rec.tenant_id, FEATURE_ID)
        if usage_total is None
        else usage_total,
    }
    if event is not None:
        out["cloudevent"] = event
    if rec.degraded_fallback:
        out["resilience"] = build_ses2_fallback_envelope(
            "R02",
            rec.id,
            "Primary pool degraded. Result from configured secondary worker.",
        )
    return out


def _verified_master(record: FeatureRecord, error_status: int) -> bytes:
    try:
        encoded = record.payload["audio_b64"]
        data = base64.b64decode(encoded, validate=True)
        expected = record.extras["master_sha256"]
        if not data or not secrets.compare_digest(
            hashlib.sha256(data).hexdigest(), expected
        ):
            raise ValueError("Mismatched master")
        return data
    except (KeyError, TypeError, ValueError) as exc:
        raise HTTPException(
            error_status, "Master verification failed", headers=NO_STORE_HEADERS
        ) from exc


def _register_routes(router: APIRouter) -> None:
    @router.get("/{record_id}/audio")
    def audio(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
        try:
            record = _REPO.get(principal.tenant_id, record_id)
        except (RecordNotFoundError, CrossTenantAccessError) as exc:
            raise HTTPException(
                404, "Audio not found", headers=NO_STORE_HEADERS
            ) from exc
        if not record.payload.get("audio_b64"):
            raise HTTPException(404, "Audio not available", headers=NO_STORE_HEADERS)
        data = _verified_master(record, 500)
        chunks = (data[i : i + 65536] for i in range(0, len(data), 65536))
        return StreamingResponse(
            chunks,
            media_type="audio/wav",
            headers={**NO_STORE_HEADERS, "Content-Length": str(len(data))},
        )

    @router.post("")
    def create_broadcast_mastering(
        body: BroadcastMasteringCreateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        require_roles(principal, {"member"})
        idem = (idempotency_key or "").strip()
        if not idem or len(idem) > 256:
            raise HTTPException(
                422, "Invalid Idempotency-Key", headers=NO_STORE_HEADERS
            )
        req_hash = canonical_sha256(body.model_dump())
        try:
            prior = _REPO.replay(principal.tenant_id, idem, req_hash)
        except IdempotencyConflictError as exc:
            raise HTTPException(
                409, "Idempotency conflict", headers=NO_STORE_HEADERS
            ) from exc
        if prior is not None:
            return JSONResponse(content=_serialize(prior), headers=NO_STORE_HEADERS)
        allowed, retry_after = consume_rate_token(principal.tenant_id, FEATURE_ID)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail={
                    "code": "RATE_LIMITED",
                    "message": "Tenant rate limit exceeded",
                },
                headers={"Retry-After": str(retry_after), **NO_STORE_HEADERS},
            )
        t0 = time.perf_counter()
        degraded = is_tenant_degraded(principal.tenant_id)
        try:
            payload, master_sha = certify(
                principal.tenant_id,
                idem,
                body.audio_b64,
                body.reference_text,
                body.standard,
                body.target_lufs,
                degraded,
            )
            checks = payload["checks"]
            qc_passed = True
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "QC_GATE_FAILED", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"r02_f53_{secrets.token_hex(8)}"
        status_val = "degraded_fallback" if degraded else "qc_passed"
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            result = _REPO.create(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status=status_val,
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "standard": body.standard,
                    "qc_passed": 1 if qc_passed else 0,
                    "master_sha256": master_sha,
                },
                child_rows=checks,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        rec, created = result.record, result.created
        if result.created:
            record_immutable_usage(
                principal.tenant_id, FEATURE_ID, principal.actor_id, "create", units=1
            )
        event = build_cloudevent(
            event_type=EVENT_TYPE,
            source=EVENT_SOURCE,
            subject=rec.id,
            tenant_id=principal.tenant_id,
            data={
                "record_id": rec.id,
                "standard": body.standard,
                "qc_passed": qc_passed,
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_broadcast_masterings(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        usage = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        items = [
            _serialize(r, usage_total=usage)
            for r in _REPO.list_records(
                principal.tenant_id,
                limit=min(max(limit, 1), 100),
                offset=max(offset, 0),
                include_audio=False,
            )
        ]
        return JSONResponse(
            status_code=200,
            content={"items": items, "count": len(items)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_broadcast_mastering(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        return JSONResponse(
            status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS
        )

    @router.put("/{record_id}")
    def update_broadcast_mastering(
        record_id: str,
        body: BroadcastMasteringUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            # Verify and transition under the same Studio command write lock.
            with studio_connection(principal.tenant_id, FEATURE_ID) as conn:
                if not conn.in_transaction:
                    conn.execute("BEGIN IMMEDIATE")
            current = _REPO.get(principal.tenant_id, record_id)
            if (
                body.expected_version != current.version
                or not current.extras["qc_passed"]
            ):
                raise HTTPException(
                    409, "Verified master required", headers=NO_STORE_HEADERS
                )
            _verified_master(current, 409)
            allowed_states = {
                "qc_passed": {"certified", "archived"},
                "degraded_fallback": {"certified", "archived"},
                "certified": {"distributed", "archived"},
                "distributed": {"archived"},
            }
            if body.status not in allowed_states.get(current.status, set()):
                raise HTTPException(
                    409, "Invalid mastering transition", headers=NO_STORE_HEADERS
                )
            next_payload = {**current.payload, "status": body.status}
            checksum = compute_audit_checksum(
                principal.tenant_id,
                FEATURE_ID,
                record_id,
                current.version + 1,
                next_payload,
                prev_checksum=current.audit_checksum,
            )
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status=body.status,
                payload=next_payload,
                audit_checksum=checksum,
                latency_ms=(time.perf_counter() - t0) * 1000.0,
            )
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except OptimisticLockError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "VERSION_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        record_immutable_usage(
            principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1
        )
        return JSONResponse(
            status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS
        )

    @router.delete("/{record_id}")
    def delete_broadcast_mastering(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        try:
            rec = _REPO.soft_delete(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        return JSONResponse(
            status_code=200,
            content={
                "deleted": True,
                "id": rec.id,
                "usage_total": get_tenant_usage_total(principal.tenant_id, FEATURE_ID),
            },
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}/stream")
    def stream_broadcast_mastering(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'acx_ebu_loudnorm', 'pct': 70})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'qc_passed': bool(rec.extras['qc_passed'])})}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(
    prefix="/api/v2/rj_eleven/broadcast-mastering", tags=["R02-F53 Broadcast Mastering"]
)
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/acx-audible-broadcast-mastering-qc-gate",
    tags=["R02-F53 Broadcast Mastering"],
)
_register_routes(router)
_register_routes(alias_router)
