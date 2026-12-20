"""Dedicated FastAPI router for R02-F05: Sub-180ms WebSocket Streaming.

Mounted at both `/api/v2/rj_eleven/streaming` and exact roadmap slug alias
`/api/v2/rj_eleven/sub-180ms-websocket-streaming`.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import secrets
import time
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field

from core.prod_auth_guard import (
    AuthenticatedPrincipal,
    NO_STORE_HEADERS,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    validate_dag_kahn,
)
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
    SqliteBatch1Repository,
)

FEATURE_ID = "R02-F05"
EVENT_TYPE = "com.sonora.r02.sub_180ms_websocket_streaming.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/sub-180ms-websocket-streaming"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class StreamingCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    stream_label: str = Field(..., min_length=1, max_length=120)
    codec: str = Field(default="opus", pattern=r"^(pcm_16k|pcm_24k|opus|ulaw_8000)$")
    target_ttfa_ms: int = Field(default=120, ge=20, le=180)
    policy_nodes: list[str] = Field(default_factory=lambda: ["auth_check", "rate_gate", "stream_emit"])
    policy_edges: list[tuple[str, str]] = Field(
        default_factory=lambda: [("auth_check", "rate_gate"), ("rate_gate", "stream_emit")]
    )


class StreamingUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    codec: str = Field(..., pattern=r"^(pcm_16k|pcm_24k|opus|ulaw_8000)$")
    target_ttfa_ms: int = Field(..., ge=20, le=180)
    status: str = Field(default="active", pattern=r"^(active|paused|degraded_fallback)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "prev_checksum": str(rec.extras["prev_checksum"]),
        "policy_verdict": str(rec.extras["policy_verdict"]),
        "payload": rec.payload,
        "audit_checksum": rec.audit_checksum,
        "degraded_fallback": rec.degraded_fallback,
        "latency_ms": rec.latency_ms,
        "created_at": rec.created_at,
        "updated_at": rec.updated_at,
        "usage_total": get_tenant_usage_total(rec.tenant_id, FEATURE_ID),
    }
    if event is not None:
        out["cloudevent"] = event
    if rec.degraded_fallback:
        out["resilience"] = build_ses2_fallback_envelope(
            "OWN09", rec.id, "WebSocket streaming edge degraded; deterministic chunked HTTP fallback active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_stream(
        body: StreamingCreateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        require_roles(principal, {"member"})
        allowed, retry_after = consume_rate_token(principal.tenant_id, FEATURE_ID)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail={"code": "RATE_LIMIT_EXCEEDED", "retry_after_sec": retry_after},
                headers={**NO_STORE_HEADERS, "Retry-After": str(int(retry_after) + 1)},
            )

        t0 = time.perf_counter()
        try:
            policy_order = validate_dag_kahn(body.policy_nodes, body.policy_edges)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail={"code": "CYCLIC_POLICY_DAG", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        idem = (idempotency_key or "").strip() or f"auto_{secrets.token_hex(8)}"
        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "active"
        record_id = f"r02_f05_{secrets.token_hex(8)}"

        payload = {
            "stream_label": body.stream_label,
            "codec": body.codec,
            "target_ttfa_ms": body.target_ttfa_ms,
            "policy_order": policy_order,
        }
        req_hash = canonical_sha256(body.model_dump())
        prev_checksum = "GENESIS"
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload, prev_checksum=prev_checksum
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f05_audit_chain (link_id, record_id, tenant_id, seq, prev_hash, entry_hash, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (f"lnk_{secrets.token_hex(6)}", record_id, principal.tenant_id, 1, prev_checksum, checksum, now),
            )
        ]
        try:
            rec, created = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status=status,
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={"prev_checksum": prev_checksum, "policy_verdict": "ALLOW_VERIFIED"},
                child_rows=child_rows,
                record_id=record_id,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        if created:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "create", units=1)

        evt = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"id": rec.id, "codec": body.codec, "policy_verdict": "ALLOW_VERIFIED"},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=evt), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_streams(principal: AuthenticatedPrincipal = Depends(authenticate_request), limit: int = 50):
        require_roles(principal, {"viewer"})
        items = [_serialize(r) for r in _REPO.list_for_tenant(principal.tenant_id, limit=limit)]
        return JSONResponse(
            content={"feature_id": FEATURE_ID, "tenant_id": principal.tenant_id, "items": items, "count": len(items)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_stream(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_stream(
        record_id: str,
        body: StreamingUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            current = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        updated_payload = {
            **current.payload,
            "codec": body.codec,
            "target_ttfa_ms": body.target_ttfa_ms,
        }
        next_version = current.version + 1
        prev_checksum = current.audit_checksum
        checksum = compute_audit_checksum(
            principal.tenant_id,
            FEATURE_ID,
            record_id,
            next_version,
            updated_payload,
            prev_checksum=prev_checksum,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f05_audit_chain (link_id, record_id, tenant_id, seq, prev_hash, entry_hash, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (f"lnk_{secrets.token_hex(6)}", record_id, principal.tenant_id, next_version, prev_checksum, checksum, now),
            )
        ]
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status=body.status,
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=is_tenant_degraded(principal.tenant_id),
                latency_ms=latency_ms,
                extras={"prev_checksum": prev_checksum, "policy_verdict": "ALLOW_VERIFIED"},
                child_rows=child_rows,
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1)
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_stream(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"operator"})
        try:
            result = _REPO.soft_delete_cascade(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        result["usage_total"] = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        return JSONResponse(content=result, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}/events")
    def stream_ws_events(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            for frame_seq, pct in ((1, 50), (2, 100)):
                evt = build_cloudevent(
                    EVENT_TYPE,
                    EVENT_SOURCE,
                    principal.tenant_id,
                    rec.id,
                    {"frame_seq": frame_seq, "progress_pct": pct, "audit_checksum": rec.audit_checksum},
                )
                yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/streaming", tags=["prod-r02-f05-streaming"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/sub-180ms-websocket-streaming",
    tags=["prod-r02-f05-streaming-alias"],
)
_register_routes(router)
_register_routes(alias_router)
