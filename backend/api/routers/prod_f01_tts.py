"""Dedicated FastAPI router for R02-F01: 646-Language Neural TTS.

Mounted at both `/api/v2/rj_eleven/tts` and exact roadmap slug alias
`/api/v2/rj_eleven/646-language-neural-tts`.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
from datetime import datetime, timezone
from typing import Any

from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from core.studio_render import render
from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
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

FEATURE_ID = "R02-F01"
EVENT_TYPE = "com.sonora.r02.646_language_neural_tts.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/646-language-neural-tts"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class TtsCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    text: str = Field(..., min_length=1, max_length=10000)
    language_code: str = Field(
        ...,
        min_length=2,
        max_length=16,
        pattern=r"^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8})*$",
    )
    voice_profile_id: str = Field(..., min_length=1, max_length=128)
    sample_rate_hz: int = Field(default=24000, ge=8000, le=48000)
    pipeline_stages: list[str] = Field(
        min_length=1,
        max_length=32,
        default_factory=lambda: ["normalize", "g2p", "vocode"],
    )
    pipeline_edges: list[tuple[str, str]] = Field(
        max_length=128,
        default_factory=lambda: [("normalize", "g2p"), ("g2p", "vocode")],
    )


class TtsUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    text: str = Field(..., min_length=1, max_length=10000)
    language_code: str = Field(
        ...,
        min_length=2,
        max_length=16,
        pattern=r"^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8})*$",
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
            "OWN09",
            rec.id,
            "Primary pool degraded. Result from configured secondary worker.",
        )
    return out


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
        encoded = record.payload.get("audio_b64")
        if not encoded:
            raise HTTPException(404, "Audio not available", headers=NO_STORE_HEADERS)
        try:
            data = base64.b64decode(encoded, validate=True)
        except (TypeError, ValueError) as exc:
            raise HTTPException(500, "Corrupt audio", headers=NO_STORE_HEADERS) from exc
        if hashlib.sha256(data).hexdigest() != record.payload.get("audio_sha256"):
            raise HTTPException(
                500, "Audio checksum mismatch", headers=NO_STORE_HEADERS
            )
        chunks = (data[i : i + 65536] for i in range(0, len(data), 65536))
        return StreamingResponse(
            chunks,
            media_type="audio/wav",
            headers={**NO_STORE_HEADERS, "Content-Length": str(len(data))},
        )

    @router.post("")
    def create_tts(
        body: TtsCreateRequest,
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
                detail={"code": "RATE_LIMIT_EXCEEDED", "retry_after_sec": retry_after},
                headers={**NO_STORE_HEADERS, "Retry-After": str(int(retry_after) + 1)},
            )

        t0 = time.perf_counter()
        try:
            if len(set(body.pipeline_stages)) != len(body.pipeline_stages) or not all(
                body.pipeline_stages
            ):
                raise ValueError("Expected nonempty, distinct stages")
            topo_order = validate_dag_kahn(body.pipeline_stages, body.pipeline_edges)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "CYCLIC_DAG", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "synthesized"
        record_id = f"r02_f01_{secrets.token_hex(8)}"
        payload = {
            "text": body.text,
            "language_code": body.language_code.lower(),
            "voice_profile_id": body.voice_profile_id,
            "sample_rate_hz": body.sample_rate_hz,
            "execution_order": topo_order,
            "char_count": len(body.text),
        }
        payload.update(render(FEATURE_ID, principal.tenant_id, idem, payload, degraded))
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f01_checkpoints (checkpoint_id, record_id, tenant_id, stage, digest, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    f"chk_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    stage,
                    canonical_sha256({"record_id": record_id, "stage": stage}),
                    now,
                ),
            )
            for stage in topo_order
        ]
        try:
            result = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status=status,
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                child_rows=child_rows,
                record_id=record_id,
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

        evt = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {
                "id": rec.id,
                "status": rec.status,
                "version": rec.version,
                "language_code": payload["language_code"],
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_tts(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer"})
        usage = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        items = [
            _serialize(r, usage_total=usage)
            for r in _REPO.list_records(
                principal.tenant_id, limit=limit, include_audio=False
            )
        ]
        return JSONResponse(
            content={
                "feature_id": FEATURE_ID,
                "tenant_id": principal.tenant_id,
                "items": items,
                "count": len(items),
            },
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_tts(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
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
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_tts(
        record_id: str,
        body: TtsUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            current = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        updated_payload = {
            **current.payload,
            "text": body.text,
            "language_code": body.language_code.lower(),
            "char_count": len(body.text),
        }
        if current.version != body.expected_version:
            raise HTTPException(409, "Version conflict", headers=NO_STORE_HEADERS)
        degraded = is_tenant_degraded(principal.tenant_id)
        settings = {
            k: v
            for k, v in updated_payload.items()
            if k not in {"audio_b64", "audio_sha256", "duration_ms"}
        }
        update_key = canonical_sha256([record_id, current.version, settings])
        updated_payload.update(
            render(FEATURE_ID, principal.tenant_id, update_key, settings, degraded)
        )
        next_version = current.version + 1
        checksum = compute_audit_checksum(
            principal.tenant_id,
            FEATURE_ID,
            record_id,
            next_version,
            updated_payload,
            prev_checksum=current.audit_checksum,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status="degraded_fallback" if degraded else "synthesized",
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
            )
        except OptimisticLockError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "VERSION_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        record_immutable_usage(
            principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1
        )
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_tts(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"operator"})
        try:
            result = _REPO.soft_delete_cascade(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        result["usage_total"] = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        return JSONResponse(content=result, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}/events")
    def stream_tts_events(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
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
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        def _gen():
            stages = rec.payload.get("execution_order", ["normalize", "g2p", "vocode"])
            for idx, stage in enumerate(stages, start=1):
                evt = build_cloudevent(
                    EVENT_TYPE,
                    EVENT_SOURCE,
                    principal.tenant_id,
                    rec.id,
                    {
                        "stage": stage,
                        "progress_pct": int(idx * 100 / max(1, len(stages))),
                        "version": rec.version,
                    },
                )
                yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(prefix="/api/v2/rj_eleven/tts", tags=["prod-r02-f01-tts"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/646-language-neural-tts", tags=["prod-r02-f01-tts-alias"]
)
_register_routes(router)
_register_routes(alias_router)
