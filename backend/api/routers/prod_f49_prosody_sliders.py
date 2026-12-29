"""Dedicated FastAPI router for R02-F49: Continuous Prosody, Emotion & Cadence Timeline Sliders."""

from __future__ import annotations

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
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
)
from services.prod_batch10_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compile_prosody_timeline,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch10_repo import SqliteBatch10Repository

FEATURE_ID = "R02-F49"
EVENT_TYPE = "com.sonora.r02.continuous_prosody_emotion_cadence_timeline_sliders.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/continuous-prosody-emotion-cadence-timeline-sliders"
_REPO = SqliteBatch10Repository(FEATURE_ID)


class ProsodyKeyframeInput(BaseModel):
    model_config = ConfigDict(extra="forbid")

    offset_ms: int = Field(..., ge=0, le=3600000)
    speaking_rate: float = Field(default=1.0, ge=0.5, le=2.0)
    pitch_semitones: float = Field(default=0.0, ge=-12.0, le=12.0)
    energy_db: float = Field(default=0.0, ge=-18.0, le=12.0)
    pause_ms: int = Field(default=0, ge=0, le=5000)


class ProsodySlidersCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    valence_mode: str = Field(default="warm", min_length=3, max_length=24)
    keyframes: list[ProsodyKeyframeInput] = Field(..., min_length=1, max_length=200)


class ProsodySlidersUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="locked", pattern=r"^(compiled|locked|rendered|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "valence_mode": str(rec.extras["valence_mode"]),
        "keyframe_count": int(rec.extras["keyframe_count"]),
        "vector_sha256": str(rec.extras["vector_sha256"]),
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
            "R02", rec.id, "Orpheus 3B prosody injector degraded; deterministic timeline vector compiler active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_prosody_timeline(
        body: ProsodySlidersCreateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        require_roles(principal, {"member"})
        allowed, retry_after = consume_rate_token(principal.tenant_id, FEATURE_ID)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail={"code": "RATE_LIMITED", "message": "Tenant rate limit exceeded"},
                headers={"Retry-After": str(retry_after), **NO_STORE_HEADERS},
            )
        t0 = time.perf_counter()
        try:
            compiled, vector_sha = compile_prosody_timeline(body.valence_mode, [k.model_dump() for k in body.keyframes])
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_PROSODY_TIMELINE", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        record_id = f"r02_f49_{secrets.token_hex(8)}"
        payload = {"valence_mode": body.valence_mode, "keyframes": compiled}
        status_val = "degraded_fallback" if degraded else "compiled"
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            rec, created = _REPO.create(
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
                    "valence_mode": body.valence_mode,
                    "keyframe_count": len(compiled),
                    "vector_sha256": vector_sha,
                },
                child_rows=compiled,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if created:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "create", units=1)
        event = build_cloudevent(
            event_type=EVENT_TYPE,
            source=EVENT_SOURCE,
            subject=rec.id,
            tenant_id=principal.tenant_id,
            data={"record_id": rec.id, "valence_mode": body.valence_mode, "keyframe_count": len(compiled)},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_prosody_timelines(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        items = [_serialize(r) for r in _REPO.list_records(principal.tenant_id, limit=min(max(limit, 1), 100), offset=max(offset, 0))]
        return JSONResponse(status_code=200, content={"items": items, "count": len(items)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_prosody_timeline(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_prosody_timeline(
        record_id: str,
        body: ProsodySlidersUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            current = _REPO.get(principal.tenant_id, record_id)
            next_payload = {**current.payload, "status": body.status}
            checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, current.version + 1, next_payload)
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
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1)
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_prosody_timeline(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"member"})
        try:
            rec = _REPO.soft_delete(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(
            status_code=200,
            content={"deleted": True, "id": rec.id, "usage_total": get_tenant_usage_total(principal.tenant_id, FEATURE_ID)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}/stream")
    def stream_prosody_timeline(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'compile_prosody_curve', 'pct': 70})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'keyframe_count': rec.extras['keyframe_count']})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/prosody-sliders", tags=["R02-F49 Prosody Sliders"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/continuous-prosody-emotion-cadence-timeline-sliders",
    tags=["R02-F49 Prosody Sliders"],
)
_register_routes(router)
_register_routes(alias_router)
