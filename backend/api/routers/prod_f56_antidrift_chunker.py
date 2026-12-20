"""Dedicated FastAPI router for R02-F56: Long-Form Acoustic Continuity & Anti-Drift Chunker."""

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
from services.prod_batch12_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    chunk_longform_with_continuity,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch12_repo import SqliteBatch12Repository

FEATURE_ID = "R02-F56"
EVENT_TYPE = "com.sonora.r02.long_form_acoustic_continuity_anti_drift_chunker.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/long-form-acoustic-continuity-anti-drift-chunker"
_REPO = SqliteBatch12Repository(FEATURE_ID)


class AntiDriftCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    manuscript_text: str = Field(..., min_length=5, max_length=50000)
    speaker_anchor_id: str = Field(..., min_length=2, max_length=64)
    overlap_ms: int = Field(default=15, ge=5, le=100)


class AntiDriftUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="stitched", pattern=r"^(chunked|stitched|mastered|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "chunk_count": int(rec.extras["chunk_count"]),
        "min_cosine_sim": float(rec.extras["min_cosine_sim"]),
        "anchor_sha256": str(rec.extras["anchor_sha256"]),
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
            "R02", rec.id, "Long-form GPU worker degraded; deterministic 15ms overlap-add chunker active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_antidrift_job(
        body: AntiDriftCreateRequest,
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
            min_sim, chunks, anchor_sha = chunk_longform_with_continuity(
                body.manuscript_text,
                body.speaker_anchor_id,
                body.overlap_ms,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_CHUNKER_INPUT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        record_id = f"r02_f56_{secrets.token_hex(8)}"
        payload = {"speaker_anchor_id": body.speaker_anchor_id, "overlap_ms": body.overlap_ms, "chunks": chunks}
        status_val = "degraded_fallback" if degraded else "chunked"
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
                extras={"chunk_count": len(chunks), "min_cosine_sim": min_sim, "anchor_sha256": anchor_sha},
                child_rows=chunks,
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
            data={"record_id": rec.id, "chunk_count": len(chunks), "min_cosine_sim": min_sim},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_antidrift_jobs(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        items = [_serialize(r) for r in _REPO.list_records(principal.tenant_id, limit=min(max(limit, 1), 100), offset=max(offset, 0))]
        return JSONResponse(status_code=200, content={"items": items, "count": len(items)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_antidrift_job(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_antidrift_job(
        record_id: str,
        body: AntiDriftUpdateRequest,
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
    def delete_antidrift_job(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_antidrift_job(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'overlap_add_15ms', 'pct': 60})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'min_cosine_sim': rec.extras['min_cosine_sim']})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/anti-drift-chunker", tags=["R02-F56 Anti-Drift Chunker"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/long-form-acoustic-continuity-anti-drift-chunker",
    tags=["R02-F56 Anti-Drift Chunker"],
)
_register_routes(router)
_register_routes(alias_router)
