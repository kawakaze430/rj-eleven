"""Dedicated FastAPI router for R02-F46: C2PA Cryptographic Provenance & Invisible Audio Watermark."""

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
    compute_audit_checksum,
    consume_rate_token,
    embed_c2pa_audio_watermark,
    is_tenant_degraded,
    verify_c2pa_audio_watermark,
)
from services.prod_batch10_repo import SqliteBatch10Repository

FEATURE_ID = "R02-F46"
EVENT_TYPE = "com.sonora.r02.c2pa_cryptographic_provenance_invisible_audio_watermark.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/c2pa-cryptographic-provenance-invisible-audio-watermark"
_REPO = SqliteBatch10Repository(FEATURE_ID)


class C2paWatermarkCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    audio_b64: str = Field(..., min_length=4, max_length=200000)
    claim_generator: str = Field(default="RJ-Eleven/C2PA-AudioSeal-v1", min_length=3, max_length=120)
    assertions: list[str] = Field(..., min_length=1, max_length=20)
    transcode_profile: str = Field(default="mp3_64kbps", min_length=3, max_length=32)


class C2paWatermarkUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="verified", pattern=r"^(watermarked|verified|revoked|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    verified = verify_c2pa_audio_watermark(
        rec.tenant_id,
        str(rec.extras["asset_sha256"]),
        str(rec.payload.get("claim_generator", "")),
        str(rec.payload.get("transcode_profile", "")),
        str(rec.extras["watermark_hmac"]),
    )
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "asset_sha256": str(rec.extras["asset_sha256"]),
        "watermark_hmac": str(rec.extras["watermark_hmac"]),
        "watermark_verified": verified,
        "transcode_recall_pct": float(rec.extras["transcode_recall_pct"]),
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
            "R02", rec.id, "Watermark detector GPU degraded; deterministic C2PA HMAC manifest active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_c2pa_watermark(
        body: C2paWatermarkCreateRequest,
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
            asset_sha, wm_hmac, recall_pct, assertion_rows = embed_c2pa_audio_watermark(
                principal.tenant_id,
                body.audio_b64,
                body.claim_generator,
                body.assertions,
                body.transcode_profile,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_WATERMARK_INPUT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        record_id = f"r02_f46_{secrets.token_hex(8)}"
        payload = {
            "claim_generator": body.claim_generator,
            "transcode_profile": body.transcode_profile,
            "assertions": assertion_rows,
        }
        status_val = "degraded_fallback" if degraded else "watermarked"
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
                    "asset_sha256": asset_sha,
                    "watermark_hmac": wm_hmac,
                    "transcode_recall_pct": recall_pct,
                },
                child_rows=assertion_rows,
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
            data={"record_id": rec.id, "asset_sha256": asset_sha, "transcode_recall_pct": recall_pct},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_c2pa_watermarks(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        items = [_serialize(r) for r in _REPO.list_records(principal.tenant_id, limit=min(max(limit, 1), 100), offset=max(offset, 0))]
        return JSONResponse(status_code=200, content={"items": items, "count": len(items)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_c2pa_watermark(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_c2pa_watermark(
        record_id: str,
        body: C2paWatermarkUpdateRequest,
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
    def delete_c2pa_watermark(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_c2pa_watermark(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'embed_c2pa_jumbf', 'pct': 60})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'transcode_recall_pct': rec.extras['transcode_recall_pct']})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/c2pa-watermark", tags=["R02-F46 C2PA Watermark"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/c2pa-cryptographic-provenance-invisible-audio-watermark",
    tags=["R02-F46 C2PA Watermark"],
)
_register_routes(router)
_register_routes(alias_router)
