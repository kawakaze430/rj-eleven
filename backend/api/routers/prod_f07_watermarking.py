"""Dedicated FastAPI router for R02-F07: Voice Watermarking (C2PA).

Mounted at `/api/v2/rj_eleven/watermarking` and exact roadmap slug alias
`/api/v2/rj_eleven/voice-watermarking-c2pa`.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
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
from services.prod_batch2_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    sign_c2pa_manifest,
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F07"
EVENT_TYPE = "com.sonora.r02.voice_watermarking_c2pa.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/voice-watermarking-c2pa"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class WatermarkCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    audio_asset_id: str = Field(..., min_length=1, max_length=128)
    audio_payload_b64: str = Field(..., min_length=8, max_length=200000)
    claim_generator: str = Field(default="RJ-Eleven/VoiceStudio-C2PA-v1", min_length=3, max_length=120)
    assertions: list[str] = Field(default_factory=lambda: ["c2pa.actions", "stds.schema-org.CreativeWork"])


class WatermarkUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    claim_generator: str = Field(..., min_length=3, max_length=120)
    status: str = Field(default="signed", pattern=r"^(signed|verified|degraded_fallback)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "c2pa_manifest_sig": str(rec.extras["c2pa_manifest_sig"]),
        "watermark_sha256": str(rec.extras["watermark_sha256"]),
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
            "OWN09", rec.id, "C2PA hardware HSM degraded; deterministic HMAC-SHA256 provenance signing active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_watermark(
        body: WatermarkCreateRequest,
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
        idem = (idempotency_key or "").strip() or f"auto_{secrets.token_hex(8)}"
        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "signed"
        record_id = f"r02_f07_{secrets.token_hex(8)}"

        watermark_sha256 = hashlib.sha256(body.audio_payload_b64.encode("utf-8")).hexdigest()
        manifest = {
            "record_id": record_id,
            "tenant_id": principal.tenant_id,
            "audio_asset_id": body.audio_asset_id,
            "claim_generator": body.claim_generator,
            "watermark_sha256": watermark_sha256,
            "assertions": body.assertions,
        }
        c2pa_sig = sign_c2pa_manifest(manifest)
        payload = {
            "audio_asset_id": body.audio_asset_id,
            "claim_generator": body.claim_generator,
            "assertions": body.assertions,
            "backoff_schedule_ms": [250, 500, 1000],
        }
        req_hash = canonical_sha256(body.model_dump())
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f07_assertions (assertion_id, record_id, tenant_id, label, c2pa_signature, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (f"asrt_{secrets.token_hex(6)}", record_id, principal.tenant_id, label, c2pa_sig, now),
            )
            for label in body.assertions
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
                extras={"c2pa_manifest_sig": c2pa_sig, "watermark_sha256": watermark_sha256},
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
            {"id": rec.id, "watermark_sha256": watermark_sha256, "c2pa_manifest_sig": c2pa_sig},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=evt), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_watermarks(principal: AuthenticatedPrincipal = Depends(authenticate_request), limit: int = 50):
        require_roles(principal, {"viewer"})
        items = [_serialize(r) for r in _REPO.list_for_tenant(principal.tenant_id, limit=limit)]
        return JSONResponse(
            content={"feature_id": FEATURE_ID, "tenant_id": principal.tenant_id, "items": items, "count": len(items)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_watermark(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_watermark(
        record_id: str,
        body: WatermarkUpdateRequest,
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

        updated_payload = {**current.payload, "claim_generator": body.claim_generator}
        next_version = current.version + 1
        manifest = {
            "record_id": record_id,
            "tenant_id": principal.tenant_id,
            "audio_asset_id": updated_payload["audio_asset_id"],
            "claim_generator": body.claim_generator,
            "watermark_sha256": str(current.extras["watermark_sha256"]),
            "assertions": updated_payload["assertions"],
        }
        c2pa_sig = sign_c2pa_manifest(manifest)
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, next_version, updated_payload, prev_checksum=current.audit_checksum
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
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
                extras={"c2pa_manifest_sig": c2pa_sig, "watermark_sha256": str(current.extras["watermark_sha256"])},
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1)
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_watermark(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_watermark_events(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            evt = build_cloudevent(
                EVENT_TYPE,
                EVENT_SOURCE,
                principal.tenant_id,
                rec.id,
                {"stage": "c2pa_sealed", "progress_pct": 100, "c2pa_manifest_sig": str(rec.extras["c2pa_manifest_sig"])},
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/watermarking", tags=["prod-r02-f07-watermarking"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/voice-watermarking-c2pa",
    tags=["prod-r02-f07-watermarking-alias"],
)
_register_routes(router)
_register_routes(alias_router)
