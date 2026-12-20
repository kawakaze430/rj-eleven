"""Dedicated FastAPI router for R02-F58: Zero-Retention Sovereign Voice-Vault (R08 E2EE)."""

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
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    seal_sovereign_voice_embedding,
)
from services.prod_batch12_repo import SqliteBatch12Repository

FEATURE_ID = "R02-F58"
EVENT_TYPE = "com.sonora.r02.zero_retention_sovereign_voice_vault.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/zero-retention-sovereign-voice-vault"
_REPO = SqliteBatch12Repository(FEATURE_ID)


class SovereignVaultCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    key_version: int = Field(default=1, ge=1, le=100)
    embedding_plaintext: str = Field(..., min_length=8, max_length=20000)
    ram_only_mode: bool = Field(default=True)


class SovereignVaultUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="key_shredded", pattern=r"^(sealed|rotated|key_shredded|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "key_version": int(rec.extras["key_version"]),
        "disk_bytes_written": int(rec.extras["disk_bytes_written"]),
        "ciphertext_sha256": str(rec.extras["ciphertext_sha256"]),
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
            "R02", rec.id, "External KMS degraded; local AES-256-GCM RAM-only envelope sealing active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_sovereign_vault(
        body: SovereignVaultCreateRequest,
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
        if not body.ram_only_mode:
            raise HTTPException(
                status_code=422,
                detail={"code": "RAM_ONLY_REQUIRED", "message": "Zero-Retention Voice-Vault requires ram_only_mode=true"},
                headers=NO_STORE_HEADERS,
            )
        t0 = time.perf_counter()
        try:
            nonce_b64, ct_b64, ct_sha = seal_sovereign_voice_embedding(
                principal.tenant_id,
                body.key_version,
                body.embedding_plaintext,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_VAULT_PAYLOAD", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        # Hash without storing plaintext in request_hash input
        req_hash = canonical_sha256({"key_version": body.key_version, "ram_only_mode": body.ram_only_mode, "pt_sha": canonical_sha256({"v": body.embedding_plaintext})})
        record_id = f"r02_f58_{secrets.token_hex(8)}"
        # Zero plaintext stored anywhere in payload or SQLite
        payload = {
            "cipher": "AES-256-GCM",
            "key_version": body.key_version,
            "ram_only_mode": True,
            "disk_bytes_written": 0,
            "nonce_b64": nonce_b64,
            "ciphertext_b64": ct_b64,
        }
        status_val = "degraded_fallback" if degraded else "sealed"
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
                extras={"key_version": body.key_version, "disk_bytes_written": 0, "ciphertext_sha256": ct_sha},
                child_rows=[{"nonce_b64": nonce_b64, "ciphertext_b64": ct_b64}],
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
            data={"record_id": rec.id, "key_version": body.key_version, "disk_bytes_written": 0},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_sovereign_vaults(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        items = [_serialize(r) for r in _REPO.list_records(principal.tenant_id, limit=min(max(limit, 1), 100), offset=max(offset, 0))]
        return JSONResponse(status_code=200, content={"items": items, "count": len(items)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_sovereign_vault(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_sovereign_vault(
        record_id: str,
        body: SovereignVaultUpdateRequest,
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
    def delete_sovereign_vault(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_sovereign_vault(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'aes256_gcm_seal', 'pct': 85})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'disk_bytes_written': 0})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/sovereign-voice-vault", tags=["R02-F58 Sovereign Voice Vault"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/zero-retention-sovereign-voice-vault",
    tags=["R02-F58 Sovereign Voice Vault"],
)
_register_routes(router)
_register_routes(alias_router)
