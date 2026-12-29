"""Dedicated FastAPI router for R02-F69: Voice-Actor Royalty & Marketplace Settlement Ledger."""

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
from services.prod_batch14_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    compute_royalty_settlement,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch14_repo import SqliteBatch14Repository

FEATURE_ID = "R02-F69"
EVENT_TYPE = "com.sonora.r02.voice_actor_royalty_marketplace_settlement_ledger.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/voice-actor-royalty-marketplace-settlement-ledger"
_REPO = SqliteBatch14Repository(FEATURE_ID)


class RoyaltySettlementCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    voice_actor_id: str = Field(..., min_length=2, max_length=64)
    lora_model_id: str = Field(..., min_length=2, max_length=64)
    characters_billed: int = Field(..., ge=1, le=100_000_000)
    rate_per_1k_chars: float = Field(..., gt=0.0, le=5.0)
    actor_revoked: bool = False


class RoyaltySettlementUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="settled", pattern=r"^(accrued|settled|revoked|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "payout_usd": float(rec.extras["payout_usd"]),
        "settlement_sha256": str(rec.extras["settlement_sha256"]),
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
            "R02", rec.id, "Payout connector degraded; queuing verified royalty accrual locally"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_royalty_settlement(
        body: RoyaltySettlementCreateRequest,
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
            payout_usd, entries, settlement_sha = compute_royalty_settlement(
                body.voice_actor_id,
                body.lora_model_id,
                body.characters_billed,
                body.rate_per_1k_chars,
                actor_revoked=body.actor_revoked,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "ROYALTY_POLICY_VIOLATION", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        payload = {
            "voice_actor_id": body.voice_actor_id,
            "lora_model_id": body.lora_model_id,
            "characters_billed": body.characters_billed,
            "payout_usd": payout_usd,
        }
        audit_checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, idem, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)

        try:
            rec, replayed = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "accrued",
                payload=payload,
                audit_checksum=audit_checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={"payout_usd": payout_usd, "settlement_sha256": settlement_sha},
                children=entries,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, rec.id, "royalty_settlements", 1)

        event = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"payout_usd": payout_usd, "settlement_sha256": settlement_sha},
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_royalty_settlements(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer", "member"})
        items = [_serialize(r) for r in _REPO.list_by_tenant(tenant_id=principal.tenant_id, limit=limit)]
        return JSONResponse(
            status_code=200,
            content={"items": items, "count": len(items), "usage_total": get_tenant_usage_total(principal.tenant_id, FEATURE_ID)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_royalty_settlement(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer", "member"})
        try:
            rec = _REPO.get(tenant_id=principal.tenant_id, record_id=record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail="Record not found", headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail="Cross-tenant access denied", headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.patch("/{record_id}")
    def update_royalty_settlement(
        record_id: str,
        body: RoyaltySettlementUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status=body.status,
            )
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail="Record not found", headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail="Cross-tenant access denied", headers=NO_STORE_HEADERS) from exc
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail=str(exc), headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_royalty_settlement(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"admin", "member"})
        try:
            _REPO.soft_delete(tenant_id=principal.tenant_id, record_id=record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail="Record not found", headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail="Cross-tenant access denied", headers=NO_STORE_HEADERS) from exc
        return JSONResponse(
            status_code=200,
            content={"deleted": True, "id": record_id, "usage_refunded": False},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}/events")
    def stream_royalty_events(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer", "member"})
        try:
            rec = _REPO.get(tenant_id=principal.tenant_id, record_id=record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail="Record not found", headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail="Cross-tenant access denied", headers=NO_STORE_HEADERS) from exc

        evt = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"status": rec.status, "payout_usd": float(rec.extras["payout_usd"])},
        )

        def _gen():
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/royalty-ledger", tags=["prod-r02-f69"])
_register_routes(router)

alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/voice-actor-royalty-marketplace-settlement-ledger",
    tags=["prod-r02-f69-alias"],
)
_register_routes(alias_router)
