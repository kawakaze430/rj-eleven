"""Dedicated FastAPI router for R02-F34: Offline-First Responsive PWA & Push Alerts."""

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
from services.prod_batch7_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    reconcile_pwa_mutation_queue,
)
from services.prod_batch7_repo import SqliteBatch7Repository

FEATURE_ID = "R02-F34"
EVENT_TYPE = "com.sonora.r02.offline_first_responsive_pwa_push_alerts.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/offline-first-responsive-pwa-push-alerts"
_REPO = SqliteBatch7Repository(FEATURE_ID)


class PwaMutationItem(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mutation_id: str = Field(..., min_length=1, max_length=80)
    entity_type: str = Field(..., min_length=1, max_length=64)
    op_type: str = Field(..., pattern=r"^(upsert|delete)$")


class PwaSyncCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    device_id: str = Field(..., min_length=2, max_length=120)
    last_cursor: str = Field(default="genesis", min_length=1, max_length=128)
    push_endpoint: str | None = Field(default=None, max_length=512)
    mutations: list[PwaMutationItem] = Field(..., min_length=1, max_length=200)


class PwaSyncUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="synced", pattern=r"^(synced|queued|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "device_id": str(rec.extras["device_id"]),
        "next_cursor_sha256": str(rec.extras["next_cursor_sha256"]),
        "applied_count": int(rec.extras["applied_count"]),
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
            "OWN17", rec.id, "Push relay degraded; offline IndexedDB/OPFS cursor reconciled locally"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_pwa_sync(
        body: PwaSyncCreateRequest,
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
        applied, next_cursor, push_digest = reconcile_pwa_mutation_queue(
            principal.tenant_id,
            body.device_id,
            body.last_cursor,
            [m.model_dump() for m in body.mutations],
            push_endpoint=body.push_endpoint,
        )
        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        record_id = f"r02_f34_{secrets.token_hex(8)}"
        # Never persist raw push_endpoint URL in payload; store only signed push_digest
        payload: dict[str, Any] = {
            "device_id": body.device_id,
            "last_cursor": body.last_cursor,
            "applied_count": len(applied),
            "push_alert_hmac": push_digest,
        }
        status_val = "degraded_fallback" if degraded else "synced"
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
                    "device_id": body.device_id,
                    "next_cursor_sha256": next_cursor,
                    "applied_count": len(applied),
                },
                child_rows=applied,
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
            data={"record_id": rec.id, "device_id": body.device_id, "applied_count": len(applied)},
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_pwa_syncs(
        limit: int = 50,
        offset: int = 0,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        items = [_serialize(r) for r in _REPO.list_records(principal.tenant_id, limit=min(max(limit, 1), 100), offset=max(offset, 0))]
        return JSONResponse(status_code=200, content={"items": items, "count": len(items)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_pwa_sync(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_pwa_sync(
        record_id: str,
        body: PwaSyncUpdateRequest,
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
    def delete_pwa_sync(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_pwa_sync(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: progress\ndata: {json.dumps({'id': rec.id, 'stage': 'reconcile_queue', 'pct': 50})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'id': rec.id, 'status': rec.status, 'next_cursor_sha256': rec.extras['next_cursor_sha256']})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/pwa-sync", tags=["R02-F34 PWA Sync"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/offline-first-responsive-pwa-push-alerts",
    tags=["R02-F34 PWA Sync"],
)
_register_routes(router)
_register_routes(alias_router)
