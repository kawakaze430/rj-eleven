"""Dedicated FastAPI router for R02-F62: Dynamic GPU/CPU Cost-Aware Tiered Audio Router."""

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
from services.prod_batch13_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    plan_tiered_audio_route,
)
from services.prod_batch13_repo import SqliteBatch13Repository

FEATURE_ID = "R02-F62"
EVENT_TYPE = "com.sonora.r02.dynamic_gpu_cpu_cost_aware_tiered_audio_router.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/dynamic-gpu-cpu-cost-aware-tiered-audio-router"
_REPO = SqliteBatch13Repository(FEATURE_ID)


class TieredRouteCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    workload_type: str = Field(default="narration", pattern=r"^(narration|cloning|dubbing|realtime)$")
    char_count: int = Field(..., ge=1, le=500_000)
    queue_depth: int = Field(default=10, ge=0, le=10_000)
    requires_cloning: bool = False
    requires_emotion: bool = False
    max_ttfa_ms: int = Field(default=120, ge=40, le=5_000)


class TieredRouteUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="routed", pattern=r"^(routed|dispatched|completed|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "selected_pool": str(rec.extras["selected_pool"]),
        "estimated_cost_usd": float(rec.extras["estimated_cost_usd"]),
        "projected_ttfa_ms": int(rec.extras["projected_ttfa_ms"]),
        "gross_margin_pct": float(rec.extras["gross_margin_pct"]),
        "route_sha256": str(rec.extras["route_sha256"]),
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
            "R02", rec.id, "GPU spot pool degraded; routing overflow traffic to CPU kokoro-82m"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_tiered_route(
        body: TieredRouteCreateRequest,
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
            selected_pool, est_cost, ttfa_ms, margin_pct, legs, route_sha = plan_tiered_audio_route(
                body.workload_type,
                body.char_count,
                body.queue_depth,
                body.requires_cloning,
                body.requires_emotion,
                body.max_ttfa_ms,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_ROUTE_INPUT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        if degraded:
            selected_pool = "cpu-kokoro-82m"
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        payload = {
            "workload_type": body.workload_type,
            "char_count": body.char_count,
            "selected_pool": selected_pool,
            "legs": legs,
        }
        audit_checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, idem, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)

        try:
            rec, replayed = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "routed",
                payload=payload,
                audit_checksum=audit_checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "selected_pool": selected_pool,
                    "estimated_cost_usd": est_cost,
                    "projected_ttfa_ms": ttfa_ms,
                    "gross_margin_pct": margin_pct,
                    "route_sha256": route_sha,
                },
                children=legs,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, rec.id, "route_decisions", 1)

        event = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"selected_pool": selected_pool, "gross_margin_pct": margin_pct},
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_tiered_routes(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer", "member"})
        items = [_serialize(r) for r in _REPO.list_by_tenant(tenant_id=principal.tenant_id, limit=limit)]
        return JSONResponse(
            status_code=200,
            content={
                "items": items,
                "count": len(items),
                "usage_total": get_tenant_usage_total(principal.tenant_id, FEATURE_ID),
            },
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_tiered_route(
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
    def update_tiered_route(
        record_id: str,
        body: TieredRouteUpdateRequest,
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
    def delete_tiered_route(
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
    def stream_tiered_route_events(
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
            {"status": rec.status, "selected_pool": str(rec.extras["selected_pool"])},
        )

        def _gen():
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/tiered-audio-router", tags=["prod-r02-f62"])
_register_routes(router)

alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/dynamic-gpu-cpu-cost-aware-tiered-audio-router",
    tags=["prod-r02-f62-alias"],
)
_register_routes(alias_router)
