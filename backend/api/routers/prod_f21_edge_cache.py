"""Dedicated FastAPI router for R02-F21: Edge Caching, Streaming & Latency Optimization."""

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
from services.prod_batch5_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    compute_latency_reduction_pct,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch5_repo import SqliteBatch5Repository

FEATURE_ID = "R02-F21"
EVENT_TYPE = "com.sonora.r02.edge_caching_streaming_latency_optimization.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/edge-caching-streaming-latency-optimization"
_REPO = SqliteBatch5Repository(FEATURE_ID)


class CacheEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")

    cache_key: str = Field(..., min_length=1, max_length=120)
    coalesced_hits: int = Field(default=0, ge=0, le=1000000)


class EdgeCacheCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    benchmark_label: str = Field(..., min_length=1, max_length=120)
    baseline_p95_ms: float = Field(..., gt=0.0, le=60000.0)
    optimized_p95_ms: float = Field(..., gt=0.0, le=60000.0)
    entries: list[CacheEntry] = Field(..., min_length=1, max_length=50)


class EdgeCacheUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="optimized", pattern=r"^(optimized|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "baseline_p95_ms": float(rec.extras["baseline_p95_ms"]),
        "optimized_p95_ms": float(rec.extras["optimized_p95_ms"]),
        "reduction_pct": float(rec.extras["reduction_pct"]),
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
            "CORE", rec.id, "Edge Redis degraded; local singleflight LRU cache active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_edge_cache_run(
        body: EdgeCacheCreateRequest,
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
        reduction = compute_latency_reduction_pct(body.baseline_p95_ms, body.optimized_p95_ms)
        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"f21_{secrets.token_hex(8)}"
        idem_key = (idempotency_key or f"auto_{secrets.token_hex(8)}").strip()
        req_hash = canonical_sha256(body.model_dump())
        payload = {**body.model_dump(), "reduction_pct": reduction}
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        try:
            rec, replayed = _REPO.create(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                idempotency_key=idem_key,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "optimized",
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "baseline_p95_ms": body.baseline_p95_ms,
                    "optimized_p95_ms": body.optimized_p95_ms,
                    "reduction_pct": reduction,
                },
                child_rows=[e.model_dump() for e in body.entries],
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "edge.cache.benchmark", len(body.entries))
        event = build_cloudevent(EVENT_TYPE, EVENT_SOURCE, principal.tenant_id, rec.id, {"reduction_pct": reduction})
        return JSONResponse(status_code=200 if replayed else 201, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_edge_cache_runs(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        recs = _REPO.list_records(tenant_id=principal.tenant_id)
        return JSONResponse(status_code=200, content={"items": [_serialize(r) for r in recs], "count": len(recs)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_edge_cache_run(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_edge_cache_run(record_id: str, body: EdgeCacheUpdateRequest, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            cur = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, body.expected_version + 1, cur.payload)
        try:
            rec = _REPO.update(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                expected_version=body.expected_version,
                status=body.status,
                payload=cur.payload,
                audit_checksum=checksum,
                latency_ms=round((time.perf_counter() - t0) * 1000.0, 3),
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_edge_cache_run(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"admin"})
        try:
            _REPO.soft_delete_cascade(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(
            status_code=200,
            content={"deleted": True, "id": record_id, "usage_total": get_tenant_usage_total(principal.tenant_id, FEATURE_ID)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}/stream")
    def stream_edge_cache_run(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: perf\ndata: {json.dumps({'record_id': rec.id, 'reduction_pct': float(rec.extras['reduction_pct'])})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'record_id': rec.id, 'status': rec.status})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/edge-cache", tags=["prod-batch-5"])
alias_router = APIRouter(prefix="/api/v2/rj_eleven/edge-caching-streaming-latency-optimization", tags=["prod-batch-5-alias"])
_register_routes(router)
_register_routes(alias_router)
