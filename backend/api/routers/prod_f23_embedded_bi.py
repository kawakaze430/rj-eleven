"""Dedicated FastAPI router for R02-F23: R37 Embedded Analytics & Executive Dashboards."""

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
    consume_rate_token,
    is_tenant_degraded,
    mint_embed_jwt,
)
from services.prod_batch5_repo import SqliteBatch5Repository

FEATURE_ID = "R02-F23"
EVENT_TYPE = "com.sonora.r02.r37_embedded_analytics_executive_dashboards.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/r37-embedded-analytics-executive-dashboards"
_REPO = SqliteBatch5Repository(FEATURE_ID)


class BiWidget(BaseModel):
    model_config = ConfigDict(extra="forbid")

    widget_id: str = Field(..., min_length=1, max_length=80)
    metric_name: str = Field(..., min_length=1, max_length=120)


class BiEmbedCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    dashboard_id: str = Field(..., min_length=1, max_length=120)
    ttl_seconds: int = Field(default=300, ge=10, le=3600)
    widgets: list[BiWidget] = Field(..., min_length=1, max_length=30)


class BiEmbedUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="active", pattern=r"^(active|revoked|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None, embed_jwt: str | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "dashboard_id": str(rec.extras["dashboard_id"]),
        "embed_token_sha256": str(rec.extras["embed_token_sha256"]),
        "expires_at_epoch": int(rec.extras["expires_at_epoch"]),
        "payload": rec.payload,
        "audit_checksum": rec.audit_checksum,
        "degraded_fallback": rec.degraded_fallback,
        "latency_ms": rec.latency_ms,
        "created_at": rec.created_at,
        "updated_at": rec.updated_at,
        "usage_total": get_tenant_usage_total(rec.tenant_id, FEATURE_ID),
    }
    if embed_jwt is not None:
        out["embed_jwt"] = embed_jwt
    if event is not None:
        out["cloudevent"] = event
    if rec.degraded_fallback:
        out["resilience"] = build_ses2_fallback_envelope(
            "OWN15", rec.id, "BI embed broker degraded; local signed JWT fallback issued"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_bi_embed(
        body: BiEmbedCreateRequest,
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
        jwt_tok, exp = mint_embed_jwt(principal.tenant_id, body.dashboard_id, ttl_seconds=body.ttl_seconds)
        tok_sha = canonical_sha256({"jwt": jwt_tok})
        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"f23_{secrets.token_hex(8)}"
        idem_key = (idempotency_key or f"auto_{secrets.token_hex(8)}").strip()
        req_hash = canonical_sha256(body.model_dump())
        payload = {"dashboard_id": body.dashboard_id, "ttl_seconds": body.ttl_seconds, "widgets": [w.model_dump() for w in body.widgets]}
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        try:
            rec, replayed = _REPO.create(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                idempotency_key=idem_key,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "active",
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={"dashboard_id": body.dashboard_id, "embed_token_sha256": tok_sha, "expires_at_epoch": exp},
                child_rows=[w.model_dump() for w in body.widgets],
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "bi.embed.minted", len(body.widgets))
        event = build_cloudevent(EVENT_TYPE, EVENT_SOURCE, principal.tenant_id, rec.id, {"dashboard_id": body.dashboard_id})
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=_serialize(rec, event=event, embed_jwt=None if replayed else jwt_tok),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_bi_embeds(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        recs = _REPO.list_records(tenant_id=principal.tenant_id)
        return JSONResponse(status_code=200, content={"items": [_serialize(r) for r in recs], "count": len(recs)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_bi_embed(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_bi_embed(record_id: str, body: BiEmbedUpdateRequest, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"admin"})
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
    def delete_bi_embed(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_bi_embed(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: embed\ndata: {json.dumps({'record_id': rec.id, 'dashboard_id': str(rec.extras['dashboard_id'])})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'record_id': rec.id, 'status': rec.status})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/embedded-analytics", tags=["prod-batch-5"])
alias_router = APIRouter(prefix="/api/v2/rj_eleven/r37-embedded-analytics-executive-dashboards", tags=["prod-batch-5-alias"])
_register_routes(router)
_register_routes(alias_router)
