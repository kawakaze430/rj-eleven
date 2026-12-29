"""Dedicated FastAPI router for R02-F22: R11 CRDT Multiplayer Co-Editing & Presence."""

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
    merge_crdt_state_vectors,
)
from services.prod_batch5_repo import SqliteBatch5Repository

FEATURE_ID = "R02-F22"
EVENT_TYPE = "com.sonora.r02.r11_crdt_multiplayer_co_editing_presence.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/r11-crdt-multiplayer-co-editing-presence"
_REPO = SqliteBatch5Repository(FEATURE_ID)


class CrdtCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    room_id: str = Field(..., min_length=1, max_length=120)
    local_vector: dict[str, int] = Field(..., min_length=1)
    remote_vector: dict[str, int] = Field(default_factory=dict)


class CrdtUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    remote_vector: dict[str, int] = Field(default_factory=dict)
    status: str = Field(default="synced", pattern=r"^(synced|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "room_id": str(rec.extras["room_id"]),
        "state_vector_sha256": str(rec.extras["state_vector_sha256"]),
        "editor_count": int(rec.extras["editor_count"]),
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
            "OWN06", rec.id, "Yjs WS relay degraded; local CRDT vector merge persisted"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_crdt_snapshot(
        body: CrdtCreateRequest,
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
        merged, digest = merge_crdt_state_vectors(body.local_vector, body.remote_vector)
        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"f22_{secrets.token_hex(8)}"
        idem_key = (idempotency_key or f"auto_{secrets.token_hex(8)}").strip()
        req_hash = canonical_sha256(body.model_dump())
        payload = {"room_id": body.room_id, "merged_vector": merged, "state_vector_sha256": digest}
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        child_rows = [{"client_id": cid, "clock": clk} for cid, clk in merged.items()]
        try:
            rec, replayed = _REPO.create(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                idempotency_key=idem_key,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "synced",
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={"room_id": body.room_id, "state_vector_sha256": digest, "editor_count": len(merged)},
                child_rows=child_rows,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "crdt.snapshot.merged", len(merged))
        event = build_cloudevent(EVENT_TYPE, EVENT_SOURCE, principal.tenant_id, rec.id, {"room_id": body.room_id, "editor_count": len(merged)})
        return JSONResponse(status_code=200 if replayed else 201, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_crdt_snapshots(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        recs = _REPO.list_records(tenant_id=principal.tenant_id)
        return JSONResponse(status_code=200, content={"items": [_serialize(r) for r in recs], "count": len(recs)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_crdt_snapshot(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_crdt_snapshot(record_id: str, body: CrdtUpdateRequest, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            cur = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        merged, digest = merge_crdt_state_vectors(dict(cur.payload.get("merged_vector", {})), body.remote_vector)
        new_payload = {**cur.payload, "merged_vector": merged, "state_vector_sha256": digest}
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, body.expected_version + 1, new_payload)
        try:
            rec = _REPO.update(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                expected_version=body.expected_version,
                status=body.status,
                payload=new_payload,
                audit_checksum=checksum,
                latency_ms=round((time.perf_counter() - t0) * 1000.0, 3),
                extra_updates={"state_vector_sha256": digest, "editor_count": len(merged)},
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_crdt_snapshot(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_crdt_snapshot(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: crdt\ndata: {json.dumps({'record_id': rec.id, 'editor_count': int(rec.extras['editor_count'])})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'record_id': rec.id, 'status': rec.status})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/crdt-collab", tags=["prod-batch-5"])
alias_router = APIRouter(prefix="/api/v2/rj_eleven/r11-crdt-multiplayer-co-editing-presence", tags=["prod-batch-5-alias"])
_register_routes(router)
_register_routes(alias_router)
