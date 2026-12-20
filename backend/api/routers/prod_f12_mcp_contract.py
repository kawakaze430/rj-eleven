"""Dedicated FastAPI router for R02-F12: Typed MCP Server & Tool-Schema Contract."""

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
from services.prod_batch3_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    compute_capability_token,
    consume_rate_token,
    is_tenant_degraded,
    validate_mcp_tool_args,
)
from services.prod_batch3_repo import SqliteBatch3Repository

FEATURE_ID = "R02-F12"
EVENT_TYPE = "com.sonora.r02.typed_mcp_server_tool_schema_contract.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/typed-mcp-server-tool-schema-contract"
_REPO = SqliteBatch3Repository(FEATURE_ID)


class McpCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    tool_name: str = Field(..., min_length=1, max_length=120)
    scope: str = Field(default="tts.invoke", min_length=1, max_length=80)
    param_schema: dict[str, str] = Field(..., min_length=1)
    arguments: dict[str, Any] = Field(default_factory=dict)


class McpUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    approval_state: str = Field(..., pattern=r"^(pending|approved|rejected)$")
    status: str = Field(default="awaiting_approval", pattern=r"^(awaiting_approval|approved|rejected|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "tool_name": str(rec.extras["tool_name"]),
        "approval_state": str(rec.extras["approval_state"]),
        "capability_digest": str(rec.extras["capability_digest"]),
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
            "OWN20", rec.id, "MCP policy proxy degraded; fail-closed pending approval enforced"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_mcp_invocation(
        body: McpCreateRequest,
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
        try:
            validate_mcp_tool_args(body.param_schema, body.arguments)
        except ValueError as exc:
            raise HTTPException(status_code=422, detail={"code": "INVALID_MCP_ARGS", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        cap_token = compute_capability_token(principal.tenant_id, body.tool_name, body.scope)
        cap_digest = canonical_sha256({"digest": cap_token})[:24]
        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"f12_{secrets.token_hex(8)}"
        idem_key = (idempotency_key or f"auto_{secrets.token_hex(8)}").strip()
        req_hash = canonical_sha256(body.model_dump())
        payload = {
            "tool_name": body.tool_name,
            "scope": body.scope,
            "param_schema": body.param_schema,
            "arguments": body.arguments,
        }
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)
        try:
            rec, replayed = _REPO.create(
                record_id=record_id,
                tenant_id=principal.tenant_id,
                idempotency_key=idem_key,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "awaiting_approval",
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={"tool_name": body.tool_name, "approval_state": "pending", "capability_digest": cap_digest},
                child_rows=[{"actor_id": principal.actor_id, "decision": "pending", "reason": "Created awaiting approval"}],
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "mcp.tool.invoked", 1)
        event = build_cloudevent(EVENT_TYPE, EVENT_SOURCE, principal.tenant_id, rec.id, {"tool_name": body.tool_name, "approval_state": "pending"})
        return JSONResponse(status_code=200 if replayed else 201, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_mcp_invocations(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        recs = _REPO.list_records(tenant_id=principal.tenant_id)
        return JSONResponse(status_code=200, content={"items": [_serialize(r) for r in recs], "count": len(recs)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_mcp_invocation(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_mcp_invocation(record_id: str, body: McpUpdateRequest, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"admin"})
        t0 = time.perf_counter()
        try:
            cur = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        new_payload = {**cur.payload, "approval_state": body.approval_state}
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
                extra_updates={"approval_state": body.approval_state},
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_mcp_invocation(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_mcp_invocation(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: policy\ndata: {json.dumps({'record_id': rec.id, 'tool_name': str(rec.extras['tool_name'])})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'record_id': rec.id, 'approval_state': str(rec.extras['approval_state'])})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/mcp-contract", tags=["prod-batch-3"])
alias_router = APIRouter(prefix="/api/v2/rj_eleven/typed-mcp-server-tool-schema-contract", tags=["prod-batch-3-alias"])
_register_routes(router)
_register_routes(alias_router)
