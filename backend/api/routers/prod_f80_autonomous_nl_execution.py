"""Dedicated FastAPI router for R02-F80: Autonomous Natural-Language AI Execution."""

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
from services.prod_batch16_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    plan_autonomous_nl_execution,
)
from services.prod_batch16_repo import SqliteBatch16Repository

FEATURE_ID = "R02-F80"
EVENT_TYPE = "com.sonora.r02.autonomous_natural_language_ai_execution.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/autonomous-natural-language-ai-execution"
_REPO = SqliteBatch16Repository(FEATURE_ID)


class WorkflowStepSpec(BaseModel):
    model_config = ConfigDict(extra="forbid")

    step_id: str = Field(..., min_length=1, max_length=64)
    mode: str = Field(default="deterministic", pattern=r"^(deterministic|agentic)$")
    tool_name: str = Field(..., min_length=2, max_length=64)
    depends_on: list[str] = Field(default_factory=list)


class NlExecutionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    nl_goal: str = Field(..., min_length=5, max_length=5000)
    steps: list[WorkflowStepSpec] = Field(..., min_length=1, max_length=50)
    max_wer_retries: int = Field(default=3, ge=0, le=3)
    cost_cap_usd: float = Field(default=40.0, gt=0.0, le=500.0)
    hitl_consent_approved: bool = True


class NlExecutionUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="completed", pattern=r"^(planned|running|completed|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "step_count": int(rec.extras["step_count"]),
        "cost_cap_usd": float(rec.extras["cost_cap_usd"]),
        "exec_sha256": str(rec.extras["exec_sha256"]),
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
            "R02", rec.id, "Agentic planner degraded; executing deterministic steps only with HITL hold"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_nl_execution(
        body: NlExecutionCreateRequest,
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
            topo_order, ordered_rows, exec_sha = plan_autonomous_nl_execution(
                body.nl_goal,
                [s.model_dump() for s in body.steps],
                body.max_wer_retries,
                body.cost_cap_usd,
                hitl_consent_approved=body.hitl_consent_approved,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "INVALID_EXECUTION_DAG", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        payload = {
            "nl_goal": body.nl_goal,
            "topo_order": topo_order,
            "max_wer_retries": body.max_wer_retries,
            "steps": ordered_rows,
        }
        audit_checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, idem, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)

        try:
            rec, replayed = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "planned",
                payload=payload,
                audit_checksum=audit_checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "step_count": len(ordered_rows),
                    "cost_cap_usd": body.cost_cap_usd,
                    "exec_sha256": exec_sha,
                },
                children=ordered_rows,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, rec.id, "nl_execution_steps", len(ordered_rows))

        event = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"step_count": len(ordered_rows), "topo_order": topo_order},
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_nl_executions(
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
    def get_nl_execution(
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
    def update_nl_execution(
        record_id: str,
        body: NlExecutionUpdateRequest,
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
    def delete_nl_execution(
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
    def stream_nl_execution_events(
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
            {"status": rec.status, "step_count": int(rec.extras["step_count"])},
        )

        def _gen():
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/autonomous-nl-execution", tags=["prod-r02-f80"])
_register_routes(router)

alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/autonomous-natural-language-ai-execution",
    tags=["prod-r02-f80-alias"],
)
_register_routes(alias_router)
