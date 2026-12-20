"""Dedicated FastAPI router for R02-F09: R22 Authzed ReBAC & Tenant Isolation.

Mounted at `/api/v2/rj_eleven/rebac` and exact roadmap slug alias
`/api/v2/rj_eleven/r22-authzed-rebac-tenant-isolation`.
"""

from __future__ import annotations

from datetime import datetime, timezone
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
    compute_zed_token,
    consume_rate_token,
    evaluate_rebac_decision,
    is_tenant_degraded,
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F09"
EVENT_TYPE = "com.sonora.r02.r22_authzed_rebac_tenant_isolation.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/r22-authzed-rebac-tenant-isolation"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class RebacTuple(BaseModel):
    model_config = ConfigDict(extra="forbid")

    subject: str = Field(..., min_length=3, max_length=120)
    relation: str = Field(..., min_length=2, max_length=64)
    resource: str = Field(..., min_length=3, max_length=120)


class RebacCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    policy_name: str = Field(..., min_length=1, max_length=120)
    tuples: list[RebacTuple] = Field(..., min_length=1, max_length=100)
    check_subject: str = Field(..., min_length=3, max_length=120)
    check_relation: str = Field(..., min_length=2, max_length=64)
    check_resource: str = Field(..., min_length=3, max_length=120)


class RebacUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    check_subject: str = Field(..., min_length=3, max_length=120)
    check_relation: str = Field(..., min_length=2, max_length=64)
    check_resource: str = Field(..., min_length=3, max_length=120)


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "zed_token": str(rec.extras["zed_token"]),
        "decision": str(rec.extras["decision"]),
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
            "OWN19", rec.id, "R22 Authzed gRPC pool degraded; fail-closed local tuple evaluator active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_rebac(
        body: RebacCreateRequest,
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
        status = "degraded_fallback" if degraded else "evaluated"
        record_id = f"r02_f09_{secrets.token_hex(8)}"

        tuples_dump = [t.model_dump() for t in body.tuples]
        zed_token = compute_zed_token(principal.tenant_id, tuples_dump, 1)
        decision = evaluate_rebac_decision(tuples_dump, body.check_subject, body.check_relation, body.check_resource)

        payload = {
            "policy_name": body.policy_name,
            "tuples": tuples_dump,
            "check": {
                "subject": body.check_subject,
                "relation": body.check_relation,
                "resource": body.check_resource,
            },
        }
        req_hash = canonical_sha256(body.model_dump())
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_f09_rebac_tuples (tuple_id, record_id, tenant_id, subject, relation, resource, zed_token, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"tup_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    t["subject"],
                    t["relation"],
                    t["resource"],
                    zed_token,
                    now,
                ),
            )
            for t in tuples_dump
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
                extras={"zed_token": zed_token, "decision": decision},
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
            {"id": rec.id, "zed_token": zed_token, "decision": decision},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=evt), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_rebac(principal: AuthenticatedPrincipal = Depends(authenticate_request), limit: int = 50):
        require_roles(principal, {"viewer"})
        items = [_serialize(r) for r in _REPO.list_for_tenant(principal.tenant_id, limit=limit)]
        return JSONResponse(
            content={"feature_id": FEATURE_ID, "tenant_id": principal.tenant_id, "items": items, "count": len(items)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_rebac(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_rebac(
        record_id: str,
        body: RebacUpdateRequest,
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

        tuples_dump = list(current.payload.get("tuples", []))
        next_version = current.version + 1
        zed_token = compute_zed_token(principal.tenant_id, tuples_dump, next_version)
        decision = evaluate_rebac_decision(tuples_dump, body.check_subject, body.check_relation, body.check_resource)
        updated_payload = {
            **current.payload,
            "check": {
                "subject": body.check_subject,
                "relation": body.check_relation,
                "resource": body.check_resource,
            },
        }
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, next_version, updated_payload, prev_checksum=current.audit_checksum
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status="degraded_fallback" if is_tenant_degraded(principal.tenant_id) else "evaluated",
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=is_tenant_degraded(principal.tenant_id),
                latency_ms=latency_ms,
                extras={"zed_token": zed_token, "decision": decision},
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1)
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_rebac(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_rebac_events(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
                {"zed_token": str(rec.extras["zed_token"]), "decision": str(rec.extras["decision"]), "progress_pct": 100},
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/rebac", tags=["prod-r02-f09-rebac"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/r22-authzed-rebac-tenant-isolation",
    tags=["prod-r02-f09-rebac-alias"],
)
_register_routes(router)
_register_routes(alias_router)
