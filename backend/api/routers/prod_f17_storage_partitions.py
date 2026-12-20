"""Dedicated FastAPI router for R02-F17: Postgres/Object-Store Partitioning & Backup."""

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
from services.prod_batch4_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    compute_partition_bucket,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch4_repo import SqliteBatch4Repository

FEATURE_ID = "R02-F17"
EVENT_TYPE = "com.sonora.r02.postgres_object_store_partitioning_backup.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/postgres-object-store-partitioning-backup"
_REPO = SqliteBatch4Repository(FEATURE_ID)


class PartitionCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    window_key: str = Field(..., pattern=r"^\d{4}-\d{2}$")
    num_buckets: int = Field(default=64, ge=1, le=4096)
    estimated_rows: int = Field(default=0, ge=0, le=100000000)


class PartitionUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="backed_up", pattern=r"^(active|backed_up|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "partition_key": str(rec.extras["partition_key"]),
        "bucket_index": int(rec.extras["bucket_index"]),
        "backup_sha256": str(rec.extras["backup_sha256"]),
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
            "CORE", rec.id, "Object-store backup degraded; local partition catalog preserved"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_partition(
        body: PartitionCreateRequest,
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
        bucket, part_key = compute_partition_bucket(principal.tenant_id, body.window_key, num_buckets=body.num_buckets)
        backup_sha = canonical_sha256({"tenant_id": principal.tenant_id, "partition_key": part_key, "rows": body.estimated_rows})
        degraded = is_tenant_degraded(principal.tenant_id)
        record_id = f"f17_{secrets.token_hex(8)}"
        idem_key = (idempotency_key or f"auto_{secrets.token_hex(8)}").strip()
        req_hash = canonical_sha256(body.model_dump())
        payload = {**body.model_dump(), "partition_key": part_key, "bucket_index": bucket}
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
                extras={"partition_key": part_key, "bucket_index": bucket, "backup_sha256": backup_sha},
                child_rows=[{"partition_key": part_key, "row_count": body.estimated_rows, "checksum_sha256": backup_sha}],
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(status_code=409, detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "storage.partition.cataloged", 1)
        event = build_cloudevent(EVENT_TYPE, EVENT_SOURCE, principal.tenant_id, rec.id, {"partition_key": part_key, "bucket_index": bucket})
        return JSONResponse(status_code=200 if replayed else 201, content=_serialize(rec, event=event), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_partitions(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        recs = _REPO.list_records(tenant_id=principal.tenant_id)
        return JSONResponse(status_code=200, content={"items": [_serialize(r) for r in recs], "count": len(recs)}, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}")
    def get_partition(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(status_code=200, content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_partition(record_id: str, body: PartitionUpdateRequest, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def delete_partition(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_partition(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(record_id=record_id, tenant_id=principal.tenant_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "CROSS_TENANT_FORBIDDEN", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc

        def _gen():
            yield f"event: partition\ndata: {json.dumps({'record_id': rec.id, 'partition_key': str(rec.extras['partition_key'])})}\n\n"
            yield f"event: completed\ndata: {json.dumps({'record_id': rec.id, 'status': rec.status})}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/storage-partitions", tags=["prod-batch-4"])
alias_router = APIRouter(prefix="/api/v2/rj_eleven/postgres-object-store-partitioning-backup", tags=["prod-batch-4-alias"])
_register_routes(router)
_register_routes(alias_router)
