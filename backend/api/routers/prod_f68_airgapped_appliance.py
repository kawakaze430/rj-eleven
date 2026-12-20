"""Dedicated FastAPI router for R02-F68: Air-Gapped On-Premises Docker/Helm Voice Appliance."""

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
    build_airgapped_appliance_bundle,
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch14_repo import SqliteBatch14Repository

FEATURE_ID = "R02-F68"
EVENT_TYPE = "com.sonora.r02.air_gapped_on_premises_docker_helm_voice_appliance.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/air-gapped-on-premises-docker-helm-voice-appliance"
_REPO = SqliteBatch14Repository(FEATURE_ID)


class ApplianceBundleCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    release_version: str = Field(..., min_length=2, max_length=32)
    included_models: list[str] = Field(..., min_length=1, max_length=10)
    outbound_network_enabled: bool = False
    local_c2pa_signing: bool = True


class ApplianceBundleUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    status: str = Field(default="sealed", pattern=r"^(built|sealed|deployed|degraded_fallback|archived)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "model_count": int(rec.extras["model_count"]),
        "sbom_sha256": str(rec.extras["sbom_sha256"]),
        "bundle_sha256": str(rec.extras["bundle_sha256"]),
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
            "R02", rec.id, "OCI packager degraded; emitting minimal offline Helm manifest"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_appliance_bundle(
        body: ApplianceBundleCreateRequest,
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
            sbom_sha, model_rows, bundle_sha = build_airgapped_appliance_bundle(
                body.release_version,
                body.included_models,
                outbound_network_enabled=body.outbound_network_enabled,
                local_c2pa_signing=body.local_c2pa_signing,
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=422,
                detail={"code": "APPLIANCE_POLICY_VIOLATION", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        idem = (idempotency_key or "").strip() or f"auto-{secrets.token_hex(8)}"
        req_hash = canonical_sha256(body.model_dump())
        payload = {
            "release_version": body.release_version,
            "outbound_packets": 0,
            "local_c2pa_signing": body.local_c2pa_signing,
            "models": model_rows,
        }
        audit_checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, idem, 1, payload)
        latency_ms = round((time.perf_counter() - t0) * 1000.0, 3)

        try:
            rec, replayed = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status="degraded_fallback" if degraded else "built",
                payload=payload,
                audit_checksum=audit_checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "model_count": len(model_rows),
                    "sbom_sha256": sbom_sha,
                    "bundle_sha256": bundle_sha,
                },
                children=model_rows,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if not replayed:
            record_immutable_usage(principal.tenant_id, FEATURE_ID, rec.id, "appliance_bundles", 1)

        event = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {"sbom_sha256": sbom_sha, "model_count": len(model_rows)},
        )
        return JSONResponse(
            status_code=200 if replayed else 201,
            content=_serialize(rec, event=event),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_appliance_bundles(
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
    def get_appliance_bundle(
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
    def update_appliance_bundle(
        record_id: str,
        body: ApplianceBundleUpdateRequest,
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
    def delete_appliance_bundle(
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
    def stream_appliance_events(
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
            {"status": rec.status, "model_count": int(rec.extras["model_count"])},
        )

        def _gen():
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/airgapped-appliance", tags=["prod-r02-f68"])
_register_routes(router)

alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/air-gapped-on-premises-docker-helm-voice-appliance",
    tags=["prod-r02-f68-alias"],
)
_register_routes(alias_router)
