"""Dedicated FastAPI router for R02-F04: Lip-Sync Video Dubbing.

Mounted at both `/api/v2/rj_eleven/lip-sync` and exact roadmap slug alias
`/api/v2/rj_eleven/lip-sync-video-dubbing`.
"""

from __future__ import annotations

import hmac
import json
import logging
import os
import secrets
import ssl
import time
from datetime import datetime, timezone
from typing import Any

import httpx
from core.db import db_conn
from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from core.prod_transaction import studio_connection
from core.studio_provider import WorkerResult, invoke
from fastapi import APIRouter, BackgroundTasks, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, model_validator
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    sign_webhook_payload,
)
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
    SqliteBatch1Repository,
)

FEATURE_ID = "R02-F04"
EVENT_TYPE = "com.sonora.r02.lip_sync_video_dubbing.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/lip-sync-video-dubbing"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class DubbedVideo(WorkerResult):
    output_asset_id: str = Field(min_length=1, max_length=128)
    duration_ms: int = Field(gt=0)
    span_confidences: list[float] = Field(min_length=1, max_length=50)


class SourceSpan(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    start_ms: int = Field(..., ge=0)
    end_ms: int = Field(..., gt=0)
    transcript: str = Field(..., min_length=1, max_length=2000)

    @model_validator(mode="after")
    def _check_window(self) -> "SourceSpan":
        if self.end_ms <= self.start_ms:
            raise ValueError("end_ms must be strictly greater than start_ms")
        return self


class LipSyncCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    video_asset_id: str = Field(..., min_length=1, max_length=128)
    source_language: str = Field(..., min_length=2, max_length=16)
    target_language: str = Field(..., min_length=2, max_length=16)
    source_spans: list[SourceSpan] = Field(..., min_length=1, max_length=50)
    webhook_url: str | None = Field(default=None, pattern=r"^https://[^\s]+$")

    @model_validator(mode="after")
    def validate_spans(self) -> "LipSyncCreateRequest":
        if any(
            a.end_ms > b.start_ms
            for a, b in zip(self.source_spans, self.source_spans[1:])
        ):
            raise ValueError("Spans must be ordered and non-overlapping")
        return self


class LipSyncUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    target_language: str = Field(..., min_length=2, max_length=16)
    status: str = Field(
        default="aligned", pattern=r"^(aligned|degraded_fallback|reviewed)$"
    )


def _serialize(
    rec: FeatureRecord,
    *,
    event: dict[str, Any] | None = None,
    usage_total: int | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "confidence_score": float(rec.extras["confidence_score"]),
        "webhook_signature": str(rec.extras["webhook_signature"]),
        "payload": rec.payload,
        "audit_checksum": rec.audit_checksum,
        "degraded_fallback": rec.degraded_fallback,
        "latency_ms": rec.latency_ms,
        "created_at": rec.created_at,
        "updated_at": rec.updated_at,
        "usage_total": get_tenant_usage_total(rec.tenant_id, FEATURE_ID)
        if usage_total is None
        else usage_total,
    }
    if event is not None:
        out["cloudevent"] = event
    if rec.degraded_fallback:
        out["resilience"] = build_ses2_fallback_envelope(
            "OWN09",
            rec.id,
            "Primary pool degraded. Result from configured secondary worker.",
        )
    return out


def _deliver(url: str, key: bytes, event: dict[str, Any]) -> bool:
    """Post only to the operator-approved destination after the database commit."""
    data = json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
    signature = hmac.digest(key, data, "sha256").hex()
    headers = {
        "Content-Type": "application/json",
        "Idempotency-Key": event["id"],
        "X-RJ-Signature": "sha256=" + signature,
    }
    ca_file = os.getenv("RJ_ELEVEN_F04_WEBHOOK_CA_FILE")
    try:
        tls = ssl.create_default_context(cafile=ca_file) if ca_file else True
    except OSError:
        logging.getLogger(__name__).error("Dubbing webhook CA configuration is invalid")
        return False
    with httpx.Client(
        timeout=5, trust_env=False, follow_redirects=False, verify=tls
    ) as client:
        for attempt in range(1, 4):
            try:
                with client.stream(
                    "POST", url, content=data, headers=headers
                ) as response:
                    if response.is_success:
                        return True
                    if response.status_code < 500 and response.status_code not in {
                        408,
                        429,
                    }:
                        break
            except httpx.TransportError:
                continue
    logging.getLogger(__name__).error(
        "Dubbing event %s failed after %d attempts", event["id"], attempt
    )

    return False


def _enqueue(
    tenant: str, record_id: str, destination: str, event: dict[str, Any]
) -> None:
    with studio_connection(tenant, FEATURE_ID) as conn:
        conn.execute(
            "INSERT INTO prod_dubbing_delivery (tenant_id,record_id,destination_hash,event_json) VALUES (?,?,?,?)",
            (
                tenant,
                record_id,
                canonical_sha256(destination),
                json.dumps(event, sort_keys=True),
            ),
        )


def _dispatch(tenant: str, record_id: str) -> bool | None:
    url = os.getenv("RJ_ELEVEN_F04_WEBHOOK_URL", "")
    key = os.getenv("RJ_ELEVEN_F04_WEBHOOK_SECRET", "").encode()
    if (
        len(key) < 32
        or not url.startswith("https://")
        or os.getenv("RJ_ELEVEN_F04_WEBHOOK_TENANT") != tenant
    ):
        return None
    now = time.time()
    with db_conn() as conn:
        claimed = conn.execute(
            "UPDATE prod_dubbing_delivery SET lease_until=? WHERE tenant_id=? AND record_id=? "
            "AND destination_hash=? AND delivered=0 AND lease_until<=? AND EXISTS "
            "(SELECT 1 FROM rj_eleven_core_f04_state_f04 WHERE id=? AND tenant_id=? AND deleted_at IS NULL) "
            "RETURNING event_json",
            (
                now + 120,
                tenant,
                record_id,
                canonical_sha256(url),
                now,
                record_id,
                tenant,
            ),
        ).fetchone()
    if claimed is None:
        return None
    event = json.loads(claimed[0])
    if event.get("tenantid") != tenant or event.get("subject") != record_id:
        logging.getLogger(__name__).error("Dubbing outbox tenant or record mismatch")
        success = False
    else:
        success = _deliver(url, key, event)
    with db_conn() as conn:
        changed = conn.execute(
            "UPDATE prod_dubbing_delivery SET delivered=?,lease_until=? WHERE tenant_id=? AND record_id=? AND lease_until=?",
            # A permanently failing event must not monopolize a bounded pass.
            (
                int(success),
                0 if success else time.time() + 30,
                tenant,
                record_id,
                now + 120,
            ),
        )
    return success and changed.rowcount == 1


def recover_deliveries(limit: int = 25) -> dict[str, int]:
    """Run one bounded recovery pass for the configured tenant and destination."""
    if not 1 <= limit <= 100:
        raise ValueError("Recovery limit must be between 1 and 100")
    tenant = os.getenv("RJ_ELEVEN_F04_WEBHOOK_TENANT", "")
    url = os.getenv("RJ_ELEVEN_F04_WEBHOOK_URL", "")
    try:
        endpoint = httpx.URL(url)
    except httpx.InvalidURL as exc:
        raise ValueError("Invalid recovery destination") from exc
    if (
        not tenant.strip()
        or endpoint.scheme != "https"
        or not endpoint.host
        or endpoint.query
        or endpoint.fragment
        or endpoint.userinfo
        or len(os.getenv("RJ_ELEVEN_F04_WEBHOOK_SECRET", "").encode()) < 32
    ):
        raise ValueError("Provision an HTTPS webhook, tenant and signing secret")
    with db_conn() as conn:
        records = conn.execute(
            "SELECT d.record_id FROM prod_dubbing_delivery d "
            "JOIN rj_eleven_core_f04_state_f04 s ON s.id=d.record_id AND s.tenant_id=d.tenant_id "
            "WHERE d.tenant_id=? AND d.destination_hash=? AND d.delivered=0 "
            "AND d.lease_until<=? AND s.deleted_at IS NULL "
            "ORDER BY d.lease_until,d.record_id LIMIT ?",
            (tenant, canonical_sha256(url), time.time(), limit),
        ).fetchall()
    counts = {"delivered": 0, "failed": 0, "unavailable": 0}
    for record in records:
        result = _dispatch(tenant, record[0])
        outcome = (
            "unavailable" if result is None else "delivered" if result else "failed"
        )
        counts[outcome] += 1
    return counts


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_lip_sync(
        body: LipSyncCreateRequest,
        tasks: BackgroundTasks,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        require_roles(principal, {"member"})
        idem = (idempotency_key or "").strip()
        if not idem or len(idem) > 256:
            raise HTTPException(
                422, "Invalid Idempotency-Key", headers=NO_STORE_HEADERS
            )
        req_hash = canonical_sha256(body.model_dump())
        try:
            prior = _REPO.replay(principal.tenant_id, idem, req_hash)
        except IdempotencyConflictError as exc:
            raise HTTPException(
                409, "Idempotency conflict", headers=NO_STORE_HEADERS
            ) from exc
        if prior is not None:
            if body.webhook_url:
                allowed, retry_after = consume_rate_token(
                    principal.tenant_id, FEATURE_ID
                )
                if not allowed:
                    raise HTTPException(
                        429,
                        "Callback retry rate exceeded",
                        headers={
                            **NO_STORE_HEADERS,
                            "Retry-After": str(int(retry_after) + 1),
                        },
                    )
                tasks.add_task(_dispatch, principal.tenant_id, prior.id)
            return JSONResponse(content=_serialize(prior), headers=NO_STORE_HEADERS)
        allowed, retry_after = consume_rate_token(principal.tenant_id, FEATURE_ID)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail={"code": "RATE_LIMIT_EXCEEDED", "retry_after_sec": retry_after},
                headers={**NO_STORE_HEADERS, "Retry-After": str(int(retry_after) + 1)},
            )

        t0 = time.perf_counter()
        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "aligned"
        record_id = f"r02_f04_{secrets.token_hex(8)}"

        spans_dump = [s.model_dump() for s in body.source_spans]
        total_ms = sum(s["end_ms"] - s["start_ms"] for s in spans_dump)
        if body.webhook_url and body.webhook_url != os.getenv(
            "RJ_ELEVEN_F04_WEBHOOK_URL"
        ):
            raise HTTPException(
                422, "Webhook destination not registered", headers=NO_STORE_HEADERS
            )
        webhook_key = os.getenv("RJ_ELEVEN_F04_WEBHOOK_SECRET", "").encode()
        if body.webhook_url:
            try:
                endpoint = httpx.URL(body.webhook_url)
            except httpx.InvalidURL as exc:
                raise HTTPException(
                    422, "Invalid webhook URL", headers=NO_STORE_HEADERS
                ) from exc
            if (
                not endpoint.host
                or endpoint.userinfo
                or endpoint.query
                or endpoint.fragment
                or endpoint.scheme != "https"
                or len(webhook_key) < 32
                or os.getenv("RJ_ELEVEN_F04_WEBHOOK_TENANT") != principal.tenant_id
            ):
                raise HTTPException(
                    503, "Webhook not provisioned", headers=NO_STORE_HEADERS
                )
        output = invoke(
            FEATURE_ID,
            principal.tenant_id,
            idem,
            body.model_dump(exclude={"webhook_url"}),
            DubbedVideo,
            fallback=degraded,
        )
        scores = output.span_confidences
        if (
            output.output_asset_id == body.video_asset_id
            or len(scores) != len(spans_dump)
            or any(not 0 <= score <= 1 for score in scores)
            or output.duration_ms < body.source_spans[-1].end_ms
        ):
            raise HTTPException(
                502, "Invalid alignment output", headers=NO_STORE_HEADERS
            )
        confidence = (
            sum(
                score * (span.end_ms - span.start_ms)
                for score, span in zip(scores, body.source_spans, strict=True)
            )
            / total_ms
        )

        payload = {
            "video_asset_id": body.video_asset_id,
            "output_asset_id": output.output_asset_id,
            "span_confidences": scores,
            "duration_ms": output.duration_ms,
            "source_language": body.source_language.lower(),
            "target_language": body.target_language.lower(),
            "span_count": len(spans_dump),
            "total_duration_ms": total_ms,
            "webhook_configured": bool(body.webhook_url),
        }
        webhook_sig = sign_webhook_payload(
            {"record_id": record_id, "tenant_id": principal.tenant_id, **payload}
        )
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f04_spans (span_id, record_id, tenant_id, start_ms, end_ms, span_digest, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"spn_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    s["start_ms"],
                    s["end_ms"],
                    canonical_sha256(s),
                    now,
                ),
            )
            for s in spans_dump
        ]
        try:
            result = _REPO.create(
                tenant_id=principal.tenant_id,
                idempotency_key=idem,
                request_hash=req_hash,
                status=status,
                payload=payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "confidence_score": confidence,
                    "webhook_signature": webhook_sig,
                },
                child_rows=child_rows,
                record_id=record_id,
            )
        except IdempotencyConflictError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "IDEMPOTENCY_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        rec, created = result.record, result.created
        if result.created:
            record_immutable_usage(
                principal.tenant_id, FEATURE_ID, principal.actor_id, "create", units=1
            )

        evt = build_cloudevent(
            EVENT_TYPE,
            EVENT_SOURCE,
            principal.tenant_id,
            rec.id,
            {
                "id": rec.id,
                "confidence_score": confidence,
                "span_count": len(spans_dump),
            },
        )
        if result.created and body.webhook_url:
            _enqueue(principal.tenant_id, rec.id, body.webhook_url, evt)
            tasks.add_task(_dispatch, principal.tenant_id, rec.id)
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_lip_sync(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer"})
        usage = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        items = [
            _serialize(r, usage_total=usage)
            for r in _REPO.list_for_tenant(principal.tenant_id, limit=limit)
        ]
        return JSONResponse(
            content={
                "feature_id": FEATURE_ID,
                "tenant_id": principal.tenant_id,
                "items": items,
                "count": len(items),
            },
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_lip_sync(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_lip_sync(
        record_id: str,
        body: LipSyncUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            current = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        if body.target_language.lower() != current.payload[
            "target_language"
        ] or not current.payload.get("output_asset_id"):
            raise HTTPException(
                409, "A new alignment is required", headers=NO_STORE_HEADERS
            )
        updated_payload = {
            **current.payload,
            "target_language": body.target_language.lower(),
        }
        next_version = current.version + 1
        webhook_sig = sign_webhook_payload(
            {
                "record_id": record_id,
                "tenant_id": principal.tenant_id,
                **updated_payload,
            }
        )
        checksum = compute_audit_checksum(
            principal.tenant_id,
            FEATURE_ID,
            record_id,
            next_version,
            updated_payload,
            prev_checksum=current.audit_checksum,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status=body.status,
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=is_tenant_degraded(principal.tenant_id),
                latency_ms=latency_ms,
                extras={
                    "confidence_score": float(current.extras["confidence_score"]),
                    "webhook_signature": webhook_sig,
                },
            )
        except OptimisticLockError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "VERSION_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        record_immutable_usage(
            principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1
        )
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_lip_sync(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"operator"})
        try:
            result = _REPO.soft_delete_cascade(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        result["usage_total"] = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        return JSONResponse(content=result, headers=NO_STORE_HEADERS)

    @router.get("/{record_id}/events")
    def stream_lip_sync_events(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(
                status_code=404,
                detail={"code": "NOT_FOUND", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(
                status_code=403,
                detail={"code": "TENANT_MISMATCH", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        def _gen():
            for stage, pct in (("ground_spans", 50), ("calibrate_lip_sync", 100)):
                evt = build_cloudevent(
                    EVENT_TYPE,
                    EVENT_SOURCE,
                    principal.tenant_id,
                    rec.id,
                    {
                        "stage": stage,
                        "progress_pct": pct,
                        "confidence_score": float(rec.extras["confidence_score"]),
                    },
                )
                yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(prefix="/api/v2/rj_eleven/lip-sync", tags=["prod-r02-f04-lip-sync"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/lip-sync-video-dubbing",
    tags=["prod-r02-f04-lip-sync-alias"],
)
_register_routes(router)
_register_routes(alias_router)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(
        description="Recover pending Studio dubbing webhooks"
    )
    parser.add_argument("--recover", action="store_true", required=True)
    parser.add_argument("--limit", type=int, default=25)
    args = parser.parse_args()
    report = recover_deliveries(args.limit)
    print(json.dumps(report, sort_keys=True))
    raise SystemExit(1 if report["failed"] else 0)
