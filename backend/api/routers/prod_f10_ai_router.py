"""Dedicated FastAPI router for R02-F10: R38 Unified AI Router & DLP Guardrails.

Mounted at `/api/v2/rj_eleven/ai-router` and exact roadmap slug alias
`/api/v2/rj_eleven/r38-unified-ai-router-dlp-guardrails`.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
from datetime import datetime, timezone
from typing import Any, Literal

from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from core.studio_provider import WorkerResult, invoke
from core.studio_render import render
from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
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
    consume_rate_token,
    is_tenant_degraded,
    scan_and_redact_dlp,
    select_pareto_model,
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F10"
EVENT_TYPE = "com.sonora.r02.r38_unified_ai_router_dlp_guardrails.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/r38-unified-ai-router-dlp-guardrails"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class TextResult(WorkerResult):
    text: str = Field(min_length=1, max_length=20000)


class ModelCandidate(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    model_id: str = Field(
        ..., min_length=2, max_length=120, pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_.-]+$"
    )
    cost_usd: float = Field(..., ge=0.0, le=100.0)
    latency_ms: float = Field(..., gt=0.0, le=60000.0)
    quality_score: float = Field(..., ge=0.0, le=1.0)


class AiRouterCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    operation: Literal["llm", "tts"] = "llm"
    weights: tuple[float, float, float] = (0.6, 0.2, 0.2)
    prompt: str = Field(..., min_length=1, max_length=20000)
    max_cost_usd: float = Field(default=0.05, gt=0.0, le=100.0)
    max_latency_ms: float = Field(default=500.0, gt=0.0, le=60000.0)
    candidates: list[ModelCandidate] = Field(..., min_length=1, max_length=20)


class AiRouterUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    max_cost_usd: float = Field(..., gt=0.0, le=100.0)
    max_latency_ms: float = Field(..., gt=0.0, le=60000.0)
    status: str = Field(
        default="routed", pattern=r"^(routed|degraded_fallback|audited)$"
    )


def _serialize(
    rec: FeatureRecord,
    *,
    usage_total: int | None = None,
    event: dict[str, Any] | None = None,
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "selected_model": str(rec.extras["selected_model"]),
        "dlp_redaction_count": int(rec.extras["dlp_redaction_count"]),
        "payload": {k: v for k, v in rec.payload.items() if k != "audio_b64"},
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
            "OWN04",
            rec.id,
            "R38 AI Router pool degraded; deterministic local DLP + Pareto selector active",
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.get("/{record_id}/audio")
    def audio(
        record_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"viewer"})
        try:
            record = _REPO.get(principal.tenant_id, record_id)
        except (RecordNotFoundError, CrossTenantAccessError) as exc:
            raise HTTPException(
                404, "Audio not found", headers=NO_STORE_HEADERS
            ) from exc
        encoded = record.payload.get("audio_b64")
        if not encoded:
            raise HTTPException(404, "Audio not available", headers=NO_STORE_HEADERS)
        try:
            data = base64.b64decode(encoded, validate=True)
        except (TypeError, ValueError) as exc:
            raise HTTPException(500, "Corrupt audio", headers=NO_STORE_HEADERS) from exc
        if hashlib.sha256(data).hexdigest() != record.payload.get("audio_sha256"):
            raise HTTPException(
                500, "Audio checksum mismatch", headers=NO_STORE_HEADERS
            )
        chunks = (data[i : i + 65536] for i in range(0, len(data), 65536))
        return StreamingResponse(
            chunks,
            media_type="audio/wav",
            headers={**NO_STORE_HEADERS, "Content-Length": str(len(data))},
        )

    @router.post("")
    def create_route_trace(
        body: AiRouterCreateRequest,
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
        status = "degraded_fallback" if degraded else "routed"
        record_id = f"r02_f10_{secrets.token_hex(8)}"

        if (
            min(body.weights) < 0
            or abs(sum(body.weights) - 1) > 1e-6
            or len({c.model_id for c in body.candidates}) != len(body.candidates)
        ):
            raise HTTPException(
                422,
                "Expected unique models and normalized weights",
                headers=NO_STORE_HEADERS,
            )
        dlp = scan_and_redact_dlp(body.prompt)
        candidates_dump = [c.model_dump() for c in body.candidates]
        chosen = select_pareto_model(
            candidates_dump,
            max_cost_usd=body.max_cost_usd,
            max_latency_ms=body.max_latency_ms,
            weights=body.weights,
        )
        if not chosen["within_budget"]:
            raise HTTPException(
                422, "No approved model within limits", headers=NO_STORE_HEADERS
            )
        inputs = {
            "model_id": chosen["model_id"],
            "text": dlp.sanitized_text,
            "operation": body.operation,
            "max_cost_usd": body.max_cost_usd,
            "max_latency_ms": body.max_latency_ms,
        }
        if body.operation == "tts":
            output = render(
                FEATURE_ID,
                principal.tenant_id,
                idem,
                {**inputs, "sample_rate_hz": 24000},
                degraded,
            )
        else:
            response = invoke(
                FEATURE_ID,
                principal.tenant_id,
                idem,
                inputs,
                TextResult,
                fallback=degraded,
            )
            output = {"text": scan_and_redact_dlp(response.text).sanitized_text}
        # Never persist or echo raw unredacted PII
        payload = {
            **output,
            "operation": body.operation,
            "weights": body.weights,
            "sanitized_prompt": dlp.sanitized_text,
            "selected": chosen,
            "max_cost_usd": body.max_cost_usd,
            "max_latency_ms": body.max_latency_ms,
            "candidates": candidates_dump,
        }
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_f10_dlp_findings (finding_id, record_id, tenant_id, category, redacted_sha256, action, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"dlp_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    f["category"],
                    f["redacted_sha256"],
                    f["action"],
                    now,
                ),
            )
            for f in dlp.findings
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
                    "selected_model": chosen["model_id"],
                    "dlp_redaction_count": len(dlp.findings),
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
                "selected_model": chosen["model_id"],
                "dlp_redaction_count": len(dlp.findings),
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_route_traces(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer"})
        usage = get_tenant_usage_total(principal.tenant_id, FEATURE_ID)
        items = [
            _serialize(r, usage_total=usage)
            for r in _REPO.list_records(
                principal.tenant_id, limit=limit, include_audio=False
            )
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
    def get_route_trace(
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
    def update_route_trace(
        record_id: str,
        body: AiRouterUpdateRequest,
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

        candidates_dump = list(current.payload.get("candidates", []))
        chosen = select_pareto_model(
            candidates_dump,
            max_cost_usd=body.max_cost_usd,
            max_latency_ms=body.max_latency_ms,
            weights=tuple(current.payload["weights"]),
        )
        if (
            not chosen["within_budget"]
            or chosen["model_id"] != current.extras["selected_model"]
        ):
            raise HTTPException(
                409,
                "Submit a new request to change the dispatched model",
                headers=NO_STORE_HEADERS,
            )
        updated_payload = {
            **current.payload,
            "selected": chosen,
            "max_cost_usd": body.max_cost_usd,
            "max_latency_ms": body.max_latency_ms,
        }
        next_version = current.version + 1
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
                    "selected_model": chosen["model_id"],
                    "dlp_redaction_count": int(current.extras["dlp_redaction_count"]),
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
    def delete_route_trace(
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
    def stream_route_events(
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
            evt = build_cloudevent(
                EVENT_TYPE,
                EVENT_SOURCE,
                principal.tenant_id,
                rec.id,
                {
                    "selected_model": str(rec.extras["selected_model"]),
                    "dlp_redaction_count": int(rec.extras["dlp_redaction_count"]),
                    "progress_pct": 100,
                },
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(
    prefix="/api/v2/rj_eleven/ai-router", tags=["prod-r02-f10-ai-router"]
)
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/r38-unified-ai-router-dlp-guardrails",
    tags=["prod-r02-f10-ai-router-alias"],
)
_register_routes(router)
_register_routes(alias_router)
