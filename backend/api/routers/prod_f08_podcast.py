"""Dedicated FastAPI router for R02-F08: Multi-Speaker Podcast Synthesis.

Mounted at `/api/v2/rj_eleven/podcast` and exact roadmap slug alias
`/api/v2/rj_eleven/multi-speaker-podcast-synthesis`.
"""

from __future__ import annotations

from datetime import datetime, timezone
import hashlib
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
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F08"
EVENT_TYPE = "com.sonora.r02.multi_speaker_podcast_synthesis.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/multi-speaker-podcast-synthesis"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class DialogueTurn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    speaker_id: str = Field(..., min_length=1, max_length=64)
    text: str = Field(..., min_length=1, max_length=2000)
    pause_before_ms: int = Field(default=150, ge=0, le=5000)


class PodcastCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    episode_title: str = Field(..., min_length=1, max_length=160)
    turns: list[DialogueTurn] = Field(..., min_length=2, max_length=100)
    memory_quota_mb: int = Field(default=512, ge=128, le=2048)


class PodcastUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    expected_version: int = Field(..., ge=1)
    episode_title: str = Field(..., min_length=1, max_length=160)
    status: str = Field(default="rendered", pattern=r"^(rendered|degraded_fallback|published)$")


def _serialize(rec: FeatureRecord, *, event: dict[str, Any] | None = None) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "total_duration_ms": int(rec.extras["total_duration_ms"]),
        "speaker_count": int(rec.extras["speaker_count"]),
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
            "OWN09", rec.id, "Podcast mixer isolate degraded; sequential deterministic turn synthesis active"
        )
    return out


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_podcast(
        body: PodcastCreateRequest,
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
        status = "degraded_fallback" if degraded else "rendered"
        record_id = f"r02_f08_{secrets.token_hex(8)}"

        cursor_ms = 0
        timeline: list[dict[str, Any]] = []
        speakers: set[str] = set()
        now = datetime.now(timezone.utc).isoformat()
        child_rows: list[tuple[str, tuple[Any, ...]]] = []

        for idx, turn in enumerate(body.turns, start=1):
            speakers.add(turn.speaker_id)
            start_ms = cursor_ms + turn.pause_before_ms
            est_ms = max(400, len(turn.text.split()) * 320)
            end_ms = start_ms + est_ms
            cursor_ms = end_ms
            text_sha = hashlib.sha256(turn.text.encode("utf-8")).hexdigest()
            timeline.append(
                {
                    "turn_index": idx,
                    "speaker_id": turn.speaker_id,
                    "start_ms": start_ms,
                    "end_ms": end_ms,
                    "text_sha256": text_sha,
                }
            )
            child_rows.append(
                (
                    """
                    INSERT INTO rj_eleven_core_f08_turns (turn_id, record_id, tenant_id, turn_index, speaker_id, start_ms, end_ms, text_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"trn_{secrets.token_hex(6)}",
                        record_id,
                        principal.tenant_id,
                        idx,
                        turn.speaker_id,
                        start_ms,
                        end_ms,
                        text_sha,
                        now,
                    ),
                )
            )

        payload = {
            "episode_title": body.episode_title,
            "memory_quota_mb": body.memory_quota_mb,
            "turn_count": len(timeline),
            "timeline": timeline,
        }
        req_hash = canonical_sha256(body.model_dump())
        checksum = compute_audit_checksum(principal.tenant_id, FEATURE_ID, record_id, 1, payload)
        latency_ms = (time.perf_counter() - t0) * 1000.0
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
                extras={"total_duration_ms": cursor_ms, "speaker_count": len(speakers)},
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
            {"id": rec.id, "speaker_count": len(speakers), "total_duration_ms": cursor_ms},
        )
        return JSONResponse(status_code=201 if created else 200, content=_serialize(rec, event=evt), headers=NO_STORE_HEADERS)

    @router.get("")
    def list_podcasts(principal: AuthenticatedPrincipal = Depends(authenticate_request), limit: int = 50):
        require_roles(principal, {"viewer"})
        items = [_serialize(r) for r in _REPO.list_for_tenant(principal.tenant_id, limit=limit)]
        return JSONResponse(
            content={"feature_id": FEATURE_ID, "tenant_id": principal.tenant_id, "items": items, "count": len(items)},
            headers=NO_STORE_HEADERS,
        )

    @router.get("/{record_id}")
    def get_podcast(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"viewer"})
        try:
            rec = _REPO.get(principal.tenant_id, record_id)
        except RecordNotFoundError as exc:
            raise HTTPException(status_code=404, detail={"code": "NOT_FOUND", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        except CrossTenantAccessError as exc:
            raise HTTPException(status_code=403, detail={"code": "TENANT_MISMATCH", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.put("/{record_id}")
    def update_podcast(
        record_id: str,
        body: PodcastUpdateRequest,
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

        updated_payload = {**current.payload, "episode_title": body.episode_title}
        next_version = current.version + 1
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, next_version, updated_payload, prev_checksum=current.audit_checksum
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
                extras=current.extras,
            )
        except OptimisticLockError as exc:
            raise HTTPException(status_code=409, detail={"code": "VERSION_CONFLICT", "message": str(exc)}, headers=NO_STORE_HEADERS) from exc
        record_immutable_usage(principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1)
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_podcast(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
    def stream_podcast_events(record_id: str, principal: AuthenticatedPrincipal = Depends(authenticate_request)):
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
                {"stage": "podcast_mixed", "progress_pct": 100, "total_duration_ms": int(rec.extras["total_duration_ms"])},
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(_gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS)


router = APIRouter(prefix="/api/v2/rj_eleven/podcast", tags=["prod-r02-f08-podcast"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/multi-speaker-podcast-synthesis",
    tags=["prod-r02-f08-podcast-alias"],
)
_register_routes(router)
_register_routes(alias_router)
