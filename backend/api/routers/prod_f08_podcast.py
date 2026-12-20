"""Dedicated FastAPI router for R02-F08: Multi-Speaker Podcast Synthesis.

Mounted at `/api/v2/rj_eleven/podcast` and exact roadmap slug alias
`/api/v2/rj_eleven/multi-speaker-podcast-synthesis`.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import secrets
import time
import wave
from datetime import datetime, timezone
from typing import Any

from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    get_tenant_usage_total,
    record_immutable_usage,
    require_roles,
)
from core.studio_provider import decode_pcm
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
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F08"
EVENT_TYPE = "com.sonora.r02.multi_speaker_podcast_synthesis.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/multi-speaker-podcast-synthesis"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class DialogueTurn(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    speaker_id: str = Field(..., min_length=1, max_length=64)
    text: str = Field(..., min_length=1, max_length=2000)
    pause_before_ms: int = Field(default=150, ge=0, le=5000)


class PodcastCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    episode_title: str = Field(..., min_length=1, max_length=160)
    turns: list[DialogueTurn] = Field(..., min_length=2, max_length=100)
    memory_quota_mb: int = Field(default=512, ge=128, le=2048)


class PodcastUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    episode_title: str = Field(..., min_length=1, max_length=160)
    status: str = Field(
        default="rendered", pattern=r"^(rendered|degraded_fallback|published)$"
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
        "total_duration_ms": int(rec.extras["total_duration_ms"]),
        "speaker_count": int(rec.extras["speaker_count"]),
        "payload": {
            k: v for k, v in rec.payload.items() if k not in {"audio_b64", "stem_audio"}
        },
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
            "Podcast mixer isolate degraded; sequential deterministic turn synthesis active",
        )
    return out


def _wav(frames: bytes | bytearray) -> bytes:
    output = io.BytesIO()
    with wave.open(output, "wb") as stream:
        stream.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        stream.writeframes(frames)
    return output.getvalue()


def _check_budget(samples: int, quota: int) -> None:
    # Reserve 64 MiB for the active worker response, decoding and marking.
    # Include base64 expansion, the serialized record and transient copies.
    if samples > 24000 * 600 or samples * 2 * 12 + 64 * 1024**2 > quota * 1024**2:
        raise HTTPException(
            413,
            "Episode exceeds audio memory or duration quota",
            headers=NO_STORE_HEADERS,
        )


def _register_routes(router: APIRouter) -> None:
    @router.get("/{record_id}/audio")
    def audio(
        record_id: str,
        speaker_id: str | None = None,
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
        if speaker_id is not None:
            spans = [
                turn
                for turn in record.payload["timeline"]
                if turn["speaker_id"] == speaker_id
            ]
            if not spans:
                raise HTTPException(404, "Unknown speaker", headers=NO_STORE_HEADERS)
            _, frames = decode_pcm(encoded, seconds=600, status=500)
            stem = bytearray(len(frames))
            for span in spans:
                lo, hi = span["start_sample"] * 2, span["end_sample"] * 2
                stem[lo:hi] = frames[lo:hi]
            data = _wav(stem)
        chunks = (data[i : i + 65536] for i in range(0, len(data), 65536))
        return StreamingResponse(
            chunks,
            media_type="audio/wav",
            headers={**NO_STORE_HEADERS, "Content-Length": str(len(data))},
        )

    @router.post("")
    def create_podcast(
        body: PodcastCreateRequest,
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
        status = "degraded_fallback" if degraded else "rendered"
        record_id = f"r02_f08_{secrets.token_hex(8)}"

        mix = bytearray()
        cursor_ms = 0
        timeline: list[dict[str, Any]] = []
        speakers: set[str] = set()
        now = datetime.now(timezone.utc).isoformat()
        child_rows: list[tuple[str, tuple[Any, ...]]] = []

        for idx, turn in enumerate(body.turns, start=1):
            speakers.add(turn.speaker_id)
            start_sample = len(mix) // 2 + turn.pause_before_ms * 24
            _check_budget(start_sample, body.memory_quota_mb)
            result_audio = render(
                FEATURE_ID,
                principal.tenant_id,
                canonical_sha256([idem, req_hash, idx]),
                {
                    "voice_profile_id": turn.speaker_id,
                    "text": turn.text,
                    "sample_rate_hz": 24000,
                },
                degraded,
            )
            _, frames = decode_pcm(result_audio["audio_b64"], seconds=120, status=502)
            end_sample = start_sample + len(frames) // 2
            _check_budget(end_sample, body.memory_quota_mb)
            mix.extend(bytes(turn.pause_before_ms * 48))
            mix.extend(frames)
            start_ms = start_sample // 24
            end_ms = (end_sample + 23) // 24
            cursor_ms = end_ms
            text_sha = hashlib.sha256(turn.text.encode("utf-8")).hexdigest()
            timeline.append(
                {
                    "turn_index": idx,
                    "speaker_id": turn.speaker_id,
                    "start_sample": start_sample,
                    "end_sample": end_sample,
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

        audio_bytes = _wav(mix)
        payload = {
            "audio_b64": base64.b64encode(audio_bytes).decode("ascii"),
            "audio_sha256": hashlib.sha256(audio_bytes).hexdigest(),
            "episode_title": body.episode_title,
            "memory_quota_mb": body.memory_quota_mb,
            "turn_count": len(timeline),
            "timeline": timeline,
        }
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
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
                extras={"total_duration_ms": cursor_ms, "speaker_count": len(speakers)},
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
                "speaker_count": len(speakers),
                "total_duration_ms": cursor_ms,
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_podcasts(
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
    def get_podcast(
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

        updated_payload = {**current.payload, "episode_title": body.episode_title}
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
                extras=current.extras,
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
    def delete_podcast(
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
    def stream_podcast_events(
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
                    "stage": "podcast_mixed",
                    "progress_pct": 100,
                    "total_duration_ms": int(rec.extras["total_duration_ms"]),
                },
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(prefix="/api/v2/rj_eleven/podcast", tags=["prod-r02-f08-podcast"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/multi-speaker-podcast-synthesis",
    tags=["prod-r02-f08-podcast-alias"],
)
_register_routes(router)
_register_routes(alias_router)
