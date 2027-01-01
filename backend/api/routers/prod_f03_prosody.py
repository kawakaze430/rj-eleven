"""Dedicated FastAPI router for R02-F03: Expressive Emotion/Prosody Control.

Mounted at both `/api/v2/rj_eleven/prosody` and exact roadmap slug alias
`/api/v2/rj_eleven/expressive-emotion-prosody-control`.
"""

from __future__ import annotations

import base64
import hashlib
import json
import secrets
import time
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
from core.studio_render import render
from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field, field_validator
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    reconcile_prosody_clocks,
)
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
    SqliteBatch1Repository,
)

FEATURE_ID = "R02-F03"
EVENT_TYPE = "com.sonora.r02.expressive_emotion_prosody_control.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/expressive-emotion-prosody-control"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class PitchKeyframe(BaseModel):
    model_config = ConfigDict(extra="forbid", allow_inf_nan=False, strict=True)
    position: float = Field(ge=0, le=1)
    semitones: float = Field(ge=-12, le=12)


class PitchEnvelope(BaseModel):
    pitch_curve: list[PitchKeyframe] = Field(default_factory=list, max_length=128)

    @field_validator("pitch_curve")
    @classmethod
    def ordered(cls, points: list[PitchKeyframe]) -> list[PitchKeyframe]:
        if points and (
            points[0].position != 0
            or points[-1].position != 1
            or any(a.position >= b.position for a, b in zip(points, points[1:]))
        ):
            raise ValueError("Pitch keyframes must increase from 0 to 1")
        return points


class ProsodyCreateRequest(PitchEnvelope):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    text: str = Field(min_length=1, max_length=10000)
    voice_profile_id: str = Field(min_length=1, max_length=128)
    language_code: str = Field(
        min_length=2, max_length=16, pattern=r"^[a-zA-Z]{2,3}(?:-[a-zA-Z0-9]{2,8})*$"
    )
    sample_rate_hz: int = Field(default=24000, ge=8000, le=48000)
    session_name: str = Field(..., min_length=1, max_length=120)
    emotion: str = Field(..., pattern=r"^(neutral|warm|urgent|calm|excited|whisper)$")
    pitch_semitones: float = Field(default=0.0, ge=-12.0, le=12.0)
    speaking_rate: float = Field(default=1.0, ge=0.5, le=2.0)
    energy_db: float = Field(default=0.0, ge=-12.0, le=12.0)
    incoming_lamport_clock: int = Field(
        default=0, ge=0, le=9007199254740990, strict=True
    )


class ProsodyUpdateRequest(PitchEnvelope):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    emotion: str = Field(..., pattern=r"^(neutral|warm|urgent|calm|excited|whisper)$")
    pitch_semitones: float = Field(default=0.0, ge=-12.0, le=12.0)
    speaking_rate: float = Field(default=1.0, ge=0.5, le=2.0)
    energy_db: float = Field(default=0.0, ge=-12.0, le=12.0)
    incoming_lamport_clock: int = Field(
        default=0, ge=0, le=9007199254740990, strict=True
    )


def _serialize(
    rec: FeatureRecord, *, event: dict[str, Any] | None = None
) -> dict[str, Any]:
    out: dict[str, Any] = {
        "id": rec.id,
        "feature_id": FEATURE_ID,
        "tenant_id": rec.tenant_id,
        "idempotency_key": rec.idempotency_key,
        "status": rec.status,
        "version": rec.version,
        "lamport_clock": int(rec.extras["lamport_clock"]),
        "vector_clock": json.loads(str(rec.extras["vector_clock_json"])),
        "payload": {k: v for k, v in rec.payload.items() if k != "audio_b64"},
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
            "OWN09",
            rec.id,
            "Primary pool degraded. Result from configured secondary worker.",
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
    def create_prosody(
        body: ProsodyCreateRequest,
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
        status = "degraded_fallback" if degraded else "synchronized"
        record_id = f"r02_f03_{secrets.token_hex(8)}"

        clocks = reconcile_prosody_clocks(
            0, {}, principal.actor_id, body.incoming_lamport_clock
        )
        payload = {
            "text": body.text,
            "voice_profile_id": body.voice_profile_id,
            "language_code": body.language_code,
            "sample_rate_hz": body.sample_rate_hz,
            "session_name": body.session_name,
            "emotion": body.emotion,
            "pitch_semitones": body.pitch_semitones,
            "speaking_rate": body.speaking_rate,
            "energy_db": body.energy_db,
            "pitch_curve": [point.model_dump() for point in body.pitch_curve],
        }
        payload.update(render(FEATURE_ID, principal.tenant_id, idem, payload, degraded))
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f03_deltas (delta_id, record_id, tenant_id, lamport_clock, delta_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    f"dlt_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    clocks.lamport_clock,
                    json.dumps(
                        {k: v for k, v in payload.items() if k != "audio_b64"},
                        sort_keys=True,
                    ),
                    now,
                ),
            )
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
                    "lamport_clock": clocks.lamport_clock,
                    "vector_clock_json": json.dumps(
                        clocks.vector_clock, sort_keys=True
                    ),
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
                "lamport_clock": clocks.lamport_clock,
                "emotion": body.emotion,
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_prosody(
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        limit: int = 50,
    ):
        require_roles(principal, {"viewer"})
        items = [
            _serialize(r)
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
    def get_prosody(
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
    def update_prosody(
        record_id: str,
        body: ProsodyUpdateRequest,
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

        if int(current.extras["lamport_clock"]) >= 9007199254740991:
            raise HTTPException(
                409, "Session clock exhausted", headers=NO_STORE_HEADERS
            )
        cur_vec = json.loads(str(current.extras["vector_clock_json"]))
        clocks = reconcile_prosody_clocks(
            int(current.extras["lamport_clock"]),
            cur_vec,
            principal.actor_id,
            body.incoming_lamport_clock,
        )
        updated_payload = {
            **current.payload,
            "emotion": body.emotion,
            "pitch_semitones": body.pitch_semitones,
            "speaking_rate": body.speaking_rate,
            "energy_db": body.energy_db,
        }
        if "pitch_curve" in body.model_fields_set:
            updated_payload["pitch_curve"] = [
                point.model_dump() for point in body.pitch_curve
            ]
        if current.version != body.expected_version:
            raise HTTPException(409, "Version conflict", headers=NO_STORE_HEADERS)
        degraded = is_tenant_degraded(principal.tenant_id)
        settings = {
            k: v
            for k, v in updated_payload.items()
            if k not in {"audio_b64", "audio_sha256", "duration_ms"}
        }
        update_key = canonical_sha256([record_id, current.version, settings])
        updated_payload.update(
            render(FEATURE_ID, principal.tenant_id, update_key, settings, degraded)
        )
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
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f03_deltas (delta_id, record_id, tenant_id, lamport_clock, delta_json, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    f"dlt_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    clocks.lamport_clock,
                    json.dumps(
                        {k: v for k, v in updated_payload.items() if k != "audio_b64"},
                        sort_keys=True,
                    ),
                    now,
                ),
            )
        ]
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status="degraded_fallback"
                if is_tenant_degraded(principal.tenant_id)
                else "synchronized",
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=degraded,
                latency_ms=latency_ms,
                extras={
                    "lamport_clock": clocks.lamport_clock,
                    "vector_clock_json": json.dumps(
                        clocks.vector_clock, sort_keys=True
                    ),
                },
                child_rows=child_rows,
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
    def delete_prosody(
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
    def stream_prosody_events(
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
                    "lamport_clock": int(rec.extras["lamport_clock"]),
                    "version": rec.version,
                    "progress_pct": 100,
                },
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(prefix="/api/v2/rj_eleven/prosody", tags=["prod-r02-f03-prosody"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/expressive-emotion-prosody-control",
    tags=["prod-r02-f03-prosody-alias"],
)
_register_routes(router)
_register_routes(alias_router)
