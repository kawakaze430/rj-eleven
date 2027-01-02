"""Dedicated FastAPI router for R02-F05: Sub-180ms WebSocket Streaming.

Mounted at both `/api/v2/rj_eleven/streaming` and exact roadmap slug alias
`/api/v2/rj_eleven/sub-180ms-websocket-streaming`.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import secrets
import subprocess
import time
from datetime import datetime, timezone
from typing import Any

import imageio_ffmpeg
from core.db import db_conn
from core.prod_auth_guard import (
    NO_STORE_HEADERS,
    AuthenticatedPrincipal,
    authenticate_request,
    authenticate_studio_socket,
    get_tenant_usage_total,
    get_validated_signing_secret,
    recheck_command_access,
    record_immutable_usage,
    require_roles,
)
from core.studio_provider import decode_pcm
from fastapi import (
    APIRouter,
    Depends,
    Header,
    HTTPException,
    Request,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from services.ffmpeg_utils import local_inputs_only
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    validate_dag_kahn,
)
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
    SqliteBatch1Repository,
)
from starlette.concurrency import run_in_threadpool

FEATURE_ID = "R02-F05"
SEND_TIMEOUT_SECONDS = 5.0
EVENT_TYPE = "com.sonora.r02.sub_180ms_websocket_streaming.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/sub-180ms-websocket-streaming"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class StreamingCreateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    source_wav_b64: str = Field(min_length=64, max_length=4000000)
    stream_label: str = Field(..., min_length=1, max_length=120)
    codec: str = Field(default="opus", pattern=r"^(pcm_16k|pcm_24k|opus|ulaw_8000)$")
    target_ttfa_ms: int = Field(default=120, ge=20, le=180)
    policy_nodes: list[str] = Field(
        max_length=16,
        default_factory=lambda: ["auth_check", "rate_gate", "stream_emit"],
    )
    policy_edges: list[tuple[str, str]] = Field(
        max_length=32,
        default_factory=lambda: [
            ("auth_check", "rate_gate"),
            ("rate_gate", "stream_emit"),
        ],
    )


class StreamingUpdateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    expected_version: int = Field(..., ge=1)
    codec: str = Field(..., pattern=r"^(pcm_16k|pcm_24k|opus|ulaw_8000)$")
    target_ttfa_ms: int = Field(..., ge=20, le=180)
    status: str = Field(
        default="active", pattern=r"^(active|paused|degraded_fallback)$"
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
        "prev_checksum": str(rec.extras["prev_checksum"]),
        "policy_verdict": str(rec.extras["policy_verdict"]),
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
            "OWN09",
            rec.id,
            "WebSocket streaming edge degraded; deterministic chunked HTTP fallback active",
        )
    return out


def _signature(tenant: str, identifier: str, codec: str, digest: str) -> str:
    message = canonical_sha256([FEATURE_ID, tenant, identifier, codec, digest])
    return hmac.digest(get_validated_signing_secret(), message.encode(), "sha256").hex()


def _encode(audio: str, codec: str) -> bytes:
    rate, pcm = decode_pcm(audio, seconds=30)
    formats = {
        "pcm_16k": ("16000", "pcm_s16le", "s16le"),
        "pcm_24k": ("24000", "pcm_s16le", "s16le"),
        "opus": ("48000", "libopus", "ogg"),
        "ulaw_8000": ("8000", "pcm_mulaw", "mulaw"),
    }
    hz, encoder, container = formats[codec]
    if str(rate) == hz and container == "s16le":
        return pcm
    try:
        data = subprocess.run(
            local_inputs_only(
                [
                    imageio_ffmpeg.get_ffmpeg_exe(),
                    "-nostdin",
                    "-loglevel",
                    "error",
                    "-f",
                    "s16le",
                    "-ar",
                    str(rate),
                    "-ac",
                    "1",
                    "-i",
                    "pipe:0",
                    "-ar",
                    hz,
                    "-c:a",
                    encoder,
                    "-f",
                    container,
                    "pipe:1",
                ],
                tool="ffmpeg",
            ),
            input=pcm,
            check=True,
            timeout=8,
            capture_output=True,
        ).stdout
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        raise HTTPException(
            503, "Audio codec unavailable", headers=NO_STORE_HEADERS
        ) from exc
    if not data:
        raise HTTPException(502, "Empty audio", headers=NO_STORE_HEADERS)
    return data


def _read_audio(
    principal: AuthenticatedPrincipal, record_id: str
) -> tuple[FeatureRecord, bytes]:
    require_roles(principal, {"viewer"})
    try:
        record = _REPO.get(principal.tenant_id, record_id)
    except (CrossTenantAccessError, RecordNotFoundError) as exc:
        raise HTTPException(404, "No such stream", headers=NO_STORE_HEADERS) from exc
    if record.status not in {"active", "degraded_fallback"} or not record.payload.get(
        "audio_b64"
    ):
        raise HTTPException(409, "Stream unavailable", headers=NO_STORE_HEADERS)
    try:
        data = base64.b64decode(record.payload["audio_b64"], validate=True)
        digest = hashlib.sha256(data).hexdigest()
        codec = record.payload["codec"]
        if (
            not data
            or codec not in {"pcm_16k", "pcm_24k", "ulaw_8000", "opus"}
            or digest != record.payload.get("sha256")
            or not secrets.compare_digest(
                _signature(record.tenant_id, record.id, codec, digest),
                record.payload.get("signature", ""),
            )
        ):
            raise ValueError("Stream verification failed")
    except (TypeError, ValueError, KeyError) as exc:
        raise HTTPException(
            409, "Invalid stream signature", headers=NO_STORE_HEADERS
        ) from exc
    return record, data


def _still_active(
    principal: AuthenticatedPrincipal, request: Request, record: FeatureRecord
) -> bool:
    """Check authorization and playback state together, without reloading the clip."""
    with db_conn() as conn:
        conn.execute("BEGIN")
        try:
            recheck_command_access(request, principal, conn)
        except HTTPException:
            return False
        return (
            conn.execute(
                "SELECT 1 FROM rj_eleven_core_f05_state_f05 WHERE tenant_id=? AND id=? AND version=? "
                "AND status IN ('active','degraded_fallback') AND deleted_at IS NULL",
                (principal.tenant_id, record.id, record.version),
            ).fetchone()
            is not None
        )


def _register_routes(router: APIRouter) -> None:
    @router.get("/{record_id}/audio")
    def download(
        record_id: str,
        request: Request,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        record, data = _read_audio(principal, record_id)

        def chunks():
            for offset in range(0, len(data), 16384):
                if offset and not _still_active(principal, request, record):
                    return
                yield data[offset : offset + 16384]

        return StreamingResponse(
            chunks(),
            media_type="application/octet-stream",
            headers={
                **NO_STORE_HEADERS,
                "X-Audio-Codec": record.payload["codec"],
                "X-Audio-SHA256": record.payload["sha256"],
            },
        )

    @router.websocket("/{record_id}/ws")
    async def audio_frames(
        socket: WebSocket,
        record_id: str,
        credentials: tuple[AuthenticatedPrincipal, Request] = Depends(
            authenticate_studio_socket
        ),
    ):
        principal, request = credentials
        try:
            allowed, _ = await run_in_threadpool(
                consume_rate_token, principal.tenant_id, FEATURE_ID
            )
            if not allowed:
                await socket.close(code=1013)
                return
            record, data = await run_in_threadpool(_read_audio, principal, record_id)
            codec = record.payload["codec"]
            size = {"pcm_16k": 640, "pcm_24k": 960, "ulaw_8000": 160, "opus": 4096}[
                codec
            ]
            async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                await socket.send_json(
                    {
                        "codec": codec,
                        "sha256": record.payload["sha256"],
                        "bytes": len(data),
                        "version": record.version,
                    }
                )
            for offset in range(0, len(data), size):
                # Bound delivery after a pause to five PCM frames or one Ogg chunk.
                interval = 1 if codec == "opus" else 5
                if offset and offset % (size * interval) == 0:
                    if not await run_in_threadpool(
                        _still_active, principal, request, record
                    ):
                        await socket.close(code=1008)
                        return
                async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                    await socket.send_bytes(data[offset : offset + size])
            await socket.close(code=1000)
        except WebSocketDisconnect:
            return
        except TimeoutError:
            # Backpressure is transient. Keep the authorization failure code
            # distinct so clients never retry a revoked stream as congestion.
            try:
                async with asyncio.timeout(SEND_TIMEOUT_SECONDS):
                    await socket.close(code=1013)
            except (TimeoutError, WebSocketDisconnect):
                return
        except (
            HTTPException,
            ValueError,
            KeyError,
            CrossTenantAccessError,
            RecordNotFoundError,
        ):
            await socket.close(code=1008)

    @router.post("")
    def create_stream(
        body: StreamingCreateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
        idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    ):
        require_roles(principal, {"member"})
        idem = (idempotency_key or "").strip()
        if not idem or len(idem) > 256:
            raise HTTPException(
                422, "Missing Idempotency-Key", headers=NO_STORE_HEADERS
            )
        req_hash = canonical_sha256(body.model_dump())
        try:
            prior = _REPO.replay(principal.tenant_id, idem, req_hash)
        except IdempotencyConflictError as exc:
            raise HTTPException(409, "Key conflict", headers=NO_STORE_HEADERS) from exc
        if prior:
            return JSONResponse(content=_serialize(prior), headers=NO_STORE_HEADERS)
        allowed, retry_after = consume_rate_token(principal.tenant_id, FEATURE_ID)
        if not allowed:
            raise HTTPException(
                status_code=429,
                detail={"code": "RATE_LIMIT_EXCEEDED", "retry_after_sec": retry_after},
                headers={**NO_STORE_HEADERS, "Retry-After": str(int(retry_after) + 1)},
            )

        t0 = time.perf_counter()
        try:
            policy_order = validate_dag_kahn(body.policy_nodes, body.policy_edges)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "CYCLIC_POLICY_DAG", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        required = [("auth_check", "rate_gate"), ("rate_gate", "stream_emit")]
        if (
            len(body.policy_nodes) != 3
            or set(body.policy_edges) != set(required)
            or len(body.policy_edges) != 2
        ):
            raise HTTPException(
                422, "Invalid streaming policy", headers=NO_STORE_HEADERS
            )
        encoded = _encode(body.source_wav_b64, body.codec)
        digest = hashlib.sha256(encoded).hexdigest()
        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "active"
        record_id = f"r02_f05_{secrets.token_hex(8)}"

        payload = {
            "stream_label": body.stream_label,
            "audio_b64": base64.b64encode(encoded).decode(),
            "sha256": digest,
            "signature": _signature(principal.tenant_id, record_id, body.codec, digest),
            "codec": body.codec,
            "target_ttfa_ms": body.target_ttfa_ms,
            "policy_order": policy_order,
        }
        prev_checksum = "GENESIS"
        checksum = compute_audit_checksum(
            principal.tenant_id,
            FEATURE_ID,
            record_id,
            1,
            payload,
            prev_checksum=prev_checksum,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f05_audit_chain (link_id, record_id, tenant_id, seq, prev_hash, entry_hash, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"lnk_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    1,
                    prev_checksum,
                    checksum,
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
                    "prev_checksum": prev_checksum,
                    "policy_verdict": "ALLOW_VERIFIED",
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
            {"id": rec.id, "codec": body.codec, "policy_verdict": "ALLOW_VERIFIED"},
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_streams(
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
    def get_stream(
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
    def update_stream(
        record_id: str,
        body: StreamingUpdateRequest,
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

        if body.codec != current.payload["codec"]:
            raise HTTPException(
                409, "Create a new stream to transcode", headers=NO_STORE_HEADERS
            )
        updated_payload = {
            **current.payload,
            "codec": body.codec,
            "target_ttfa_ms": body.target_ttfa_ms,
        }
        next_version = current.version + 1
        prev_checksum = current.audit_checksum
        checksum = compute_audit_checksum(
            principal.tenant_id,
            FEATURE_ID,
            record_id,
            next_version,
            updated_payload,
            prev_checksum=prev_checksum,
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f05_audit_chain (link_id, record_id, tenant_id, seq, prev_hash, entry_hash, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"lnk_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    next_version,
                    prev_checksum,
                    checksum,
                    now,
                ),
            )
        ]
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
                    "prev_checksum": prev_checksum,
                    "policy_verdict": "ALLOW_VERIFIED",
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
    def delete_stream(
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
    def stream_ws_events(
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
            for frame_seq, pct in ((1, 50), (2, 100)):
                evt = build_cloudevent(
                    EVENT_TYPE,
                    EVENT_SOURCE,
                    principal.tenant_id,
                    rec.id,
                    {
                        "frame_seq": frame_seq,
                        "progress_pct": pct,
                        "audit_checksum": rec.audit_checksum,
                    },
                )
                yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(
    prefix="/api/v2/rj_eleven/streaming", tags=["prod-r02-f05-streaming"]
)
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/sub-180ms-websocket-streaming",
    tags=["prod-r02-f05-streaming-alias"],
)
_register_routes(router)
_register_routes(alias_router)
