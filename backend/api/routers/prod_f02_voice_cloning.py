"""Dedicated FastAPI router for R02-F02: 3-Second Zero-Shot Voice Cloning.

Mounted at both `/api/v2/rj_eleven/voice-cloning` and exact roadmap slug alias
`/api/v2/rj_eleven/3-second-zero-shot-voice-cloning`.
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import math
import os
import secrets
import struct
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
from core.studio_provider import WorkerResult, decode_pcm, invoke
from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi import APIRouter, Depends, Header, HTTPException
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, ConfigDict, Field
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
)
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
    SqliteBatch1Repository,
)

FEATURE_ID = "R02-F02"
EVENT_TYPE = "com.sonora.r02.3_second_zero_shot_voice_cloning.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/3-second-zero-shot-voice-cloning"
_REPO = SqliteBatch1Repository(FEATURE_ID)


class SpeakerEmbedding(WorkerResult):
    model_id: str = Field(min_length=1, max_length=128)
    vector: list[float] = Field(min_length=64, max_length=4096)


class VoiceCloneCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    voice_name: str = Field(..., min_length=1, max_length=120)
    reference_audio_b64: str = Field(..., min_length=8, max_length=4000000)
    reference_duration_ms: int = Field(..., ge=1000, le=30000)
    consent_expires_at: int = Field(strict=True, gt=0)
    consent_token_sha256: str = Field(
        ..., min_length=64, max_length=64, pattern=r"^[0-9a-f]{64}$"
    )
    target_language: str = Field(default="en", min_length=2, max_length=16)


class VoiceCloneUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    voice_name: str = Field(..., min_length=1, max_length=120)
    target_language: str = Field(..., min_length=2, max_length=16)
    status: str = Field(default="ready", pattern=r"^(ready|degraded_fallback|revoked)$")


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
        "payload": rec.payload,
        "encryption_algorithm": "AES-256-GCM",
        "embedding_ciphertext_sha256": hashlib.sha256(
            str(rec.extras["encrypted_embedding_b64"]).encode("ascii")
        ).hexdigest(),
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


def _active_key() -> tuple[str, bytes]:
    identity = os.getenv("RJ_ELEVEN_F02_KEY_ID", "").strip()
    try:
        secret = base64.b64decode(os.getenv("RJ_ELEVEN_F02_AES_KEY", ""), validate=True)
        if not identity or len(secret) != 32:
            raise ValueError("Invalid key configuration")
        return identity, secret
    except ValueError as exc:
        raise HTTPException(
            503, "Voice credentials missing", headers=NO_STORE_HEADERS
        ) from exc


def _rotate_embedding(record: FeatureRecord) -> tuple[str, dict[str, str]]:
    """Authenticate the existing envelope before any non-revocation edit."""
    identity, active = _active_key()
    previous = record.payload["embedding_key_id"]
    model = record.payload["embedding_model"]
    source = active
    if previous != identity:
        try:
            keys = json.loads(os.getenv("RJ_ELEVEN_F02_PREVIOUS_KEYS", "{}"))
            if not isinstance(keys, dict) or not isinstance(keys.get(previous), str):
                raise ValueError("Missing prior key")
            source = base64.b64decode(keys[previous], validate=True)
            if len(source) != 32 or hmac.compare_digest(source, active):
                raise ValueError("Invalid key rotation")
        except ValueError as exc:
            raise HTTPException(
                503, "Previous voice key unavailable", headers=NO_STORE_HEADERS
            ) from exc

    def binding(label: str) -> bytes:
        return canonical_sha256([record.tenant_id, record.id, label, model]).encode()

    try:
        plaintext = AESGCM(source).decrypt(
            base64.b64decode(record.extras["embedding_nonce_b64"], validate=True),
            base64.b64decode(record.extras["encrypted_embedding_b64"], validate=True),
            binding(previous),
        )
    except (InvalidTag, ValueError) as exc:
        raise HTTPException(
            409, "Voice embedding verification failed", headers=NO_STORE_HEADERS
        ) from exc
    if previous == identity:
        return identity, record.extras
    nonce = secrets.token_bytes(12)
    wrapped = AESGCM(active).encrypt(nonce, plaintext, binding(identity))
    return identity, {
        "embedding_nonce_b64": base64.b64encode(nonce).decode("ascii"),
        "encrypted_embedding_b64": base64.b64encode(wrapped).decode("ascii"),
    }


def _register_routes(router: APIRouter) -> None:
    @router.post("")
    def create_clone(
        body: VoiceCloneCreateRequest,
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
        status = "degraded_fallback" if degraded else "ready"
        record_id = f"r02_f02_{secrets.token_hex(8)}"

        rate, samples = decode_pcm(body.reference_audio_b64, seconds=30)
        if abs(len(samples) * 500 / rate - body.reference_duration_ms) > 1:
            raise HTTPException(
                422, "Reference duration mismatch", headers=NO_STORE_HEADERS
            )
        voiceprint_sha256 = hashlib.sha256(samples).hexdigest()
        consent_key = os.getenv("RJ_ELEVEN_F02_CONSENT_SECRET", "").encode()
        key_id, key = _active_key()
        if len(consent_key) < 32:
            raise HTTPException(
                503, "Voice credentials missing", headers=NO_STORE_HEADERS
            )
        consent = canonical_sha256(
            [
                "F02:v1",
                principal.tenant_id,
                principal.actor_id,
                voiceprint_sha256,
                rate,
                body.voice_name,
                body.target_language.lower(),
                body.consent_expires_at,
                idem,
            ]
        )
        signature = hmac.digest(consent_key, consent.encode(), "sha256").hex()
        if (
            not hmac.compare_digest(signature, body.consent_token_sha256)
            or not 0 < body.consent_expires_at - time.time() <= 900
        ):
            raise HTTPException(
                403, "Invalid or expired consent", headers=NO_STORE_HEADERS
            )
        speaker = invoke(
            FEATURE_ID,
            principal.tenant_id,
            idem,
            {"audio_b64": body.reference_audio_b64},
            SpeakerEmbedding,
            fallback=degraded,
        )
        if body.consent_expires_at <= time.time():
            raise HTTPException(
                403, "Consent expired during enrollment", headers=NO_STORE_HEADERS
            )
        norm = math.hypot(*speaker.vector)
        if norm == 0 or not math.isfinite(norm):
            raise HTTPException(502, "Invalid embedding", headers=NO_STORE_HEADERS)
        embedding_bytes = struct.pack(
            f"<{len(speaker.vector)}f", *(x / norm for x in speaker.vector)
        )
        aad = canonical_sha256(
            [principal.tenant_id, record_id, key_id, speaker.model_id]
        ).encode()
        nonce = secrets.token_bytes(12)
        enc_b64 = base64.b64encode(
            AESGCM(key).encrypt(nonce, embedding_bytes, aad)
        ).decode()
        nonce_b64 = base64.b64encode(nonce).decode()
        payload = {
            "embedding_key_id": key_id,
            "embedding_model": speaker.model_id,
            "voice_name": body.voice_name,
            "voiceprint_sha256": voiceprint_sha256,
            "reference_duration_ms": body.reference_duration_ms,
            "consent_digest": consent,
            "target_language": body.target_language.lower(),
        }
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f02_chunks (chunk_id, record_id, tenant_id, seq, chunk_sha256, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    f"vchk_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    1,
                    voiceprint_sha256,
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
                    "encrypted_embedding_b64": enc_b64,
                    "embedding_nonce_b64": nonce_b64,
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
                "voice_name": body.voice_name,
                "voiceprint_sha256": voiceprint_sha256,
            },
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_clones(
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
    def get_clone(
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
    def update_clone(
        record_id: str,
        body: VoiceCloneUpdateRequest,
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

        if (
            current.status == "revoked"
            or body.target_language.lower() != current.payload["target_language"]
        ):
            raise HTTPException(409, "New consent required", headers=NO_STORE_HEADERS)
        if body.expected_version != current.version:
            raise HTTPException(409, "Version conflict", headers=NO_STORE_HEADERS)
        if body.status == "revoked":
            key_id = current.payload["embedding_key_id"]
            envelope = {"encrypted_embedding_b64": "", "embedding_nonce_b64": ""}
        else:
            key_id, envelope = _rotate_embedding(current)
        updated_payload = {
            **current.payload,
            "embedding_key_id": key_id,
            "voice_name": body.voice_name,
            "target_language": body.target_language.lower(),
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
                extras=envelope,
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
    def delete_clone(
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
    def stream_clone_events(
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
            for stage, pct in (("extract_voiceprint", 50), ("encrypt_aes256_gcm", 100)):
                evt = build_cloudevent(
                    EVENT_TYPE,
                    EVENT_SOURCE,
                    principal.tenant_id,
                    rec.id,
                    {"stage": stage, "progress_pct": pct, "version": rec.version},
                )
                yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(
    prefix="/api/v2/rj_eleven/voice-cloning", tags=["prod-r02-f02-voice-cloning"]
)
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/3-second-zero-shot-voice-cloning",
    tags=["prod-r02-f02-voice-cloning-alias"],
)
_register_routes(router)
_register_routes(alias_router)
