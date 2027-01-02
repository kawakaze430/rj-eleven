"""Dedicated FastAPI router for R02-F06: SSML & Pronunciation Lexicons.

Mounted at `/api/v2/rj_eleven/ssml` and exact roadmap slug alias
`/api/v2/rj_eleven/ssml-pronunciation-lexicons`.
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
    compile_lexicon,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    validate_ssml_markup,
)
from services.prod_batch2_repo import SqliteBatch2Repository

FEATURE_ID = "R02-F06"
EVENT_TYPE = "com.sonora.r02.ssml_pronunciation_lexicons.v1"
EVENT_SOURCE = "/api/v2/rj_eleven/ssml-pronunciation-lexicons"
_REPO = SqliteBatch2Repository(FEATURE_ID)


class LexiconEntry(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    grapheme: str = Field(..., min_length=1, max_length=120)
    ipa_phoneme: str = Field(..., min_length=1, max_length=120)


class SsmlCreateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    synthesize: bool = Field(default=False, strict=True)
    lexicon_name: str = Field(..., min_length=1, max_length=120)
    locale: str = Field(default="en-US", min_length=2, max_length=16)
    ssml_markup: str = Field(..., min_length=10, max_length=20000)
    entries: list[LexiconEntry] = Field(..., min_length=1, max_length=100)


class SsmlUpdateRequest(BaseModel):
    model_config = ConfigDict(
        extra="forbid", str_strip_whitespace=True, allow_inf_nan=False
    )

    expected_version: int = Field(..., ge=1)
    ssml_markup: str = Field(..., min_length=10, max_length=20000)
    status: str = Field(
        default="indexed", pattern=r"^(indexed|degraded_fallback|archived)$"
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
        "rrf_top_score": float(rec.extras["rrf_top_score"]),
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
            "Lexicon federation degraded; local deterministic FST fallback active",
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
    def create_ssml(
        body: SsmlCreateRequest,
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
        try:
            tags = validate_ssml_markup(body.ssml_markup)
            compiled, ranked = compile_lexicon(
                body.ssml_markup, [e.model_dump() for e in body.entries]
            )
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "INVALID_SSML", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc

        degraded = is_tenant_degraded(principal.tenant_id)
        status = "degraded_fallback" if degraded else "indexed"
        record_id = f"r02_f06_{secrets.token_hex(8)}"

        top_score = float(ranked[0]["rrf_score"])
        payload = {
            "lexicon_name": body.lexicon_name,
            "locale": body.locale,
            "ssml_tags": tags,
            "ssml_markup": body.ssml_markup,
            "compiled_ssml": compiled,
            "synthesize": body.synthesize,
            "entry_count": len(ranked),
            "ranked_entries": ranked,
        }
        if body.synthesize:
            payload.update(
                render(
                    FEATURE_ID,
                    principal.tenant_id,
                    idem,
                    {"ssml": compiled, "locale": body.locale, "sample_rate_hz": 24000},
                    degraded,
                )
            )
        checksum = compute_audit_checksum(
            principal.tenant_id, FEATURE_ID, record_id, 1, payload
        )
        latency_ms = (time.perf_counter() - t0) * 1000.0
        now = datetime.now(timezone.utc).isoformat()
        child_rows = [
            (
                """
                INSERT INTO rj_eleven_core_f06_lexicon_entries (entry_id, record_id, tenant_id, grapheme, ipa_phoneme, rrf_rank, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    f"lex_{secrets.token_hex(6)}",
                    record_id,
                    principal.tenant_id,
                    item["grapheme"],
                    item["ipa_phoneme"],
                    item["rrf_rank"],
                    now,
                ),
            )
            for item in ranked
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
                extras={"rrf_top_score": top_score},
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
            {"id": rec.id, "entry_count": len(ranked), "rrf_top_score": top_score},
        )
        return JSONResponse(
            status_code=201 if created else 200,
            content=_serialize(rec, event=evt),
            headers=NO_STORE_HEADERS,
        )

    @router.get("")
    def list_ssml(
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
    def get_ssml(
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
    def update_ssml(
        record_id: str,
        body: SsmlUpdateRequest,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        require_roles(principal, {"member"})
        t0 = time.perf_counter()
        try:
            tags = validate_ssml_markup(body.ssml_markup)
        except ValueError as exc:
            raise HTTPException(
                status_code=400,
                detail={"code": "INVALID_SSML", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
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

        if current.version != body.expected_version or current.status == "archived":
            raise HTTPException(
                409, "Stale or archived lexicon", headers=NO_STORE_HEADERS
            )
        try:
            compiled, ranked = compile_lexicon(
                body.ssml_markup,
                [
                    {"grapheme": e["grapheme"], "ipa_phoneme": e["ipa_phoneme"]}
                    for e in current.payload["ranked_entries"]
                ],
            )
        except ValueError as exc:
            raise HTTPException(400, str(exc), headers=NO_STORE_HEADERS) from exc
        degraded = is_tenant_degraded(principal.tenant_id)
        updated_payload = {
            **current.payload,
            "ssml_tags": tags,
            "ssml_markup": body.ssml_markup,
            "compiled_ssml": compiled,
            "ranked_entries": ranked,
        }
        if (
            current.payload["synthesize"]
            and current.payload["ssml_markup"] != body.ssml_markup
        ):
            updated_payload.update(
                render(
                    FEATURE_ID,
                    principal.tenant_id,
                    canonical_sha256([record_id, current.version, compiled]),
                    {
                        "ssml": compiled,
                        "locale": current.payload["locale"],
                        "sample_rate_hz": 24000,
                    },
                    degraded,
                )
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
        try:
            rec = _REPO.update(
                tenant_id=principal.tenant_id,
                record_id=record_id,
                expected_version=body.expected_version,
                status="archived"
                if body.status == "archived"
                else ("degraded_fallback" if degraded else "indexed"),
                payload=updated_payload,
                audit_checksum=checksum,
                degraded_fallback=is_tenant_degraded(principal.tenant_id),
                latency_ms=latency_ms,
                extras={"rrf_top_score": ranked[0]["rrf_score"]},
            )
        except OptimisticLockError as exc:
            raise HTTPException(
                status_code=409,
                detail={"code": "VERSION_CONFLICT", "message": str(exc)},
                headers=NO_STORE_HEADERS,
            ) from exc
        from core.prod_transaction import studio_connection

        with studio_connection(principal.tenant_id, FEATURE_ID) as conn:
            for item in ranked:
                changed = conn.execute(
                    "UPDATE rj_eleven_core_f06_lexicon_entries SET rrf_rank=? WHERE tenant_id=? AND record_id=? AND grapheme=?",
                    (
                        item["rrf_rank"],
                        principal.tenant_id,
                        record_id,
                        item["grapheme"],
                    ),
                )
                if changed.rowcount != 1:
                    raise HTTPException(
                        409, "Lexicon entry mismatch", headers=NO_STORE_HEADERS
                    )
        record_immutable_usage(
            principal.tenant_id, FEATURE_ID, principal.actor_id, "update", units=1
        )
        return JSONResponse(content=_serialize(rec), headers=NO_STORE_HEADERS)

    @router.delete("/{record_id}")
    def delete_ssml(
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
    def stream_ssml_events(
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
                {"stage": "rrf_indexed", "progress_pct": 100, "version": rec.version},
            )
            yield f"event: {EVENT_TYPE}\ndata: {json.dumps(evt)}\n\n"

        return StreamingResponse(
            _gen(), media_type="text/event-stream", headers=NO_STORE_HEADERS
        )


router = APIRouter(prefix="/api/v2/rj_eleven/ssml", tags=["prod-r02-f06-ssml"])
alias_router = APIRouter(
    prefix="/api/v2/rj_eleven/ssml-pronunciation-lexicons",
    tags=["prod-r02-f06-ssml-alias"],
)
_register_routes(router)
_register_routes(alias_router)
