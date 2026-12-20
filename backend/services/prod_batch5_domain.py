"""Layer 2 domain logic and real crypto for Batch 5 (R02-F21..R02-F25)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import html
import json
import time
from typing import Any

from core.prod_auth_guard import get_validated_signing_secret
from services.prod_batch1_domain import (
    build_cloudevent,
    build_ses2_fallback_envelope,
    canonical_sha256,
    compute_audit_checksum,
    consume_rate_token,
    is_tenant_degraded,
    record_tenant_pool_failure,
    reset_resilience_state,
    set_tenant_degraded,
)

__all__ = [
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "compute_latency_reduction_pct",
    "consume_rate_token",
    "evaluate_sticky_flag",
    "is_tenant_degraded",
    "merge_crdt_state_vectors",
    "mint_embed_jwt",
    "record_tenant_pool_failure",
    "render_deterministic_report_html",
    "reset_resilience_state",
    "set_tenant_degraded",
    "verify_embed_jwt",
]


def compute_latency_reduction_pct(baseline_p95_ms: float, optimized_p95_ms: float) -> float:
    """Compute P95 latency reduction percentage vs baseline."""
    if baseline_p95_ms <= 0.0:
        raise ValueError("baseline_p95_ms must be > 0")
    return round(((baseline_p95_ms - optimized_p95_ms) / baseline_p95_ms) * 100.0, 2)


def merge_crdt_state_vectors(
    local_vector: dict[str, int],
    remote_vector: dict[str, int],
) -> tuple[dict[str, int], str]:
    """Commutative, idempotent pointwise-max CRDT state vector merge + SHA-256 digest."""
    merged: dict[str, int] = {}
    for client_id in sorted(set(local_vector) | set(remote_vector)):
        merged[client_id] = max(int(local_vector.get(client_id, 0)), int(remote_vector.get(client_id, 0)))
    digest = canonical_sha256(merged)
    return merged, digest


def _b64url(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(val: str) -> bytes:
    pad = "=" * ((4 - len(val) % 4) % 4)
    return base64.urlsafe_b64decode((val + pad).encode("ascii"))


def mint_embed_jwt(tenant_id: str, dashboard_id: str, *, ttl_seconds: int = 300) -> tuple[str, int]:
    """Mint short-lived HS256 JWT embed token bound to tenant_id and dashboard_id."""
    if ttl_seconds < 10 or ttl_seconds > 3600:
        raise ValueError("ttl_seconds must be between 10 and 3600")
    now = int(time.time())
    exp = now + ttl_seconds
    header = _b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode("utf-8"))
    claims = _b64url(
        json.dumps(
            {"sub": tenant_id, "aud": "rj_eleven.bi.embed", "dashboard_id": dashboard_id, "iat": now, "exp": exp},
            sort_keys=True,
            separators=(",", ":"),
        ).encode("utf-8")
    )
    signing_input = f"{header}.{claims}".encode("ascii")
    sig = _b64url(hmac.new(get_validated_signing_secret(), signing_input, hashlib.sha256).digest())
    return f"{header}.{claims}.{sig}", exp


def verify_embed_jwt(token: str, *, expected_tenant_id: str) -> dict[str, Any]:
    """Verify HS256 embed JWT signature, expiration, and tenant binding."""
    parts = token.split(".")
    if len(parts) != 3:
        raise ValueError("Malformed JWT")
    signing_input = f"{parts[0]}.{parts[1]}".encode("ascii")
    expected_sig = _b64url(hmac.new(get_validated_signing_secret(), signing_input, hashlib.sha256).digest())
    if not hmac.compare_digest(expected_sig, parts[2]):
        raise ValueError("Invalid JWT signature")
    claims = json.loads(_b64url_decode(parts[1]).decode("utf-8"))
    if int(claims.get("exp", 0)) < int(time.time()):
        raise ValueError("JWT expired")
    if claims.get("sub") != expected_tenant_id:
        raise ValueError("JWT tenant mismatch")
    return claims


def render_deterministic_report_html(
    brand_title: str,
    sections: list[dict[str, str]],
) -> tuple[str, str]:
    """Serialize AST report sections into deterministic XSS-escaped HTML + SHA-256 artifact hash."""
    parts = [f"<!doctype html><html><head><meta charset=\"utf-8\"><title>{html.escape(brand_title)}</title></head><body>"]
    parts.append(f"<h1>{html.escape(brand_title)}</h1>")
    for sec in sections:
        parts.append(f"<section><h2>{html.escape(sec['heading'])}</h2><p>{html.escape(sec['body'])}</p></section>")
    parts.append("</body></html>")
    doc = "".join(parts)
    digest = hashlib.sha256(doc.encode("utf-8")).hexdigest()
    return doc, digest


def evaluate_sticky_flag(
    tenant_id: str,
    flag_key: str,
    subject_key: str,
    rollout_pct: float,
) -> tuple[int, str]:
    """Deterministic SHA-256 sticky bucketing in basis points (0..9999)."""
    if rollout_pct < 0.0 or rollout_pct > 100.0:
        raise ValueError("rollout_pct must be between 0 and 100")
    digest = hashlib.sha256(f"flag:v1:{tenant_id}:{flag_key}:{subject_key}".encode("utf-8")).digest()
    bucket_bps = int.from_bytes(digest[:4], "big") % 10000
    threshold_bps = int(round(rollout_pct * 100))
    variant = "treatment" if bucket_bps < threshold_bps else "control"
    return bucket_bps, variant
