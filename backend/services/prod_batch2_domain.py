"""Layer 2 domain logic, real cryptography, SSML/RRF, C2PA, ReBAC, and DLP for Batch 2 (R02-F06..F10)."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
from dataclasses import dataclass
from typing import Any

from core.prod_auth_guard import get_validated_signing_secret
from defusedxml import ElementTree as ET

# Re-export shared Batch 1 resilience/crypto primitives so Batch 2 shares per-tenant isolation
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
    "DlpScanResult",
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "compute_zed_token",
    "consume_rate_token",
    "evaluate_rebac_decision",
    "is_tenant_degraded",
    "rank_lexicon_rrf",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "scan_and_redact_dlp",
    "select_pareto_model",
    "set_tenant_degraded",
    "sign_c2pa_manifest",
    "validate_ssml_markup",
    "verify_c2pa_manifest",
]

_ALLOWED_SSML_TAGS = frozenset(
    {"speak", "p", "s", "break", "emphasis", "prosody", "phoneme", "say-as", "sub"}
)


def validate_ssml_markup(ssml: str) -> list[str]:
    """Parse and validate SSML XML strictly (no XXE/entity expansion); return normalized tag list."""
    if "<!DOCTYPE" in ssml.upper() or "<!ENTITY" in ssml.upper():
        raise ValueError("SSML DTD/ENTITY declarations are forbidden")
    try:
        root = ET.fromstring(ssml)
    except ET.ParseError as exc:
        raise ValueError(f"Malformed SSML XML: {exc}") from exc
    if root.tag != "speak":
        raise ValueError("SSML root element must be <speak>")
    tags: list[str] = []
    for elem in root.iter():
        if elem.tag not in _ALLOWED_SSML_TAGS:
            raise ValueError(f"Unsupported SSML tag: <{elem.tag}>")
        tags.append(elem.tag)
    return tags


def rank_lexicon_rrf(
    entries: list[dict[str, str]], *, k: int = 60
) -> list[dict[str, Any]]:
    """Compute Reciprocal Rank Fusion scores for pronunciation lexicon entries."""
    ranked: list[dict[str, Any]] = []
    for idx, item in enumerate(entries, start=1):
        score = round(1.0 / (k + idx), 6)
        ranked.append(
            {
                "grapheme": item["grapheme"],
                "ipa_phoneme": item["ipa_phoneme"],
                "rrf_rank": idx,
                "rrf_score": score,
            }
        )
    return ranked


def sign_c2pa_manifest(manifest: dict[str, Any]) -> str:
    """Sign C2PA provenance manifest with HMAC-SHA256 using validated env secret."""
    secret = get_validated_signing_secret()
    raw = json.dumps(manifest, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hmac.new(secret, b"c2pa:manifest:v1:" + raw, hashlib.sha256).hexdigest()


def verify_c2pa_manifest(manifest: dict[str, Any], signature: str) -> bool:
    """Constant-time verification of HMAC-SHA256 C2PA manifest signature."""
    expected = sign_c2pa_manifest(manifest)
    return hmac.compare_digest(expected, signature)


def compute_zed_token(
    tenant_id: str, tuples: list[dict[str, str]], version: int
) -> str:
    """Compute deterministic SHA-256 ZedToken consistency stamp for ReBAC tuples."""
    digest = canonical_sha256(
        {"tenant_id": tenant_id, "version": version, "tuples": tuples}
    )
    return f"zt_{digest[:24]}"


def evaluate_rebac_decision(
    tuples: list[dict[str, str]],
    subject: str,
    relation: str,
    resource: str,
) -> str:
    """Fail-closed ReBAC relationship evaluation: ALLOW only on explicit tuple match."""
    for t in tuples:
        if (
            t.get("subject") == subject
            and t.get("relation") == relation
            and t.get("resource") == resource
        ):
            return "ALLOW"
    return "DENY"


_DLP_PATTERNS: tuple[tuple[str, re.Pattern[str]], ...] = (
    ("bearer", re.compile(r"(?i)\bbearer\s+[a-z0-9._~+/=-]{8,}")),
    (
        "secret",
        re.compile(
            r"(?i)\b(?:api[_-]?key|password|secret|access_token)\s*[:=]\s*[\x22']?[^\s,;\x22']+"
        ),
    ),
    ("token", re.compile(r"\b(?:gh[pousr]_|github_pat_|sk-|hf_)[A-Za-z0-9_-]{10,}")),
    ("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
    ("ssn", re.compile(r"\b\d{3}-\d{2}-\d{4}\b")),
    ("api_key", re.compile(r"\b(?:sk|rje)_[A-Za-z0-9_-]{12,}\b")),
    ("credit_card", re.compile(r"(?<!\d)\d(?:[ -]?\d){12,18}(?!\d)")),
)


@dataclass(frozen=True)
class DlpScanResult:
    sanitized_text: str
    findings: list[dict[str, str]]


def scan_and_redact_dlp(text: str) -> DlpScanResult:
    """Deterministically detect and redact PII/secrets, retaining only SHA-256 hashes."""
    sanitized = text
    findings: list[dict[str, str]] = []
    for category, pattern in _DLP_PATTERNS:

        def _repl(match: re.Match[str], cat: str = category) -> str:
            if cat == "credit_card":
                digits = [int(d) for d in reversed(match.group(0)) if d.isdecimal()]
                total = sum(
                    v if i % 2 == 0 else (2 * v if v < 5 else 2 * v - 9)
                    for i, v in enumerate(digits)
                )
                if total % 10:
                    cat = "numeric_identifier"
            digest = hashlib.sha256(match.group(0).encode("utf-8")).hexdigest()
            findings.append(
                {"category": cat, "redacted_sha256": digest, "action": "REDACTED"}
            )
            return f"[REDACTED:{cat.upper()}:{digest[:8]}]"

        sanitized = pattern.sub(_repl, sanitized)
    return DlpScanResult(sanitized_text=sanitized, findings=findings)


def select_pareto_model(
    candidates: list[dict[str, Any]],
    *,
    max_cost_usd: float,
    max_latency_ms: float,
    weights: tuple[float, float, float] = (0.6, 0.2, 0.2),
) -> dict[str, Any]:
    """Select the Pareto-optimal model within cost and latency ceilings; deterministic fallback if none qualify."""
    eligible = [
        c
        for c in candidates
        if float(c["cost_usd"]) <= max_cost_usd
        and float(c["latency_ms"]) <= max_latency_ms
    ]
    pool = eligible if eligible else candidates
    scored = sorted(
        pool,
        key=lambda c: (
            -(
                float(c["quality_score"]) * weights[0]
                - (float(c["cost_usd"]) / max(max_cost_usd, 0.0001)) * weights[1]
                - (float(c["latency_ms"]) / max(max_latency_ms, 1.0)) * weights[2]
            ),
            str(c["model_id"]),
        ),
    )
    best = scored[0]
    return {
        "model_id": str(best["model_id"]),
        "within_budget": bool(eligible),
        "cost_usd": float(best["cost_usd"]),
        "latency_ms": float(best["latency_ms"]),
        "quality_score": float(best["quality_score"]),
    }
