"""Layer 2 domain logic, real cryptography, SSML/RRF, C2PA, ReBAC, and DLP for Batch 2 (R02-F06..F10)."""

from __future__ import annotations

import hashlib
import hmac
import json
import re
import unicodedata
from dataclasses import dataclass
from typing import Any
from xml.etree import ElementTree as XML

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
    "compile_lexicon",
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
        if elem is not root and elem.tag == "speak":
            raise ValueError("Nested speak element")
        allowed = {
            "speak": {"version", "{http://www.w3.org/XML/1998/namespace}lang"},
            "break": {"time", "strength"},
            "emphasis": {"level"},
            "prosody": {"rate", "pitch", "volume", "duration", "range"},
            "phoneme": {"alphabet", "ph"},
            "say-as": {"interpret-as", "format", "detail"},
            "sub": {"alias"},
        }
        if set(elem.attrib) - allowed.get(elem.tag, set()):
            raise ValueError("Unsupported SSML attribute")
        if elem.tag == "phoneme" and (
            not elem.get("ph") or elem.get("alphabet", "ipa") != "ipa"
        ):
            raise ValueError("Invalid IPA override")
        tags.append(elem.tag)
    return tags


def _words(text: str) -> list[str]:
    return re.findall(r"\w+|[^\w\s]", unicodedata.normalize("NFC", text).casefold())


def rank_lexicon_rrf(
    entries: list[dict[str, str]], *, text: str = "", k: int = 60
) -> list[dict[str, Any]]:
    """Fuse frequency, first occurrence and matched phrase specificity."""
    if not 1 <= len(entries) <= 100 or k < 1:
        raise ValueError("Invalid lexicon size or fusion constant")
    tokens = _words(text)
    index: dict[str, list[int]] = {}
    for pos, word in enumerate(tokens):
        index.setdefault(word, []).append(pos)
    by_phrase: dict[tuple[str, ...], dict[str, str]] = {}
    matches: dict[tuple[str, ...], list[int]] = {}
    for entry in entries:
        phrase = tuple(_words(entry["grapheme"]))
        if (
            not phrase
            or phrase in by_phrase
            or not entry["ipa_phoneme"].strip()
            or not entry["ipa_phoneme"].isprintable()
        ):
            raise ValueError("Expected unique graphemes and printable IPA")
        by_phrase[phrase] = entry
        matches[phrase] = [
            i
            for i in index.get(phrase[0], [])
            if tuple(tokens[i : i + len(phrase)]) == phrase
        ]
    scores = {p: 0.0 for p in matches}
    active = [p for p in matches if matches[p]]
    for order in (
        sorted(active, key=lambda p: (-len(matches[p]), p)),
        sorted(active, key=lambda p: (matches[p][0], p)),
        sorted(active, key=lambda p: (-len(p), p)),
    ):
        for rank, phrase in enumerate(order, 1):
            scores[phrase] += 1 / (k + rank)
    return [
        {**by_phrase[p], "rrf_score": round(scores[p], 8), "rrf_rank": i}
        for i, p in enumerate(sorted(by_phrase, key=lambda p: (-scores[p], p)), 1)
    ]


def compile_lexicon(
    ssml: str, entries: list[dict[str, str]]
) -> tuple[str, list[dict[str, Any]]]:
    """Compile phrase transitions and emit the longest complete IPA match per text node."""
    validate_ssml_markup(ssml)
    root = ET.fromstring(ssml)
    transitions: list[dict[str, int]] = [{}]
    outputs: dict[int, str] = {}
    ranked = rank_lexicon_rrf(entries, text=" ".join(root.itertext()))
    for entry in ranked:
        state = 0
        for token in _words(entry["grapheme"]):
            if token not in transitions[state]:
                transitions[state][token] = len(transitions)
                transitions.append({})
            state = transitions[state][token]
        outputs[state] = entry["ipa_phoneme"]

    def replace(parent: XML.Element, prev: XML.Element | None, text: str):
        text = unicodedata.normalize("NFC", text)
        parts = list(re.finditer(r"\w+|[^\w\s]", text))
        pos = cursor = 0

        def append(value: str):
            if prev is None:
                parent.text = value
            else:
                prev.tail = value

        while pos < len(parts):
            state = 0
            matched = None
            for j in range(pos, len(parts)):
                nxt = transitions[state].get(parts[j].group().casefold())
                if nxt is None:
                    break
                state = nxt
                if state in outputs:
                    matched = (j, outputs[state])
            if matched is None:
                pos += 1
                continue
            end, ph = matched
            append(text[cursor : parts[pos].start()])
            cursor = parts[end].end()
            prev = XML.SubElement(parent, "phoneme", {"alphabet": "ipa", "ph": ph})
            prev.text = text[parts[pos].start() : cursor]
            pos = end + 1
        append(text[cursor:])

    def visit(node: XML.Element, depth: int):
        if depth > 32:
            raise ValueError("SSML nesting exceeds 32 levels")
        if node.tag in {"phoneme", "sub", "say-as", "break"}:
            if len(node):
                raise ValueError("Nested pronunciation override")
            return
        children = list(node)
        del node[:]
        replace(node, None, node.text or "")
        for child in children:
            visit(child, depth + 1)
            node.append(child)
            replace(node, child, child.tail or "")

    visit(root, 1)
    compiled = XML.tostring(root, encoding="unicode")
    if len(compiled) > 100000 or not "".join(root.itertext()).strip():
        raise ValueError("Empty or oversized pronunciation output")
    return compiled, ranked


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
    ("email", re.compile(r"\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b")),
    ("ssn", re.compile(r"\b\d{3}-\d{2}-\d{4}\b")),
    ("api_key", re.compile(r"\b(?:sk|rje)_[A-Za-z0-9_-]{12,}\b")),
    ("credit_card", re.compile(r"\b(?:\d[ -]*?){13,16}\b")),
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
                float(c["quality_score"]) * 0.6
                - (float(c["cost_usd"]) / max(max_cost_usd, 0.0001)) * 0.2
                - (float(c["latency_ms"]) / max(max_latency_ms, 1.0)) * 0.2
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
