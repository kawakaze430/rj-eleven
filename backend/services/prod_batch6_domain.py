"""Layer 2 domain logic and real crypto for Batch 6 (R02-F26..R02-F30)."""

from __future__ import annotations

from collections import deque
import hashlib
import hmac
import re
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
    "consume_rate_token",
    "detect_vad_and_command",
    "enrich_lightrag_two_hop",
    "is_tenant_degraded",
    "map_scim_groups_to_rebac",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "route_ocr_confidence",
    "set_tenant_degraded",
    "sign_dkim_envelope",
    "verify_dkim_envelope",
]

_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}$")


def sign_dkim_envelope(
    tenant_id: str, domain: str, recipient: str, subject: str
) -> tuple[str, str]:
    """Validate email headers against CRLF injection, hash recipient PII, and sign DKIM envelope."""
    if "\r" in subject or "\n" in subject or "\r" in domain or "\n" in domain:
        raise ValueError("CRLF header injection detected")
    if not _EMAIL_RE.match(recipient):
        raise ValueError("Invalid recipient email address")
    recipient_sha = hashlib.sha256(recipient.lower().encode("utf-8")).hexdigest()
    msg = f"dkim:v1:{tenant_id}:{domain.lower()}:{recipient_sha}:{subject}".encode(
        "utf-8"
    )
    sig = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return recipient_sha, sig


def verify_dkim_envelope(
    tenant_id: str, domain: str, recipient_sha: str, subject: str, signature: str
) -> bool:
    """Constant-time verification of DKIM envelope HMAC-SHA256 signature."""
    msg = f"dkim:v1:{tenant_id}:{domain.lower()}:{recipient_sha}:{subject}".encode(
        "utf-8"
    )
    expected = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature)


def map_scim_groups_to_rebac(
    tenant_id: str,
    group_mappings: list[dict[str, str]],
    *,
    prev_chain_hash: str = "genesis",
) -> tuple[list[dict[str, str]], str]:
    """Deterministically map SCIM groups to ReBAC tuples and extend immutable SHA-256 audit chain."""
    tuples: list[dict[str, str]] = []
    for item in group_mappings:
        tuples.append(
            {
                "subject": f"group:{tenant_id}:{item['scim_group']}",
                "relation": item["rebac_relation"],
                "resource": item["resource"],
            }
        )
    chain_hash = canonical_sha256(
        {"prev": prev_chain_hash, "tenant_id": tenant_id, "tuples": tuples}
    )
    return tuples, chain_hash


def enrich_lightrag_two_hop(
    seed_entity: str,
    edges: list[dict[str, str]],
    *,
    max_hops: int = 2,
) -> list[str]:
    """Deterministic BFS multi-hop neighborhood extraction up to max_hops."""
    adj: dict[str, list[str]] = {}
    for e in edges:
        src, dst = str(e["source_entity"]), str(e["target_entity"])
        adj.setdefault(src, []).append(dst)
        adj.setdefault(dst, []).append(src)
    visited = {seed_entity}
    queue: deque[tuple[str, int]] = deque([(seed_entity, 0)])
    reachable: list[str] = []
    while queue:
        cur, depth = queue.popleft()
        if depth >= max_hops:
            continue
        for nxt in sorted(adj.get(cur, [])):
            if nxt not in visited:
                visited.add(nxt)
                reachable.append(nxt)
                queue.append((nxt, depth + 1))
    return reachable


_VOICE_COMMANDS: tuple[tuple[str, str], ...] = (
    ("pause", "playback.pause"),
    ("resume", "playback.resume"),
    ("export", "studio.export"),
    ("dub", "studio.dub"),
    ("synthesize", "tts.synthesize"),
)


def detect_vad_and_command(
    transcript: str,
    energy_frames: list[float],
    *,
    threshold: float = 0.25,
    frame_ms: int = 20,
) -> tuple[list[dict[str, Any]], str]:
    """Segment active speech windows above RMS energy threshold and classify voice command."""
    segments: list[dict[str, Any]] = []
    start_idx: int | None = None
    acc: list[float] = []
    for idx, energy in enumerate(energy_frames):
        if energy >= threshold:
            if start_idx is None:
                start_idx = idx
            acc.append(energy)
        elif start_idx is not None:
            segments.append(
                {
                    "start_ms": start_idx * frame_ms,
                    "end_ms": idx * frame_ms,
                    "rms_energy": round(sum(acc) / len(acc), 4),
                }
            )
            start_idx = None
            acc = []
    if start_idx is not None:
        segments.append(
            {
                "start_ms": start_idx * frame_ms,
                "end_ms": len(energy_frames) * frame_ms,
                "rms_energy": round(sum(acc) / len(acc), 4),
            }
        )
    lower = transcript.lower()
    command = "tts.freeform"
    for kw, cmd in _VOICE_COMMANDS:
        if kw in lower:
            command = cmd
            break
    return segments, command


def route_ocr_confidence(words: list[dict[str, Any]]) -> tuple[str, float, str]:
    """Route OCR extraction by mean token confidence and emit deterministic Markdown table."""
    if not words:
        raise ValueError("OCR words list cannot be empty")
    mean_conf = round(sum(float(w["confidence"]) for w in words) / len(words), 4)
    if mean_conf >= 0.90:
        engine = "tesseract-fast"
    elif mean_conf >= 0.75:
        engine = "surya-layout"
    elif mean_conf >= 0.60:
        engine = "paddle-ocr"
    else:
        engine = "minicpm-v-fallback"
    lines = ["| Token | Confidence | BBox |", "| --- | --- | --- |"]
    for w in words:
        lines.append(f"| {w['text']} | {float(w['confidence']):.2f} | {w['bbox']} |")
    return engine, mean_conf, "\n".join(lines)
