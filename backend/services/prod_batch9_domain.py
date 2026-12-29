"""Layer 2 domain logic and real crypto for Batch 9 (R02-F41..R02-F45)."""

from __future__ import annotations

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
    "attest_biometric_voice_consent",
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "compute_barge_in_billing_cut",
    "consume_rate_token",
    "is_tenant_degraded",
    "normalize_text_with_ipa",
    "plan_grpc_synth_turn",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "segment_code_switched_spans",
    "set_tenant_degraded",
    "verify_consent_receipt",
]

_VALID_CODECS = frozenset({"opus", "pcm16"})
_CURRENCY_RE = re.compile(r"\$(\d+)\.(\d{2})\b")
_PERCENT_RE = re.compile(r"(\d+(?:\.\d+)?)%")
_DATE_RE = re.compile(r"\b(\d{4})-(\d{2})-(\d{2})\b")


def plan_grpc_synth_turn(
    codec: str,
    frame_ms: int,
    text_deltas: list[str],
) -> tuple[list[dict[str, Any]], str]:
    """Deterministically flush LLM text deltas into 20ms gRPC synthesis frames."""
    if codec not in _VALID_CODECS:
        raise ValueError(f"Unsupported streaming codec: {codec}")
    if frame_ms != 20:
        raise ValueError("Sub-90ms gRPC streaming requires 20ms audio frames")
    combined = " ".join(d.strip() for d in text_deltas if d.strip())
    if not combined:
        raise ValueError("Text deltas cannot be empty")
    clauses = [c.strip() for c in re.split(r"(?<=[.!?,])\s+", combined) if c.strip()]
    frames = [
        {"frame_seq": idx + 1, "clause_text": clause, "frame_ms": frame_ms}
        for idx, clause in enumerate(clauses)
    ]
    stream_sha = canonical_sha256(
        {"codec": codec, "frame_ms": frame_ms, "frames": frames}
    )
    return frames, stream_sha


def compute_barge_in_billing_cut(
    tenant_id: str,
    turn_epoch: int,
    submitted_frames: int,
    acked_seq: int,
    unit_cost_micros: int,
) -> tuple[int, int, str]:
    """Compute exact integer micro-unit billing cut at acked_seq with zero billing drift."""
    if turn_epoch < 1:
        raise ValueError("turn_epoch must be >= 1")
    if submitted_frames < 1:
        raise ValueError("submitted_frames must be >= 1")
    if acked_seq < 0 or acked_seq > submitted_frames:
        raise ValueError("acked_seq must satisfy 0 <= acked_seq <= submitted_frames")
    if unit_cost_micros < 1:
        raise ValueError("unit_cost_micros must be >= 1")
    billed_micros = acked_seq * unit_cost_micros
    saved_micros = (submitted_frames - acked_seq) * unit_cost_micros
    msg = f"bargein:v1:{tenant_id}:{turn_epoch}:{acked_seq}:{billed_micros}".encode(
        "utf-8"
    )
    receipt_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return billed_micros, saved_micros, receipt_hmac


def _classify_script(token: str) -> str:
    for ch in token:
        cp = ord(ch)
        if 0x0900 <= cp <= 0x097F:
            return "devanagari"
        if 0x0B80 <= cp <= 0x0BFF:
            return "tamil"
        if 0x0600 <= cp <= 0x06FF:
            return "arabic"
    return "latin"


def segment_code_switched_spans(
    text: str,
    primary_locale: str,
    secondary_locale: str,
    speaker_timbre_id: str,
) -> tuple[list[dict[str, Any]], str]:
    """Segment mid-sentence script/language switches while preserving a single speaker timbre."""
    tokens = [t for t in text.strip().split() if t]
    if not tokens:
        raise ValueError("Input text cannot be empty")
    spans: list[dict[str, Any]] = []
    cur_script = _classify_script(tokens[0])
    cur_buf: list[str] = [tokens[0]]
    for tok in tokens[1:]:
        sc = _classify_script(tok)
        if sc == cur_script:
            cur_buf.append(tok)
        else:
            spans.append(
                {
                    "span_index": len(spans),
                    "detected_script": cur_script,
                    "token_text": " ".join(cur_buf),
                    "speaker_timbre_id": speaker_timbre_id,
                }
            )
            cur_script = sc
            cur_buf = [tok]
    spans.append(
        {
            "span_index": len(spans),
            "detected_script": cur_script,
            "token_text": " ".join(cur_buf),
            "speaker_timbre_id": speaker_timbre_id,
        }
    )
    prosody_sha = canonical_sha256(
        {
            "primary_locale": primary_locale,
            "secondary_locale": secondary_locale,
            "speaker_timbre_id": speaker_timbre_id,
            "spans": spans,
        }
    )
    return spans, prosody_sha


def normalize_text_with_ipa(
    raw_text: str,
    ipa_glossary: dict[str, str],
) -> tuple[str, int, str]:
    """Deterministically expand currencies, dates, percentages, and apply tenant IPA lexicon."""
    if not raw_text.strip():
        raise ValueError("raw_text cannot be empty")
    rules_applied = 0
    out = raw_text

    def _sub_currency(m: re.Match[str]) -> str:
        nonlocal rules_applied
        rules_applied += 1
        return f"{m.group(1)} dollars and {m.group(2)} cents"

    def _sub_percent(m: re.Match[str]) -> str:
        nonlocal rules_applied
        rules_applied += 1
        return f"{m.group(1)} percent"

    def _sub_date(m: re.Match[str]) -> str:
        nonlocal rules_applied
        rules_applied += 1
        return f"year {m.group(1)} month {m.group(2)} day {m.group(3)}"

    out = _CURRENCY_RE.sub(_sub_currency, out)
    out = _PERCENT_RE.sub(_sub_percent, out)
    out = _DATE_RE.sub(_sub_date, out)

    for term, ipa in sorted(ipa_glossary.items()):
        pattern = re.compile(rf"\b{re.escape(term)}\b", re.IGNORECASE)
        if pattern.search(out):
            out = pattern.sub(f"/{ipa}/", out)
            rules_applied += 1

    norm_sha = hashlib.sha256(out.encode("utf-8")).hexdigest()
    return out, rules_applied, norm_sha


def attest_biometric_voice_consent(
    tenant_id: str,
    speaker_id: str,
    challenge_passphrase: str,
    embedding_similarity: float,
    *,
    rebac_tuple_granted: bool,
) -> tuple[str, str]:
    """Hard-block cloning without ReBAC consent & liveness threshold; sign HMAC-SHA256 receipt."""
    if not rebac_tuple_granted:
        raise ValueError("Missing required r22:speaker#clone_consent ReBAC tuple")
    if not 0.85 <= embedding_similarity <= 1.0:
        raise ValueError(
            "Biometric speaker similarity below required 0.85 liveness threshold"
        )
    if len(challenge_passphrase.strip()) < 8:
        raise ValueError("Challenge passphrase must be at least 8 characters")
    # A challenge may be human chosen. Use an expensive derivation with a secret,
    # per-speaker salt, stable for retransmissions of the same request.
    salt = hmac.digest(
        get_validated_signing_secret(),
        b"consent-challenge:v1:" + canonical_sha256([tenant_id, speaker_id]).encode(),
        "sha256",
    )
    challenge_sha = hashlib.pbkdf2_hmac(
        "sha256", challenge_passphrase.strip().encode("utf-8"), salt, 600_000
    ).hex()
    msg = f"voice-consent:v1:{tenant_id}:{speaker_id}:{challenge_sha}:{embedding_similarity:.4f}".encode(
        "utf-8"
    )
    receipt_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    return challenge_sha, receipt_hmac


def verify_consent_receipt(
    tenant_id: str,
    speaker_id: str,
    challenge_sha: str,
    embedding_similarity: float,
    receipt_hmac: str,
) -> bool:
    """Constant-time verification of biometric voice-consent HMAC-SHA256 receipt."""
    msg = f"voice-consent:v1:{tenant_id}:{speaker_id}:{challenge_sha}:{embedding_similarity:.4f}".encode(
        "utf-8"
    )
    expected = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, receipt_hmac)
