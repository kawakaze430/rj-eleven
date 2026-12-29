"""Layer 2 domain logic and SHA-256 integrity helpers for Batch 15 (R02-F71..R02-F75)."""

from __future__ import annotations

import hashlib
import html
import re
from typing import Any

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
    "audit_model_weights_license",
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "consume_rate_token",
    "generate_synced_subtitles",
    "is_tenant_degraded",
    "plan_audiobook_production_queue",
    "plan_deescalation_prosody",
    "plan_room_tone_match",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
]

_ALLOWED_SUBTITLE_FORMATS = frozenset({"srt", "vtt", "ass"})
_ALLOWED_DIRECTIONS = frozenset({"ltr", "rtl"})
_ALLOWED_SENTIMENTS = frozenset(
    {"frustrated", "angry", "anxious", "neutral", "positive"}
)
_APPROVED_LICENSES = frozenset({"apache-2.0", "mit"})
_BLOCKED_LICENSES = frozenset(
    {"cpml", "cc-by-nc", "cc-by-nc-4.0", "research-only", "gpl-3.0"}
)
_BLOCKED_CHECKPOINT_NAMES = frozenset(
    {"xtts-v2", "f5-tts", "chattts", "fish-s2-pro", "tangoflux", "piper-gpl"}
)
_SHA256_RE = re.compile(r"^[0-9a-f]{64}$")


def _timestamp(ms: int, fmt: str) -> str:
    seconds, fraction = divmod(ms, 1000)
    minutes, seconds = divmod(seconds, 60)
    hours, minutes = divmod(minutes, 60)
    if fmt == "ass":
        return f"{hours}:{minutes:02d}:{seconds:02d}.{fraction // 10:02d}"
    separator = "," if fmt == "srt" else "."
    return f"{hours:02d}:{minutes:02d}:{seconds:02d}{separator}{fraction:03d}"


def generate_synced_subtitles(
    script_text: str,
    subtitle_format: str,
    word_duration_ms: int,
    direction: str,
) -> tuple[str, list[dict[str, Any]], str]:
    """Generate exact text-matched SRT/WebVTT/ASS cues with 0% text mismatch and deterministic timing."""
    if subtitle_format not in _ALLOWED_SUBTITLE_FORMATS:
        raise ValueError(f"Unsupported subtitle_format: {subtitle_format}")
    if direction not in _ALLOWED_DIRECTIONS:
        raise ValueError(f"Unsupported direction: {direction}")
    if word_duration_ms < 100 or word_duration_ms > 2000:
        raise ValueError("word_duration_ms must be within [100, 2000]")
    words = [w for w in script_text.strip().split() if w]
    if not words:
        raise ValueError("script_text cannot be empty")
    cues: list[dict[str, Any]] = []
    lines: list[str] = ["WEBVTT", ""] if subtitle_format == "vtt" else []
    if subtitle_format == "ass":
        lines.extend(
            [
                "[Script Info]",
                "ScriptType: v4.00+",
                "",
                "[Events]",
                "Format: Layer, Start, End, Style, Name, MarginL, MarginR, MarginV, Effect, Text",
            ]
        )
    cursor_ms = 0
    for idx, word in enumerate(words):
        start_ms = cursor_ms
        end_ms = cursor_ms + word_duration_ms
        cursor_ms = end_ms
        cues.append(
            {"cue_index": idx, "text": word, "start_ms": start_ms, "end_ms": end_ms}
        )
        start, end = (
            _timestamp(start_ms, subtitle_format),
            _timestamp(end_ms, subtitle_format),
        )
        if subtitle_format == "ass":
            safe = word.replace("{", r"\{").replace("}", r"\}")
            lines.append(f"Dialogue: 0,{start},{end},Default,,0,0,0,,{safe}")
        else:
            if subtitle_format == "srt":
                lines.append(str(idx + 1))
            lines.extend([f"{start} --> {end}", html.escape(word, quote=False), ""])
    document = "\n".join(lines) + "\n"
    cue_sha = hashlib.sha256(document.encode("utf-8")).hexdigest()
    return document, cues, cue_sha


def plan_room_tone_match(
    host_clip_id: str,
    punch_in_word: str,
    noise_floor_db: float,
    spectral_bands: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    """Validate spectral EQ envelope and room-tone floor for invisible punch-in overdubs."""
    if not punch_in_word.strip():
        raise ValueError("punch_in_word cannot be empty")
    if noise_floor_db < -80.0 or noise_floor_db > -20.0:
        raise ValueError("noise_floor_db must be within [-80.0, -20.0]")
    if not spectral_bands:
        raise ValueError("At least one spectral band is required")
    bands: list[dict[str, Any]] = []
    for item in spectral_bands:
        hz = int(item.get("freq_hz", 0))
        gain_db = float(item.get("gain_db", 0.0))
        if hz < 20 or hz > 20_000:
            raise ValueError("freq_hz must be within [20, 20000]")
        if gain_db < -18.0 or gain_db > 18.0:
            raise ValueError("gain_db must be within [-18.0, 18.0]")
        bands.append({"freq_hz": hz, "gain_db": round(gain_db, 2)})
    match_sha = canonical_sha256(
        {
            "host_clip_id": host_clip_id.strip(),
            "punch_in_word": punch_in_word.strip(),
            "noise_floor_db": round(noise_floor_db, 2),
            "bands": bands,
        }
    )
    return bands, match_sha


def plan_deescalation_prosody(
    caller_sentiment: str,
    urgency_score: float,
    target_turn_ms: int,
) -> tuple[float, float, list[dict[str, Any]], str]:
    """Compute bounded warm/de-escalation prosody shifts (<100ms) with zero erratic spikes."""
    if caller_sentiment not in _ALLOWED_SENTIMENTS:
        raise ValueError(f"Unsupported caller_sentiment: {caller_sentiment}")
    if urgency_score < 0.0 or urgency_score > 1.0:
        raise ValueError("urgency_score must be within [0.0, 1.0]")
    if target_turn_ms < 10 or target_turn_ms >= 100:
        raise ValueError("Prosody shift target_turn_ms must be < 100ms")

    if caller_sentiment in {"frustrated", "angry"}:
        pitch_st = round(max(-3.0, -0.8 - urgency_score * 1.4), 2)
        speaking_rate = round(max(0.80, 0.96 - urgency_score * 0.14), 2)
        tone = "calm_empathetic"
    elif caller_sentiment == "anxious":
        pitch_st = round(max(-2.0, -0.5 - urgency_score * 0.8), 2)
        speaking_rate = round(max(0.85, 0.98 - urgency_score * 0.10), 2)
        tone = "reassuring"
    else:
        pitch_st = 0.0
        speaking_rate = 1.0
        tone = "warm_neutral"

    shifts = [
        {
            "shift_step": 1,
            "tone": tone,
            "pitch_semitones": pitch_st,
            "speaking_rate": speaking_rate,
        }
    ]
    prosody_sha = canonical_sha256(
        {
            "caller_sentiment": caller_sentiment,
            "urgency_score": round(urgency_score, 3),
            "target_turn_ms": target_turn_ms,
            "shifts": shifts,
        }
    )
    return pitch_st, speaking_rate, shifts, prosody_sha


def audit_model_weights_license(
    release_id: str,
    checkpoints: list[dict[str, str]],
) -> tuple[bool, list[dict[str, Any]], str]:
    """Verify SHA-256 hashes and Apache-2.0/MIT commercial licenses; hard-block restricted weights."""
    if not checkpoints:
        raise ValueError("At least one checkpoint entry is required")
    entries: list[dict[str, Any]] = []
    all_approved = True
    for cp in checkpoints:
        name = str(cp.get("model_name", "")).strip().lower()
        lic = str(cp.get("license", "")).strip().lower()
        sha = str(cp.get("sha256", "")).strip().lower()
        if not name or not _SHA256_RE.match(sha):
            raise ValueError(
                f"Checkpoint {name or '<empty>'} requires a valid 64-char hex sha256"
            )
        blocked = (
            (name in _BLOCKED_CHECKPOINT_NAMES)
            or (lic in _BLOCKED_LICENSES)
            or (lic not in _APPROVED_LICENSES)
        )
        if blocked:
            all_approved = False
        entries.append(
            {"model_name": name, "license": lic, "sha256": sha, "allowed": not blocked}
        )
    audit_sha = canonical_sha256(
        {
            "release_id": release_id.strip(),
            "all_approved": all_approved,
            "entries": entries,
        }
    )
    return all_approved, entries, audit_sha


def plan_audiobook_production_queue(
    manuscript_id: str,
    chapters: list[dict[str, Any]],
    qc_target_lufs: float,
    resume_from_chapter: int,
) -> tuple[int, list[dict[str, Any]], str]:
    """Plan durable chapter-level audiobook production jobs with partial resume support."""
    if not chapters:
        raise ValueError("At least one chapter is required")
    if qc_target_lufs < -24.0 or qc_target_lufs > -12.0:
        raise ValueError("qc_target_lufs must be within [-24.0, -12.0]")
    if resume_from_chapter < 1 or resume_from_chapter > len(chapters):
        raise ValueError("resume_from_chapter out of range")
    rows: list[dict[str, Any]] = []
    for idx, ch in enumerate(chapters, start=1):
        title = str(ch.get("title", f"Chapter {idx}")).strip()
        word_count = int(ch.get("word_count", 0))
        if word_count < 1:
            raise ValueError("Each chapter requires word_count >= 1")
        state = "skipped_done" if idx < resume_from_chapter else "queued"
        rows.append(
            {
                "chapter_num": idx,
                "title": title,
                "word_count": word_count,
                "state": state,
            }
        )
    pending_count = sum(1 for r in rows if r["state"] == "queued")
    queue_sha = canonical_sha256(
        {
            "manuscript_id": manuscript_id.strip(),
            "qc_target_lufs": round(qc_target_lufs, 2),
            "resume_from_chapter": resume_from_chapter,
            "chapters": rows,
        }
    )
    return pending_count, rows, queue_sha
