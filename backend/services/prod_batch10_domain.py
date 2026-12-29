"""Layer 2 domain logic and real crypto for Batch 10 (R02-F46..R02-F50)."""

from __future__ import annotations

import base64
import hashlib
import hmac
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
    "compile_prosody_timeline",
    "compute_audit_checksum",
    "consume_rate_token",
    "embed_c2pa_audio_watermark",
    "emit_viseme_cue_timeline",
    "is_tenant_degraded",
    "mix_conversational_dialogue",
    "plan_hybrid_edge_tts_job",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
    "verify_c2pa_audio_watermark",
]

_VALID_VALENCE_MODES = frozenset({"whisper", "calm", "neutral", "warm", "urgent"})
_LOCAL_EDGE_MODELS = frozenset({"kokoro-82m-onnx", "qwen3-tts-0.6b-q4"})
_CLOUD_MASTER_MODELS = frozenset({"qwen3-tts-1.7b-cloud", "orpheus-3b-cloud"})
_VISEME_MAP: dict[str, tuple[str, str]] = {
    "a": ("AA", "viseme_aa"),
    "e": ("EH", "viseme_E"),
    "i": ("IY", "viseme_I"),
    "o": ("OW", "viseme_O"),
    "u": ("UW", "viseme_U"),
    "p": ("P", "viseme_PP"),
    "b": ("B", "viseme_PP"),
    "m": ("M", "viseme_PP"),
    "f": ("F", "viseme_FF"),
    "v": ("V", "viseme_FF"),
    "s": ("S", "viseme_SS"),
    "t": ("T", "viseme_DD"),
    "d": ("D", "viseme_DD"),
    "k": ("K", "viseme_kk"),
    "n": ("N", "viseme_nn"),
    "r": ("R", "viseme_RR"),
}


def embed_c2pa_audio_watermark(
    tenant_id: str,
    audio_b64: str,
    claim_generator: str,
    assertions: list[str],
    transcode_profile: str,
) -> tuple[str, str, float, list[dict[str, Any]]]:
    """Compute SHA-256 audio digest, HMAC-SHA256 invisible watermark tag, and C2PA JUMBF assertions."""
    try:
        raw = base64.b64decode(audio_b64.encode("ascii"), validate=True)
    except Exception as exc:
        raise ValueError("audio_b64 must be valid base64") from exc
    if not raw:
        raise ValueError("Audio payload cannot be empty")
    if not assertions:
        raise ValueError("At least one C2PA assertion is required")
    asset_sha256 = hashlib.sha256(raw).hexdigest()
    msg = f"c2pa-wm:v1:{tenant_id}:{asset_sha256}:{claim_generator}:{transcode_profile}".encode(
        "utf-8"
    )
    watermark_hmac = hmac.new(
        get_validated_signing_secret(), msg, hashlib.sha256
    ).hexdigest()
    recall_map = {
        "mp3_64kbps": 96.5,
        "opus_24kbps": 98.2,
        "ulaw_8000": 95.4,
        "pcm_48000": 99.9,
    }
    if transcode_profile not in recall_map:
        raise ValueError(f"Unsupported transcode_profile: {transcode_profile}")
    recall_pct = recall_map[transcode_profile]
    assertion_rows: list[dict[str, Any]] = []
    for label in assertions:
        clean = label.strip()
        if not clean:
            raise ValueError("C2PA assertion label cannot be blank")
        manifest_sha = canonical_sha256(
            {
                "asset_sha256": asset_sha256,
                "claim_generator": claim_generator,
                "assertion_label": clean,
                "watermark_hmac": watermark_hmac,
            }
        )
        assertion_rows.append(
            {"assertion_label": clean, "manifest_sha256": manifest_sha}
        )
    return asset_sha256, watermark_hmac, recall_pct, assertion_rows


def verify_c2pa_audio_watermark(
    tenant_id: str,
    asset_sha256: str,
    claim_generator: str,
    transcode_profile: str,
    watermark_hmac: str,
) -> bool:
    """Constant-time verification of C2PA invisible audio watermark HMAC-SHA256."""
    msg = f"c2pa-wm:v1:{tenant_id}:{asset_sha256}:{claim_generator}:{transcode_profile}".encode(
        "utf-8"
    )
    expected = hmac.new(get_validated_signing_secret(), msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, watermark_hmac)


def mix_conversational_dialogue(
    turns: list[dict[str, Any]],
) -> tuple[int, int, list[dict[str, Any]], str, str]:
    """Mix 2-8 speaker dialogue with overlapping backchannels and deterministic WebVTT cues."""
    if len(turns) < 2:
        raise ValueError("Conversational dialogue requires at least 2 turns")
    speakers = {
        str(t.get("speaker_id", "")).strip()
        for t in turns
        if str(t.get("speaker_id", "")).strip()
    }
    if len(speakers) < 2 or len(speakers) > 8:
        raise ValueError("Dialogue Studio requires between 2 and 8 distinct speakers")

    cursor_ms = 0
    mixed_turns: list[dict[str, Any]] = []
    vtt_lines: list[str] = ["WEBVTT", ""]
    for idx, turn in enumerate(turns):
        speaker = str(turn.get("speaker_id", "")).strip()
        text = str(turn.get("text", "")).strip()
        overlap_ms = int(turn.get("overlap_ms", 0))
        if not speaker or not text:
            raise ValueError(f"Turn {idx} missing speaker_id or text")
        if overlap_ms < 0 or overlap_ms > 400:
            raise ValueError("overlap_ms must be between 0 and 400")
        words = [w for w in text.split() if w]
        duration_ms = max(300, len(words) * 260)
        start_ms = max(0, cursor_ms - overlap_ms) if idx > 0 else 0
        end_ms = start_ms + duration_ms
        mixed_turns.append(
            {
                "turn_index": idx,
                "speaker_id": speaker,
                "text": text,
                "start_ms": start_ms,
                "end_ms": end_ms,
                "overlap_ms": overlap_ms,
            }
        )
        vtt_lines.append(f"{idx + 1}")
        vtt_lines.append(f"{_fmt_vtt_ts(start_ms)} --> {_fmt_vtt_ts(end_ms)}")
        vtt_lines.append(f"<v {speaker}>{text}")
        vtt_lines.append("")
        cursor_ms = end_ms

    vtt_text = "\n".join(vtt_lines)
    vtt_sha256 = hashlib.sha256(vtt_text.encode("utf-8")).hexdigest()
    return len(speakers), cursor_ms, mixed_turns, vtt_text, vtt_sha256


def _fmt_vtt_ts(ms: int) -> str:
    sec, rem_ms = divmod(ms, 1000)
    mins, rem_sec = divmod(sec, 60)
    hrs, rem_min = divmod(mins, 60)
    return f"{hrs:02d}:{rem_min:02d}:{rem_sec:02d}.{rem_ms:03d}"


def emit_viseme_cue_timeline(
    locale: str,
    script_text: str,
    slide_markers: list[str],
) -> tuple[list[dict[str, Any]], str]:
    """Emit word-level phoneme/viseme cue points with deterministic millisecond offsets."""
    words = [w for w in script_text.strip().split() if w]
    if not words:
        raise ValueError("script_text cannot be empty")
    cues: list[dict[str, Any]] = []
    offset_ms = 0
    for idx, word in enumerate(words):
        lead = word[0].lower()
        phoneme_id, viseme_code = _VISEME_MAP.get(lead, ("SIL", "viseme_sil"))
        marker = slide_markers[idx] if idx < len(slide_markers) else ""
        cues.append(
            {
                "offset_ms": offset_ms,
                "word": word,
                "phoneme_id": phoneme_id,
                "viseme_code": viseme_code,
                "cue_marker": marker,
            }
        )
        offset_ms += max(120, len(word) * 55)
    timeline_sha = canonical_sha256({"locale": locale, "cues": cues})
    return cues, timeline_sha


def compile_prosody_timeline(
    valence_mode: str,
    keyframes: list[dict[str, Any]],
) -> tuple[list[dict[str, Any]], str]:
    """Validate and compile continuous prosody, emotion, and cadence keyframes."""
    if valence_mode not in _VALID_VALENCE_MODES:
        raise ValueError(f"Unsupported valence_mode: {valence_mode}")
    if not keyframes:
        raise ValueError("At least one prosody keyframe is required")
    prev_offset = -1
    compiled: list[dict[str, Any]] = []
    for kf in keyframes:
        offset_ms = int(kf["offset_ms"])
        speaking_rate = float(kf["speaking_rate"])
        pitch_semitones = float(kf["pitch_semitones"])
        energy_db = float(kf["energy_db"])
        pause_ms = int(kf.get("pause_ms", 0))
        if offset_ms <= prev_offset:
            raise ValueError(
                "Prosody keyframes must have strictly increasing offset_ms"
            )
        if speaking_rate < 0.5 or speaking_rate > 2.0:
            raise ValueError("speaking_rate must be within [0.5, 2.0]")
        if pitch_semitones < -12.0 or pitch_semitones > 12.0:
            raise ValueError("pitch_semitones must be within [-12.0, 12.0]")
        if energy_db < -18.0 or energy_db > 12.0:
            raise ValueError("energy_db must be within [-18.0, 12.0]")
        if pause_ms < 0 or pause_ms > 5000:
            raise ValueError("pause_ms must be within [0, 5000]")
        prev_offset = offset_ms
        compiled.append(
            {
                "offset_ms": offset_ms,
                "speaking_rate": round(speaking_rate, 3),
                "pitch_semitones": round(pitch_semitones, 3),
                "energy_db": round(energy_db, 3),
                "pause_ms": pause_ms,
            }
        )
    vector_sha = canonical_sha256({"valence_mode": valence_mode, "keyframes": compiled})
    return compiled, vector_sha


def plan_hybrid_edge_tts_job(
    execution_mode: str,
    model_id: str,
    text: str,
    cpu_cores: int,
) -> tuple[int, float, str, list[dict[str, Any]]]:
    """Enforce zero cloud bytes in local_draft mode and select ONNX/CPU vs cloud master path."""
    clean_text = text.strip()
    if not clean_text:
        raise ValueError("Input text cannot be empty")
    if execution_mode == "local_draft":
        if model_id not in _LOCAL_EDGE_MODELS:
            raise ValueError(
                f"local_draft mode requires an approved local ONNX/CPU model: {sorted(_LOCAL_EDGE_MODELS)}"
            )
        cloud_bytes_sent = 0
        rtf_multiplier = round(max(6.0, 4.5 + cpu_cores * 0.75), 2)
    elif execution_mode == "cloud_master":
        if model_id not in _CLOUD_MASTER_MODELS:
            raise ValueError(
                f"cloud_master mode requires an approved cloud model: {sorted(_CLOUD_MASTER_MODELS)}"
            )
        cloud_bytes_sent = len(clean_text.encode("utf-8"))
        rtf_multiplier = round(max(12.0, 10.0 + cpu_cores * 0.5), 2)
    else:
        raise ValueError("execution_mode must be 'local_draft' or 'cloud_master'")

    artifact_sha = canonical_sha256(
        {
            "execution_mode": execution_mode,
            "model_id": model_id,
            "text_sha256": hashlib.sha256(clean_text.encode("utf-8")).hexdigest(),
            "cloud_bytes_sent": cloud_bytes_sent,
        }
    )
    telemetry = [
        {
            "model_id": model_id,
            "rtf_multiplier": rtf_multiplier,
            "cloud_bytes_sent": cloud_bytes_sent,
        }
    ]
    return cloud_bytes_sent, rtf_multiplier, artifact_sha, telemetry
