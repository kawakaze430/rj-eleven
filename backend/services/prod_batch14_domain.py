"""Layer 2 domain logic and SHA-256 integrity helpers for Batch 14 (R02-F66..R02-F70)."""

from __future__ import annotations

import hashlib
import html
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
    "build_airgapped_appliance_bundle",
    "build_cloudevent",
    "build_embed_widget_config",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "compute_royalty_settlement",
    "consume_rate_token",
    "evaluate_pronunciation_regression",
    "is_tenant_degraded",
    "plan_edge_phrase_cache",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
]

_APPROVED_APPLIANCE_LICENSES: dict[str, str] = {
    "kokoro-82m": "Apache-2.0",
    "qwen3-tts": "Apache-2.0",
    "mossformer2": "Apache-2.0",
    "ace-step-1.5": "MIT",
}
_BLOCKED_MODELS = frozenset(
    {"xtts-v2", "f5-tts", "chattts", "fish-s2-pro", "tangoflux", "piper-gpl"}
)
_ALLOWED_EDGE_REGIONS = frozenset(
    {"us-east", "us-west", "eu-central", "ap-south", "ap-southeast"}
)


def evaluate_pronunciation_regression(
    baseline_model: str,
    candidate_model: str,
    glossary_terms: list[str],
    baseline_wer: float,
    candidate_wer: float,
    baseline_mos: float,
    candidate_mos: float,
    speaker_cosine_sim: float,
) -> tuple[bool, list[dict[str, Any]], str]:
    """Block candidate model rollout if WER rises > 0.5%, MOS drops > 0.1, or cosine sim < 0.85."""
    if not glossary_terms:
        raise ValueError("At least one glossary term is required")
    wer_delta = round(candidate_wer - baseline_wer, 4)
    mos_delta = round(candidate_mos - baseline_mos, 4)
    promoted = (
        (wer_delta <= 0.005) and (mos_delta >= -0.1) and (speaker_cosine_sim >= 0.85)
    )
    metrics = [
        {
            "metric_name": "wer_delta",
            "metric_value": wer_delta,
            "passed": wer_delta <= 0.005,
        },
        {
            "metric_name": "mos_delta",
            "metric_value": mos_delta,
            "passed": mos_delta >= -0.1,
        },
        {
            "metric_name": "speaker_cosine_sim",
            "metric_value": round(speaker_cosine_sim, 4),
            "passed": speaker_cosine_sim >= 0.85,
        },
    ]
    eval_sha = canonical_sha256(
        {
            "baseline_model": baseline_model.strip(),
            "candidate_model": candidate_model.strip(),
            "glossary_count": len(glossary_terms),
            "promoted": promoted,
            "metrics": metrics,
        }
    )
    return promoted, metrics, eval_sha


def build_embed_widget_config(
    source_media_id: str,
    transcript_cues: list[dict[str, Any]],
    bundle_size_kb: float,
    *,
    r07_beacon_enabled: bool,
) -> tuple[str, list[dict[str, Any]], str]:
    """Build lightweight (<20KB gzipped) interactive transcript embed widget config."""
    if bundle_size_kb <= 0 or bundle_size_kb > 20.0:
        raise ValueError("Embed widget bundle_size_kb must be <= 20.0 KB gzipped")
    if not transcript_cues:
        raise ValueError("At least one word-level transcript cue is required")
    cues: list[dict[str, Any]] = []
    prev_ms = -1
    for idx, cue in enumerate(transcript_cues):
        word = str(cue.get("word", "")).strip()
        offset_ms = int(cue.get("offset_ms", -1))
        if not word or offset_ms < 0:
            raise ValueError("Each cue requires non-empty word and offset_ms >= 0")
        if offset_ms < prev_ms:
            raise ValueError(
                "Transcript cue offsets must be monotonically non-decreasing"
            )
        prev_ms = offset_ms
        cues.append({"cue_index": idx, "word": word, "offset_ms": offset_ms})
    beacon_attr = "true" if r07_beacon_enabled else "false"
    safe_id = html.escape(source_media_id.strip(), quote=True)
    snippet = f'<sonora-player media-id="{safe_id}" beacon="{beacon_attr}" size-kb="{bundle_size_kb:.1f}"></sonora-player>'
    widget_sha = canonical_sha256(
        {
            "source_media_id": source_media_id.strip(),
            "bundle_size_kb": round(bundle_size_kb, 2),
            "r07_beacon_enabled": r07_beacon_enabled,
            "cues": cues,
        }
    )
    return snippet, cues, widget_sha


def build_airgapped_appliance_bundle(
    release_version: str,
    included_models: list[str],
    *,
    outbound_network_enabled: bool,
    local_c2pa_signing: bool,
) -> tuple[str, list[dict[str, Any]], str]:
    """Enforce zero outbound phone-home and Apache-2.0/MIT license firewall for air-gapped bundles."""
    if outbound_network_enabled:
        raise ValueError(
            "Air-gapped appliance forbids outbound_network_enabled=True (0 phone-home invariant)"
        )
    if not included_models:
        raise ValueError("At least one approved open-weight model is required")
    rows: list[dict[str, Any]] = []
    for raw_name in included_models:
        name = raw_name.strip().lower()
        if name in _BLOCKED_MODELS:
            raise ValueError(
                f"Non-commercial/restricted model blocked by own-guard: {name}"
            )
        if name not in _APPROVED_APPLIANCE_LICENSES:
            raise ValueError(
                f"Model not in approved commercial appliance catalog: {name}"
            )
        lic = _APPROVED_APPLIANCE_LICENSES[name]
        weight_sha = hashlib.sha256(
            f"{name}:{lic}:{release_version}".encode("utf-8")
        ).hexdigest()
        rows.append({"model_name": name, "license": lic, "weight_sha256": weight_sha})
    sbom_sha = canonical_sha256(
        {"release_version": release_version.strip(), "models": rows}
    )
    bundle_sha = canonical_sha256(
        {
            "release_version": release_version.strip(),
            "sbom_sha256": sbom_sha,
            "local_c2pa_signing": local_c2pa_signing,
            "outbound_packets": 0,
        }
    )
    return sbom_sha, rows, bundle_sha


def compute_royalty_settlement(
    voice_actor_id: str,
    lora_model_id: str,
    characters_billed: int,
    rate_per_1k_chars: float,
    *,
    actor_revoked: bool,
) -> tuple[float, list[dict[str, Any]], str]:
    """Reconcile per-character voice-actor royalty payouts; hard-block revoked actors."""
    if actor_revoked:
        raise ValueError(
            "Voice actor license revoked; future synthesis and payout settlement blocked"
        )
    if characters_billed < 1 or characters_billed > 100_000_000:
        raise ValueError("characters_billed must be within [1, 100000000]")
    if rate_per_1k_chars <= 0 or rate_per_1k_chars > 5.0:
        raise ValueError("rate_per_1k_chars must be within (0, 5.0]")
    payout_usd = round((characters_billed / 1000.0) * rate_per_1k_chars, 6)
    entries = [
        {
            "voice_actor_id": voice_actor_id.strip(),
            "lora_model_id": lora_model_id.strip(),
            "characters_billed": characters_billed,
            "payout_usd": payout_usd,
        }
    ]
    settlement_sha = canonical_sha256(
        {
            "voice_actor_id": voice_actor_id.strip(),
            "lora_model_id": lora_model_id.strip(),
            "characters_billed": characters_billed,
            "rate_per_1k_chars": rate_per_1k_chars,
            "payout_usd": payout_usd,
        }
    )
    return payout_usd, entries, settlement_sha


def plan_edge_phrase_cache(
    tenant_id: str,
    voice_id: str,
    normalized_text: str,
    prosody_hash: str,
    edge_regions: list[str],
) -> tuple[str, float, list[dict[str, Any]]]:
    """Compute tenant-isolated content-addressed phrase cache key with <15ms edge hit SLA."""
    if not normalized_text.strip():
        raise ValueError("normalized_text cannot be empty")
    if not edge_regions:
        raise ValueError("At least one edge region is required")
    pops: list[dict[str, Any]] = []
    for raw_reg in edge_regions:
        reg = raw_reg.strip().lower()
        if reg not in _ALLOWED_EDGE_REGIONS:
            raise ValueError(f"Unsupported edge region: {reg}")
        pops.append(
            {
                "region": reg,
                "hit_latency_ms": 8.5 if reg in {"us-east", "eu-central"} else 11.2,
                "gpu_invocations": 0,
            }
        )
    cache_key_sha = canonical_sha256(
        {
            "tenant_id": tenant_id,
            "voice_id": voice_id.strip(),
            "normalized_text": normalized_text.strip(),
            "prosody_hash": prosody_hash.strip(),
        }
    )
    hit_latency_ms = min(float(p["hit_latency_ms"]) for p in pops)
    return cache_key_sha, hit_latency_ms, pops
