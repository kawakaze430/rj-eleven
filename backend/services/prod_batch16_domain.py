"""Layer 2 domain logic, DAG cycle rejection (Kahn), and SHA-256 helpers for Batch 16 (R02-F76..R02-F80)."""

from __future__ import annotations

from collections import deque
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
    "build_cloudevent",
    "build_ses2_fallback_envelope",
    "canonical_sha256",
    "compute_audit_checksum",
    "consume_rate_token",
    "evaluate_model_strategy",
    "execute_voicestudio_mcp_call",
    "is_tenant_degraded",
    "plan_autonomous_nl_execution",
    "plan_cross_lingual_accent_dub",
    "plan_singing_vocal_harmony",
    "record_tenant_pool_failure",
    "reset_resilience_state",
    "set_tenant_degraded",
]

_ALLOWED_ACCENT_MODES = frozenset({"preserve", "native"})
_ALLOWED_MCP_TOOLS = frozenset(
    {
        "synthesize_speech",
        "verify_voice_consent_token",
        "dub_media_track",
        "render_audiobook_chapter",
        "validate_audio_qc",
    }
)
_ALLOWED_KEYS = frozenset(
    {"C", "D", "E", "F", "G", "A", "B", "Am", "Dm", "Em", "Fm", "Gm"}
)
_STRATEGY_TIERS: dict[str, dict[str, Any]] = {
    "low_cost_cpu_8gb": {
        "models": ["kokoro-82m", "mossformer2", "ace-step-1.5-2b"],
        "cost_per_min_usd": 0.0008,
        "gross_margin_pct": 96.0,
    },
    "balanced_24gb": {
        "models": [
            "kokoro-82m",
            "qwen3-tts-1.7b",
            "mossformer2",
            "htdemucs",
            "ace-step-1.5-2b",
        ],
        "cost_per_min_usd": 0.0035,
        "gross_margin_pct": 93.0,
    },
    "max_quality_48gb": {
        "models": [
            "qwen3-tts-1.7b",
            "orpheus-3b",
            "dia-1.6b",
            "mossformer2",
            "htdemucs",
            "ace-step-1.5-4b",
        ],
        "cost_per_min_usd": 0.0072,
        "gross_margin_pct": 89.5,
    },
}
_BLOCKED_STRATEGY_MODELS = frozenset(
    {"xtts-v2", "f5-tts", "chattts", "fish-s2-pro", "tangoflux", "piper-gpl"}
)


def plan_cross_lingual_accent_dub(
    source_lang: str,
    target_lang: str,
    accent_mode: str,
    speaker_sim: float,
    script_text: str,
) -> tuple[list[dict[str, Any]], str]:
    """Plan accent-retaining vs accent-neutralized cross-lingual dubbing (speaker_sim >= 0.85)."""
    if accent_mode not in _ALLOWED_ACCENT_MODES:
        raise ValueError(f"Unsupported accent_mode: {accent_mode}")
    if source_lang.strip().lower() == target_lang.strip().lower():
        raise ValueError("source_lang and target_lang must differ")
    if speaker_sim < 0.85 or speaker_sim > 1.0:
        raise ValueError("speaker_sim must be >= 0.85")
    if not script_text.strip():
        raise ValueError("script_text cannot be empty")
    phoneme_weight = 0.25 if accent_mode == "preserve" else 0.92
    profiles = [
        {
            "accent_mode": accent_mode,
            "phoneme_adaptation_weight": phoneme_weight,
            "speaker_sim": round(speaker_sim, 4),
        }
    ]
    dub_sha = canonical_sha256(
        {
            "source_lang": source_lang.strip().lower(),
            "target_lang": target_lang.strip().lower(),
            "accent_mode": accent_mode,
            "profiles": profiles,
        }
    )
    return profiles, dub_sha


def execute_voicestudio_mcp_call(
    tool_name: str,
    r22_scope: str,
    char_budget_limit: int,
    requested_chars: int,
    *,
    consent_token_verified: bool,
) -> tuple[list[dict[str, Any]], str]:
    """Validate typed R22-scoped voicestudio-mcp tool calls with consent and budget enforcement."""
    if tool_name not in _ALLOWED_MCP_TOOLS:
        raise ValueError(f"Unsupported MCP tool: {tool_name}")
    if not r22_scope.startswith("r22:"):
        raise ValueError("r22_scope must be a valid R22 tuple prefix (r22:...)")
    if (
        tool_name in {"synthesize_speech", "dub_media_track"}
        and not consent_token_verified
    ):
        raise ValueError(
            "Hard-blocked: unconsented voice synthesis/dubbing rejected by voicestudio-mcp"
        )
    if requested_chars < 1 or requested_chars > char_budget_limit:
        raise ValueError("requested_chars exceeds MCP token char_budget_limit")
    invocations = [
        {
            "tool_name": tool_name,
            "r22_scope": r22_scope.strip(),
            "requested_chars": requested_chars,
            "consent_verified": consent_token_verified,
        }
    ]
    mcp_sha = canonical_sha256(
        {"invocations": invocations, "char_budget_limit": char_budget_limit}
    )
    return invocations, mcp_sha


def plan_singing_vocal_harmony(
    lyrics: str,
    bpm: int,
    musical_key: str,
    harmony_voices: int,
    adherence_score: float,
) -> tuple[list[dict[str, Any]], str]:
    """Plan lyric-aligned singing/jingle synthesis with isolated vocal + instrumental stems."""
    if not lyrics.strip():
        raise ValueError("lyrics cannot be empty")
    if bpm < 50 or bpm > 220:
        raise ValueError("bpm must be within [50, 220]")
    if musical_key not in _ALLOWED_KEYS:
        raise ValueError(f"Unsupported musical_key: {musical_key}")
    if harmony_voices < 1 or harmony_voices > 4:
        raise ValueError("harmony_voices must be within [1, 4]")
    if adherence_score < 0.90 or adherence_score > 1.0:
        raise ValueError("Tempo/key adherence_score must be >= 0.90")
    stems = [
        {
            "stem_role": "lead_vocal",
            "bpm": bpm,
            "musical_key": musical_key,
            "adherence_score": round(adherence_score, 4),
        },
        {
            "stem_role": "instrumental_bgm",
            "bpm": bpm,
            "musical_key": musical_key,
            "adherence_score": round(adherence_score, 4),
        },
    ]
    for h in range(1, harmony_voices):
        stems.append(
            {
                "stem_role": f"harmony_{h}",
                "bpm": bpm,
                "musical_key": musical_key,
                "adherence_score": round(adherence_score, 4),
            }
        )
    sing_sha = canonical_sha256({"lyrics_len": len(lyrics.strip()), "stems": stems})
    return stems, sing_sha


def evaluate_model_strategy(
    tier_name: str,
    requested_models: list[str],
    commercial_price_per_min: float,
) -> tuple[float, float, list[dict[str, Any]], str]:
    """Validate commercial Apache-2.0/MIT open-weight stack and compute gross margin (88%-96%)."""
    if tier_name not in _STRATEGY_TIERS:
        raise ValueError(f"Unsupported strategy tier_name: {tier_name}")
    if commercial_price_per_min < 0.02 or commercial_price_per_min > 1.0:
        raise ValueError("commercial_price_per_min must be within [0.02, 1.0]")
    for raw in requested_models:
        if raw.strip().lower() in _BLOCKED_STRATEGY_MODELS:
            raise ValueError(
                f"Restricted non-commercial weight blocked in strategy: {raw}"
            )
    spec = _STRATEGY_TIERS[tier_name]
    cost = float(spec["cost_per_min_usd"])
    margin = round(
        ((commercial_price_per_min - cost) / commercial_price_per_min) * 100.0, 2
    )
    models = [
        {
            "model_name": m,
            "license": "MIT"
            if m.startswith(("ace-step", "htdemucs"))
            else "Apache-2.0",
            "tier": tier_name,
        }
        for m in spec["models"]
    ]
    strat_sha = canonical_sha256(
        {
            "tier_name": tier_name,
            "cost_per_min_usd": cost,
            "margin_pct": margin,
            "models": models,
        }
    )
    return cost, margin, models, strat_sha


def plan_autonomous_nl_execution(
    nl_goal: str,
    steps: list[dict[str, Any]],
    max_wer_retries: int,
    cost_cap_usd: float,
    *,
    hitl_consent_approved: bool,
) -> tuple[list[str], list[dict[str, Any]], str]:
    """Validate autonomous NL audio workflow DAG using Kahn's topological sort (rejects cycles)."""
    if not nl_goal.strip():
        raise ValueError("nl_goal cannot be empty")
    if not hitl_consent_approved:
        raise ValueError(
            "HITL biometric consent gate must be approved before autonomous execution"
        )
    if max_wer_retries < 0 or max_wer_retries > 3:
        raise ValueError("max_wer_retries must be within [0, 3]")
    if cost_cap_usd <= 0.0 or cost_cap_usd > 500.0:
        raise ValueError("cost_cap_usd must be within (0, 500.0]")
    if not steps:
        raise ValueError("At least one workflow step is required")

    step_ids = [str(s["step_id"]).strip() for s in steps]
    if len(step_ids) != len(set(step_ids)):
        raise ValueError("Duplicate step_id in workflow DAG")

    in_degree: dict[str, int] = {sid: 0 for sid in step_ids}
    adj: dict[str, list[str]] = {sid: [] for sid in step_ids}
    for s in steps:
        sid = str(s["step_id"]).strip()
        for dep in s.get("depends_on", []):
            dep_id = str(dep).strip()
            if dep_id not in in_degree:
                raise ValueError(f"Unknown dependency {dep_id} for step {sid}")
            adj[dep_id].append(sid)
            in_degree[sid] += 1

    queue: deque[str] = deque(sorted(sid for sid, deg in in_degree.items() if deg == 0))
    topo_order: list[str] = []
    while queue:
        cur = queue.popleft()
        topo_order.append(cur)
        for nxt in sorted(adj[cur]):
            in_degree[nxt] -= 1
            if in_degree[nxt] == 0:
                queue.append(nxt)

    if len(topo_order) != len(step_ids):
        raise ValueError(
            "Workflow DAG contains a dependency cycle (rejected by Kahn topological sort)"
        )

    step_map = {str(s["step_id"]).strip(): s for s in steps}
    ordered_rows: list[dict[str, Any]] = []
    for idx, sid in enumerate(topo_order):
        s = step_map[sid]
        ordered_rows.append(
            {
                "exec_order": idx + 1,
                "step_id": sid,
                "mode": str(s.get("mode", "deterministic")),
                "tool_name": str(s.get("tool_name", "synthesize_speech")),
            }
        )
    exec_sha = canonical_sha256(
        {
            "nl_goal": nl_goal.strip(),
            "topo_order": topo_order,
            "max_wer_retries": max_wer_retries,
            "cost_cap_usd": round(cost_cap_usd, 2),
        }
    )
    return topo_order, ordered_rows, exec_sha
