"""Durable Studio admission state and event history. Backfill missing child indexes."""

from alembic import op

revision = "0037_prod_state"
down_revision = "0036_prod_batch16_f76_f80"
branch_labels = None
depends_on = None

_SCHEMA = """
CREATE TABLE IF NOT EXISTS prod_seen_mutations (
    tenant_id TEXT NOT NULL, mutation_id TEXT NOT NULL, PRIMARY KEY (tenant_id, mutation_id)
);
CREATE TABLE IF NOT EXISTS prod_degraded_tenants (
    tenant_id TEXT PRIMARY KEY, forced INTEGER NOT NULL CHECK (forced IN (0,1)),
    open_until REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS prod_pool_failures (
    tenant_id TEXT NOT NULL, occurred_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prod_pool_window ON prod_pool_failures(tenant_id, occurred_at);
CREATE TABLE IF NOT EXISTS prod_rate_buckets (
    tenant_id TEXT NOT NULL, feature_id TEXT NOT NULL, tokens REAL NOT NULL CHECK (tokens >= 0),
    updated_at REAL NOT NULL, PRIMARY KEY (tenant_id, feature_id)
);
CREATE TABLE IF NOT EXISTS prod_record_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL, feature_id TEXT NOT NULL, record_id TEXT NOT NULL,
    version INTEGER NOT NULL, status TEXT NOT NULL, occurred_at TEXT NOT NULL,
    checksum TEXT NOT NULL, previous TEXT NOT NULL,
    UNIQUE (tenant_id, feature_id, record_id, version)
);
"""
_CHILDREN = (
    "rj_eleven_c2pa_assertions_f46",
    "rj_eleven_dialogue_turns_f47",
    "rj_eleven_viseme_points_f48",
    "rj_eleven_prosody_keyframes_f49",
    "rj_eleven_edge_runtime_telemetry_f50",
    "rj_eleven_iso_dubbing_segments_f51",
    "rj_eleven_restoration_stages_f52",
    "rj_eleven_mastering_checks_f53",
    "rj_eleven_bgm_stems_f54",
    "rj_eleven_telephony_frames_f55",
    "rj_eleven_antidrift_chunks_f56",
    "rj_eleven_brand_lora_epochs_f57",
    "rj_eleven_voice_vault_envelopes_f58",
    "rj_eleven_s2s_metrics_f59",
    "rj_eleven_meeting_recap_tracks_f60",
    "rj_eleven_ssml_tag_spans_f61",
    "rj_eleven_tiered_route_legs_f62",
    "rj_eleven_spatial_stems_f63",
    "rj_eleven_advisory_dialects_f64",
    "rj_eleven_interpreter_hops_f65",
    "rj_eleven_eval_metrics_f66",
    "rj_eleven_embed_cues_f67",
    "rj_eleven_appliance_models_f68",
    "rj_eleven_royalty_entries_f69",
    "rj_eleven_edge_cache_pops_f70",
    "rj_eleven_subtitle_cues_f71",
    "rj_eleven_room_tone_bands_f72",
    "rj_eleven_prosody_shifts_f73",
    "rj_eleven_ownguard_entries_f74",
    "rj_eleven_audiobook_chapters_f75",
    "rj_eleven_accent_profiles_f76",
    "rj_eleven_mcp_invocations_f77",
    "rj_eleven_singing_stems_f78",
    "rj_eleven_strategy_models_f79",
    "rj_eleven_nl_execution_steps_f80",
)


def upgrade() -> None:
    for statement in _SCHEMA.split(";"):
        if statement.strip():
            op.execute(statement)
    op.execute(
        "INSERT OR IGNORE INTO prod_seen_mutations SELECT tenant_id, mutation_id FROM rj_eleven_pwa_mutations_f34"
    )
    for table in _CHILDREN:
        op.create_index(
            f"idx_{table[-3:]}_children_record",
            table,
            ["tenant_id", "record_id"],
            if_not_exists=True,
        )


def downgrade() -> None:
    for table in _CHILDREN:
        op.drop_index(
            f"idx_{table[-3:]}_children_record", table_name=table, if_exists=True
        )
    for table in (
        "prod_seen_mutations",
        "prod_record_events",
        "prod_rate_buckets",
        "prod_pool_failures",
        "prod_degraded_tenants",
    ):
        op.drop_table(table)
