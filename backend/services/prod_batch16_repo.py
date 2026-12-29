"""SQLite feature records and child mappings for R02 batch 16."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH16_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_accent_dubs_f76 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    accent_mode TEXT NOT NULL,
    speaker_sim REAL NOT NULL DEFAULT 0.0,
    dub_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f76_tenant_active
    ON rj_eleven_accent_dubs_f76 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_accent_profiles_f76 (
    profile_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    accent_mode TEXT NOT NULL,
    phoneme_adaptation_weight REAL NOT NULL,
    speaker_sim REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_accent_dubs_f76(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_mcp_calls_f77 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    requested_chars INTEGER NOT NULL DEFAULT 0,
    mcp_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f77_tenant_active
    ON rj_eleven_mcp_calls_f77 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_mcp_invocations_f77 (
    inv_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    r22_scope TEXT NOT NULL,
    requested_chars INTEGER NOT NULL,
    consent_verified INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_mcp_calls_f77(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_singing_jobs_f78 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bpm INTEGER NOT NULL DEFAULT 120,
    stem_count INTEGER NOT NULL DEFAULT 0,
    sing_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f78_tenant_active
    ON rj_eleven_singing_jobs_f78 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_singing_stems_f78 (
    stem_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stem_role TEXT NOT NULL,
    bpm INTEGER NOT NULL,
    musical_key TEXT NOT NULL,
    adherence_score REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_singing_jobs_f78(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_model_strategies_f79 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tier_name TEXT NOT NULL,
    cost_per_min_usd REAL NOT NULL DEFAULT 0.0,
    gross_margin_pct REAL NOT NULL DEFAULT 0.0,
    strat_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f79_tenant_active
    ON rj_eleven_model_strategies_f79 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_strategy_models_f79 (
    model_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    license TEXT NOT NULL,
    tier TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_model_strategies_f79(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_nl_executions_f80 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    step_count INTEGER NOT NULL DEFAULT 0,
    cost_cap_usd REAL NOT NULL DEFAULT 0.0,
    exec_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f80_tenant_active
    ON rj_eleven_nl_executions_f80 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_nl_execution_steps_f80 (
    step_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    exec_order INTEGER NOT NULL,
    step_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_nl_executions_f80(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f76_children_record ON rj_eleven_accent_profiles_f76 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f77_children_record ON rj_eleven_mcp_invocations_f77 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f78_children_record ON rj_eleven_singing_stems_f78 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f79_children_record ON rj_eleven_strategy_models_f79 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f80_children_record ON rj_eleven_nl_execution_steps_f80 (tenant_id, record_id);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F76": (
        "rj_eleven_accent_dubs_f76",
        "rj_eleven_accent_profiles_f76",
        ("accent_mode", "speaker_sim", "dub_sha256"),
    ),
    "R02-F77": (
        "rj_eleven_mcp_calls_f77",
        "rj_eleven_mcp_invocations_f77",
        ("tool_name", "requested_chars", "mcp_sha256"),
    ),
    "R02-F78": (
        "rj_eleven_singing_jobs_f78",
        "rj_eleven_singing_stems_f78",
        ("bpm", "stem_count", "sing_sha256"),
    ),
    "R02-F79": (
        "rj_eleven_model_strategies_f79",
        "rj_eleven_strategy_models_f79",
        ("tier_name", "cost_per_min_usd", "gross_margin_pct", "strat_sha256"),
    ),
    "R02-F80": (
        "rj_eleven_nl_executions_f80",
        "rj_eleven_nl_execution_steps_f80",
        ("step_count", "cost_cap_usd", "exec_sha256"),
    ),
}


def init_batch16_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH16_SCHEMA_SQL, conn)


class SqliteBatch16Repository(FeatureRepository):
    specs = _TABLE_CONFIG
    schema = BATCH16_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F76":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_accent_profiles_f76
                        (profile_row_id, record_id, tenant_id, accent_mode, phoneme_adaptation_weight, speaker_sim, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"acc_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["accent_mode"]),
                        float(ch["phoneme_adaptation_weight"]),
                        float(ch["speaker_sim"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F77":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_mcp_invocations_f77
                        (inv_row_id, record_id, tenant_id, tool_name, r22_scope, requested_chars, consent_verified, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mcp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["tool_name"]),
                        str(ch["r22_scope"]),
                        int(ch["requested_chars"]),
                        1 if ch["consent_verified"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F78":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_singing_stems_f78
                        (stem_row_id, record_id, tenant_id, stem_role, bpm, musical_key, adherence_score, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"sng_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["stem_role"]),
                        int(ch["bpm"]),
                        str(ch["musical_key"]),
                        float(ch["adherence_score"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F79":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_strategy_models_f79
                        (model_row_id, record_id, tenant_id, model_name, license, tier, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"str_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["model_name"]),
                        str(ch["license"]),
                        str(ch["tier"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F80":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_nl_execution_steps_f80
                        (step_row_id, record_id, tenant_id, exec_order, step_id, mode, tool_name, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"stp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["exec_order"]),
                        str(ch["step_id"]),
                        str(ch["mode"]),
                        str(ch["tool_name"]),
                        now,
                    ),
                )
