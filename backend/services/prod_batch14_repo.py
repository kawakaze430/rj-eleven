"""SQLite feature records and child mappings for R02 batch 14."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH14_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_eval_runs_f66 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    promoted INTEGER NOT NULL DEFAULT 0,
    eval_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f66_tenant_active
    ON rj_eleven_eval_runs_f66 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_eval_metrics_f66 (
    metric_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    metric_value REAL NOT NULL,
    passed INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_eval_runs_f66(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_embed_widgets_f67 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bundle_size_kb REAL NOT NULL DEFAULT 0.0,
    cue_count INTEGER NOT NULL DEFAULT 0,
    widget_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f67_tenant_active
    ON rj_eleven_embed_widgets_f67 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_embed_cues_f67 (
    cue_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    cue_index INTEGER NOT NULL,
    word TEXT NOT NULL,
    offset_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_embed_widgets_f67(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_appliance_bundles_f68 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    model_count INTEGER NOT NULL DEFAULT 0,
    sbom_sha256 TEXT NOT NULL,
    bundle_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f68_tenant_active
    ON rj_eleven_appliance_bundles_f68 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_appliance_models_f68 (
    model_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    license TEXT NOT NULL,
    weight_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_appliance_bundles_f68(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_royalty_settlements_f69 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    payout_usd REAL NOT NULL DEFAULT 0.0,
    settlement_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f69_tenant_active
    ON rj_eleven_royalty_settlements_f69 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_royalty_entries_f69 (
    entry_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    voice_actor_id TEXT NOT NULL,
    lora_model_id TEXT NOT NULL,
    characters_billed INTEGER NOT NULL,
    payout_usd REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_royalty_settlements_f69(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_entries_f70 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    cache_key_sha256 TEXT NOT NULL,
    hit_latency_ms REAL NOT NULL DEFAULT 0.0,
    pop_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f70_tenant_active
    ON rj_eleven_edge_cache_entries_f70 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_pops_f70 (
    pop_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    region TEXT NOT NULL,
    hit_latency_ms REAL NOT NULL,
    gpu_invocations INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_edge_cache_entries_f70(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f66_children_record ON rj_eleven_eval_metrics_f66 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f67_children_record ON rj_eleven_embed_cues_f67 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f68_children_record ON rj_eleven_appliance_models_f68 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f69_children_record ON rj_eleven_royalty_entries_f69 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f70_children_record ON rj_eleven_edge_cache_pops_f70 (tenant_id, record_id);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F66": (
        "rj_eleven_eval_runs_f66",
        "rj_eleven_eval_metrics_f66",
        ("promoted", "eval_sha256"),
    ),
    "R02-F67": (
        "rj_eleven_embed_widgets_f67",
        "rj_eleven_embed_cues_f67",
        ("bundle_size_kb", "cue_count", "widget_sha256"),
    ),
    "R02-F68": (
        "rj_eleven_appliance_bundles_f68",
        "rj_eleven_appliance_models_f68",
        ("model_count", "sbom_sha256", "bundle_sha256"),
    ),
    "R02-F69": (
        "rj_eleven_royalty_settlements_f69",
        "rj_eleven_royalty_entries_f69",
        ("payout_usd", "settlement_sha256"),
    ),
    "R02-F70": (
        "rj_eleven_edge_cache_entries_f70",
        "rj_eleven_edge_cache_pops_f70",
        ("cache_key_sha256", "hit_latency_ms", "pop_count"),
    ),
}


def init_batch14_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH14_SCHEMA_SQL, conn)


class SqliteBatch14Repository(FeatureRepository):
    specs = _TABLE_CONFIG
    schema = BATCH14_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F66":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_eval_metrics_f66
                        (metric_row_id, record_id, tenant_id, metric_name, metric_value, passed, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"met_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["metric_name"]),
                        float(ch["metric_value"]),
                        1 if ch["passed"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F67":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_embed_cues_f67
                        (cue_row_id, record_id, tenant_id, cue_index, word, offset_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"cue_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["cue_index"]),
                        str(ch["word"]),
                        int(ch["offset_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F68":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_appliance_models_f68
                        (model_row_id, record_id, tenant_id, model_name, license, weight_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mdl_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["model_name"]),
                        str(ch["license"]),
                        str(ch["weight_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F69":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_royalty_entries_f69
                        (entry_row_id, record_id, tenant_id, voice_actor_id, lora_model_id, characters_billed, payout_usd, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"roy_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["voice_actor_id"]),
                        str(ch["lora_model_id"]),
                        int(ch["characters_billed"]),
                        float(ch["payout_usd"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F70":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_edge_cache_pops_f70
                        (pop_row_id, record_id, tenant_id, region, hit_latency_ms, gpu_invocations, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"pop_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["region"]),
                        float(ch["hit_latency_ms"]),
                        int(ch["gpu_invocations"]),
                        now,
                    ),
                )
