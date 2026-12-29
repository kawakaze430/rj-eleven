"""SQLite feature records and child mappings for R02 batch 13."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH13_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_ssml_autotags_f61 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tag_count INTEGER NOT NULL DEFAULT 0,
    mos_delta REAL NOT NULL DEFAULT 0.0,
    ssml_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f61_tenant_active
    ON rj_eleven_ssml_autotags_f61 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_ssml_tag_spans_f61 (
    span_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    span_index INTEGER NOT NULL,
    tag_type TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ssml_autotags_f61(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_tiered_routes_f62 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    selected_pool TEXT NOT NULL,
    estimated_cost_usd REAL NOT NULL DEFAULT 0.0,
    projected_ttfa_ms INTEGER NOT NULL DEFAULT 0,
    gross_margin_pct REAL NOT NULL DEFAULT 0.0,
    route_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f62_tenant_active
    ON rj_eleven_tiered_routes_f62 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_tiered_route_legs_f62 (
    leg_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    leg_order INTEGER NOT NULL,
    pool_name TEXT NOT NULL,
    model_id TEXT NOT NULL,
    estimated_cost_usd REAL NOT NULL,
    projected_ttfa_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_tiered_routes_f62(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_spatial_mixes_f63 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    spatial_format TEXT NOT NULL,
    stem_count INTEGER NOT NULL DEFAULT 0,
    render_eta_sec REAL NOT NULL DEFAULT 0.0,
    mix_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f63_tenant_active
    ON rj_eleven_spatial_mixes_f63 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_spatial_stems_f63 (
    stem_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stem_id TEXT NOT NULL,
    stem_type TEXT NOT NULL,
    pan REAL NOT NULL,
    ducking_db REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_spatial_mixes_f63(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_advisory_packs_f64 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    dialect_count INTEGER NOT NULL DEFAULT 0,
    slow_cadence_rate REAL NOT NULL DEFAULT 0.85,
    pack_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f64_tenant_active
    ON rj_eleven_advisory_packs_f64 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_advisory_dialects_f64 (
    dialect_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    dialect_code TEXT NOT NULL,
    codecs TEXT NOT NULL,
    back_translation_fidelity REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_advisory_packs_f64(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_interpreter_sessions_f65 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    total_lag_ms INTEGER NOT NULL DEFAULT 0,
    preserve_timbre INTEGER NOT NULL DEFAULT 1,
    relay_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f65_tenant_active
    ON rj_eleven_interpreter_sessions_f65 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_interpreter_hops_f65 (
    hop_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    hop_order INTEGER NOT NULL,
    stage TEXT NOT NULL,
    latency_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_interpreter_sessions_f65(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f61_children_record ON rj_eleven_ssml_tag_spans_f61 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f62_children_record ON rj_eleven_tiered_route_legs_f62 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f63_children_record ON rj_eleven_spatial_stems_f63 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f64_children_record ON rj_eleven_advisory_dialects_f64 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f65_children_record ON rj_eleven_interpreter_hops_f65 (tenant_id, record_id);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F61": (
        "rj_eleven_ssml_autotags_f61",
        "rj_eleven_ssml_tag_spans_f61",
        ("tag_count", "mos_delta", "ssml_sha256"),
    ),
    "R02-F62": (
        "rj_eleven_tiered_routes_f62",
        "rj_eleven_tiered_route_legs_f62",
        (
            "selected_pool",
            "estimated_cost_usd",
            "projected_ttfa_ms",
            "gross_margin_pct",
            "route_sha256",
        ),
    ),
    "R02-F63": (
        "rj_eleven_spatial_mixes_f63",
        "rj_eleven_spatial_stems_f63",
        ("spatial_format", "stem_count", "render_eta_sec", "mix_sha256"),
    ),
    "R02-F64": (
        "rj_eleven_advisory_packs_f64",
        "rj_eleven_advisory_dialects_f64",
        ("dialect_count", "slow_cadence_rate", "pack_sha256"),
    ),
    "R02-F65": (
        "rj_eleven_interpreter_sessions_f65",
        "rj_eleven_interpreter_hops_f65",
        ("total_lag_ms", "preserve_timbre", "relay_sha256"),
    ),
}


def init_batch13_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH13_SCHEMA_SQL, conn)


class SqliteBatch13Repository(FeatureRepository):
    specs = _TABLE_CONFIG
    schema = BATCH13_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _prepare_insert(self, conn, tenant_id, payload, extras, rows, degraded):
        super()._prepare_insert(conn, tenant_id, payload, extras, rows, degraded)
        if self.feature_id == "R02-F62" and degraded:
            from services.prod_batch13_domain import plan_tiered_audio_route

            pool, cost, ttfa, margin, legs, digest = plan_tiered_audio_route(
                payload["workload_type"],
                payload["char_count"],
                0,
                False,
                False,
                140,
                degraded=True,
            )
            payload.update(selected_pool=pool, legs=legs)
            extras.update(
                selected_pool=pool,
                estimated_cost_usd=cost,
                projected_ttfa_ms=ttfa,
                gross_margin_pct=margin,
                route_sha256=digest,
            )
            rows[:] = legs

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F61":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_ssml_tag_spans_f61
                        (span_row_id, record_id, tenant_id, span_index, tag_type, tag_value, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"span_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["span_index"]),
                        str(ch["tag_type"]),
                        str(ch["tag_value"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F62":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_tiered_route_legs_f62
                        (leg_row_id, record_id, tenant_id, leg_order, pool_name, model_id, estimated_cost_usd, projected_ttfa_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"leg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["leg_order"]),
                        str(ch["pool_name"]),
                        str(ch["model_id"]),
                        float(ch["estimated_cost_usd"]),
                        int(ch["projected_ttfa_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F63":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_spatial_stems_f63
                        (stem_row_id, record_id, tenant_id, stem_id, stem_type, pan, ducking_db, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"stm_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["stem_id"]),
                        str(ch["stem_type"]),
                        float(ch["pan"]),
                        float(ch["ducking_db"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F64":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_advisory_dialects_f64
                        (dialect_row_id, record_id, tenant_id, dialect_code, codecs, back_translation_fidelity, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"dlg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["dialect_code"]),
                        str(ch["codecs"]),
                        float(ch["back_translation_fidelity"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F65":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_interpreter_hops_f65
                        (hop_row_id, record_id, tenant_id, hop_order, stage, latency_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"hop_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["hop_order"]),
                        str(ch["stage"]),
                        int(ch["latency_ms"]),
                        now,
                    ),
                )
