"""SQLite feature records and child mappings for R02 batch 5."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH5_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_perf_benchmark_runs_f21 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    baseline_p95_ms REAL NOT NULL DEFAULT 0.0,
    optimized_p95_ms REAL NOT NULL DEFAULT 0.0,
    reduction_pct REAL NOT NULL DEFAULT 0.0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f21_tenant_active
    ON rj_eleven_perf_benchmark_runs_f21 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_entries_f21 (
    entry_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    cache_key TEXT NOT NULL,
    coalesced_hits INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_perf_benchmark_runs_f21(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_collab_crdt_snapshots_f22 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    room_id TEXT NOT NULL,
    state_vector_sha256 TEXT NOT NULL,
    editor_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f22_tenant_active
    ON rj_eleven_collab_crdt_snapshots_f22 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_collab_presence_f22 (
    presence_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    client_id TEXT NOT NULL,
    clock INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_collab_crdt_snapshots_f22(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_report_schedules_f23 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    dashboard_id TEXT NOT NULL,
    embed_token_sha256 TEXT NOT NULL,
    expires_at_epoch INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f23_tenant_active
    ON rj_eleven_report_schedules_f23 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_bi_widgets_f23 (
    widget_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    widget_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_report_schedules_f23(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_document_export_jobs_f24 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    template_name TEXT NOT NULL,
    artifact_sha256 TEXT NOT NULL,
    page_count INTEGER NOT NULL DEFAULT 1,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f24_tenant_active
    ON rj_eleven_document_export_jobs_f24 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_document_sections_f24 (
    section_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    heading TEXT NOT NULL,
    content_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_document_export_jobs_f24(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_experiment_assignments_f25 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    flag_key TEXT NOT NULL,
    bucket_bps INTEGER NOT NULL DEFAULT 0,
    variant TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f25_tenant_active
    ON rj_eleven_experiment_assignments_f25 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_flag_evaluations_f25 (
    eval_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    subject_key TEXT NOT NULL,
    variant TEXT NOT NULL,
    bucket_bps INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_experiment_assignments_f25(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f21_cache_record ON rj_eleven_edge_cache_entries_f21 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f22_presence_record ON rj_eleven_collab_presence_f22 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f23_widgets_record ON rj_eleven_bi_widgets_f23 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f24_sections_record ON rj_eleven_document_sections_f24 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f25_evals_record ON rj_eleven_flag_evaluations_f25 (tenant_id, record_id);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F21": (
        "rj_eleven_perf_benchmark_runs_f21",
        "rj_eleven_edge_cache_entries_f21",
        ("baseline_p95_ms", "optimized_p95_ms", "reduction_pct"),
    ),
    "R02-F22": (
        "rj_eleven_collab_crdt_snapshots_f22",
        "rj_eleven_collab_presence_f22",
        ("room_id", "state_vector_sha256", "editor_count"),
    ),
    "R02-F23": (
        "rj_eleven_report_schedules_f23",
        "rj_eleven_bi_widgets_f23",
        ("dashboard_id", "embed_token_sha256", "expires_at_epoch"),
    ),
    "R02-F24": (
        "rj_eleven_document_export_jobs_f24",
        "rj_eleven_document_sections_f24",
        ("template_name", "artifact_sha256", "page_count"),
    ),
    "R02-F25": (
        "rj_eleven_experiment_assignments_f25",
        "rj_eleven_flag_evaluations_f25",
        ("flag_key", "bucket_bps", "variant"),
    ),
}


def init_batch5_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH5_SCHEMA_SQL, conn)


class SqliteBatch5Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH5_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F21":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_edge_cache_entries_f21 (entry_id, record_id, tenant_id, cache_key, coalesced_hits, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"ec_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["cache_key"]),
                        int(r["coalesced_hits"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F22":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_collab_presence_f22 (presence_id, record_id, tenant_id, client_id, clock, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"pr_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["client_id"]),
                        int(r["clock"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F23":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_bi_widgets_f23 (widget_row_id, record_id, tenant_id, widget_id, metric_name, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"wg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["widget_id"]),
                        str(r["metric_name"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F24":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_document_sections_f24 (section_id, record_id, tenant_id, heading, content_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"ds_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["heading"]),
                        str(r["content_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F25":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_flag_evaluations_f25 (eval_id, record_id, tenant_id, subject_key, variant, bucket_bps, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"fe_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["subject_key"]),
                        str(r["variant"]),
                        int(r["bucket_bps"]),
                        now,
                    ),
                )
