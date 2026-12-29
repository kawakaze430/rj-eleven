"""Add normalized SQLite tables and composite indexes for Batch 5 (R02-F21..R02-F25).

Revision ID: 0025_prod_batch5_f21_f25
Revises: 0024_prod_batch4_f16_f20
Create Date: 2026-12-19 04:53:00
"""

from __future__ import annotations

from alembic import op

revision = "0025_prod_batch5_f21_f25"
down_revision = "0024_prod_batch4_f16_f20"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f21_tenant_active ON rj_eleven_perf_benchmark_runs_f21 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_entries_f21 (
        entry_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        cache_key TEXT NOT NULL,
        coalesced_hits INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_perf_benchmark_runs_f21(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f21_cache_record ON rj_eleven_edge_cache_entries_f21 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f22_tenant_active ON rj_eleven_collab_crdt_snapshots_f22 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_collab_presence_f22 (
        presence_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        client_id TEXT NOT NULL,
        clock INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_collab_crdt_snapshots_f22(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f22_presence_record ON rj_eleven_collab_presence_f22 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f23_tenant_active ON rj_eleven_report_schedules_f23 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_bi_widgets_f23 (
        widget_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        widget_id TEXT NOT NULL,
        metric_name TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_report_schedules_f23(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f23_widgets_record ON rj_eleven_bi_widgets_f23 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f24_tenant_active ON rj_eleven_document_export_jobs_f24 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_document_sections_f24 (
        section_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        heading TEXT NOT NULL,
        content_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_document_export_jobs_f24(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f24_sections_record ON rj_eleven_document_sections_f24 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f25_tenant_active ON rj_eleven_experiment_assignments_f25 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_flag_evaluations_f25 (
        eval_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        subject_key TEXT NOT NULL,
        variant TEXT NOT NULL,
        bucket_bps INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_experiment_assignments_f25(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f25_evals_record ON rj_eleven_flag_evaluations_f25 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_flag_evaluations_f25",
        "rj_eleven_experiment_assignments_f25",
        "rj_eleven_document_sections_f24",
        "rj_eleven_document_export_jobs_f24",
        "rj_eleven_bi_widgets_f23",
        "rj_eleven_report_schedules_f23",
        "rj_eleven_collab_presence_f22",
        "rj_eleven_collab_crdt_snapshots_f22",
        "rj_eleven_edge_cache_entries_f21",
        "rj_eleven_perf_benchmark_runs_f21",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
