"""Add normalized SQLite tables and composite indexes for Batch 3 (R02-F11..R02-F15).

Revision ID: 0023_prod_batch3_f11_f15
Revises: 0022_prod_batch2_f06_f10
Create Date: 2026-12-19 02:38:00
"""

from __future__ import annotations

from alembic import op

revision = "0023_prod_batch3_f11_f15"
down_revision = "0022_prod_batch2_f06_f10"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_telemetry_slo_windows_f11 (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        kept_trace_count INTEGER NOT NULL DEFAULT 0,
        error_burn_rate REAL NOT NULL DEFAULT 0.0,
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
    "CREATE INDEX IF NOT EXISTS idx_f11_tenant_active ON rj_eleven_telemetry_slo_windows_f11 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_telemetry_spans_f11 (
        span_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        trace_id TEXT NOT NULL,
        is_error INTEGER NOT NULL DEFAULT 0,
        span_latency_ms REAL NOT NULL DEFAULT 0.0,
        cost_anomaly INTEGER NOT NULL DEFAULT 0,
        sampled_reason TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_telemetry_slo_windows_f11(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f11_spans_record ON rj_eleven_telemetry_spans_f11 (tenant_id, record_id)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_mcp_tool_invocations_f12 (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        tool_name TEXT NOT NULL,
        approval_state TEXT NOT NULL DEFAULT 'pending',
        capability_digest TEXT NOT NULL,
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
    "CREATE INDEX IF NOT EXISTS idx_f12_tenant_active ON rj_eleven_mcp_tool_invocations_f12 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_mcp_approvals_f12 (
        approval_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        actor_id TEXT NOT NULL,
        decision TEXT NOT NULL,
        reason TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_mcp_tool_invocations_f12(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f12_approvals_record ON rj_eleven_mcp_approvals_f12 (tenant_id, record_id)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_cloudevents_outbox_f13 (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        event_type TEXT NOT NULL,
        node_count INTEGER NOT NULL DEFAULT 0,
        topological_order_json TEXT NOT NULL,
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
    "CREATE INDEX IF NOT EXISTS idx_f13_tenant_active ON rj_eleven_cloudevents_outbox_f13 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_workflow_dag_edges_f13 (
        edge_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        source_node TEXT NOT NULL,
        target_node TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_cloudevents_outbox_f13(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f13_edges_record ON rj_eleven_workflow_dag_edges_f13 (tenant_id, record_id)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_search_sync_checkpoints_f14 (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        doc_count INTEGER NOT NULL DEFAULT 0,
        rrf_top_score REAL NOT NULL DEFAULT 0.0,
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
    "CREATE INDEX IF NOT EXISTS idx_f14_tenant_active ON rj_eleven_search_sync_checkpoints_f14 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_search_documents_f14 (
        doc_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        doc_id TEXT NOT NULL,
        lexical_score REAL NOT NULL,
        vector_score REAL NOT NULL,
        rrf_score REAL NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_search_sync_checkpoints_f14(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f14_docs_record ON rj_eleven_search_documents_f14 (tenant_id, record_id, rrf_score)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_ci_quality_snapshots_f15 (
        id TEXT PRIMARY KEY,
        tenant_id TEXT NOT NULL,
        idempotency_key TEXT NOT NULL,
        request_hash TEXT NOT NULL,
        status TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        contract_sha256 TEXT NOT NULL,
        drift_count INTEGER NOT NULL DEFAULT 0,
        idor_matrix_passed INTEGER NOT NULL DEFAULT 1,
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
    "CREATE INDEX IF NOT EXISTS idx_f15_tenant_active ON rj_eleven_ci_quality_snapshots_f15 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_ci_drift_findings_f15 (
        finding_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        field_path TEXT NOT NULL,
        severity TEXT NOT NULL,
        detail TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_ci_quality_snapshots_f15(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f15_findings_record ON rj_eleven_ci_drift_findings_f15 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_ci_drift_findings_f15",
        "rj_eleven_ci_quality_snapshots_f15",
        "rj_eleven_search_documents_f14",
        "rj_eleven_search_sync_checkpoints_f14",
        "rj_eleven_workflow_dag_edges_f13",
        "rj_eleven_cloudevents_outbox_f13",
        "rj_eleven_mcp_approvals_f12",
        "rj_eleven_mcp_tool_invocations_f12",
        "rj_eleven_telemetry_spans_f11",
        "rj_eleven_telemetry_slo_windows_f11",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
