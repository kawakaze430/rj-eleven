"""SQLite feature records and child mappings for R02 batch 3."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH3_SCHEMA_SQL = """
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
);
CREATE INDEX IF NOT EXISTS idx_f11_tenant_active
    ON rj_eleven_telemetry_slo_windows_f11 (tenant_id, deleted_at, updated_at);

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
);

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
);
CREATE INDEX IF NOT EXISTS idx_f12_tenant_active
    ON rj_eleven_mcp_tool_invocations_f12 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_mcp_approvals_f12 (
    approval_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    decision TEXT NOT NULL,
    reason TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_mcp_tool_invocations_f12(id) ON DELETE CASCADE
);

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
);
CREATE INDEX IF NOT EXISTS idx_f13_tenant_active
    ON rj_eleven_cloudevents_outbox_f13 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_workflow_dag_edges_f13 (
    edge_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    source_node TEXT NOT NULL,
    target_node TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_cloudevents_outbox_f13(id) ON DELETE CASCADE
);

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
);
CREATE INDEX IF NOT EXISTS idx_f14_tenant_active
    ON rj_eleven_search_sync_checkpoints_f14 (tenant_id, deleted_at, updated_at);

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
);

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
);
CREATE INDEX IF NOT EXISTS idx_f15_tenant_active
    ON rj_eleven_ci_quality_snapshots_f15 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_ci_drift_findings_f15 (
    finding_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    field_path TEXT NOT NULL,
    severity TEXT NOT NULL,
    detail TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ci_quality_snapshots_f15(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f11_spans_record ON rj_eleven_telemetry_spans_f11 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f12_approvals_record ON rj_eleven_mcp_approvals_f12 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f13_edges_record ON rj_eleven_workflow_dag_edges_f13 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f14_docs_record ON rj_eleven_search_documents_f14 (tenant_id, record_id, rrf_score);
CREATE INDEX IF NOT EXISTS idx_f15_findings_record ON rj_eleven_ci_drift_findings_f15 (tenant_id, record_id);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F11": (
        "rj_eleven_telemetry_slo_windows_f11",
        "rj_eleven_telemetry_spans_f11",
        ("kept_trace_count", "error_burn_rate"),
    ),
    "R02-F12": (
        "rj_eleven_mcp_tool_invocations_f12",
        "rj_eleven_mcp_approvals_f12",
        ("tool_name", "approval_state", "capability_digest"),
    ),
    "R02-F13": (
        "rj_eleven_cloudevents_outbox_f13",
        "rj_eleven_workflow_dag_edges_f13",
        ("event_type", "node_count", "topological_order_json"),
    ),
    "R02-F14": (
        "rj_eleven_search_sync_checkpoints_f14",
        "rj_eleven_search_documents_f14",
        ("doc_count", "rrf_top_score"),
    ),
    "R02-F15": (
        "rj_eleven_ci_quality_snapshots_f15",
        "rj_eleven_ci_drift_findings_f15",
        ("contract_sha256", "drift_count", "idor_matrix_passed"),
    ),
}


def init_batch3_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH3_SCHEMA_SQL, conn)


class SqliteBatch3Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH3_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F11":
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_telemetry_spans_f11
                        (span_id, record_id, tenant_id, trace_id, is_error, span_latency_ms, cost_anomaly, sampled_reason, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"sp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["trace_id"]),
                        int(bool(r.get("is_error", False))),
                        float(r.get("latency_ms", 0.0)),
                        int(bool(r.get("cost_anomaly", False))),
                        str(r["sampled_reason"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F12":
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_mcp_approvals_f12
                        (approval_id, record_id, tenant_id, actor_id, decision, reason, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"ap_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["actor_id"]),
                        str(r["decision"]),
                        str(r["reason"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F13":
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_workflow_dag_edges_f13
                        (edge_id, record_id, tenant_id, source_node, target_node, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"ed_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["source_node"]),
                        str(r["target_node"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F14":
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_search_documents_f14
                        (doc_row_id, record_id, tenant_id, doc_id, lexical_score, vector_score, rrf_score, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"dr_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["doc_id"]),
                        float(r["lexical_score"]),
                        float(r["vector_score"]),
                        float(r["rrf_score"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F15":
            for r in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_ci_drift_findings_f15
                        (finding_id, record_id, tenant_id, field_path, severity, detail, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"df_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["field_path"]),
                        str(r["severity"]),
                        str(r["detail"]),
                        now,
                    ),
                )
