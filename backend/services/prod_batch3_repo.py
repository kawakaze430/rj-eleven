"""Layer 1 live SQLite repository classes for Batch 3 (R02-F11..R02-F15).

Zero volatile in-memory runtime adapters: all CRUD, idempotency checks,
optimistic locking, and cascading soft-deletes execute directly against SQLite.
"""

from __future__ import annotations

from datetime import datetime, timezone
import json
import secrets
import sqlite3
from typing import Any

from core.db import db_conn
from core.prod_auth_guard import init_prod_auth_tables
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
)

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
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH3_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH3_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch3Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 3 feature: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = _TABLE_SPECS[feature_id]

    def _row_to_record(self, row: sqlite3.Row) -> FeatureRecord:
        extras = {col: row[col] for col in self.extra_cols}
        return FeatureRecord(
            id=str(row["id"]),
            tenant_id=str(row["tenant_id"]),
            idempotency_key=str(row["idempotency_key"]),
            request_hash=str(row["request_hash"]),
            status=str(row["status"]),
            payload=json.loads(str(row["payload_json"])),
            audit_checksum=str(row["audit_checksum"]),
            version=int(row["version"]),
            degraded_fallback=bool(row["degraded_fallback"]),
            latency_ms=float(row["latency_ms"]),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            extras=extras,
        )

    def create(
        self,
        *,
        record_id: str,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any],
        child_rows: list[dict[str, Any]] | None = None,
    ) -> tuple[FeatureRecord, bool]:
        init_batch3_tables()
        now = _utc_now()
        with db_conn() as conn:
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key references a deleted record")
                return self._row_to_record(existing), True

            cols = [
                "id",
                "tenant_id",
                "idempotency_key",
                "request_hash",
                "status",
                "payload_json",
                *self.extra_cols,
                "audit_checksum",
                "version",
                "degraded_fallback",
                "latency_ms",
                "deleted_at",
                "created_at",
                "updated_at",
            ]
            vals = [
                record_id,
                tenant_id,
                idempotency_key,
                request_hash,
                status,
                json.dumps(payload, sort_keys=True, separators=(",", ":")),
                *[extras[c] for c in self.extra_cols],
                audit_checksum,
                1,
                int(degraded_fallback),
                float(latency_ms),
                None,
                now,
                now,
            ]
            placeholders = ", ".join("?" for _ in cols)
            conn.execute(f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})", vals)
            if child_rows:
                self._insert_children(conn, record_id, tenant_id, now, child_rows)
            conn.commit()
            created = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            return self._row_to_record(created), False

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        now: str,
        rows: list[dict[str, Any]],
    ) -> None:
        if self.feature_id == "R02-F11":
            for r in rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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
                    f"""
                    INSERT INTO {self.child_table}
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
                    f"""
                    INSERT INTO {self.child_table}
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
                    f"""
                    INSERT INTO {self.child_table}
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
                    f"""
                    INSERT INTO {self.child_table}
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

    def get(self, *, record_id: str, tenant_id: str) -> FeatureRecord:
        init_batch3_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch3_tables()
        with db_conn() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (tenant_id, limit),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def update(
        self,
        *,
        record_id: str,
        tenant_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        latency_ms: float,
        extra_updates: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch3_tables()
        now = _utc_now()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Version mismatch: expected {expected_version}, current {row['version']}"
                )
            set_clauses = ["status = ?", "payload_json = ?", "audit_checksum = ?", "latency_ms = ?", "version = version + 1", "updated_at = ?"]
            params: list[Any] = [status, json.dumps(payload, sort_keys=True, separators=(",", ":")), audit_checksum, float(latency_ms), now]
            if extra_updates:
                for col, val in extra_updates.items():
                    if col in self.extra_cols:
                        set_clauses.append(f"{col} = ?")
                        params.append(val)
            params.extend([record_id, tenant_id, expected_version])
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET {", ".join(set_clauses)}
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                params,
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent modification detected")
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            return self._row_to_record(updated)

    def soft_delete_cascade(self, *, record_id: str, tenant_id: str) -> None:
        init_batch3_tables()
        now = _utc_now()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.commit()
