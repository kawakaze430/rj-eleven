"""Layer 1 live SQLite repository classes for Batch 5 (R02-F21..R02-F25)."""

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
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH5_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH5_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch5Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 5 feature: {feature_id}")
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
        init_batch5_tables()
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
        if self.feature_id == "R02-F21":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (entry_id, record_id, tenant_id, cache_key, coalesced_hits, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"ec_{secrets.token_hex(6)}", record_id, tenant_id, str(r["cache_key"]), int(r["coalesced_hits"]), now),
                )
        elif self.feature_id == "R02-F22":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (presence_id, record_id, tenant_id, client_id, clock, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"pr_{secrets.token_hex(6)}", record_id, tenant_id, str(r["client_id"]), int(r["clock"]), now),
                )
        elif self.feature_id == "R02-F23":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (widget_row_id, record_id, tenant_id, widget_id, metric_name, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"wg_{secrets.token_hex(6)}", record_id, tenant_id, str(r["widget_id"]), str(r["metric_name"]), now),
                )
        elif self.feature_id == "R02-F24":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (section_id, record_id, tenant_id, heading, content_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"ds_{secrets.token_hex(6)}", record_id, tenant_id, str(r["heading"]), str(r["content_sha256"]), now),
                )
        elif self.feature_id == "R02-F25":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (eval_id, record_id, tenant_id, subject_key, variant, bucket_bps, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"fe_{secrets.token_hex(6)}", record_id, tenant_id, str(r["subject_key"]), str(r["variant"]), int(r["bucket_bps"]), now),
                )

    def get(self, *, record_id: str, tenant_id: str) -> FeatureRecord:
        init_batch5_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch5_tables()
        with db_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND deleted_at IS NULL ORDER BY updated_at DESC LIMIT ?",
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
        init_batch5_tables()
        now = _utc_now()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(f"Version mismatch: expected {expected_version}, current {row['version']}")
            set_clauses = ["status = ?", "payload_json = ?", "audit_checksum = ?", "latency_ms = ?", "version = version + 1", "updated_at = ?"]
            params: list[Any] = [status, json.dumps(payload, sort_keys=True, separators=(",", ":")), audit_checksum, float(latency_ms), now]
            if extra_updates:
                for col, val in extra_updates.items():
                    if col in self.extra_cols:
                        set_clauses.append(f"{col} = ?")
                        params.append(val)
            params.extend([record_id, tenant_id, expected_version])
            cur = conn.execute(
                f"UPDATE {self.table} SET {', '.join(set_clauses)} WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL",
                params,
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent modification detected")
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            return self._row_to_record(updated)

    def soft_delete_cascade(self, *, record_id: str, tenant_id: str) -> None:
        init_batch5_tables()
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
            conn.execute(f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?", (record_id, tenant_id))
            conn.commit()
