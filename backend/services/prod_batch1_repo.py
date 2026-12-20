"""Layer 1 live SQLite repository classes for Batch 1 (R02-F01..R02-F05).

Zero volatile in-memory runtime adapters: every create, read, update, delete,
idempotency check, optimistic version lock, and child cascade executes directly
against SQLite via core.db.db_conn().
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
import json
import secrets
import sqlite3
from typing import Any

from core.db import db_conn
from core.prod_auth_guard import init_prod_auth_tables


BATCH1_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_core_f01_state_f01 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f01_tenant_active
    ON rj_eleven_core_f01_state_f01 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f01_checkpoints (
    checkpoint_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f01_state_f01(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f02_state_f02 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    encrypted_embedding_b64 TEXT NOT NULL,
    embedding_nonce_b64 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f02_tenant_active
    ON rj_eleven_core_f02_state_f02 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f02_chunks (
    chunk_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    chunk_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f02_state_f02(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f03_state_f03 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    lamport_clock INTEGER NOT NULL DEFAULT 1,
    vector_clock_json TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f03_tenant_active
    ON rj_eleven_core_f03_state_f03 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f03_deltas (
    delta_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    lamport_clock INTEGER NOT NULL,
    delta_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f03_state_f03(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f04_state_f04 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    confidence_score REAL NOT NULL,
    webhook_signature TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f04_tenant_active
    ON rj_eleven_core_f04_state_f04 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f04_spans (
    span_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    span_digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f04_state_f04(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f05_state_f05 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    prev_checksum TEXT NOT NULL,
    policy_verdict TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f05_tenant_active
    ON rj_eleven_core_f05_state_f05 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f05_audit_chain (
    link_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f05_state_f05(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F01": ("rj_eleven_core_f01_state_f01", "rj_eleven_core_f01_checkpoints", ()),
    "R02-F02": (
        "rj_eleven_core_f02_state_f02",
        "rj_eleven_core_f02_chunks",
        ("encrypted_embedding_b64", "embedding_nonce_b64"),
    ),
    "R02-F03": (
        "rj_eleven_core_f03_state_f03",
        "rj_eleven_core_f03_deltas",
        ("lamport_clock", "vector_clock_json"),
    ),
    "R02-F04": (
        "rj_eleven_core_f04_state_f04",
        "rj_eleven_core_f04_spans",
        ("confidence_score", "webhook_signature"),
    ),
    "R02-F05": (
        "rj_eleven_core_f05_state_f05",
        "rj_eleven_core_f05_audit_chain",
        ("prev_checksum", "policy_verdict"),
    ),
}


class IdempotencyConflictError(Exception):
    """Raised when an Idempotency-Key is reused with a different payload hash."""


class OptimisticLockError(Exception):
    """Raised when expected_version does not match the current row version."""


class RecordNotFoundError(Exception):
    """Raised when a record does not exist or has been soft-deleted."""


class CrossTenantAccessError(Exception):
    """Raised when a record belongs to a different tenant."""


@dataclass(frozen=True)
class FeatureRecord:
    id: str
    tenant_id: str
    idempotency_key: str
    request_hash: str
    status: str
    payload: dict[str, Any]
    audit_checksum: str
    version: int
    degraded_fallback: bool
    latency_ms: float
    created_at: str
    updated_at: str
    extras: dict[str, Any]


def init_batch1_tables(conn: sqlite3.Connection) -> None:
    init_prod_auth_tables(conn)
    conn.executescript(BATCH1_SCHEMA_SQL)


def _row_to_record(row: sqlite3.Row, extra_cols: tuple[str, ...]) -> FeatureRecord:
    extras = {col: row[col] for col in extra_cols}
    return FeatureRecord(
        id=str(row["id"]),
        tenant_id=str(row["tenant_id"]),
        idempotency_key=str(row["idempotency_key"]),
        request_hash=str(row["request_hash"]),
        status=str(row["status"]),
        payload=json.loads(str(row["payload_json"])),
        audit_checksum=str(row["audit_checksum"]),
        version=int(row["version"]),
        degraded_fallback=bool(int(row["degraded_fallback"])),
        latency_ms=float(row["latency_ms"]),
        created_at=str(row["created_at"]),
        updated_at=str(row["updated_at"]),
        extras=extras,
    )


class SqliteBatch1Repository:
    """Live SQLite repository for a specific Batch 1 feature entity."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 1 feature: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = _TABLE_SPECS[feature_id]

    def create(
        self,
        *,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any] | None = None,
        child_rows: list[tuple[str, tuple[Any, ...]]] | None = None,
        record_id: str | None = None,
    ) -> tuple[FeatureRecord, bool]:
        """Insert a new record or replay an identical Idempotency-Key. Returns (record, created)."""
        extras = extras or {}
        now = datetime.now(timezone.utc).isoformat()
        new_id = record_id or f"{self.feature_id.lower().replace('-', '_')}_{secrets.token_hex(8)}"

        with db_conn() as conn:
            init_batch1_tables(conn)
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key belongs to a deleted record; resurrection forbidden")
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                return _row_to_record(existing, self.extra_cols), False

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
            vals: list[Any] = [
                new_id,
                tenant_id,
                idempotency_key,
                request_hash,
                status,
                json.dumps(payload, sort_keys=True),
                *[extras[c] for c in self.extra_cols],
                audit_checksum,
                1,
                1 if degraded_fallback else 0,
                round(latency_ms, 3),
                None,
                now,
                now,
            ]
            placeholders = ", ".join(["?"] * len(cols))
            conn.execute(
                f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})",
                vals,
            )
            if child_rows:
                for sql_stmt, params in child_rows:
                    conn.execute(sql_stmt, params)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (new_id,)).fetchone()
            assert row is not None
            return _row_to_record(row, self.extra_cols), True

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with db_conn() as conn:
            init_batch1_tables(conn)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
        if row is None or row["deleted_at"] is not None:
            raise RecordNotFoundError(f"Record {record_id} not found")
        if str(row["tenant_id"]) != tenant_id:
            raise CrossTenantAccessError("Cross-tenant access denied")
        return _row_to_record(row, self.extra_cols)

    def list_for_tenant(self, tenant_id: str, *, limit: int = 50) -> list[FeatureRecord]:
        with db_conn() as conn:
            init_batch1_tables(conn)
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (tenant_id, max(1, min(limit, 200))),
            ).fetchall()
        return [_row_to_record(r, self.extra_cols) for r in rows]

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any] | None = None,
        child_rows: list[tuple[str, tuple[Any, ...]]] | None = None,
    ) -> FeatureRecord:
        extras = extras or {}
        now = datetime.now(timezone.utc).isoformat()
        with db_conn() as conn:
            init_batch1_tables(conn)
            current = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if current is None or current["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record {record_id} not found")
            if str(current["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant update denied")
            if int(current["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Version conflict: expected {expected_version}, current {int(current['version'])}"
                )

            assignments = [
                "status = ?",
                "payload_json = ?",
                *[f"{col} = ?" for col in self.extra_cols],
                "audit_checksum = ?",
                "version = version + 1",
                "degraded_fallback = ?",
                "latency_ms = ?",
                "updated_at = ?",
            ]
            params: list[Any] = [
                status,
                json.dumps(payload, sort_keys=True),
                *[extras[col] for col in self.extra_cols],
                audit_checksum,
                1 if degraded_fallback else 0,
                round(latency_ms, 3),
                now,
                record_id,
                tenant_id,
                expected_version,
            ]
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET {', '.join(assignments)}
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                params,
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent update conflict")
            if child_rows:
                for sql_stmt, cparams in child_rows:
                    conn.execute(sql_stmt, cparams)
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return _row_to_record(updated, self.extra_cols)

    def soft_delete_cascade(self, tenant_id: str, record_id: str) -> dict[str, Any]:
        """Soft-delete parent record and cascade-delete child rows so deleted records cannot resurrect."""
        now = datetime.now(timezone.utc).isoformat()
        with db_conn() as conn:
            init_batch1_tables(conn)
            current = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if current is None or current["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record {record_id} not found")
            if str(current["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant delete denied")
            child_cur = conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.execute(
                f"""
                UPDATE {self.table}
                SET deleted_at = ?, status = 'deleted', updated_at = ?
                WHERE id = ? AND tenant_id = ?
                """,
                (now, now, record_id, tenant_id),
            )
        return {"id": record_id, "deleted": True, "deleted_at": now, "cascaded_children": child_cur.rowcount}

    def count_children(self, tenant_id: str, record_id: str) -> int:
        with db_conn() as conn:
            init_batch1_tables(conn)
            row = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {self.child_table} WHERE tenant_id = ? AND record_id = ?",
                (tenant_id, record_id),
            ).fetchone()
        return int(row["cnt"]) if row is not None else 0
