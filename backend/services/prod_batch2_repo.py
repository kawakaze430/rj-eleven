"""Layer 1 live SQLite repository classes for Batch 2 (R02-F06..R02-F10).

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

BATCH2_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_core_f06_state_f06 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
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
CREATE INDEX IF NOT EXISTS idx_f06_tenant_active
    ON rj_eleven_core_f06_state_f06 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f06_lexicon_entries (
    entry_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    grapheme TEXT NOT NULL,
    ipa_phoneme TEXT NOT NULL,
    rrf_rank INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f06_state_f06(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f07_state_f07 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    c2pa_manifest_sig TEXT NOT NULL,
    watermark_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f07_tenant_active
    ON rj_eleven_core_f07_state_f07 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f07_assertions (
    assertion_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    label TEXT NOT NULL,
    c2pa_signature TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f07_state_f07(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f08_state_f08 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    total_duration_ms INTEGER NOT NULL DEFAULT 0,
    speaker_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f08_tenant_active
    ON rj_eleven_core_f08_state_f08 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f08_turns (
    turn_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    turn_index INTEGER NOT NULL,
    speaker_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    text_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f08_state_f08(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_reliability_incidents_f09 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    zed_token TEXT NOT NULL,
    decision TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f09_tenant_active
    ON rj_eleven_reliability_incidents_f09 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_f09_rebac_tuples (
    tuple_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    relation TEXT NOT NULL,
    resource TEXT NOT NULL,
    zed_token TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_reliability_incidents_f09(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_ai_routing_traces_f10 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    selected_model TEXT NOT NULL,
    dlp_redaction_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f10_tenant_active
    ON rj_eleven_ai_routing_traces_f10 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_f10_dlp_findings (
    finding_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    category TEXT NOT NULL,
    redacted_sha256 TEXT NOT NULL,
    action TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ai_routing_traces_f10(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F06": ("rj_eleven_core_f06_state_f06", "rj_eleven_core_f06_lexicon_entries", ("rrf_top_score",)),
    "R02-F07": (
        "rj_eleven_core_f07_state_f07",
        "rj_eleven_core_f07_assertions",
        ("c2pa_manifest_sig", "watermark_sha256"),
    ),
    "R02-F08": (
        "rj_eleven_core_f08_state_f08",
        "rj_eleven_core_f08_turns",
        ("total_duration_ms", "speaker_count"),
    ),
    "R02-F09": (
        "rj_eleven_reliability_incidents_f09",
        "rj_eleven_f09_rebac_tuples",
        ("zed_token", "decision"),
    ),
    "R02-F10": (
        "rj_eleven_ai_routing_traces_f10",
        "rj_eleven_f10_dlp_findings",
        ("selected_model", "dlp_redaction_count"),
    ),
}


def init_batch2_tables(conn: sqlite3.Connection) -> None:
    init_prod_auth_tables(conn)
    conn.executescript(BATCH2_SCHEMA_SQL)


def _row_to_record(row: sqlite3.Row, extra_cols: tuple[str, ...]) -> FeatureRecord:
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
        extras={col: row[col] for col in extra_cols},
    )


class SqliteBatch2Repository:
    """Live SQLite repository for Batch 2 feature entities (R02-F06..R02-F10)."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 2 feature: {feature_id}")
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
        extras: dict[str, Any],
        child_rows: list[tuple[str, tuple[Any, ...]]] | None = None,
        record_id: str | None = None,
    ) -> tuple[FeatureRecord, bool]:
        now = datetime.now(timezone.utc).isoformat()
        new_id = record_id or f"{self.feature_id.lower().replace('-', '_')}_{secrets.token_hex(8)}"
        with db_conn() as conn:
            init_batch2_tables(conn)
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
            conn.execute(f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})", vals)
            if child_rows:
                for sql_stmt, params in child_rows:
                    conn.execute(sql_stmt, params)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (new_id,)).fetchone()
            assert row is not None
            return _row_to_record(row, self.extra_cols), True

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with db_conn() as conn:
            init_batch2_tables(conn)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
        if row is None or row["deleted_at"] is not None:
            raise RecordNotFoundError(f"Record {record_id} not found")
        if str(row["tenant_id"]) != tenant_id:
            raise CrossTenantAccessError("Cross-tenant access denied")
        return _row_to_record(row, self.extra_cols)

    def list_for_tenant(self, tenant_id: str, *, limit: int = 50) -> list[FeatureRecord]:
        with db_conn() as conn:
            init_batch2_tables(conn)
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
        extras: dict[str, Any],
        child_rows: list[tuple[str, tuple[Any, ...]]] | None = None,
    ) -> FeatureRecord:
        now = datetime.now(timezone.utc).isoformat()
        with db_conn() as conn:
            init_batch2_tables(conn)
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
        now = datetime.now(timezone.utc).isoformat()
        with db_conn() as conn:
            init_batch2_tables(conn)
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
            init_batch2_tables(conn)
            row = conn.execute(
                f"SELECT COUNT(*) AS cnt FROM {self.child_table} WHERE tenant_id = ? AND record_id = ?",
                (tenant_id, record_id),
            ).fetchone()
        return int(row["cnt"]) if row is not None else 0
