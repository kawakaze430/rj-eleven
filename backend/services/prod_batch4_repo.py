"""Layer 1 live SQLite repository classes for Batch 4 (R02-F16..R02-F20).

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

BATCH4_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_api_key_grants_f16 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    contract_version TEXT NOT NULL,
    contract_sha256 TEXT NOT NULL,
    grant_token_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f16_tenant_active
    ON rj_eleven_api_key_grants_f16 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_sdk_contracts_f16 (
    contract_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    target_lang TEXT NOT NULL,
    checksum_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_api_key_grants_f16(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_storage_partition_catalog_f17 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    bucket_index INTEGER NOT NULL DEFAULT 0,
    backup_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f17_tenant_active
    ON rj_eleven_storage_partition_catalog_f17 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_storage_backup_snapshots_f17 (
    snapshot_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    row_count INTEGER NOT NULL DEFAULT 0,
    checksum_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_storage_partition_catalog_f17(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_security_audit_ledger_f18 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    ciphertext_b64 TEXT NOT NULL,
    nonce_b64 TEXT NOT NULL,
    aad_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f18_tenant_active
    ON rj_eleven_security_audit_ledger_f18 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_e2ee_vault_entries_f18 (
    entry_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    label TEXT NOT NULL,
    ciphertext_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_security_audit_ledger_f18(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_onboarding_progress_f19 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    template_id TEXT NOT NULL,
    completion_pct INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f19_tenant_active
    ON rj_eleven_onboarding_progress_f19 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_template_steps_f19 (
    step_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    step_name TEXT NOT NULL,
    completed INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_onboarding_progress_f19(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_billing_entitlements_f20 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    plan_tier TEXT NOT NULL,
    billable_units INTEGER NOT NULL DEFAULT 0,
    overage_cents INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f20_tenant_active
    ON rj_eleven_billing_entitlements_f20 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_billing_invoices_f20 (
    invoice_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    window_key TEXT NOT NULL,
    total_cents INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_billing_entitlements_f20(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F16": (
        "rj_eleven_api_key_grants_f16",
        "rj_eleven_sdk_contracts_f16",
        ("contract_version", "contract_sha256", "grant_token_sha256"),
    ),
    "R02-F17": (
        "rj_eleven_storage_partition_catalog_f17",
        "rj_eleven_storage_backup_snapshots_f17",
        ("partition_key", "bucket_index", "backup_sha256"),
    ),
    "R02-F18": (
        "rj_eleven_security_audit_ledger_f18",
        "rj_eleven_e2ee_vault_entries_f18",
        ("ciphertext_b64", "nonce_b64", "aad_sha256"),
    ),
    "R02-F19": (
        "rj_eleven_onboarding_progress_f19",
        "rj_eleven_template_steps_f19",
        ("template_id", "completion_pct"),
    ),
    "R02-F20": (
        "rj_eleven_billing_entitlements_f20",
        "rj_eleven_billing_invoices_f20",
        ("plan_tier", "billable_units", "overage_cents"),
    ),
}


def init_batch4_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH4_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH4_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch4Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 4 feature: {feature_id}")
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
        init_batch4_tables()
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
        if self.feature_id == "R02-F16":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (contract_row_id, record_id, tenant_id, target_lang, checksum_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"sc_{secrets.token_hex(6)}", record_id, tenant_id, str(r["target_lang"]), str(r["checksum_sha256"]), now),
                )
        elif self.feature_id == "R02-F17":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (snapshot_id, record_id, tenant_id, partition_key, row_count, checksum_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"bk_{secrets.token_hex(6)}", record_id, tenant_id, str(r["partition_key"]), int(r["row_count"]), str(r["checksum_sha256"]), now),
                )
        elif self.feature_id == "R02-F18":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (entry_id, record_id, tenant_id, label, ciphertext_sha256, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"ve_{secrets.token_hex(6)}", record_id, tenant_id, str(r["label"]), str(r["ciphertext_sha256"]), now),
                )
        elif self.feature_id == "R02-F19":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (step_id, record_id, tenant_id, step_name, completed, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"st_{secrets.token_hex(6)}", record_id, tenant_id, str(r["step_name"]), int(bool(r.get("completed", False))), now),
                )
        elif self.feature_id == "R02-F20":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (invoice_id, record_id, tenant_id, window_key, total_cents, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"iv_{secrets.token_hex(6)}", record_id, tenant_id, str(r["window_key"]), int(r["total_cents"]), now),
                )

    def get(self, *, record_id: str, tenant_id: str) -> FeatureRecord:
        init_batch4_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch4_tables()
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
        init_batch4_tables()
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
        init_batch4_tables()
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
