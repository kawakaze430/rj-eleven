"""Layer 1 live SQLite repository classes for Batch 7 (R02-F31..R02-F35)."""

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

BATCH7_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_deployment_release_meta_f31 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    release_tag TEXT NOT NULL,
    sbom_sha256 TEXT NOT NULL,
    attestation_hmac TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f31_tenant_active
    ON rj_eleven_deployment_release_meta_f31 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_sovereign_images_f31 (
    image_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    image_ref TEXT NOT NULL,
    digest_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_deployment_release_meta_f31(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_installed_extensions_f32 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    plugin_id TEXT NOT NULL,
    capability_token_hmac TEXT NOT NULL,
    granted_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f32_tenant_active
    ON rj_eleven_installed_extensions_f32 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_plugin_capabilities_f32 (
    cap_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    capability_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_installed_extensions_f32(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_i18n_override_bundles_f33 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    locale TEXT NOT NULL,
    text_direction TEXT NOT NULL,
    gzip_bytes INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f33_tenant_active
    ON rj_eleven_i18n_override_bundles_f33 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_icu_messages_f33 (
    msg_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    msg_key TEXT NOT NULL,
    msg_value TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_i18n_override_bundles_f33(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_mobile_sync_cursors_f34 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    device_id TEXT NOT NULL,
    next_cursor_sha256 TEXT NOT NULL,
    applied_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f34_tenant_active
    ON rj_eleven_mobile_sync_cursors_f34 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_pwa_mutations_f34 (
    mut_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    mutation_id TEXT NOT NULL,
    entity_type TEXT NOT NULL,
    op_type TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_mobile_sync_cursors_f34(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_autonomous_agent_runs_f35 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    goal_sha256 TEXT NOT NULL,
    step_count INTEGER NOT NULL DEFAULT 0,
    plan_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f35_tenant_active
    ON rj_eleven_autonomous_agent_runs_f35 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_agent_plan_steps_f35 (
    step_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    step_id TEXT NOT NULL,
    exec_order INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_autonomous_agent_runs_f35(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F31": (
        "rj_eleven_deployment_release_meta_f31",
        "rj_eleven_sovereign_images_f31",
        ("release_tag", "sbom_sha256", "attestation_hmac"),
    ),
    "R02-F32": (
        "rj_eleven_installed_extensions_f32",
        "rj_eleven_plugin_capabilities_f32",
        ("plugin_id", "capability_token_hmac", "granted_count"),
    ),
    "R02-F33": (
        "rj_eleven_i18n_override_bundles_f33",
        "rj_eleven_icu_messages_f33",
        ("locale", "text_direction", "gzip_bytes"),
    ),
    "R02-F34": (
        "rj_eleven_mobile_sync_cursors_f34",
        "rj_eleven_pwa_mutations_f34",
        ("device_id", "next_cursor_sha256", "applied_count"),
    ),
    "R02-F35": (
        "rj_eleven_autonomous_agent_runs_f35",
        "rj_eleven_agent_plan_steps_f35",
        ("goal_sha256", "step_count", "plan_sha256"),
    ),
}


def init_batch7_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH7_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH7_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch7Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 7 feature: {feature_id}")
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
        init_batch7_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key belongs to a soft-deleted record")
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                return self._row_to_record(existing), False

            extra_col_sql = ", ".join(self.extra_cols)
            extra_placeholders = ", ".join("?" for _ in self.extra_cols)
            extra_values = tuple(extras[col] for col in self.extra_cols)
            conn.execute(
                f"""
                INSERT INTO {self.table} (
                    id, tenant_id, idempotency_key, request_hash, status, payload_json,
                    {extra_col_sql}, audit_checksum, version, degraded_fallback, latency_ms,
                    deleted_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, {extra_placeholders}, ?, 1, ?, ?, NULL, ?, ?)
                """,
                (
                    record_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    status,
                    json.dumps(payload, sort_keys=True),
                    *extra_values,
                    audit_checksum,
                    1 if degraded_fallback else 0,
                    round(latency_ms, 3),
                    now,
                    now,
                ),
            )
            if child_rows:
                self._insert_children(conn, record_id, tenant_id, child_rows, now)
            conn.commit()
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert row is not None
            return self._row_to_record(row), True

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        child_rows: list[dict[str, Any]],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F31":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (image_row_id, record_id, tenant_id, image_ref, digest_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"img_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["image_ref"]),
                        str(item["digest_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F32":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (cap_row_id, record_id, tenant_id, capability_name, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (f"cap_{secrets.token_hex(6)}", record_id, tenant_id, str(item["capability_name"]), now),
                )
        elif self.feature_id == "R02-F33":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (msg_row_id, record_id, tenant_id, msg_key, msg_value, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (f"msg_{secrets.token_hex(6)}", record_id, tenant_id, str(item["msg_key"]), str(item["msg_value"]), now),
                )
        elif self.feature_id == "R02-F34":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (mut_row_id, record_id, tenant_id, mutation_id, entity_type, op_type, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mut_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["mutation_id"]),
                        str(item["entity_type"]),
                        str(item["op_type"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F35":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (step_row_id, record_id, tenant_id, step_id, exec_order, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (f"stp_{secrets.token_hex(6)}", record_id, tenant_id, str(item["step_id"]), int(item["exec_order"]), now),
                )

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch7_tables()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        init_batch7_tables()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC, id DESC
                LIMIT ? OFFSET ?
                """,
                (tenant_id, limit, offset),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        latency_ms: float,
        extras: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch7_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Version conflict: expected {expected_version}, current {int(row['version'])}"
                )
            set_clauses = [
                "status = ?",
                "payload_json = ?",
                "audit_checksum = ?",
                "version = version + 1",
                "latency_ms = ?",
                "updated_at = ?",
            ]
            params: list[Any] = [status, json.dumps(payload, sort_keys=True), audit_checksum, round(latency_ms, 3), now]
            if extras:
                for col in self.extra_cols:
                    if col in extras:
                        set_clauses.append(f"{col} = ?")
                        params.append(extras[col])
            params.extend([record_id, tenant_id, expected_version])
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET {", ".join(set_clauses)}
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                tuple(params),
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent update conflict")
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return self._row_to_record(updated)

    def soft_delete(self, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch7_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ? WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.commit()
            return self._row_to_record(row)
