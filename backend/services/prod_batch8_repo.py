"""Layer 1 live SQLite repository classes for Batch 8 (R02-F36..R02-F40)."""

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

BATCH8_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_regional_shard_directory_f36 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    home_region TEXT NOT NULL,
    shard_ring_sha256 TEXT NOT NULL,
    geodns_token_hmac TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f36_tenant_active
    ON rj_eleven_regional_shard_directory_f36 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_region_replicas_f36 (
    replica_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    region_code TEXT NOT NULL,
    role TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_regional_shard_directory_f36(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_ecosystem_federation_links_f37 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    partner_org_id TEXT NOT NULL,
    handshake_hmac TEXT NOT NULL,
    negotiated_scope_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f37_tenant_active
    ON rj_eleven_ecosystem_federation_links_f37 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_federated_grants_f37 (
    grant_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    scope_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ecosystem_federation_links_f37(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_standalone_web_workspaces_f38 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    workspace_slug TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    mounted_route_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f38_tenant_active
    ON rj_eleven_standalone_web_workspaces_f38 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_web_route_manifests_f38 (
    route_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    route_path TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_standalone_web_workspaces_f38(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_desktop_sync_profiles_f39 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    device_os TEXT NOT NULL,
    conflict_count INTEGER NOT NULL DEFAULT 0,
    delta_merkle_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f39_tenant_active
    ON rj_eleven_desktop_sync_profiles_f39 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_desktop_delta_conflicts_f39 (
    conflict_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    entity_id TEXT NOT NULL,
    local_sha256 TEXT NOT NULL,
    remote_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_desktop_sync_profiles_f39(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_platform_integrations_f40 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    target_platform TEXT NOT NULL,
    sdk_version TEXT NOT NULL,
    integration_attestation_hmac TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f40_tenant_active
    ON rj_eleven_platform_integrations_f40 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_integrated_capabilities_f40 (
    cap_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    capability_id TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_platform_integrations_f40(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F36": (
        "rj_eleven_regional_shard_directory_f36",
        "rj_eleven_region_replicas_f36",
        ("home_region", "shard_ring_sha256", "geodns_token_hmac"),
    ),
    "R02-F37": (
        "rj_eleven_ecosystem_federation_links_f37",
        "rj_eleven_federated_grants_f37",
        ("partner_org_id", "handshake_hmac", "negotiated_scope_count"),
    ),
    "R02-F38": (
        "rj_eleven_standalone_web_workspaces_f38",
        "rj_eleven_web_route_manifests_f38",
        ("workspace_slug", "manifest_sha256", "mounted_route_count"),
    ),
    "R02-F39": (
        "rj_eleven_desktop_sync_profiles_f39",
        "rj_eleven_desktop_delta_conflicts_f39",
        ("device_os", "conflict_count", "delta_merkle_sha256"),
    ),
    "R02-F40": (
        "rj_eleven_platform_integrations_f40",
        "rj_eleven_integrated_capabilities_f40",
        ("target_platform", "sdk_version", "integration_attestation_hmac"),
    ),
}


def init_batch8_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH8_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH8_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch8Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 8 feature: {feature_id}")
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
        init_batch8_tables()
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
        if self.feature_id == "R02-F36":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (replica_row_id, record_id, tenant_id, region_code, role, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"rep_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["region_code"]),
                        str(item["role"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F37":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (grant_row_id, record_id, tenant_id, scope_name, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (f"grt_{secrets.token_hex(6)}", record_id, tenant_id, str(item["scope_name"]), now),
                )
        elif self.feature_id == "R02-F38":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (route_row_id, record_id, tenant_id, route_path, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (f"rte_{secrets.token_hex(6)}", record_id, tenant_id, str(item["route_path"]), now),
                )
        elif self.feature_id == "R02-F39":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (conflict_row_id, record_id, tenant_id, entity_id, local_sha256, remote_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"cnf_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["entity_id"]),
                        str(item["local_sha256"]),
                        str(item["remote_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F40":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (cap_row_id, record_id, tenant_id, capability_id, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (f"cap_{secrets.token_hex(6)}", record_id, tenant_id, str(item["capability_id"]), now),
                )

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch8_tables()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        init_batch8_tables()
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
        init_batch8_tables()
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
        init_batch8_tables()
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
