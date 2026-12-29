"""SQLite feature records and child mappings for R02 batch 8."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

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
CREATE INDEX IF NOT EXISTS idx_f36_replicas_record ON rj_eleven_region_replicas_f36 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f37_grants_record ON rj_eleven_federated_grants_f37 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f38_routes_record ON rj_eleven_web_route_manifests_f38 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f39_conflicts_record ON rj_eleven_desktop_delta_conflicts_f39 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f40_caps_record ON rj_eleven_integrated_capabilities_f40 (tenant_id, record_id);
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
    initialize(BATCH8_SCHEMA_SQL, conn)


class SqliteBatch8Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH8_SCHEMA_SQL

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F36":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_region_replicas_f36 (replica_row_id, record_id, tenant_id, region_code, role, created_at)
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
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_federated_grants_f37 (grant_row_id, record_id, tenant_id, scope_name, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        f"grt_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["scope_name"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F38":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_web_route_manifests_f38 (route_row_id, record_id, tenant_id, route_path, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        f"rte_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["route_path"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F39":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_desktop_delta_conflicts_f39 (conflict_row_id, record_id, tenant_id, entity_id, local_sha256, remote_sha256, created_at)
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
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_integrated_capabilities_f40 (cap_row_id, record_id, tenant_id, capability_id, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        f"cap_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["capability_id"]),
                        now,
                    ),
                )
