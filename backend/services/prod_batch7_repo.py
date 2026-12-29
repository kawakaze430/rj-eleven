"""SQLite feature records and child mappings for R02 batch 7."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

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
CREATE INDEX IF NOT EXISTS idx_f31_images_record ON rj_eleven_sovereign_images_f31 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f32_caps_record ON rj_eleven_plugin_capabilities_f32 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f33_msgs_record ON rj_eleven_icu_messages_f33 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f34_muts_record ON rj_eleven_pwa_mutations_f34 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f35_steps_record ON rj_eleven_agent_plan_steps_f35 (tenant_id, record_id);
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
    initialize(BATCH7_SCHEMA_SQL, conn)


class SqliteBatch7Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH7_SCHEMA_SQL

    def _prepare_insert(self, conn, tenant_id, payload, extras, rows, degraded):
        super()._prepare_insert(conn, tenant_id, payload, extras, rows, degraded)
        if self.feature_id == "R02-F34":
            from core.prod_records import IdempotencyConflictError

            try:
                conn.executemany(
                    "INSERT INTO prod_seen_mutations(tenant_id, mutation_id) VALUES (?,?)",
                    [(tenant_id, row["mutation_id"]) for row in rows],
                )
            except sqlite3.IntegrityError as exc:
                raise IdempotencyConflictError("Mutation already applied") from exc

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F31":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_sovereign_images_f31 (image_row_id, record_id, tenant_id, image_ref, digest_sha256, created_at)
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
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_plugin_capabilities_f32 (cap_row_id, record_id, tenant_id, capability_name, created_at)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    (
                        f"cap_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["capability_name"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F33":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_icu_messages_f33 (msg_row_id, record_id, tenant_id, msg_key, msg_value, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"msg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["msg_key"]),
                        str(item["msg_value"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F34":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_pwa_mutations_f34 (mut_row_id, record_id, tenant_id, mutation_id, entity_type, op_type, created_at)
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
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_agent_plan_steps_f35 (step_row_id, record_id, tenant_id, step_id, exec_order, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"stp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["step_id"]),
                        int(item["exec_order"]),
                        now,
                    ),
                )
