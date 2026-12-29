"""Add normalized SQLite tables and composite indexes for Batch 7 (R02-F31..R02-F35).

Revision ID: 0027_prod_batch7_f31_f35
Revises: 0026_prod_batch6_f26_f30
Create Date: 2026-12-19 06:12:00
"""

from __future__ import annotations

from alembic import op

revision = "0027_prod_batch7_f31_f35"
down_revision = "0026_prod_batch6_f26_f30"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f31_tenant_active ON rj_eleven_deployment_release_meta_f31 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_sovereign_images_f31 (
        image_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        image_ref TEXT NOT NULL,
        digest_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_deployment_release_meta_f31(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f31_images_record ON rj_eleven_sovereign_images_f31 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f32_tenant_active ON rj_eleven_installed_extensions_f32 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_plugin_capabilities_f32 (
        cap_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        capability_name TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_installed_extensions_f32(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f32_caps_record ON rj_eleven_plugin_capabilities_f32 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f33_tenant_active ON rj_eleven_i18n_override_bundles_f33 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_icu_messages_f33 (
        msg_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        msg_key TEXT NOT NULL,
        msg_value TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_i18n_override_bundles_f33(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f33_msgs_record ON rj_eleven_icu_messages_f33 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f34_tenant_active ON rj_eleven_mobile_sync_cursors_f34 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_pwa_mutations_f34 (
        mut_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        mutation_id TEXT NOT NULL,
        entity_type TEXT NOT NULL,
        op_type TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_mobile_sync_cursors_f34(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f34_muts_record ON rj_eleven_pwa_mutations_f34 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f35_tenant_active ON rj_eleven_autonomous_agent_runs_f35 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_agent_plan_steps_f35 (
        step_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        step_id TEXT NOT NULL,
        exec_order INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_autonomous_agent_runs_f35(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f35_steps_record ON rj_eleven_agent_plan_steps_f35 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_agent_plan_steps_f35",
        "rj_eleven_autonomous_agent_runs_f35",
        "rj_eleven_pwa_mutations_f34",
        "rj_eleven_mobile_sync_cursors_f34",
        "rj_eleven_icu_messages_f33",
        "rj_eleven_i18n_override_bundles_f33",
        "rj_eleven_plugin_capabilities_f32",
        "rj_eleven_installed_extensions_f32",
        "rj_eleven_sovereign_images_f31",
        "rj_eleven_deployment_release_meta_f31",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
