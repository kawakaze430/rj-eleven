"""Add normalized SQLite tables and composite indexes for Batch 4 (R02-F16..R02-F20).

Revision ID: 0024_prod_batch4_f16_f20
Revises: 0023_prod_batch3_f11_f15
Create Date: 2026-12-19 03:27:00
"""

from __future__ import annotations

from alembic import op

revision = "0024_prod_batch4_f16_f20"
down_revision = "0023_prod_batch3_f11_f15"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f16_tenant_active ON rj_eleven_api_key_grants_f16 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_sdk_contracts_f16 (
        contract_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        target_lang TEXT NOT NULL,
        checksum_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_api_key_grants_f16(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f16_contracts_record ON rj_eleven_sdk_contracts_f16 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f17_tenant_active ON rj_eleven_storage_partition_catalog_f17 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_storage_backup_snapshots_f17 (
        snapshot_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        partition_key TEXT NOT NULL,
        row_count INTEGER NOT NULL DEFAULT 0,
        checksum_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_storage_partition_catalog_f17(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f17_snapshots_record ON rj_eleven_storage_backup_snapshots_f17 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f18_tenant_active ON rj_eleven_security_audit_ledger_f18 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_e2ee_vault_entries_f18 (
        entry_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        label TEXT NOT NULL,
        ciphertext_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_security_audit_ledger_f18(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f18_entries_record ON rj_eleven_e2ee_vault_entries_f18 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f19_tenant_active ON rj_eleven_onboarding_progress_f19 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_template_steps_f19 (
        step_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        step_name TEXT NOT NULL,
        completed INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_onboarding_progress_f19(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f19_steps_record ON rj_eleven_template_steps_f19 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f20_tenant_active ON rj_eleven_billing_entitlements_f20 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_billing_invoices_f20 (
        invoice_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        window_key TEXT NOT NULL,
        total_cents INTEGER NOT NULL DEFAULT 0,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_billing_entitlements_f20(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f20_invoices_record ON rj_eleven_billing_invoices_f20 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_billing_invoices_f20",
        "rj_eleven_billing_entitlements_f20",
        "rj_eleven_template_steps_f19",
        "rj_eleven_onboarding_progress_f19",
        "rj_eleven_e2ee_vault_entries_f18",
        "rj_eleven_security_audit_ledger_f18",
        "rj_eleven_storage_backup_snapshots_f17",
        "rj_eleven_storage_partition_catalog_f17",
        "rj_eleven_sdk_contracts_f16",
        "rj_eleven_api_key_grants_f16",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
