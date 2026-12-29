"""Add normalized SQLite tables and composite indexes for Batch 1 (R02-F01..R02-F05).

Revision ID: 0021_prod_batch1_f01_f05
Revises: 0020_prod_auth_guard
Create Date: 2026-12-19 01:05:00
"""

from __future__ import annotations

from alembic import op

revision = "0021_prod_batch1_f01_f05"
down_revision = "0020_prod_auth_guard"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f01_tenant_active ON rj_eleven_core_f01_state_f01 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_core_f01_checkpoints (
        checkpoint_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        stage TEXT NOT NULL,
        digest TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f01_state_f01(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f01_checkpoints_record ON rj_eleven_core_f01_checkpoints (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f02_tenant_active ON rj_eleven_core_f02_state_f02 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_core_f02_chunks (
        chunk_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        chunk_sha256 TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f02_state_f02(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f02_chunks_record ON rj_eleven_core_f02_chunks (tenant_id, record_id, seq)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f03_tenant_active ON rj_eleven_core_f03_state_f03 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_core_f03_deltas (
        delta_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        lamport_clock INTEGER NOT NULL,
        delta_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f03_state_f03(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f03_deltas_record ON rj_eleven_core_f03_deltas (tenant_id, record_id, lamport_clock)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f04_tenant_active ON rj_eleven_core_f04_state_f04 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_core_f04_spans (
        span_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        start_ms INTEGER NOT NULL,
        end_ms INTEGER NOT NULL,
        span_digest TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f04_state_f04(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f04_spans_record ON rj_eleven_core_f04_spans (tenant_id, record_id, start_ms)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f05_tenant_active ON rj_eleven_core_f05_state_f05 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_core_f05_audit_chain (
        link_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        seq INTEGER NOT NULL,
        prev_hash TEXT NOT NULL,
        entry_hash TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f05_state_f05(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f05_chain_record ON rj_eleven_core_f05_audit_chain (tenant_id, record_id, seq)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for tbl in (
        "rj_eleven_core_f05_audit_chain",
        "rj_eleven_core_f05_state_f05",
        "rj_eleven_core_f04_spans",
        "rj_eleven_core_f04_state_f04",
        "rj_eleven_core_f03_deltas",
        "rj_eleven_core_f03_state_f03",
        "rj_eleven_core_f02_chunks",
        "rj_eleven_core_f02_state_f02",
        "rj_eleven_core_f01_checkpoints",
        "rj_eleven_core_f01_state_f01",
    ):
        op.execute(f"DROP TABLE IF EXISTS {tbl}")
