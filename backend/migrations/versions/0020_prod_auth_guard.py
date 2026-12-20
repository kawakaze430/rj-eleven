"""Add centralized production auth guard, membership, and immutable usage ledger tables.

Revision ID: 0020_prod_auth_guard
Revises: 0019_list_sort_indexes
Create Date: 2026-12-19 00:55:00
"""

from __future__ import annotations

from alembic import op

revision = "0020_prod_auth_guard"
down_revision = "0019_list_sort_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prod_api_keys (
            key_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            key_hash TEXT NOT NULL UNIQUE,
            roles_json TEXT NOT NULL,
            revoked INTEGER NOT NULL DEFAULT 0,
            created_at TEXT NOT NULL
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_prod_api_keys_tenant_hash ON prod_api_keys (tenant_id, key_hash)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prod_tenant_memberships (
            membership_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            roles_json TEXT NOT NULL,
            active INTEGER NOT NULL DEFAULT 1,
            created_at TEXT NOT NULL,
            UNIQUE(tenant_id, actor_id)
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_prod_memberships_tenant_actor ON prod_tenant_memberships (tenant_id, actor_id)"
    )
    op.execute(
        """
        CREATE TABLE IF NOT EXISTS prod_usage_ledger (
            entry_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            feature_id TEXT NOT NULL,
            actor_id TEXT NOT NULL,
            operation TEXT NOT NULL,
            units INTEGER NOT NULL,
            created_at TEXT NOT NULL
        )
        """
    )
    op.execute(
        "CREATE INDEX IF NOT EXISTS idx_prod_usage_ledger_tenant_feature ON prod_usage_ledger (tenant_id, feature_id, created_at)"
    )


def downgrade() -> None:
    op.execute("DROP TABLE IF EXISTS prod_usage_ledger")
    op.execute("DROP TABLE IF EXISTS prod_tenant_memberships")
    op.execute("DROP TABLE IF EXISTS prod_api_keys")
