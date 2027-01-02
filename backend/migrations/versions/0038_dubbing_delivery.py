"""Persist tenant-scoped dubbing delivery attempts in the creation transaction."""

from alembic import op

revision = "0038_dubbing_delivery"
down_revision = "0037_prod_state"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
CREATE TABLE IF NOT EXISTS prod_dubbing_delivery (
    tenant_id TEXT NOT NULL,
    record_id TEXT NOT NULL REFERENCES rj_eleven_core_f04_state_f04(id) ON DELETE CASCADE,
    destination_hash TEXT NOT NULL,
    event_json TEXT NOT NULL,
    lease_until REAL NOT NULL DEFAULT 0,
    delivered INTEGER NOT NULL DEFAULT 0 CHECK (delivered IN (0,1)),
    PRIMARY KEY (tenant_id,record_id)
)
""")


def downgrade() -> None:
    op.drop_table("prod_dubbing_delivery")
