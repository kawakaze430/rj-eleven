"""Alembic migration 0032: Production Batch 12 tables (R02-F56..R02-F60)."""

from __future__ import annotations

from alembic import op

from services.prod_batch12_repo import BATCH12_SCHEMA_SQL

revision = "0032_prod_batch12_f56_f60"
down_revision = "0031_prod_batch11_f51_f55"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH12_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_meeting_recap_tracks_f60",
        "rj_eleven_meeting_recaps_f60",
        "rj_eleven_s2s_metrics_f59",
        "rj_eleven_s2s_transfers_f59",
        "rj_eleven_voice_vault_envelopes_f58",
        "rj_eleven_voice_vault_f58",
        "rj_eleven_brand_lora_epochs_f57",
        "rj_eleven_brand_lora_jobs_f57",
        "rj_eleven_antidrift_chunks_f56",
        "rj_eleven_antidrift_jobs_f56",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
