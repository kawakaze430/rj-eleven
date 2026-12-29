"""Alembic migration 0034: Production Batch 14 tables (R02-F66..R02-F70)."""

from __future__ import annotations

from alembic import op

from services.prod_batch14_repo import BATCH14_SCHEMA_SQL

revision = "0034_prod_batch14_f66_f70"
down_revision = "0033_prod_batch13_f61_f65"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH14_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_edge_cache_pops_f70",
        "rj_eleven_edge_cache_entries_f70",
        "rj_eleven_royalty_entries_f69",
        "rj_eleven_royalty_settlements_f69",
        "rj_eleven_appliance_models_f68",
        "rj_eleven_appliance_bundles_f68",
        "rj_eleven_embed_cues_f67",
        "rj_eleven_embed_widgets_f67",
        "rj_eleven_eval_metrics_f66",
        "rj_eleven_eval_runs_f66",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
