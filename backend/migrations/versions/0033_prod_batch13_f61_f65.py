"""Alembic migration 0033: Production Batch 13 tables (R02-F61..R02-F65)."""

from __future__ import annotations

from alembic import op

from services.prod_batch13_repo import BATCH13_SCHEMA_SQL

revision = "0033_prod_batch13_f61_f65"
down_revision = "0032_prod_batch12_f56_f60"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH13_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_interpreter_hops_f65",
        "rj_eleven_interpreter_sessions_f65",
        "rj_eleven_advisory_dialects_f64",
        "rj_eleven_advisory_packs_f64",
        "rj_eleven_spatial_stems_f63",
        "rj_eleven_spatial_mixes_f63",
        "rj_eleven_tiered_route_legs_f62",
        "rj_eleven_tiered_routes_f62",
        "rj_eleven_ssml_tag_spans_f61",
        "rj_eleven_ssml_autotags_f61",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
