"""Alembic migration 0036: Production Batch 16 tables (R02-F76..R02-F80)."""

from __future__ import annotations

from alembic import op

from services.prod_batch16_repo import BATCH16_SCHEMA_SQL

revision = "0036_prod_batch16_f76_f80"
down_revision = "0035_prod_batch15_f71_f75"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH16_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_nl_execution_steps_f80",
        "rj_eleven_nl_executions_f80",
        "rj_eleven_strategy_models_f79",
        "rj_eleven_model_strategies_f79",
        "rj_eleven_singing_stems_f78",
        "rj_eleven_singing_jobs_f78",
        "rj_eleven_mcp_invocations_f77",
        "rj_eleven_mcp_calls_f77",
        "rj_eleven_accent_profiles_f76",
        "rj_eleven_accent_dubs_f76",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
