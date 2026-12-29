"""Alembic migration 0030: Production Batch 10 tables (R02-F46..R02-F50)."""

from __future__ import annotations

from alembic import op

from services.prod_batch10_repo import BATCH10_SCHEMA_SQL

revision = "0030_prod_batch10_f46_f50"
down_revision = "0029_prod_batch9_f41_f45"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH10_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_edge_runtime_telemetry_f50",
        "rj_eleven_edge_runtime_jobs_f50",
        "rj_eleven_prosody_keyframes_f49",
        "rj_eleven_prosody_timelines_f49",
        "rj_eleven_viseme_points_f48",
        "rj_eleven_viseme_timelines_f48",
        "rj_eleven_dialogue_turns_f47",
        "rj_eleven_dialogue_sessions_f47",
        "rj_eleven_c2pa_assertions_f46",
        "rj_eleven_c2pa_watermarks_f46",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
