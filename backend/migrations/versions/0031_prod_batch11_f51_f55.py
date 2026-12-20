"""Alembic migration 0031: Production Batch 11 tables (R02-F51..R02-F55)."""

from __future__ import annotations

from alembic import op

from services.prod_batch11_repo import BATCH11_SCHEMA_SQL

revision = "0031_prod_batch11_f51_f55"
down_revision = "0030_prod_batch10_f46_f50"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH11_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_telephony_frames_f55",
        "rj_eleven_telephony_streams_f55",
        "rj_eleven_bgm_stems_f54",
        "rj_eleven_bgm_compositions_f54",
        "rj_eleven_mastering_checks_f53",
        "rj_eleven_mastering_qc_f53",
        "rj_eleven_restoration_stages_f52",
        "rj_eleven_speech_restoration_f52",
        "rj_eleven_iso_dubbing_segments_f51",
        "rj_eleven_iso_dubbing_jobs_f51",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
