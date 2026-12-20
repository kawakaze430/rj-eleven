"""Alembic migration 0035: Production Batch 15 tables (R02-F71..R02-F75)."""

from __future__ import annotations

from alembic import op

from services.prod_batch15_repo import BATCH15_SCHEMA_SQL

revision = "0035_prod_batch15_f71_f75"
down_revision = "0034_prod_batch14_f66_f70"
branch_labels = None
depends_on = None


def upgrade() -> None:
    bind = op.get_bind()
    for stmt in [s.strip() for s in BATCH15_SCHEMA_SQL.split(";") if s.strip()]:
        bind.exec_driver_sql(stmt)


def downgrade() -> None:
    bind = op.get_bind()
    for table in (
        "rj_eleven_audiobook_chapters_f75",
        "rj_eleven_audiobook_jobs_f75",
        "rj_eleven_ownguard_entries_f74",
        "rj_eleven_ownguard_audits_f74",
        "rj_eleven_prosody_shifts_f73",
        "rj_eleven_prosody_guards_f73",
        "rj_eleven_room_tone_bands_f72",
        "rj_eleven_room_tone_jobs_f72",
        "rj_eleven_subtitle_cues_f71",
        "rj_eleven_subtitle_jobs_f71",
    ):
        bind.exec_driver_sql(f"DROP TABLE IF EXISTS {table}")
