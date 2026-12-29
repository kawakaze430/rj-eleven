"""SQLite feature records and child mappings for R02 batch 15."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
from core.prod_records import ReplayTupleAdapter

BATCH15_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_subtitle_jobs_f71 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    subtitle_format TEXT NOT NULL,
    cue_count INTEGER NOT NULL DEFAULT 0,
    cue_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f71_tenant_active
    ON rj_eleven_subtitle_jobs_f71 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_subtitle_cues_f71 (
    cue_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    cue_index INTEGER NOT NULL,
    text TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_subtitle_jobs_f71(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_room_tone_jobs_f72 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    noise_floor_db REAL NOT NULL DEFAULT -55.0,
    band_count INTEGER NOT NULL DEFAULT 0,
    match_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f72_tenant_active
    ON rj_eleven_room_tone_jobs_f72 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_room_tone_bands_f72 (
    band_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    freq_hz INTEGER NOT NULL,
    gain_db REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_room_tone_jobs_f72(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_prosody_guards_f73 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    pitch_semitones REAL NOT NULL DEFAULT 0.0,
    speaking_rate REAL NOT NULL DEFAULT 1.0,
    prosody_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f73_tenant_active
    ON rj_eleven_prosody_guards_f73 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_prosody_shifts_f73 (
    shift_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    shift_step INTEGER NOT NULL,
    tone TEXT NOT NULL,
    pitch_semitones REAL NOT NULL,
    speaking_rate REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_prosody_guards_f73(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_ownguard_audits_f74 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    all_approved INTEGER NOT NULL DEFAULT 0,
    checkpoint_count INTEGER NOT NULL DEFAULT 0,
    audit_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f74_tenant_active
    ON rj_eleven_ownguard_audits_f74 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_ownguard_entries_f74 (
    entry_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    license TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    allowed INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ownguard_audits_f74(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_audiobook_jobs_f75 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    chapter_count INTEGER NOT NULL DEFAULT 0,
    pending_count INTEGER NOT NULL DEFAULT 0,
    queue_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f75_tenant_active
    ON rj_eleven_audiobook_jobs_f75 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_audiobook_chapters_f75 (
    chapter_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    chapter_num INTEGER NOT NULL,
    title TEXT NOT NULL,
    word_count INTEGER NOT NULL,
    state TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_audiobook_jobs_f75(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f71_children_record ON rj_eleven_subtitle_cues_f71 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f72_children_record ON rj_eleven_room_tone_bands_f72 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f73_children_record ON rj_eleven_prosody_shifts_f73 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f74_children_record ON rj_eleven_ownguard_entries_f74 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f75_children_record ON rj_eleven_audiobook_chapters_f75 (tenant_id, record_id);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F71": (
        "rj_eleven_subtitle_jobs_f71",
        "rj_eleven_subtitle_cues_f71",
        ("subtitle_format", "cue_count", "cue_sha256"),
    ),
    "R02-F72": (
        "rj_eleven_room_tone_jobs_f72",
        "rj_eleven_room_tone_bands_f72",
        ("noise_floor_db", "band_count", "match_sha256"),
    ),
    "R02-F73": (
        "rj_eleven_prosody_guards_f73",
        "rj_eleven_prosody_shifts_f73",
        ("pitch_semitones", "speaking_rate", "prosody_sha256"),
    ),
    "R02-F74": (
        "rj_eleven_ownguard_audits_f74",
        "rj_eleven_ownguard_entries_f74",
        ("all_approved", "checkpoint_count", "audit_sha256"),
    ),
    "R02-F75": (
        "rj_eleven_audiobook_jobs_f75",
        "rj_eleven_audiobook_chapters_f75",
        ("chapter_count", "pending_count", "queue_sha256"),
    ),
}


def init_batch15_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH15_SCHEMA_SQL, conn)


class SqliteBatch15Repository(FeatureRepository):
    specs = _TABLE_CONFIG
    schema = BATCH15_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F71":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_subtitle_cues_f71
                        (cue_row_id, record_id, tenant_id, cue_index, text, start_ms, end_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"sub_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["cue_index"]),
                        str(ch["text"]),
                        int(ch["start_ms"]),
                        int(ch["end_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F72":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_room_tone_bands_f72
                        (band_row_id, record_id, tenant_id, freq_hz, gain_db, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"bnd_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["freq_hz"]),
                        float(ch["gain_db"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F73":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_prosody_shifts_f73
                        (shift_row_id, record_id, tenant_id, shift_step, tone, pitch_semitones, speaking_rate, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"shf_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["shift_step"]),
                        str(ch["tone"]),
                        float(ch["pitch_semitones"]),
                        float(ch["speaking_rate"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F74":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_ownguard_entries_f74
                        (entry_row_id, record_id, tenant_id, model_name, license, sha256, allowed, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"owg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["model_name"]),
                        str(ch["license"]),
                        str(ch["sha256"]),
                        1 if ch["allowed"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F75":
            for ch in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_audiobook_chapters_f75
                        (chapter_row_id, record_id, tenant_id, chapter_num, title, word_count, state, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"chp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["chapter_num"]),
                        str(ch["title"]),
                        int(ch["word_count"]),
                        str(ch["state"]),
                        now,
                    ),
                )
