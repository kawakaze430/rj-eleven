"""SQLite feature records and child mappings for R02 batch 10."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

BATCH10_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_c2pa_watermarks_f46 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    asset_sha256 TEXT NOT NULL,
    watermark_hmac TEXT NOT NULL,
    transcode_recall_pct REAL NOT NULL DEFAULT 0.0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f46_tenant_active
    ON rj_eleven_c2pa_watermarks_f46 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_c2pa_assertions_f46 (
    assertion_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    assertion_label TEXT NOT NULL,
    manifest_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_c2pa_watermarks_f46(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_dialogue_sessions_f47 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    speaker_count INTEGER NOT NULL DEFAULT 0,
    total_duration_ms INTEGER NOT NULL DEFAULT 0,
    vtt_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f47_tenant_active
    ON rj_eleven_dialogue_sessions_f47 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_dialogue_turns_f47 (
    turn_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    turn_index INTEGER NOT NULL,
    speaker_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    overlap_ms INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_dialogue_sessions_f47(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_viseme_timelines_f48 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    locale TEXT NOT NULL,
    cue_count INTEGER NOT NULL DEFAULT 0,
    timeline_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f48_tenant_active
    ON rj_eleven_viseme_timelines_f48 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_viseme_points_f48 (
    cue_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    offset_ms INTEGER NOT NULL,
    phoneme_id TEXT NOT NULL,
    viseme_code TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_viseme_timelines_f48(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_prosody_timelines_f49 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    valence_mode TEXT NOT NULL,
    keyframe_count INTEGER NOT NULL DEFAULT 0,
    vector_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f49_tenant_active
    ON rj_eleven_prosody_timelines_f49 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_prosody_keyframes_f49 (
    keyframe_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    offset_ms INTEGER NOT NULL,
    speaking_rate REAL NOT NULL,
    pitch_semitones REAL NOT NULL,
    energy_db REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_prosody_timelines_f49(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_runtime_jobs_f50 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    execution_mode TEXT NOT NULL,
    cloud_bytes_sent INTEGER NOT NULL DEFAULT 0,
    artifact_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f50_tenant_active
    ON rj_eleven_edge_runtime_jobs_f50 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_runtime_telemetry_f50 (
    tel_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_id TEXT NOT NULL,
    rtf_multiplier REAL NOT NULL,
    cloud_bytes_sent INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_edge_runtime_jobs_f50(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f46_children_record ON rj_eleven_c2pa_assertions_f46 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f47_children_record ON rj_eleven_dialogue_turns_f47 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f48_children_record ON rj_eleven_viseme_points_f48 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f49_children_record ON rj_eleven_prosody_keyframes_f49 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f50_children_record ON rj_eleven_edge_runtime_telemetry_f50 (tenant_id, record_id);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F46": (
        "rj_eleven_c2pa_watermarks_f46",
        "rj_eleven_c2pa_assertions_f46",
        ("asset_sha256", "watermark_hmac", "transcode_recall_pct"),
    ),
    "R02-F47": (
        "rj_eleven_dialogue_sessions_f47",
        "rj_eleven_dialogue_turns_f47",
        ("speaker_count", "total_duration_ms", "vtt_sha256"),
    ),
    "R02-F48": (
        "rj_eleven_viseme_timelines_f48",
        "rj_eleven_viseme_points_f48",
        ("locale", "cue_count", "timeline_sha256"),
    ),
    "R02-F49": (
        "rj_eleven_prosody_timelines_f49",
        "rj_eleven_prosody_keyframes_f49",
        ("valence_mode", "keyframe_count", "vector_sha256"),
    ),
    "R02-F50": (
        "rj_eleven_edge_runtime_jobs_f50",
        "rj_eleven_edge_runtime_telemetry_f50",
        ("execution_mode", "cloud_bytes_sent", "artifact_sha256"),
    ),
}


def init_batch10_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH10_SCHEMA_SQL, conn)


class SqliteBatch10Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH10_SCHEMA_SQL

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F46":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_c2pa_assertions_f46 "
                    "(assertion_row_id, record_id, tenant_id, assertion_label, manifest_sha256, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"asrt_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["assertion_label"]),
                        str(item["manifest_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F47":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_dialogue_turns_f47 "
                    "(turn_row_id, record_id, tenant_id, turn_index, speaker_id, start_ms, end_ms, overlap_ms, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"trn_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["turn_index"]),
                        str(item["speaker_id"]),
                        int(item["start_ms"]),
                        int(item["end_ms"]),
                        int(item["overlap_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F48":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_viseme_points_f48 "
                    "(cue_row_id, record_id, tenant_id, offset_ms, phoneme_id, viseme_code, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"cue_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["offset_ms"]),
                        str(item["phoneme_id"]),
                        str(item["viseme_code"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F49":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_prosody_keyframes_f49 "
                    "(keyframe_row_id, record_id, tenant_id, offset_ms, speaking_rate, pitch_semitones, energy_db, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"kf_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["offset_ms"]),
                        float(item["speaking_rate"]),
                        float(item["pitch_semitones"]),
                        float(item["energy_db"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F50":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_edge_runtime_telemetry_f50 "
                    "(tel_row_id, record_id, tenant_id, model_id, rtf_multiplier, cloud_bytes_sent, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"tel_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["model_id"]),
                        float(item["rtf_multiplier"]),
                        int(item["cloud_bytes_sent"]),
                        now,
                    ),
                )
