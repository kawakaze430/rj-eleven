"""SQLite feature records and child mappings for R02 batch 11."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

BATCH11_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_iso_dubbing_jobs_f51 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    target_language TEXT NOT NULL,
    max_drift_pct REAL NOT NULL DEFAULT 0.0,
    dub_manifest_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f51_tenant_active
    ON rj_eleven_iso_dubbing_jobs_f51 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_iso_dubbing_segments_f51 (
    segment_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    segment_index INTEGER NOT NULL,
    source_ms INTEGER NOT NULL,
    dubbed_ms INTEGER NOT NULL,
    drift_pct REAL NOT NULL,
    wer_pct REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_iso_dubbing_jobs_f51(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_speech_restoration_f52 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    sample_rate_hz INTEGER NOT NULL DEFAULT 48000,
    snr_gain_db REAL NOT NULL DEFAULT 0.0,
    clean_wav_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f52_tenant_active
    ON rj_eleven_speech_restoration_f52 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_restoration_stages_f52 (
    stage_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stage_name TEXT NOT NULL,
    pesq_delta REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_speech_restoration_f52(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_mastering_qc_f53 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    standard TEXT NOT NULL,
    qc_passed INTEGER NOT NULL DEFAULT 0,
    master_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f53_tenant_active
    ON rj_eleven_mastering_qc_f53 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_mastering_checks_f53 (
    check_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    measured_val REAL NOT NULL,
    passed INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_mastering_qc_f53(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_bgm_compositions_f54 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    model_license TEXT NOT NULL,
    duration_sec INTEGER NOT NULL DEFAULT 0,
    track_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f54_tenant_active
    ON rj_eleven_bgm_compositions_f54 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_bgm_stems_f54 (
    stem_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stem_role TEXT NOT NULL,
    ducking_db REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_bgm_compositions_f54(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_telephony_streams_f55 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    codec TEXT NOT NULL,
    sample_rate_hz INTEGER NOT NULL DEFAULT 8000,
    frame_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f55_tenant_active
    ON rj_eleven_telephony_streams_f55 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_telephony_frames_f55 (
    frame_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    codec TEXT NOT NULL,
    transcode_overhead_ms REAL NOT NULL,
    stoi_score REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_telephony_streams_f55(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f51_children_record ON rj_eleven_iso_dubbing_segments_f51 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f52_children_record ON rj_eleven_restoration_stages_f52 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f53_children_record ON rj_eleven_mastering_checks_f53 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f54_children_record ON rj_eleven_bgm_stems_f54 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f55_children_record ON rj_eleven_telephony_frames_f55 (tenant_id, record_id);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F51": (
        "rj_eleven_iso_dubbing_jobs_f51",
        "rj_eleven_iso_dubbing_segments_f51",
        ("target_language", "max_drift_pct", "dub_manifest_sha256"),
    ),
    "R02-F52": (
        "rj_eleven_speech_restoration_f52",
        "rj_eleven_restoration_stages_f52",
        ("sample_rate_hz", "snr_gain_db", "clean_wav_sha256"),
    ),
    "R02-F53": (
        "rj_eleven_mastering_qc_f53",
        "rj_eleven_mastering_checks_f53",
        ("standard", "qc_passed", "master_sha256"),
    ),
    "R02-F54": (
        "rj_eleven_bgm_compositions_f54",
        "rj_eleven_bgm_stems_f54",
        ("model_license", "duration_sec", "track_sha256"),
    ),
    "R02-F55": (
        "rj_eleven_telephony_streams_f55",
        "rj_eleven_telephony_frames_f55",
        ("codec", "sample_rate_hz", "frame_sha256"),
    ),
}


def init_batch11_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH11_SCHEMA_SQL, conn)


class SqliteBatch11Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH11_SCHEMA_SQL

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F51":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_iso_dubbing_segments_f51 "
                    "(segment_row_id, record_id, tenant_id, segment_index, source_ms, dubbed_ms, drift_pct, wer_pct, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"seg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["segment_index"]),
                        int(item["source_ms"]),
                        int(item["dubbed_ms"]),
                        float(item["drift_pct"]),
                        float(item["wer_pct"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F52":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_restoration_stages_f52 "
                    "(stage_row_id, record_id, tenant_id, stage_name, pesq_delta, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"stg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["stage_name"]),
                        float(item["pesq_delta"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F53":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_mastering_checks_f53 "
                    "(check_row_id, record_id, tenant_id, metric_name, measured_val, passed, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"chk_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["metric_name"]),
                        float(item["measured_val"]),
                        1 if item["passed"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F54":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_bgm_stems_f54 "
                    "(stem_row_id, record_id, tenant_id, stem_role, ducking_db, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"stm_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["stem_role"]),
                        float(item["ducking_db"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F55":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_telephony_frames_f55 "
                    "(frame_row_id, record_id, tenant_id, codec, transcode_overhead_ms, stoi_score, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"frm_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["codec"]),
                        float(item["transcode_overhead_ms"]),
                        float(item["stoi_score"]),
                        now,
                    ),
                )
