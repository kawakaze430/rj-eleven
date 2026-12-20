"""Layer 1 live SQLite repository classes for Batch 10 (R02-F46..R02-F50)."""

from __future__ import annotations

from datetime import datetime, timezone
import json
import secrets
import sqlite3
from typing import Any

from core.db import db_conn
from core.prod_auth_guard import init_prod_auth_tables
from services.prod_batch1_repo import (
    CrossTenantAccessError,
    FeatureRecord,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
)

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
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH10_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH10_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch10Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 10 feature: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = _TABLE_SPECS[feature_id]

    def _row_to_record(self, row: sqlite3.Row) -> FeatureRecord:
        extras = {col: row[col] for col in self.extra_cols}
        return FeatureRecord(
            id=str(row["id"]),
            tenant_id=str(row["tenant_id"]),
            idempotency_key=str(row["idempotency_key"]),
            request_hash=str(row["request_hash"]),
            status=str(row["status"]),
            payload=json.loads(str(row["payload_json"])),
            audit_checksum=str(row["audit_checksum"]),
            version=int(row["version"]),
            degraded_fallback=bool(row["degraded_fallback"]),
            latency_ms=float(row["latency_ms"]),
            created_at=str(row["created_at"]),
            updated_at=str(row["updated_at"]),
            extras=extras,
        )

    def create(
        self,
        *,
        record_id: str,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any],
        child_rows: list[dict[str, Any]] | None = None,
    ) -> tuple[FeatureRecord, bool]:
        now = _utc_now()
        with db_conn() as conn:
            init_batch10_tables(conn)
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key references a deleted record and cannot be resurrected")
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                return self._row_to_record(existing), False

            c1, c2, c3 = self.extra_cols
            conn.execute(
                f"INSERT INTO {self.table} "
                f"(id, tenant_id, idempotency_key, request_hash, status, payload_json, "
                f"{c1}, {c2}, {c3}, audit_checksum, version, degraded_fallback, latency_ms, "
                f"deleted_at, created_at, updated_at) "
                f"VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 1, ?, ?, NULL, ?, ?)",
                (
                    record_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    status,
                    json.dumps(payload, sort_keys=True),
                    extras[c1],
                    extras[c2],
                    extras[c3],
                    audit_checksum,
                    1 if degraded_fallback else 0,
                    round(latency_ms, 3),
                    now,
                    now,
                ),
            )
            self._insert_children(conn, record_id, tenant_id, child_rows or [], now)
            conn.commit()
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert row is not None
            return self._row_to_record(row), True

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[dict[str, Any]],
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

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        with db_conn() as conn:
            init_batch10_tables(conn)
            rows = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND deleted_at IS NULL "
                f"ORDER BY updated_at DESC LIMIT ? OFFSET ?",
                (tenant_id, limit, offset),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with db_conn() as conn:
            init_batch10_tables(conn)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record {record_id} not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        latency_ms: float,
    ) -> FeatureRecord:
        now = _utc_now()
        with db_conn() as conn:
            init_batch10_tables(conn)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record {record_id} not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            cur_version = int(row["version"])
            if cur_version != expected_version:
                raise OptimisticLockError(f"Version conflict: expected {expected_version}, current is {cur_version}")
            conn.execute(
                f"UPDATE {self.table} SET status = ?, payload_json = ?, audit_checksum = ?, "
                f"version = version + 1, latency_ms = ?, updated_at = ? "
                f"WHERE id = ? AND tenant_id = ? AND version = ?",
                (
                    status,
                    json.dumps(payload, sort_keys=True),
                    audit_checksum,
                    round(latency_ms, 3),
                    now,
                    record_id,
                    tenant_id,
                    expected_version,
                ),
            )
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return self._row_to_record(updated)

    def soft_delete(self, tenant_id: str, record_id: str) -> FeatureRecord:
        now = _utc_now()
        with db_conn() as conn:
            init_batch10_tables(conn)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record {record_id} not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            conn.execute(f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?", (record_id, tenant_id))
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ? WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            conn.commit()
            return self._row_to_record(row)
