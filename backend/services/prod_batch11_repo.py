"""Layer 1 live SQLite repository classes for Batch 11 (R02-F51..R02-F55)."""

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
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH11_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH11_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch11Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 11 feature: {feature_id}")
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
            init_batch11_tables(conn)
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

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        with db_conn() as conn:
            init_batch11_tables(conn)
            rows = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND deleted_at IS NULL "
                f"ORDER BY updated_at DESC LIMIT ? OFFSET ?",
                (tenant_id, limit, offset),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with db_conn() as conn:
            init_batch11_tables(conn)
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
            init_batch11_tables(conn)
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
            init_batch11_tables(conn)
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
