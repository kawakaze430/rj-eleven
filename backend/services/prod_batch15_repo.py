"""Layer 1 live SQLite repository classes for Batch 15 (R02-F71..R02-F75)."""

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


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_batch15_tables() -> None:
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        for stmt in [s.strip() for s in BATCH15_SCHEMA_SQL.split(";") if s.strip()]:
            conn.execute(stmt)


class SqliteBatch15Repository:
    """Live SQLite repository for Batch 15 parent/child tables."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_CONFIG:
            raise ValueError(f"Unknown Batch 15 feature_id: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = _TABLE_CONFIG[feature_id]

    def _row_to_record(self, row: sqlite3.Row) -> FeatureRecord:
        extras = {col: row[col] for col in self.extra_cols}
        return FeatureRecord(
            id=row["id"],
            tenant_id=row["tenant_id"],
            idempotency_key=row["idempotency_key"],
            request_hash=row["request_hash"],
            status=row["status"],
            payload=json.loads(row["payload_json"]),
            audit_checksum=row["audit_checksum"],
            version=int(row["version"]),
            degraded_fallback=bool(row["degraded_fallback"]),
            latency_ms=float(row["latency_ms"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            extras=extras,
        )

    def create(
        self,
        *,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any],
        children: list[dict[str, Any]],
    ) -> tuple[FeatureRecord, bool]:
        init_batch15_tables()
        now = _now_iso()
        with db_conn() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key belongs to a soft-deleted record")
                if existing["request_hash"] != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different payload")
                return self._row_to_record(existing), True

            prefix = self.feature_id.lower().replace("-", "_")
            rec_id = f"{prefix}_{secrets.token_hex(8)}"
            extra_values = [extras[c] for c in self.extra_cols]
            cols = [
                "id",
                "tenant_id",
                "idempotency_key",
                "request_hash",
                "status",
                "payload_json",
                *self.extra_cols,
                "audit_checksum",
                "version",
                "degraded_fallback",
                "latency_ms",
                "deleted_at",
                "created_at",
                "updated_at",
            ]
            placeholders = ", ".join(["?"] * len(cols))
            conn.execute(
                f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})",
                (
                    rec_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    status,
                    json.dumps(payload, sort_keys=True),
                    *extra_values,
                    audit_checksum,
                    1,
                    1 if degraded_fallback else 0,
                    float(latency_ms),
                    None,
                    now,
                    now,
                ),
            )
            self._insert_children(conn, rec_id, tenant_id, children, now)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (rec_id,)).fetchone()
            assert row is not None
            return self._row_to_record(row), False

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        children: list[dict[str, Any]],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F71":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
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

    def get(self, *, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch15_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            return self._row_to_record(row)

    def list_by_tenant(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch15_tables()
        with db_conn() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (tenant_id, max(1, min(limit, 200))),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload_patch: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch15_tables()
        now = _now_iso()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Expected version {expected_version}, found {row['version']}"
                )
            payload = json.loads(row["payload_json"])
            if payload_patch:
                payload.update(payload_patch)
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET status = ?, payload_json = ?, version = version + 1, updated_at = ?
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                (status, json.dumps(payload, sort_keys=True), now, record_id, tenant_id, expected_version),
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent update conflict")
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return self._row_to_record(updated)

    def soft_delete(self, *, tenant_id: str, record_id: str) -> bool:
        init_batch15_tables()
        now = _now_iso()
        with db_conn() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            return True
