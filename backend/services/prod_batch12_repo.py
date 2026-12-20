"""Layer 1 live SQLite repository classes for Batch 12 (R02-F56..R02-F60)."""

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

BATCH12_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_antidrift_jobs_f56 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    chunk_count INTEGER NOT NULL DEFAULT 0,
    min_cosine_sim REAL NOT NULL DEFAULT 0.0,
    anchor_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f56_tenant_active
    ON rj_eleven_antidrift_jobs_f56 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_antidrift_chunks_f56 (
    chunk_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    chunk_index INTEGER NOT NULL,
    overlap_ms INTEGER NOT NULL,
    speaker_cosine_sim REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_antidrift_jobs_f56(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_brand_lora_jobs_f57 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    base_model TEXT NOT NULL,
    hot_swap_ms INTEGER NOT NULL DEFAULT 0,
    adapter_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f57_tenant_active
    ON rj_eleven_brand_lora_jobs_f57 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_brand_lora_epochs_f57 (
    epoch_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    epoch_num INTEGER NOT NULL,
    train_loss REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_brand_lora_jobs_f57(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_voice_vault_f58 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    key_version INTEGER NOT NULL DEFAULT 1,
    disk_bytes_written INTEGER NOT NULL DEFAULT 0,
    ciphertext_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f58_tenant_active
    ON rj_eleven_voice_vault_f58 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_voice_vault_envelopes_f58 (
    env_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    nonce_b64 TEXT NOT NULL,
    ciphertext_b64 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_voice_vault_f58(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_s2s_transfers_f59 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    target_voice_id TEXT NOT NULL,
    f0_correlation REAL NOT NULL DEFAULT 0.0,
    transfer_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f59_tenant_active
    ON rj_eleven_s2s_transfers_f59 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_s2s_metrics_f59 (
    metric_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    f0_correlation REAL NOT NULL,
    speaker_sim REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_s2s_transfers_f59(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_meeting_recaps_f60 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    attendee_count INTEGER NOT NULL DEFAULT 0,
    render_sla_sec REAL NOT NULL DEFAULT 0.0,
    recap_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f60_tenant_active
    ON rj_eleven_meeting_recaps_f60 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_meeting_recap_tracks_f60 (
    track_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    attendee_id TEXT NOT NULL,
    target_language TEXT NOT NULL,
    webhook_event TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_meeting_recaps_f60(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F56": (
        "rj_eleven_antidrift_jobs_f56",
        "rj_eleven_antidrift_chunks_f56",
        ("chunk_count", "min_cosine_sim", "anchor_sha256"),
    ),
    "R02-F57": (
        "rj_eleven_brand_lora_jobs_f57",
        "rj_eleven_brand_lora_epochs_f57",
        ("base_model", "hot_swap_ms", "adapter_sha256"),
    ),
    "R02-F58": (
        "rj_eleven_voice_vault_f58",
        "rj_eleven_voice_vault_envelopes_f58",
        ("key_version", "disk_bytes_written", "ciphertext_sha256"),
    ),
    "R02-F59": (
        "rj_eleven_s2s_transfers_f59",
        "rj_eleven_s2s_metrics_f59",
        ("target_voice_id", "f0_correlation", "transfer_sha256"),
    ),
    "R02-F60": (
        "rj_eleven_meeting_recaps_f60",
        "rj_eleven_meeting_recap_tracks_f60",
        ("attendee_count", "render_sla_sec", "recap_sha256"),
    ),
}


def init_batch12_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH12_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH12_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch12Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 12 feature: {feature_id}")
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
            init_batch12_tables(conn)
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
        if self.feature_id == "R02-F56":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_antidrift_chunks_f56 "
                    "(chunk_row_id, record_id, tenant_id, chunk_index, overlap_ms, speaker_cosine_sim, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"chk_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["chunk_index"]),
                        int(item["overlap_ms"]),
                        float(item["speaker_cosine_sim"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F57":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_brand_lora_epochs_f57 "
                    "(epoch_row_id, record_id, tenant_id, epoch_num, train_loss, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"ep_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["epoch_num"]),
                        float(item["train_loss"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F58":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_voice_vault_envelopes_f58 "
                    "(env_row_id, record_id, tenant_id, nonce_b64, ciphertext_b64, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"env_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["nonce_b64"]),
                        str(item["ciphertext_b64"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F59":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_s2s_metrics_f59 "
                    "(metric_row_id, record_id, tenant_id, f0_correlation, speaker_sim, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"mtr_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        float(item["f0_correlation"]),
                        float(item["speaker_sim"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F60":
            for item in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_meeting_recap_tracks_f60 "
                    "(track_row_id, record_id, tenant_id, attendee_id, target_language, webhook_event, created_at) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"trk_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["attendee_id"]),
                        str(item["target_language"]),
                        str(item["webhook_event"]),
                        now,
                    ),
                )

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        with db_conn() as conn:
            init_batch12_tables(conn)
            rows = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND deleted_at IS NULL "
                f"ORDER BY updated_at DESC LIMIT ? OFFSET ?",
                (tenant_id, limit, offset),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with db_conn() as conn:
            init_batch12_tables(conn)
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
            init_batch12_tables(conn)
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
            init_batch12_tables(conn)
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
