"""Layer 1 live SQLite repository classes for Batch 6 (R02-F26..R02-F30)."""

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

BATCH6_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_comms_delivery_log_f26 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    domain TEXT NOT NULL,
    recipient_sha256 TEXT NOT NULL,
    dkim_signature TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f26_tenant_active
    ON rj_eleven_comms_delivery_log_f26 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_comms_reply_events_f26 (
    reply_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    message_id TEXT NOT NULL,
    dkim_verified INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_comms_delivery_log_f26(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_enterprise_scim_sync_f27 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    provider_type TEXT NOT NULL,
    mapped_tuple_count INTEGER NOT NULL DEFAULT 0,
    audit_chain_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f27_tenant_active
    ON rj_eleven_enterprise_scim_sync_f27 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_scim_rebac_tuples_f27 (
    tuple_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    relation TEXT NOT NULL,
    resource TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_enterprise_scim_sync_f27(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_graph_sync_entities_f28 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    seed_entity TEXT NOT NULL,
    reachable_count INTEGER NOT NULL DEFAULT 0,
    hop_depth INTEGER NOT NULL DEFAULT 2,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f28_tenant_active
    ON rj_eleven_graph_sync_entities_f28 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_graph_edges_f28 (
    edge_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    source_entity TEXT NOT NULL,
    relation TEXT NOT NULL,
    target_entity TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_graph_sync_entities_f28(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_audio_media_sessions_f29 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    language_code TEXT NOT NULL,
    detected_command TEXT NOT NULL,
    speech_segment_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f29_tenant_active
    ON rj_eleven_audio_media_sessions_f29 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_vad_segments_f29 (
    seg_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    rms_energy REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_audio_media_sessions_f29(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_ocr_extraction_jobs_f30 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    routed_engine TEXT NOT NULL,
    mean_confidence REAL NOT NULL DEFAULT 0.0,
    word_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f30_tenant_active
    ON rj_eleven_ocr_extraction_jobs_f30 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_ocr_boxes_f30 (
    box_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    text_token TEXT NOT NULL,
    confidence REAL NOT NULL,
    bbox_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ocr_extraction_jobs_f30(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F26": (
        "rj_eleven_comms_delivery_log_f26",
        "rj_eleven_comms_reply_events_f26",
        ("domain", "recipient_sha256", "dkim_signature"),
    ),
    "R02-F27": (
        "rj_eleven_enterprise_scim_sync_f27",
        "rj_eleven_scim_rebac_tuples_f27",
        ("provider_type", "mapped_tuple_count", "audit_chain_sha256"),
    ),
    "R02-F28": (
        "rj_eleven_graph_sync_entities_f28",
        "rj_eleven_graph_edges_f28",
        ("seed_entity", "reachable_count", "hop_depth"),
    ),
    "R02-F29": (
        "rj_eleven_audio_media_sessions_f29",
        "rj_eleven_vad_segments_f29",
        ("language_code", "detected_command", "speech_segment_count"),
    ),
    "R02-F30": (
        "rj_eleven_ocr_extraction_jobs_f30",
        "rj_eleven_ocr_boxes_f30",
        ("routed_engine", "mean_confidence", "word_count"),
    ),
}


def init_batch6_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH6_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH6_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch6Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 6 feature: {feature_id}")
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
        init_batch6_tables()
        now = _utc_now()
        with db_conn() as conn:
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key references a deleted record")
                return self._row_to_record(existing), True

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
            vals = [
                record_id,
                tenant_id,
                idempotency_key,
                request_hash,
                status,
                json.dumps(payload, sort_keys=True, separators=(",", ":")),
                *[extras[c] for c in self.extra_cols],
                audit_checksum,
                1,
                int(degraded_fallback),
                float(latency_ms),
                None,
                now,
                now,
            ]
            placeholders = ", ".join("?" for _ in cols)
            conn.execute(f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})", vals)
            if child_rows:
                self._insert_children(conn, record_id, tenant_id, now, child_rows)
            conn.commit()
            created = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            return self._row_to_record(created), False

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        now: str,
        rows: list[dict[str, Any]],
    ) -> None:
        if self.feature_id == "R02-F26":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (reply_id, record_id, tenant_id, message_id, dkim_verified, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (f"rp_{secrets.token_hex(6)}", record_id, tenant_id, str(r["message_id"]), int(bool(r.get("dkim_verified", True))), now),
                )
        elif self.feature_id == "R02-F27":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (tuple_row_id, record_id, tenant_id, subject, relation, resource, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"tp_{secrets.token_hex(6)}", record_id, tenant_id, str(r["subject"]), str(r["relation"]), str(r["resource"]), now),
                )
        elif self.feature_id == "R02-F28":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (edge_row_id, record_id, tenant_id, source_entity, relation, target_entity, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"ge_{secrets.token_hex(6)}", record_id, tenant_id, str(r["source_entity"]), str(r["relation"]), str(r["target_entity"]), now),
                )
        elif self.feature_id == "R02-F29":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (seg_id, record_id, tenant_id, start_ms, end_ms, rms_energy, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"vs_{secrets.token_hex(6)}", record_id, tenant_id, int(r["start_ms"]), int(r["end_ms"]), float(r["rms_energy"]), now),
                )
        elif self.feature_id == "R02-F30":
            for r in rows:
                conn.execute(
                    f"INSERT INTO {self.child_table} (box_id, record_id, tenant_id, text_token, confidence, bbox_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (f"bx_{secrets.token_hex(6)}", record_id, tenant_id, str(r["text"]), float(r["confidence"]), json.dumps(r["bbox"]), now),
                )

    def get(self, *, record_id: str, tenant_id: str) -> FeatureRecord:
        init_batch6_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch6_tables()
        with db_conn() as conn:
            rows = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND deleted_at IS NULL ORDER BY updated_at DESC LIMIT ?",
                (tenant_id, limit),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def update(
        self,
        *,
        record_id: str,
        tenant_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        latency_ms: float,
        extra_updates: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch6_tables()
        now = _utc_now()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(f"Version mismatch: expected {expected_version}, current {row['version']}")
            set_clauses = ["status = ?", "payload_json = ?", "audit_checksum = ?", "latency_ms = ?", "version = version + 1", "updated_at = ?"]
            params: list[Any] = [status, json.dumps(payload, sort_keys=True, separators=(",", ":")), audit_checksum, float(latency_ms), now]
            if extra_updates:
                for col, val in extra_updates.items():
                    if col in self.extra_cols:
                        set_clauses.append(f"{col} = ?")
                        params.append(val)
            params.extend([record_id, tenant_id, expected_version])
            cur = conn.execute(
                f"UPDATE {self.table} SET {', '.join(set_clauses)} WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL",
                params,
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent modification detected")
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            return self._row_to_record(updated)

    def soft_delete_cascade(self, *, record_id: str, tenant_id: str) -> None:
        init_batch6_tables()
        now = _utc_now()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record '{record_id}' not found")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            conn.execute(f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?", (record_id, tenant_id))
            conn.commit()
