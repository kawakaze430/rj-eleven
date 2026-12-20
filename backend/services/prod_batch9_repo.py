"""Layer 1 live SQLite repository classes for Batch 9 (R02-F41..R02-F45)."""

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

BATCH9_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_grpc_synth_turns_f41 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    codec TEXT NOT NULL,
    frame_count INTEGER NOT NULL DEFAULT 0,
    stream_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f41_tenant_active
    ON rj_eleven_grpc_synth_turns_f41 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_grpc_audio_frames_f41 (
    frame_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    frame_seq INTEGER NOT NULL,
    clause_text TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_grpc_synth_turns_f41(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_turn_epoch_cuts_f42 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    turn_epoch INTEGER NOT NULL,
    billed_micros INTEGER NOT NULL DEFAULT 0,
    receipt_hmac TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f42_tenant_active
    ON rj_eleven_turn_epoch_cuts_f42 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_acked_frame_seqs_f42 (
    seq_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    acked_seq INTEGER NOT NULL,
    saved_micros INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_turn_epoch_cuts_f42(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_codeswitch_sessions_f43 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    primary_locale TEXT NOT NULL,
    span_count INTEGER NOT NULL DEFAULT 0,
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
CREATE INDEX IF NOT EXISTS idx_f43_tenant_active
    ON rj_eleven_codeswitch_sessions_f43 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_codeswitch_spans_f43 (
    span_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    span_index INTEGER NOT NULL,
    detected_script TEXT NOT NULL,
    token_text TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_codeswitch_sessions_f43(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_text_norm_runs_f44 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    normalized_sha256 TEXT NOT NULL,
    rules_applied INTEGER NOT NULL DEFAULT 0,
    glossary_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f44_tenant_active
    ON rj_eleven_text_norm_runs_f44 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_domain_ipa_entries_f44 (
    ipa_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    term TEXT NOT NULL,
    ipa_phoneme TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_text_norm_runs_f44(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_voice_consent_ledger_f45 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    speaker_id TEXT NOT NULL,
    challenge_sha256 TEXT NOT NULL,
    consent_receipt_hmac TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f45_tenant_active
    ON rj_eleven_voice_consent_ledger_f45 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_consent_attestations_f45 (
    att_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    speaker_id TEXT NOT NULL,
    similarity_score REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_voice_consent_ledger_f45(id) ON DELETE CASCADE
);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F41": (
        "rj_eleven_grpc_synth_turns_f41",
        "rj_eleven_grpc_audio_frames_f41",
        ("codec", "frame_count", "stream_sha256"),
    ),
    "R02-F42": (
        "rj_eleven_turn_epoch_cuts_f42",
        "rj_eleven_acked_frame_seqs_f42",
        ("turn_epoch", "billed_micros", "receipt_hmac"),
    ),
    "R02-F43": (
        "rj_eleven_codeswitch_sessions_f43",
        "rj_eleven_codeswitch_spans_f43",
        ("primary_locale", "span_count", "prosody_sha256"),
    ),
    "R02-F44": (
        "rj_eleven_text_norm_runs_f44",
        "rj_eleven_domain_ipa_entries_f44",
        ("normalized_sha256", "rules_applied", "glossary_count"),
    ),
    "R02-F45": (
        "rj_eleven_voice_consent_ledger_f45",
        "rj_eleven_consent_attestations_f45",
        ("speaker_id", "challenge_sha256", "consent_receipt_hmac"),
    ),
}


def init_batch9_tables(conn: sqlite3.Connection | None = None) -> None:
    if conn is not None:
        init_prod_auth_tables(conn)
        conn.executescript(BATCH9_SCHEMA_SQL)
        conn.commit()
        return
    with db_conn() as c:
        init_prod_auth_tables(c)
        c.executescript(BATCH9_SCHEMA_SQL)
        c.commit()


def _utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


class SqliteBatch9Repository:
    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_SPECS:
            raise ValueError(f"Unsupported Batch 9 feature: {feature_id}")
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
        init_batch9_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key belongs to a soft-deleted record")
                if str(existing["request_hash"]) != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different request payload")
                return self._row_to_record(existing), False

            extra_col_sql = ", ".join(self.extra_cols)
            extra_placeholders = ", ".join("?" for _ in self.extra_cols)
            extra_values = tuple(extras[col] for col in self.extra_cols)
            conn.execute(
                f"""
                INSERT INTO {self.table} (
                    id, tenant_id, idempotency_key, request_hash, status, payload_json,
                    {extra_col_sql}, audit_checksum, version, degraded_fallback, latency_ms,
                    deleted_at, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, {extra_placeholders}, ?, 1, ?, ?, NULL, ?, ?)
                """,
                (
                    record_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    status,
                    json.dumps(payload, sort_keys=True),
                    *extra_values,
                    audit_checksum,
                    1 if degraded_fallback else 0,
                    round(latency_ms, 3),
                    now,
                    now,
                ),
            )
            if child_rows:
                self._insert_children(conn, record_id, tenant_id, child_rows, now)
            conn.commit()
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert row is not None
            return self._row_to_record(row), True

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        child_rows: list[dict[str, Any]],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F41":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (frame_row_id, record_id, tenant_id, frame_seq, clause_text, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (f"frm_{secrets.token_hex(6)}", record_id, tenant_id, int(item["frame_seq"]), str(item["clause_text"]), now),
                )
        elif self.feature_id == "R02-F42":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (seq_row_id, record_id, tenant_id, acked_seq, saved_micros, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (f"seq_{secrets.token_hex(6)}", record_id, tenant_id, int(item["acked_seq"]), int(item["saved_micros"]), now),
                )
        elif self.feature_id == "R02-F43":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (span_row_id, record_id, tenant_id, span_index, detected_script, token_text, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"spn_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["span_index"]),
                        str(item["detected_script"]),
                        str(item["token_text"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F44":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (ipa_row_id, record_id, tenant_id, term, ipa_phoneme, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (f"ipa_{secrets.token_hex(6)}", record_id, tenant_id, str(item["term"]), str(item["ipa_phoneme"]), now),
                )
        elif self.feature_id == "R02-F45":
            for item in child_rows:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table} (att_row_id, record_id, tenant_id, speaker_id, similarity_score, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"att_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["speaker_id"]),
                        float(item["similarity_score"]),
                        now,
                    ),
                )

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch9_tables()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            return self._row_to_record(row)

    def list_records(self, tenant_id: str, *, limit: int = 50, offset: int = 0) -> list[FeatureRecord]:
        init_batch9_tables()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC, id DESC
                LIMIT ? OFFSET ?
                """,
                (tenant_id, limit, offset),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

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
        extras: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch9_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Version conflict: expected {expected_version}, current {int(row['version'])}"
                )
            set_clauses = [
                "status = ?",
                "payload_json = ?",
                "audit_checksum = ?",
                "version = version + 1",
                "latency_ms = ?",
                "updated_at = ?",
            ]
            params: list[Any] = [status, json.dumps(payload, sort_keys=True), audit_checksum, round(latency_ms, 3), now]
            if extras:
                for col in self.extra_cols:
                    if col in extras:
                        set_clauses.append(f"{col} = ?")
                        params.append(extras[col])
            params.extend([record_id, tenant_id, expected_version])
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET {", ".join(set_clauses)}
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                tuple(params),
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent update conflict")
            conn.commit()
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return self._row_to_record(updated)

    def soft_delete(self, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch9_tables()
        now = _utc_now()
        with db_conn() as conn:
            conn.row_factory = sqlite3.Row
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(f"Record not found: {record_id}")
            if str(row["tenant_id"]) != tenant_id:
                raise CrossTenantAccessError("Cross-tenant access denied")
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ? WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.commit()
            return self._row_to_record(row)
