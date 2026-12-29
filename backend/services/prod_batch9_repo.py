"""SQLite feature records and child mappings for R02 batch 9."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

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
CREATE INDEX IF NOT EXISTS idx_f41_frames_record ON rj_eleven_grpc_audio_frames_f41 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f42_seqs_record ON rj_eleven_acked_frame_seqs_f42 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f43_spans_record ON rj_eleven_codeswitch_spans_f43 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f44_ipa_record ON rj_eleven_domain_ipa_entries_f44 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f45_att_record ON rj_eleven_consent_attestations_f45 (tenant_id, record_id);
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
    initialize(BATCH9_SCHEMA_SQL, conn)


class SqliteBatch9Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH9_SCHEMA_SQL

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F41":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_grpc_audio_frames_f41 (frame_row_id, record_id, tenant_id, frame_seq, clause_text, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"frm_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["frame_seq"]),
                        str(item["clause_text"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F42":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_acked_frame_seqs_f42 (seq_row_id, record_id, tenant_id, acked_seq, saved_micros, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"seq_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(item["acked_seq"]),
                        int(item["saved_micros"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F43":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_codeswitch_spans_f43 (span_row_id, record_id, tenant_id, span_index, detected_script, token_text, created_at)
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
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_domain_ipa_entries_f44 (ipa_row_id, record_id, tenant_id, term, ipa_phoneme, created_at)
                    VALUES (?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"ipa_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(item["term"]),
                        str(item["ipa_phoneme"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F45":
            for item in rows:
                conn.execute(
                    """
                    INSERT INTO rj_eleven_consent_attestations_f45 (att_row_id, record_id, tenant_id, speaker_id, similarity_score, created_at)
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
