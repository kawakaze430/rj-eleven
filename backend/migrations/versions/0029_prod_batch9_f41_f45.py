"""Add normalized SQLite tables and composite indexes for Batch 9 (R02-F41..R02-F45).

Revision ID: 0029_prod_batch9_f41_f45
Revises: 0028_prod_batch8_f36_f40
Create Date: 2026-12-19 08:30:00
"""

from __future__ import annotations

from alembic import op

revision = "0029_prod_batch9_f41_f45"
down_revision = "0028_prod_batch8_f36_f40"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f41_tenant_active ON rj_eleven_grpc_synth_turns_f41 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_grpc_audio_frames_f41 (
        frame_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        frame_seq INTEGER NOT NULL,
        clause_text TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_grpc_synth_turns_f41(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f41_frames_record ON rj_eleven_grpc_audio_frames_f41 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f42_tenant_active ON rj_eleven_turn_epoch_cuts_f42 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_acked_frame_seqs_f42 (
        seq_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        acked_seq INTEGER NOT NULL,
        saved_micros INTEGER NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_turn_epoch_cuts_f42(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f42_seqs_record ON rj_eleven_acked_frame_seqs_f42 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f43_tenant_active ON rj_eleven_codeswitch_sessions_f43 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_codeswitch_spans_f43 (
        span_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        span_index INTEGER NOT NULL,
        detected_script TEXT NOT NULL,
        token_text TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_codeswitch_sessions_f43(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f43_spans_record ON rj_eleven_codeswitch_spans_f43 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f44_tenant_active ON rj_eleven_text_norm_runs_f44 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_domain_ipa_entries_f44 (
        ipa_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        term TEXT NOT NULL,
        ipa_phoneme TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_text_norm_runs_f44(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f44_ipa_record ON rj_eleven_domain_ipa_entries_f44 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f45_tenant_active ON rj_eleven_voice_consent_ledger_f45 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_consent_attestations_f45 (
        att_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        speaker_id TEXT NOT NULL,
        similarity_score REAL NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_voice_consent_ledger_f45(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f45_att_record ON rj_eleven_consent_attestations_f45 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_consent_attestations_f45",
        "rj_eleven_voice_consent_ledger_f45",
        "rj_eleven_domain_ipa_entries_f44",
        "rj_eleven_text_norm_runs_f44",
        "rj_eleven_codeswitch_spans_f43",
        "rj_eleven_codeswitch_sessions_f43",
        "rj_eleven_acked_frame_seqs_f42",
        "rj_eleven_turn_epoch_cuts_f42",
        "rj_eleven_grpc_audio_frames_f41",
        "rj_eleven_grpc_synth_turns_f41",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
