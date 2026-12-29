"""SQLite feature records and child mappings for R02 batch 12."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any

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
CREATE INDEX IF NOT EXISTS idx_f56_children_record ON rj_eleven_antidrift_chunks_f56 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f57_children_record ON rj_eleven_brand_lora_epochs_f57 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f58_children_record ON rj_eleven_voice_vault_envelopes_f58 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f59_children_record ON rj_eleven_s2s_metrics_f59 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f60_children_record ON rj_eleven_meeting_recap_tracks_f60 (tenant_id, record_id);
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
    initialize(BATCH12_SCHEMA_SQL, conn)


class SqliteBatch12Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH12_SCHEMA_SQL

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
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
