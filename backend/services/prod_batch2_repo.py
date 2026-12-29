"""SQLite feature records and child mappings for R02 batch 2."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize

BATCH2_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_core_f06_state_f06 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    rrf_top_score REAL NOT NULL DEFAULT 0.0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f06_tenant_active
    ON rj_eleven_core_f06_state_f06 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f06_lexicon_entries (
    entry_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    grapheme TEXT NOT NULL,
    ipa_phoneme TEXT NOT NULL,
    rrf_rank INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f06_state_f06(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f07_state_f07 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    c2pa_manifest_sig TEXT NOT NULL,
    watermark_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f07_tenant_active
    ON rj_eleven_core_f07_state_f07 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f07_assertions (
    assertion_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    label TEXT NOT NULL,
    c2pa_signature TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f07_state_f07(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f08_state_f08 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    total_duration_ms INTEGER NOT NULL DEFAULT 0,
    speaker_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f08_tenant_active
    ON rj_eleven_core_f08_state_f08 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f08_turns (
    turn_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    turn_index INTEGER NOT NULL,
    speaker_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    text_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f08_state_f08(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_reliability_incidents_f09 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    zed_token TEXT NOT NULL,
    decision TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f09_tenant_active
    ON rj_eleven_reliability_incidents_f09 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_f09_rebac_tuples (
    tuple_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    subject TEXT NOT NULL,
    relation TEXT NOT NULL,
    resource TEXT NOT NULL,
    zed_token TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_reliability_incidents_f09(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_ai_routing_traces_f10 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    selected_model TEXT NOT NULL,
    dlp_redaction_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f10_tenant_active
    ON rj_eleven_ai_routing_traces_f10 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_f10_dlp_findings (
    finding_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    category TEXT NOT NULL,
    redacted_sha256 TEXT NOT NULL,
    action TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ai_routing_traces_f10(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f06_lexicon_record ON rj_eleven_core_f06_lexicon_entries (tenant_id, record_id, rrf_rank);
CREATE INDEX IF NOT EXISTS idx_f07_assertions_record ON rj_eleven_core_f07_assertions (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f08_turns_record ON rj_eleven_core_f08_turns (tenant_id, record_id, turn_index);
CREATE INDEX IF NOT EXISTS idx_f09_tuples_record ON rj_eleven_f09_rebac_tuples (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f10_findings_record ON rj_eleven_f10_dlp_findings (tenant_id, record_id);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F06": (
        "rj_eleven_core_f06_state_f06",
        "rj_eleven_core_f06_lexicon_entries",
        ("rrf_top_score",),
    ),
    "R02-F07": (
        "rj_eleven_core_f07_state_f07",
        "rj_eleven_core_f07_assertions",
        ("c2pa_manifest_sig", "watermark_sha256"),
    ),
    "R02-F08": (
        "rj_eleven_core_f08_state_f08",
        "rj_eleven_core_f08_turns",
        ("total_duration_ms", "speaker_count"),
    ),
    "R02-F09": (
        "rj_eleven_reliability_incidents_f09",
        "rj_eleven_f09_rebac_tuples",
        ("zed_token", "decision"),
    ),
    "R02-F10": (
        "rj_eleven_ai_routing_traces_f10",
        "rj_eleven_f10_dlp_findings",
        ("selected_model", "dlp_redaction_count"),
    ),
}


def init_batch2_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH2_SCHEMA_SQL, conn)


class SqliteBatch2Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH2_SCHEMA_SQL
