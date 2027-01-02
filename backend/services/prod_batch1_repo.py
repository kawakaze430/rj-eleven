"""SQLite feature records and child mappings for R02 batch 1."""

from __future__ import annotations

import sqlite3
from typing import Any
from core.prod_records import FeatureRepository, initialize
from core.prod_records import (
    CrossTenantAccessError as CrossTenantAccessError,
    FeatureRecord as FeatureRecord,
    IdempotencyConflictError as IdempotencyConflictError,
    OptimisticLockError as OptimisticLockError,
    RecordNotFoundError as RecordNotFoundError,
)

__all__ = [
    "BATCH1_SCHEMA_SQL",
    "CrossTenantAccessError",
    "FeatureRecord",
    "IdempotencyConflictError",
    "OptimisticLockError",
    "RecordNotFoundError",
    "SqliteBatch1Repository",
    "init_batch1_tables",
]


BATCH1_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_core_f01_state_f01 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f01_tenant_active
    ON rj_eleven_core_f01_state_f01 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f01_checkpoints (
    checkpoint_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stage TEXT NOT NULL,
    digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f01_state_f01(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f02_state_f02 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    encrypted_embedding_b64 TEXT NOT NULL,
    embedding_nonce_b64 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f02_tenant_active
    ON rj_eleven_core_f02_state_f02 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f02_chunks (
    chunk_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    chunk_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f02_state_f02(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f03_state_f03 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    lamport_clock INTEGER NOT NULL DEFAULT 1,
    vector_clock_json TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f03_tenant_active
    ON rj_eleven_core_f03_state_f03 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f03_deltas (
    delta_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    lamport_clock INTEGER NOT NULL,
    delta_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f03_state_f03(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f04_state_f04 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    confidence_score REAL NOT NULL,
    webhook_signature TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f04_tenant_active
    ON rj_eleven_core_f04_state_f04 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f04_spans (
    span_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    start_ms INTEGER NOT NULL,
    end_ms INTEGER NOT NULL,
    span_digest TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f04_state_f04(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f05_state_f05 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    prev_checksum TEXT NOT NULL,
    policy_verdict TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f05_tenant_active
    ON rj_eleven_core_f05_state_f05 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_core_f05_audit_chain (
    link_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    seq INTEGER NOT NULL,
    prev_hash TEXT NOT NULL,
    entry_hash TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_core_f05_state_f05(id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS idx_f01_checkpoints_record ON rj_eleven_core_f01_checkpoints (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f02_chunks_record ON rj_eleven_core_f02_chunks (tenant_id, record_id, seq);
CREATE INDEX IF NOT EXISTS idx_f03_deltas_record ON rj_eleven_core_f03_deltas (tenant_id, record_id, lamport_clock);
CREATE INDEX IF NOT EXISTS idx_f04_spans_record ON rj_eleven_core_f04_spans (tenant_id, record_id, start_ms);
CREATE INDEX IF NOT EXISTS idx_f05_chain_record ON rj_eleven_core_f05_audit_chain (tenant_id, record_id, seq);
"""

_TABLE_SPECS: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F01": ("rj_eleven_core_f01_state_f01", "rj_eleven_core_f01_checkpoints", ()),
    "R02-F02": (
        "rj_eleven_core_f02_state_f02",
        "rj_eleven_core_f02_chunks",
        ("encrypted_embedding_b64", "embedding_nonce_b64"),
    ),
    "R02-F03": (
        "rj_eleven_core_f03_state_f03",
        "rj_eleven_core_f03_deltas",
        ("lamport_clock", "vector_clock_json"),
    ),
    "R02-F04": (
        "rj_eleven_core_f04_state_f04",
        "rj_eleven_core_f04_spans",
        ("confidence_score", "webhook_signature"),
    ),
    "R02-F05": (
        "rj_eleven_core_f05_state_f05",
        "rj_eleven_core_f05_audit_chain",
        ("prev_checksum", "policy_verdict"),
    ),
}


def init_batch1_tables(conn: sqlite3.Connection | None = None) -> None:
    initialize(BATCH1_SCHEMA_SQL, conn)


class SqliteBatch1Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH1_SCHEMA_SQL

    def _write_version(
        self, conn: sqlite3.Connection, current: FeatureRecord, fields: dict[str, Any]
    ) -> None:
        # The version guard and biometric erasure must be one SQLite write.
        if self.feature_id == "R02-F02" and fields.get("status") in {
            "revoked",
            "deleted",
        }:
            fields = {
                **fields,
                "encrypted_embedding_b64": "",
                "embedding_nonce_b64": "",
            }
        super()._write_version(conn, current, fields)
