"""SQLite feature records and child mappings for R02 batch 6."""

from __future__ import annotations

import sqlite3
from core.prod_records import FeatureRepository, initialize
import secrets
from typing import Any
import json
from core.prod_records import ReplayTupleAdapter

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
CREATE INDEX IF NOT EXISTS idx_f26_replies_record ON rj_eleven_comms_reply_events_f26 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f27_tuples_record ON rj_eleven_scim_rebac_tuples_f27 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f28_edges_record ON rj_eleven_graph_edges_f28 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f29_segs_record ON rj_eleven_vad_segments_f29 (tenant_id, record_id);
CREATE INDEX IF NOT EXISTS idx_f30_boxes_record ON rj_eleven_ocr_boxes_f30 (tenant_id, record_id);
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
    initialize(BATCH6_SCHEMA_SQL, conn)


class SqliteBatch6Repository(FeatureRepository):
    specs = _TABLE_SPECS
    schema = BATCH6_SCHEMA_SQL
    result_type = ReplayTupleAdapter

    def _prepare_insert(self, conn, tenant_id, payload, extras, rows, degraded):
        super()._prepare_insert(conn, tenant_id, payload, extras, rows, degraded)
        if self.feature_id == "R02-F27":
            from services.prod_batch1_domain import canonical_sha256

            latest = conn.execute(
                "SELECT audit_chain_sha256 FROM rj_eleven_enterprise_scim_sync_f27 "
                "WHERE tenant_id=? ORDER BY rowid DESC LIMIT 1",
                (tenant_id,),
            ).fetchone()
            digest = canonical_sha256(
                {
                    "prev": latest[0] if latest else "genesis",
                    "tenant_id": tenant_id,
                    "tuples": rows,
                }
            )
            payload["audit_chain_sha256"] = extras["audit_chain_sha256"] = digest

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F26":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_comms_reply_events_f26 (reply_id, record_id, tenant_id, message_id, dkim_verified, created_at) VALUES (?, ?, ?, ?, ?, ?)",
                    (
                        f"rp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["message_id"]),
                        int(bool(r.get("dkim_verified", True))),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F27":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_scim_rebac_tuples_f27 (tuple_row_id, record_id, tenant_id, subject, relation, resource, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"tp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["subject"]),
                        str(r["relation"]),
                        str(r["resource"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F28":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_graph_edges_f28 (edge_row_id, record_id, tenant_id, source_entity, relation, target_entity, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"ge_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["source_entity"]),
                        str(r["relation"]),
                        str(r["target_entity"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F29":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_vad_segments_f29 (seg_id, record_id, tenant_id, start_ms, end_ms, rms_energy, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"vs_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(r["start_ms"]),
                        int(r["end_ms"]),
                        float(r["rms_energy"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F30":
            for r in rows:
                conn.execute(
                    "INSERT INTO rj_eleven_ocr_boxes_f30 (box_id, record_id, tenant_id, text_token, confidence, bbox_json, created_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (
                        f"bx_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(r["text"]),
                        float(r["confidence"]),
                        json.dumps(r["bbox"]),
                        now,
                    ),
                )
