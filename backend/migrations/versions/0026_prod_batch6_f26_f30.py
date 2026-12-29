"""Add normalized SQLite tables and composite indexes for Batch 6 (R02-F26..R02-F30).

Revision ID: 0026_prod_batch6_f26_f30
Revises: 0025_prod_batch5_f21_f25
Create Date: 2026-12-19 05:41:00
"""

from __future__ import annotations

from alembic import op

revision = "0026_prod_batch6_f26_f30"
down_revision = "0025_prod_batch5_f21_f25"
branch_labels = None
depends_on = None

_STATEMENTS = (
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f26_tenant_active ON rj_eleven_comms_delivery_log_f26 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_comms_reply_events_f26 (
        reply_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        message_id TEXT NOT NULL,
        dkim_verified INTEGER NOT NULL DEFAULT 1,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_comms_delivery_log_f26(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f26_replies_record ON rj_eleven_comms_reply_events_f26 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f27_tenant_active ON rj_eleven_enterprise_scim_sync_f27 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_scim_rebac_tuples_f27 (
        tuple_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        subject TEXT NOT NULL,
        relation TEXT NOT NULL,
        resource TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_enterprise_scim_sync_f27(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f27_tuples_record ON rj_eleven_scim_rebac_tuples_f27 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f28_tenant_active ON rj_eleven_graph_sync_entities_f28 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_graph_edges_f28 (
        edge_row_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        source_entity TEXT NOT NULL,
        relation TEXT NOT NULL,
        target_entity TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_graph_sync_entities_f28(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f28_edges_record ON rj_eleven_graph_edges_f28 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f29_tenant_active ON rj_eleven_audio_media_sessions_f29 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_vad_segments_f29 (
        seg_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        start_ms INTEGER NOT NULL,
        end_ms INTEGER NOT NULL,
        rms_energy REAL NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_audio_media_sessions_f29(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f29_segs_record ON rj_eleven_vad_segments_f29 (tenant_id, record_id)",
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f30_tenant_active ON rj_eleven_ocr_extraction_jobs_f30 (tenant_id, deleted_at, updated_at)",
    """
    CREATE TABLE IF NOT EXISTS rj_eleven_ocr_boxes_f30 (
        box_id TEXT PRIMARY KEY,
        record_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        text_token TEXT NOT NULL,
        confidence REAL NOT NULL,
        bbox_json TEXT NOT NULL,
        created_at TEXT NOT NULL,
        FOREIGN KEY(record_id) REFERENCES rj_eleven_ocr_extraction_jobs_f30(id) ON DELETE CASCADE
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_f30_boxes_record ON rj_eleven_ocr_boxes_f30 (tenant_id, record_id)",
)


def upgrade() -> None:
    for stmt in _STATEMENTS:
        op.execute(stmt)


def downgrade() -> None:
    for table in (
        "rj_eleven_ocr_boxes_f30",
        "rj_eleven_ocr_extraction_jobs_f30",
        "rj_eleven_vad_segments_f29",
        "rj_eleven_audio_media_sessions_f29",
        "rj_eleven_graph_edges_f28",
        "rj_eleven_graph_sync_entities_f28",
        "rj_eleven_scim_rebac_tuples_f27",
        "rj_eleven_enterprise_scim_sync_f27",
        "rj_eleven_comms_reply_events_f26",
        "rj_eleven_comms_delivery_log_f26",
    ):
        op.execute(f"DROP TABLE IF EXISTS {table}")
