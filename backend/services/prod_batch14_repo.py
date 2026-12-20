"""Layer 1 live SQLite repository classes for Batch 14 (R02-F66..R02-F70)."""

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

BATCH14_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_eval_runs_f66 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    promoted INTEGER NOT NULL DEFAULT 0,
    eval_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f66_tenant_active
    ON rj_eleven_eval_runs_f66 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_eval_metrics_f66 (
    metric_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    metric_name TEXT NOT NULL,
    metric_value REAL NOT NULL,
    passed INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_eval_runs_f66(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_embed_widgets_f67 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bundle_size_kb REAL NOT NULL DEFAULT 0.0,
    cue_count INTEGER NOT NULL DEFAULT 0,
    widget_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f67_tenant_active
    ON rj_eleven_embed_widgets_f67 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_embed_cues_f67 (
    cue_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    cue_index INTEGER NOT NULL,
    word TEXT NOT NULL,
    offset_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_embed_widgets_f67(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_appliance_bundles_f68 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    model_count INTEGER NOT NULL DEFAULT 0,
    sbom_sha256 TEXT NOT NULL,
    bundle_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f68_tenant_active
    ON rj_eleven_appliance_bundles_f68 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_appliance_models_f68 (
    model_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    license TEXT NOT NULL,
    weight_sha256 TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_appliance_bundles_f68(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_royalty_settlements_f69 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    payout_usd REAL NOT NULL DEFAULT 0.0,
    settlement_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f69_tenant_active
    ON rj_eleven_royalty_settlements_f69 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_royalty_entries_f69 (
    entry_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    voice_actor_id TEXT NOT NULL,
    lora_model_id TEXT NOT NULL,
    characters_billed INTEGER NOT NULL,
    payout_usd REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_royalty_settlements_f69(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_entries_f70 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    cache_key_sha256 TEXT NOT NULL,
    hit_latency_ms REAL NOT NULL DEFAULT 0.0,
    pop_count INTEGER NOT NULL DEFAULT 0,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f70_tenant_active
    ON rj_eleven_edge_cache_entries_f70 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_edge_cache_pops_f70 (
    pop_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    region TEXT NOT NULL,
    hit_latency_ms REAL NOT NULL,
    gpu_invocations INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_edge_cache_entries_f70(id) ON DELETE CASCADE
);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F66": (
        "rj_eleven_eval_runs_f66",
        "rj_eleven_eval_metrics_f66",
        ("promoted", "eval_sha256"),
    ),
    "R02-F67": (
        "rj_eleven_embed_widgets_f67",
        "rj_eleven_embed_cues_f67",
        ("bundle_size_kb", "cue_count", "widget_sha256"),
    ),
    "R02-F68": (
        "rj_eleven_appliance_bundles_f68",
        "rj_eleven_appliance_models_f68",
        ("model_count", "sbom_sha256", "bundle_sha256"),
    ),
    "R02-F69": (
        "rj_eleven_royalty_settlements_f69",
        "rj_eleven_royalty_entries_f69",
        ("payout_usd", "settlement_sha256"),
    ),
    "R02-F70": (
        "rj_eleven_edge_cache_entries_f70",
        "rj_eleven_edge_cache_pops_f70",
        ("cache_key_sha256", "hit_latency_ms", "pop_count"),
    ),
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_batch14_tables() -> None:
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        for stmt in [s.strip() for s in BATCH14_SCHEMA_SQL.split(";") if s.strip()]:
            conn.execute(stmt)


class SqliteBatch14Repository:
    """Live SQLite repository for Batch 14 parent/child tables."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_CONFIG:
            raise ValueError(f"Unknown Batch 14 feature_id: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = _TABLE_CONFIG[feature_id]

    def _row_to_record(self, row: sqlite3.Row) -> FeatureRecord:
        extras = {col: row[col] for col in self.extra_cols}
        return FeatureRecord(
            id=row["id"],
            tenant_id=row["tenant_id"],
            idempotency_key=row["idempotency_key"],
            request_hash=row["request_hash"],
            status=row["status"],
            payload=json.loads(row["payload_json"]),
            audit_checksum=row["audit_checksum"],
            version=int(row["version"]),
            degraded_fallback=bool(row["degraded_fallback"]),
            latency_ms=float(row["latency_ms"]),
            created_at=row["created_at"],
            updated_at=row["updated_at"],
            extras=extras,
        )

    def create(
        self,
        *,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        audit_checksum: str,
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any],
        children: list[dict[str, Any]],
    ) -> tuple[FeatureRecord, bool]:
        init_batch14_tables()
        now = _now_iso()
        with db_conn() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            existing = conn.execute(
                f"SELECT * FROM {self.table} WHERE tenant_id = ? AND idempotency_key = ?",
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if existing["deleted_at"] is not None:
                    raise IdempotencyConflictError("Idempotency-Key belongs to a soft-deleted record")
                if existing["request_hash"] != request_hash:
                    raise IdempotencyConflictError("Idempotency-Key reused with different payload")
                return self._row_to_record(existing), True

            prefix = self.feature_id.lower().replace("-", "_")
            rec_id = f"{prefix}_{secrets.token_hex(8)}"
            extra_values = [extras[c] for c in self.extra_cols]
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
            placeholders = ", ".join(["?"] * len(cols))
            conn.execute(
                f"INSERT INTO {self.table} ({', '.join(cols)}) VALUES ({placeholders})",
                (
                    rec_id,
                    tenant_id,
                    idempotency_key,
                    request_hash,
                    status,
                    json.dumps(payload, sort_keys=True),
                    *extra_values,
                    audit_checksum,
                    1,
                    1 if degraded_fallback else 0,
                    float(latency_ms),
                    None,
                    now,
                    now,
                ),
            )
            self._insert_children(conn, rec_id, tenant_id, children, now)
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (rec_id,)).fetchone()
            assert row is not None
            return self._row_to_record(row), False

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        children: list[dict[str, Any]],
        now: str,
    ) -> None:
        if self.feature_id == "R02-F66":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (metric_row_id, record_id, tenant_id, metric_name, metric_value, passed, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"met_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["metric_name"]),
                        float(ch["metric_value"]),
                        1 if ch["passed"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F67":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (cue_row_id, record_id, tenant_id, cue_index, word, offset_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"cue_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["cue_index"]),
                        str(ch["word"]),
                        int(ch["offset_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F68":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (model_row_id, record_id, tenant_id, model_name, license, weight_sha256, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mdl_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["model_name"]),
                        str(ch["license"]),
                        str(ch["weight_sha256"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F69":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (entry_row_id, record_id, tenant_id, voice_actor_id, lora_model_id, characters_billed, payout_usd, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"roy_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["voice_actor_id"]),
                        str(ch["lora_model_id"]),
                        int(ch["characters_billed"]),
                        float(ch["payout_usd"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F70":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (pop_row_id, record_id, tenant_id, region, hit_latency_ms, gpu_invocations, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"pop_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["region"]),
                        float(ch["hit_latency_ms"]),
                        int(ch["gpu_invocations"]),
                        now,
                    ),
                )

    def get(self, *, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch14_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            return self._row_to_record(row)

    def list_by_tenant(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch14_tables()
        with db_conn() as conn:
            rows = conn.execute(
                f"""
                SELECT * FROM {self.table}
                WHERE tenant_id = ? AND deleted_at IS NULL
                ORDER BY updated_at DESC
                LIMIT ?
                """,
                (tenant_id, max(1, min(limit, 200))),
            ).fetchall()
            return [self._row_to_record(r) for r in rows]

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload_patch: dict[str, Any] | None = None,
    ) -> FeatureRecord:
        init_batch14_tables()
        now = _now_iso()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            if int(row["version"]) != expected_version:
                raise OptimisticLockError(
                    f"Expected version {expected_version}, found {row['version']}"
                )
            payload = json.loads(row["payload_json"])
            if payload_patch:
                payload.update(payload_patch)
            cur = conn.execute(
                f"""
                UPDATE {self.table}
                SET status = ?, payload_json = ?, version = version + 1, updated_at = ?
                WHERE id = ? AND tenant_id = ? AND version = ? AND deleted_at IS NULL
                """,
                (status, json.dumps(payload, sort_keys=True), now, record_id, tenant_id, expected_version),
            )
            if cur.rowcount == 0:
                raise OptimisticLockError("Concurrent update conflict")
            updated = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            assert updated is not None
            return self._row_to_record(updated)

    def soft_delete(self, *, tenant_id: str, record_id: str) -> bool:
        init_batch14_tables()
        now = _now_iso()
        with db_conn() as conn:
            conn.execute("PRAGMA foreign_keys = ON")
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            conn.execute(
                f"DELETE FROM {self.child_table} WHERE record_id = ? AND tenant_id = ?",
                (record_id, tenant_id),
            )
            conn.execute(
                f"UPDATE {self.table} SET deleted_at = ?, updated_at = ?, version = version + 1 WHERE id = ? AND tenant_id = ?",
                (now, now, record_id, tenant_id),
            )
            return True
