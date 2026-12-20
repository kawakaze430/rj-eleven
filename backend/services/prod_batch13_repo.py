"""Layer 1 live SQLite repository classes for Batch 13 (R02-F61..R02-F65)."""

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

BATCH13_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_ssml_autotags_f61 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tag_count INTEGER NOT NULL DEFAULT 0,
    mos_delta REAL NOT NULL DEFAULT 0.0,
    ssml_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f61_tenant_active
    ON rj_eleven_ssml_autotags_f61 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_ssml_tag_spans_f61 (
    span_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    span_index INTEGER NOT NULL,
    tag_type TEXT NOT NULL,
    tag_value TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_ssml_autotags_f61(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_tiered_routes_f62 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    selected_pool TEXT NOT NULL,
    estimated_cost_usd REAL NOT NULL DEFAULT 0.0,
    projected_ttfa_ms INTEGER NOT NULL DEFAULT 0,
    gross_margin_pct REAL NOT NULL DEFAULT 0.0,
    route_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f62_tenant_active
    ON rj_eleven_tiered_routes_f62 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_tiered_route_legs_f62 (
    leg_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    leg_order INTEGER NOT NULL,
    pool_name TEXT NOT NULL,
    model_id TEXT NOT NULL,
    estimated_cost_usd REAL NOT NULL,
    projected_ttfa_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_tiered_routes_f62(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_spatial_mixes_f63 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    spatial_format TEXT NOT NULL,
    stem_count INTEGER NOT NULL DEFAULT 0,
    render_eta_sec REAL NOT NULL DEFAULT 0.0,
    mix_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f63_tenant_active
    ON rj_eleven_spatial_mixes_f63 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_spatial_stems_f63 (
    stem_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stem_id TEXT NOT NULL,
    stem_type TEXT NOT NULL,
    pan REAL NOT NULL,
    ducking_db REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_spatial_mixes_f63(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_advisory_packs_f64 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    dialect_count INTEGER NOT NULL DEFAULT 0,
    slow_cadence_rate REAL NOT NULL DEFAULT 0.85,
    pack_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f64_tenant_active
    ON rj_eleven_advisory_packs_f64 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_advisory_dialects_f64 (
    dialect_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    dialect_code TEXT NOT NULL,
    codecs TEXT NOT NULL,
    back_translation_fidelity REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_advisory_packs_f64(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_interpreter_sessions_f65 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    total_lag_ms INTEGER NOT NULL DEFAULT 0,
    preserve_timbre INTEGER NOT NULL DEFAULT 1,
    relay_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f65_tenant_active
    ON rj_eleven_interpreter_sessions_f65 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_interpreter_hops_f65 (
    hop_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    hop_order INTEGER NOT NULL,
    stage TEXT NOT NULL,
    latency_ms INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_interpreter_sessions_f65(id) ON DELETE CASCADE
);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F61": (
        "rj_eleven_ssml_autotags_f61",
        "rj_eleven_ssml_tag_spans_f61",
        ("tag_count", "mos_delta", "ssml_sha256"),
    ),
    "R02-F62": (
        "rj_eleven_tiered_routes_f62",
        "rj_eleven_tiered_route_legs_f62",
        ("selected_pool", "estimated_cost_usd", "projected_ttfa_ms", "gross_margin_pct", "route_sha256"),
    ),
    "R02-F63": (
        "rj_eleven_spatial_mixes_f63",
        "rj_eleven_spatial_stems_f63",
        ("spatial_format", "stem_count", "render_eta_sec", "mix_sha256"),
    ),
    "R02-F64": (
        "rj_eleven_advisory_packs_f64",
        "rj_eleven_advisory_dialects_f64",
        ("dialect_count", "slow_cadence_rate", "pack_sha256"),
    ),
    "R02-F65": (
        "rj_eleven_interpreter_sessions_f65",
        "rj_eleven_interpreter_hops_f65",
        ("total_lag_ms", "preserve_timbre", "relay_sha256"),
    ),
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_batch13_tables() -> None:
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        for stmt in [s.strip() for s in BATCH13_SCHEMA_SQL.split(";") if s.strip()]:
            conn.execute(stmt)


class SqliteBatch13Repository:
    """Live SQLite repository for Batch 13 parent/child tables."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_CONFIG:
            raise ValueError(f"Unknown Batch 13 feature_id: {feature_id}")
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
        init_batch13_tables()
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
        if self.feature_id == "R02-F61":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (span_row_id, record_id, tenant_id, span_index, tag_type, tag_value, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"span_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["span_index"]),
                        str(ch["tag_type"]),
                        str(ch["tag_value"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F62":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (leg_row_id, record_id, tenant_id, leg_order, pool_name, model_id, estimated_cost_usd, projected_ttfa_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"leg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["leg_order"]),
                        str(ch["pool_name"]),
                        str(ch["model_id"]),
                        float(ch["estimated_cost_usd"]),
                        int(ch["projected_ttfa_ms"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F63":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (stem_row_id, record_id, tenant_id, stem_id, stem_type, pan, ducking_db, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"stm_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["stem_id"]),
                        str(ch["stem_type"]),
                        float(ch["pan"]),
                        float(ch["ducking_db"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F64":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (dialect_row_id, record_id, tenant_id, dialect_code, codecs, back_translation_fidelity, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"dlg_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["dialect_code"]),
                        str(ch["codecs"]),
                        float(ch["back_translation_fidelity"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F65":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (hop_row_id, record_id, tenant_id, hop_order, stage, latency_ms, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"hop_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["hop_order"]),
                        str(ch["stage"]),
                        int(ch["latency_ms"]),
                        now,
                    ),
                )

    def get(self, *, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch13_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            return self._row_to_record(row)

    def list_by_tenant(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch13_tables()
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
        init_batch13_tables()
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
        init_batch13_tables()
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
