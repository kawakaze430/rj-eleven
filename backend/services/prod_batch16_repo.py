"""Layer 1 live SQLite repository classes for Batch 16 (R02-F76..R02-F80)."""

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

BATCH16_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS rj_eleven_accent_dubs_f76 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    accent_mode TEXT NOT NULL,
    speaker_sim REAL NOT NULL DEFAULT 0.0,
    dub_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f76_tenant_active
    ON rj_eleven_accent_dubs_f76 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_accent_profiles_f76 (
    profile_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    accent_mode TEXT NOT NULL,
    phoneme_adaptation_weight REAL NOT NULL,
    speaker_sim REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_accent_dubs_f76(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_mcp_calls_f77 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    requested_chars INTEGER NOT NULL DEFAULT 0,
    mcp_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f77_tenant_active
    ON rj_eleven_mcp_calls_f77 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_mcp_invocations_f77 (
    inv_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    r22_scope TEXT NOT NULL,
    requested_chars INTEGER NOT NULL,
    consent_verified INTEGER NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_mcp_calls_f77(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_singing_jobs_f78 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    bpm INTEGER NOT NULL DEFAULT 120,
    stem_count INTEGER NOT NULL DEFAULT 0,
    sing_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f78_tenant_active
    ON rj_eleven_singing_jobs_f78 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_singing_stems_f78 (
    stem_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    stem_role TEXT NOT NULL,
    bpm INTEGER NOT NULL,
    musical_key TEXT NOT NULL,
    adherence_score REAL NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_singing_jobs_f78(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_model_strategies_f79 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    tier_name TEXT NOT NULL,
    cost_per_min_usd REAL NOT NULL DEFAULT 0.0,
    gross_margin_pct REAL NOT NULL DEFAULT 0.0,
    strat_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f79_tenant_active
    ON rj_eleven_model_strategies_f79 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_strategy_models_f79 (
    model_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    model_name TEXT NOT NULL,
    license TEXT NOT NULL,
    tier TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_model_strategies_f79(id) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS rj_eleven_nl_executions_f80 (
    id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    status TEXT NOT NULL,
    payload_json TEXT NOT NULL,
    step_count INTEGER NOT NULL DEFAULT 0,
    cost_cap_usd REAL NOT NULL DEFAULT 0.0,
    exec_sha256 TEXT NOT NULL,
    audit_checksum TEXT NOT NULL,
    version INTEGER NOT NULL DEFAULT 1,
    degraded_fallback INTEGER NOT NULL DEFAULT 0,
    latency_ms REAL NOT NULL DEFAULT 0.0,
    deleted_at TEXT DEFAULT NULL,
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    UNIQUE(tenant_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_f80_tenant_active
    ON rj_eleven_nl_executions_f80 (tenant_id, deleted_at, updated_at);

CREATE TABLE IF NOT EXISTS rj_eleven_nl_execution_steps_f80 (
    step_row_id TEXT PRIMARY KEY,
    record_id TEXT NOT NULL,
    tenant_id TEXT NOT NULL,
    exec_order INTEGER NOT NULL,
    step_id TEXT NOT NULL,
    mode TEXT NOT NULL,
    tool_name TEXT NOT NULL,
    created_at TEXT NOT NULL,
    FOREIGN KEY(record_id) REFERENCES rj_eleven_nl_executions_f80(id) ON DELETE CASCADE
);
"""

_TABLE_CONFIG: dict[str, tuple[str, str, tuple[str, ...]]] = {
    "R02-F76": (
        "rj_eleven_accent_dubs_f76",
        "rj_eleven_accent_profiles_f76",
        ("accent_mode", "speaker_sim", "dub_sha256"),
    ),
    "R02-F77": (
        "rj_eleven_mcp_calls_f77",
        "rj_eleven_mcp_invocations_f77",
        ("tool_name", "requested_chars", "mcp_sha256"),
    ),
    "R02-F78": (
        "rj_eleven_singing_jobs_f78",
        "rj_eleven_singing_stems_f78",
        ("bpm", "stem_count", "sing_sha256"),
    ),
    "R02-F79": (
        "rj_eleven_model_strategies_f79",
        "rj_eleven_strategy_models_f79",
        ("tier_name", "cost_per_min_usd", "gross_margin_pct", "strat_sha256"),
    ),
    "R02-F80": (
        "rj_eleven_nl_executions_f80",
        "rj_eleven_nl_execution_steps_f80",
        ("step_count", "cost_cap_usd", "exec_sha256"),
    ),
}


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def init_batch16_tables() -> None:
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        for stmt in [s.strip() for s in BATCH16_SCHEMA_SQL.split(";") if s.strip()]:
            conn.execute(stmt)


class SqliteBatch16Repository:
    """Live SQLite repository for Batch 16 parent/child tables."""

    def __init__(self, feature_id: str) -> None:
        if feature_id not in _TABLE_CONFIG:
            raise ValueError(f"Unknown Batch 16 feature_id: {feature_id}")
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
        init_batch16_tables()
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
        if self.feature_id == "R02-F76":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (profile_row_id, record_id, tenant_id, accent_mode, phoneme_adaptation_weight, speaker_sim, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"acc_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["accent_mode"]),
                        float(ch["phoneme_adaptation_weight"]),
                        float(ch["speaker_sim"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F77":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (inv_row_id, record_id, tenant_id, tool_name, r22_scope, requested_chars, consent_verified, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"mcp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["tool_name"]),
                        str(ch["r22_scope"]),
                        int(ch["requested_chars"]),
                        1 if ch["consent_verified"] else 0,
                        now,
                    ),
                )
        elif self.feature_id == "R02-F78":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (stem_row_id, record_id, tenant_id, stem_role, bpm, musical_key, adherence_score, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"sng_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["stem_role"]),
                        int(ch["bpm"]),
                        str(ch["musical_key"]),
                        float(ch["adherence_score"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F79":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (model_row_id, record_id, tenant_id, model_name, license, tier, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"str_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        str(ch["model_name"]),
                        str(ch["license"]),
                        str(ch["tier"]),
                        now,
                    ),
                )
        elif self.feature_id == "R02-F80":
            for ch in children:
                conn.execute(
                    f"""
                    INSERT INTO {self.child_table}
                        (step_row_id, record_id, tenant_id, exec_order, step_id, mode, tool_name, created_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        f"stp_{secrets.token_hex(6)}",
                        record_id,
                        tenant_id,
                        int(ch["exec_order"]),
                        str(ch["step_id"]),
                        str(ch["mode"]),
                        str(ch["tool_name"]),
                        now,
                    ),
                )

    def get(self, *, tenant_id: str, record_id: str) -> FeatureRecord:
        init_batch16_tables()
        with db_conn() as conn:
            row = conn.execute(f"SELECT * FROM {self.table} WHERE id = ?", (record_id,)).fetchone()
            if row is None or row["deleted_at"] is not None:
                raise RecordNotFoundError(record_id)
            if row["tenant_id"] != tenant_id:
                raise CrossTenantAccessError(record_id)
            return self._row_to_record(row)

    def list_by_tenant(self, *, tenant_id: str, limit: int = 50) -> list[FeatureRecord]:
        init_batch16_tables()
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
        init_batch16_tables()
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
        init_batch16_tables()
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
