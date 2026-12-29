"""Persistent, process-safe admission controls and record history for Production Studio."""

from __future__ import annotations

from contextlib import contextmanager
import math
import sqlite3
import time

from core.db import db_conn

CIRCUIT_FAILURE_THRESHOLD = 5
CIRCUIT_WINDOW_SECONDS = 30.0
RATE_BUCKET_CAPACITY = 60.0
RATE_BUCKET_REFILL_PER_SEC = 10.0

STATE_SQL = """
CREATE TABLE IF NOT EXISTS prod_seen_mutations (
    tenant_id TEXT NOT NULL, mutation_id TEXT NOT NULL, PRIMARY KEY (tenant_id, mutation_id)
);
CREATE TABLE IF NOT EXISTS prod_degraded_tenants (
    tenant_id TEXT PRIMARY KEY, forced INTEGER NOT NULL CHECK (forced IN (0,1)),
    open_until REAL NOT NULL
);
CREATE TABLE IF NOT EXISTS prod_pool_failures (
    tenant_id TEXT NOT NULL, occurred_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prod_pool_window ON prod_pool_failures(tenant_id, occurred_at);
CREATE TABLE IF NOT EXISTS prod_rate_buckets (
    tenant_id TEXT NOT NULL, feature_id TEXT NOT NULL, tokens REAL NOT NULL CHECK (tokens >= 0),
    updated_at REAL NOT NULL, PRIMARY KEY (tenant_id, feature_id)
);
CREATE TABLE IF NOT EXISTS prod_record_events (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    tenant_id TEXT NOT NULL, feature_id TEXT NOT NULL, record_id TEXT NOT NULL,
    version INTEGER NOT NULL, status TEXT NOT NULL, occurred_at TEXT NOT NULL,
    checksum TEXT NOT NULL, previous TEXT NOT NULL,
    UNIQUE (tenant_id, feature_id, record_id, version)
);
"""


@contextmanager
def _state(*, write: bool = True):
    with db_conn() as conn:
        # Standalone SDK callers can initialize a fresh file before Alembic runs.
        if not conn.execute(
            "SELECT 1 FROM sqlite_master WHERE name='prod_rate_buckets'"
        ).fetchone():
            conn.executescript(STATE_SQL)
        if write:
            conn.execute("BEGIN IMMEDIATE")
        yield conn


def reset_resilience_state() -> None:
    """Clear the admission state for the current database (isolated test fixtures)."""
    with _state() as conn:
        conn.execute("DELETE FROM prod_degraded_tenants")
        conn.execute("DELETE FROM prod_rate_buckets")
        conn.execute("DELETE FROM prod_pool_failures")


def set_tenant_degraded(tenant_id: str, degraded: bool) -> None:
    with _state() as conn:
        if degraded:
            conn.execute(
                "INSERT INTO prod_degraded_tenants VALUES (?,1,0) "
                "ON CONFLICT(tenant_id) DO UPDATE SET forced=1",
                (tenant_id,),
            )
        else:
            conn.execute(
                "DELETE FROM prod_degraded_tenants WHERE tenant_id=?", (tenant_id,)
            )
            conn.execute(
                "DELETE FROM prod_pool_failures WHERE tenant_id=?", (tenant_id,)
            )


def record_tenant_pool_failure(tenant_id: str, *, now: float | None = None) -> bool:
    """Open for a cooldown after five failures in one rolling window."""
    with _state() as conn:
        ts = time.time() if now is None else now
        conn.execute(
            "DELETE FROM prod_pool_failures WHERE tenant_id=? AND occurred_at<?",
            (tenant_id, ts - CIRCUIT_WINDOW_SECONDS),
        )
        conn.execute("INSERT INTO prod_pool_failures VALUES (?,?)", (tenant_id, ts))
        count = conn.execute(
            "SELECT COUNT(*) FROM prod_pool_failures WHERE tenant_id=?", (tenant_id,)
        ).fetchone()[0]
        if count >= CIRCUIT_FAILURE_THRESHOLD:
            conn.execute(
                "INSERT INTO prod_degraded_tenants VALUES (?,0,?) "
                "ON CONFLICT(tenant_id) DO UPDATE SET open_until=max(open_until, excluded.open_until)",
                (tenant_id, ts + CIRCUIT_WINDOW_SECONDS),
            )
            conn.execute(
                "DELETE FROM prod_pool_failures WHERE tenant_id=?", (tenant_id,)
            )
        return _open(conn, tenant_id, ts)


def _open(conn: sqlite3.Connection, tenant_id: str, now: float) -> bool:
    return (
        conn.execute(
            "SELECT 1 FROM prod_degraded_tenants WHERE tenant_id=? AND (forced=1 OR open_until>?)",
            (tenant_id, now),
        ).fetchone()
        is not None
    )


def is_tenant_degraded(tenant_id: str) -> bool:
    with _state(write=False) as conn:
        return _open(conn, tenant_id, time.time())


def consume_rate_token(
    tenant_id: str,
    feature_id: str,
    *,
    capacity: float = RATE_BUCKET_CAPACITY,
    refill_per_sec: float = RATE_BUCKET_REFILL_PER_SEC,
) -> tuple[bool, float]:
    """Serialize refill and debit across workers. Use wall time that survives restarts."""
    if not (
        math.isfinite(capacity)
        and math.isfinite(refill_per_sec)
        and capacity >= 1
        and refill_per_sec > 0
    ):
        raise ValueError("Invalid token bucket configuration")
    with _state() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT tokens, updated_at FROM prod_rate_buckets WHERE tenant_id=? AND feature_id=?",
            (tenant_id, feature_id),
        ).fetchone()
        tokens, last = row if row else (capacity, now)
        available = min(capacity, tokens + max(0, now - last) * refill_per_sec)
        allowed = available >= 1
        conn.execute(
            "INSERT INTO prod_rate_buckets VALUES (?,?,?,?) ON CONFLICT(tenant_id, feature_id) "
            "DO UPDATE SET tokens=excluded.tokens, updated_at=excluded.updated_at",
            (tenant_id, feature_id, available - int(allowed), max(now, last)),
        )
        return allowed, 0 if allowed else math.ceil((1 - available) / refill_per_sec)
