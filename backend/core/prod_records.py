"""One tenant-scoped record protocol for the sixteen production feature batches."""

from __future__ import annotations

import json
import re
import secrets
import sqlite3
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, ClassVar

from services.prod_batch1_domain import compute_audit_checksum

from core.db import db_conn
from core.prod_auth_guard import init_prod_auth_tables
from core.prod_state import STATE_SQL
from core.prod_transaction import current_command, studio_connection


class IdempotencyConflictError(Exception):
    """The request differs or refers to a deleted record."""


class OptimisticLockError(Exception):
    """A concurrent writer committed a newer version."""


class RecordNotFoundError(Exception):
    """Missing or deleted record."""


class CrossTenantAccessError(Exception):
    """The credential does not own this record."""


@dataclass(frozen=True)
class FeatureRecord:
    id: str
    tenant_id: str
    idempotency_key: str
    request_hash: str
    status: str
    payload: dict[str, Any]
    audit_checksum: str
    version: int
    degraded_fallback: bool
    latency_ms: float
    created_at: str
    updated_at: str
    extras: dict[str, Any]


@dataclass(frozen=True)
class CreateResult:
    record: FeatureRecord
    created: bool

    @property
    def replayed(self) -> bool:
        return not self.created

    def __iter__(self):
        yield self.record
        yield self.created


class ReplayTupleAdapter(CreateResult):
    """Compatibility for the unmerged F11–30 and F61–80 routers unpacking (record, replayed)."""

    def __iter__(self):
        yield self.record
        yield self.replayed


def initialize(schema: str, conn: sqlite3.Connection | None = None) -> None:
    if conn is None:
        with db_conn() as local:
            initialize(schema, local)
        return
    init_prod_auth_tables(conn)
    conn.executescript(STATE_SQL + schema)


def _identifier(name: str) -> str:
    # Only static schema identifiers are accepted. All request data uses bound parameters.
    if not re.fullmatch(r"[a-z_][a-z_0-9]*", name):
        raise ValueError("Invalid schema identifier")
    return '"' + name + '"'


class FeatureRepository:
    specs: ClassVar[dict[str, tuple[str, str, tuple[str, ...]]]]
    schema: ClassVar[str]
    result_type: ClassVar[type[CreateResult]] = CreateResult

    def __init__(self, feature_id: str) -> None:
        if feature_id not in self.specs:
            raise ValueError(f"Unsupported feature: {feature_id}")
        self.feature_id = feature_id
        self.table, self.child_table, self.extra_cols = self.specs[feature_id]
        self._parent = _identifier(self.table)
        self._child = _identifier(self.child_table)

    @contextmanager
    def _connection(self, tenant_id: str, *, write: bool = False):
        with studio_connection(tenant_id, self.feature_id) as conn:
            if (
                not conn.in_transaction
                and conn.execute(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN (?, 'prod_record_events')",
                    (self.table,),
                ).fetchone()[0]
                != 2
            ):
                initialize(self.schema, conn)
            if write and not conn.in_transaction:
                conn.execute("BEGIN IMMEDIATE")
            yield conn

    def _record(self, row: sqlite3.Row) -> FeatureRecord:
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
            extras={col: row[col] for col in self.extra_cols},
        )

    def _read(
        self, conn: sqlite3.Connection, tenant_id: str, record_id: str
    ) -> FeatureRecord:
        row = conn.execute(
            " ".join(("SELECT * FROM", self._parent, "WHERE id=?")), (record_id,)
        ).fetchone()
        if row is None or row["deleted_at"] is not None:
            raise RecordNotFoundError(record_id)
        if row["tenant_id"] != tenant_id:
            raise CrossTenantAccessError("Cross-tenant access denied")
        return self._record(row)

    def _event(
        self, conn: sqlite3.Connection, rec: FeatureRecord, previous: str
    ) -> None:
        conn.execute(
            "INSERT INTO prod_record_events "
            "(tenant_id,feature_id,record_id,version,status,occurred_at,checksum,previous) VALUES (?,?,?,?,?,?,?,?)",
            (
                rec.tenant_id,
                self.feature_id,
                rec.id,
                rec.version,
                rec.status,
                rec.updated_at,
                rec.audit_checksum,
                previous,
            ),
        )
        cmd = current_command(rec.tenant_id, self.feature_id)
        if cmd:
            cmd.changed = True

    def _insert_children(
        self,
        conn: sqlite3.Connection,
        record_id: str,
        tenant_id: str,
        rows: list[Any],
        now: str,
    ) -> None:
        # Early routers pass a parameterized insert and values. Reconstruct the insert
        # from the declared child schema, never execute a caller-provided statement.
        columns = [
            r["name"]
            for r in conn.execute(
                "SELECT name FROM pragma_table_info(?) ORDER BY cid",
                (self.child_table,),
            )
        ]
        if columns[1:3] != ["record_id", "tenant_id"]:
            raise ValueError("Invalid child schema")
        statement = " ".join(
            (
                "INSERT INTO",
                self._child,
                "VALUES (" + ",".join("?" for _ in columns) + ")",
            )
        )
        for _, values in rows:
            if values[1:3] != (record_id, tenant_id):
                raise ValueError("Invalid child owner")
            conn.execute(statement, values)

    def _prepare_insert(
        self,
        conn: sqlite3.Connection,
        tenant_id: str,
        payload: dict[str, Any],
        extras: dict[str, Any],
        rows: list[Any],
        degraded: bool,
    ) -> None:
        """Validate caller-supplied metadata before computing the signed record."""
        if extras.keys() != set(self.extra_cols):
            raise ValueError("Unexpected feature metadata")

    def _result(self, record: FeatureRecord, created: bool) -> CreateResult:
        # The public repository contract always unpacks as (record, created).
        # Only legacy HTTP handlers bound by install_studio_routes need the old tuple.
        if current_command(record.tenant_id, self.feature_id):
            return self.result_type(record, created)
        return CreateResult(record, created)

    def replay(self, tenant_id: str, key: str, digest: str) -> FeatureRecord | None:
        """Avoid repeating inference on replay. create() still checks under the write lock."""
        with self._connection(tenant_id) as conn:
            row = conn.execute(
                " ".join(
                    (
                        "SELECT * FROM",
                        self._parent,
                        "WHERE tenant_id=? AND idempotency_key=?",
                    )
                ),
                (tenant_id, key),
            ).fetchone()
            if row is None:
                return None
            if row["deleted_at"] is not None or row["request_hash"] != digest:
                raise IdempotencyConflictError("Idempotency-Key was already used")
            return self._record(row)

    def create(
        self,
        *,
        tenant_id: str,
        idempotency_key: str,
        request_hash: str,
        status: str,
        payload: dict[str, Any],
        degraded_fallback: bool,
        latency_ms: float,
        extras: dict[str, Any] | None = None,
        child_rows: list[Any] | None = None,
        children: list[dict[str, Any]] | None = None,
        record_id: str | None = None,
        audit_checksum: str | None = None,
    ) -> CreateResult:
        """Use result.created for every batch. Compute the signature from the actual ID."""
        if not idempotency_key.strip() or len(idempotency_key) > 256:
            raise IdempotencyConflictError("Invalid Idempotency-Key")
        with self._connection(tenant_id, write=True) as conn:
            existing = conn.execute(
                " ".join(
                    (
                        "SELECT * FROM",
                        self._parent,
                        "WHERE tenant_id=? AND idempotency_key=?",
                    )
                ),
                (tenant_id, idempotency_key),
            ).fetchone()
            if existing is not None:
                if (
                    existing["deleted_at"] is not None
                    or existing["request_hash"] != request_hash
                ):
                    raise IdempotencyConflictError("Idempotency-Key was already used")
                return self._result(self._record(existing), False)

            rid = record_id or self.feature_id.lower().replace(
                "-", "_"
            ) + "_" + secrets.token_hex(12)
            now = datetime.now(timezone.utc).isoformat()
            rows = list(child_rows or children or [])
            payload, extras = dict(payload), dict(extras or {})
            self._prepare_insert(
                conn, tenant_id, payload, extras, rows, degraded_fallback
            )
            fields = dict(
                id=rid,
                tenant_id=tenant_id,
                idempotency_key=idempotency_key,
                request_hash=request_hash,
                status=status,
                version=1,
                created_at=now,
                updated_at=now,
                audit_checksum=compute_audit_checksum(
                    tenant_id, self.feature_id, rid, 1, payload
                ),
                payload_json=json.dumps(payload, sort_keys=True, allow_nan=False),
                degraded_fallback=int(degraded_fallback),
                latency_ms=round(latency_ms, 3),
            )
            fields.update({col: extras[col] for col in self.extra_cols})
            columns = ", ".join(map(_identifier, fields))
            bindings = ", ".join("?" for _ in fields)
            statement = " ".join(
                ("INSERT INTO", self._parent, f"({columns}) VALUES ({bindings})")
            )
            conn.execute(statement, tuple(fields.values()))
            if rows:
                self._insert_children(conn, rid, tenant_id, rows, now)
            created = self._read(conn, tenant_id, rid)
            self._event(conn, created, "GENESIS")
            return self._result(created, True)

    def get(self, tenant_id: str, record_id: str) -> FeatureRecord:
        with self._connection(tenant_id) as conn:
            return self._read(conn, tenant_id, record_id)

    def list_records(
        self,
        tenant_id: str,
        *,
        limit: int = 50,
        offset: int = 0,
        include_audio: bool = True,
    ) -> list[FeatureRecord]:
        # Project media out in SQLite so a page of records never materializes all WAVs in Python.
        projection = "*"
        if not include_audio:
            columns = (
                "id",
                "tenant_id",
                "idempotency_key",
                "request_hash",
                "status",
                "audit_checksum",
                "version",
                "degraded_fallback",
                "latency_ms",
                "created_at",
                "updated_at",
                *self.extra_cols,
            )
            projection = (
                ", ".join(map(_identifier, columns))
                + ", json_remove(payload_json, '$.audio_b64') AS payload_json"
            )
        with self._connection(tenant_id) as conn:
            statement = " ".join(
                (
                    "SELECT",
                    projection,
                    "FROM",
                    self._parent,
                    "WHERE tenant_id=? AND deleted_at IS NULL ORDER BY updated_at DESC, id DESC LIMIT ? OFFSET ?",
                )
            )
            return [
                self._record(r)
                for r in conn.execute(
                    statement, (tenant_id, max(1, min(200, limit)), max(0, offset))
                )
            ]

    list_by_tenant = list_records
    list_for_tenant = list_records

    def update(
        self,
        *,
        tenant_id: str,
        record_id: str,
        expected_version: int,
        status: str,
        payload: dict[str, Any] | None = None,
        payload_patch: dict[str, Any] | None = None,
        audit_checksum: str | None = None,
        latency_ms: float | None = None,
        degraded_fallback: bool | None = None,
        extras: dict[str, Any] | None = None,
        extra_updates: dict[str, Any] | None = None,
        child_rows: list[Any] | None = None,
    ) -> FeatureRecord:
        with self._connection(tenant_id, write=True) as conn:
            current = self._read(conn, tenant_id, record_id)
            if current.version != expected_version:
                raise OptimisticLockError("Stale record version")
            now = datetime.now(timezone.utc).isoformat()
            data = (
                payload
                if payload is not None
                else {**current.payload, **(payload_patch or {})}
            )
            digest = compute_audit_checksum(
                tenant_id,
                self.feature_id,
                record_id,
                current.version + 1,
                data,
                prev_checksum=current.audit_checksum,
            )
            fields: dict[str, Any] = dict(
                status=status,
                updated_at=now,
                version=current.version + 1,
                audit_checksum=digest,
                payload_json=json.dumps(data, sort_keys=True, allow_nan=False),
            )
            if latency_ms is not None:
                fields["latency_ms"] = round(latency_ms, 3)
            if degraded_fallback is not None:
                fields["degraded_fallback"] = int(degraded_fallback)
            changes = extras or extra_updates or {}
            if changes.keys() - set(self.extra_cols):
                raise ValueError("Unknown update columns")
            fields.update(changes)
            self._write_version(conn, current, fields)
            if child_rows:
                self._insert_children(conn, record_id, tenant_id, child_rows, now)
            updated = self._read(conn, tenant_id, record_id)
            self._event(conn, updated, current.audit_checksum)
            return updated

    def _write_version(
        self, conn: sqlite3.Connection, current: FeatureRecord, fields: dict[str, Any]
    ) -> None:
        assignments = ", ".join(_identifier(col) + "=?" for col in fields)
        statement = " ".join(
            (
                "UPDATE",
                self._parent,
                "SET",
                assignments,
                "WHERE id=? AND tenant_id=? AND version=? AND deleted_at IS NULL",
            )
        )
        cur = conn.execute(
            statement,
            (*fields.values(), current.id, current.tenant_id, current.version),
        )
        if cur.rowcount != 1:
            raise OptimisticLockError("Concurrent modification")

    def _delete(self, tenant_id: str, record_id: str) -> tuple[FeatureRecord, int]:
        from dataclasses import replace

        with self._connection(tenant_id, write=True) as conn:
            old = self._read(conn, tenant_id, record_id)
            now = datetime.now(timezone.utc).isoformat()
            checksum = compute_audit_checksum(
                tenant_id,
                self.feature_id,
                record_id,
                old.version + 1,
                {"deleted_at": now},
                prev_checksum=old.audit_checksum,
            )
            self._write_version(
                conn,
                old,
                dict(
                    status="deleted",
                    version=old.version + 1,
                    updated_at=now,
                    deleted_at=now,
                    audit_checksum=checksum,
                ),
            )
            deleted = replace(
                old,
                version=old.version + 1,
                updated_at=now,
                status="deleted",
                audit_checksum=checksum,
            )
            self._event(conn, deleted, old.audit_checksum)
            cur = conn.execute(
                " ".join(
                    ("DELETE FROM", self._child, "WHERE tenant_id=? AND record_id=?")
                ),
                (tenant_id, record_id),
            )
            return deleted, cur.rowcount

    def soft_delete(self, tenant_id: str, record_id: str) -> FeatureRecord:
        return self._delete(tenant_id, record_id)[0]

    def soft_delete_cascade(self, tenant_id: str, record_id: str) -> dict[str, Any]:
        rec, count = self._delete(tenant_id, record_id)
        return dict(
            id=record_id,
            deleted=True,
            deleted_at=rec.updated_at,
            cascaded_children=count,
        )

    def count_children(self, tenant_id: str, record_id: str) -> int:
        with self._connection(tenant_id) as conn:
            return conn.execute(
                " ".join(
                    (
                        "SELECT COUNT(*) FROM",
                        self._child,
                        "WHERE tenant_id=? AND record_id=?",
                    )
                ),
                (tenant_id, record_id),
            ).fetchone()[0]
