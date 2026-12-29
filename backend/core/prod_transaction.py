"""One SQLite transaction per synchronous Studio command, including usage and events."""

from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass
import sqlite3

from core.db import db_conn


@dataclass
class Command:
    conn: sqlite3.Connection
    tenant_id: str
    actor_id: str
    feature_id: str
    method: str
    changed: bool = False
    metered: bool = False


_current: ContextVar[Command | None] = ContextVar("studio_command", default=None)


@contextmanager
def studio_command(tenant_id: str, actor_id: str, feature_id: str, method: str):
    """The route and repository run on the same worker. Acquire the lock only at mutation."""
    with db_conn() as conn:
        cmd = Command(conn, tenant_id, actor_id, feature_id, method)
        token = _current.set(cmd)
        try:
            yield cmd
            if method == "POST" and cmd.changed != cmd.metered:
                raise RuntimeError("Studio creation and usage must commit together")
        finally:
            _current.reset(token)


def current_command(tenant_id: str, feature_id: str) -> Command | None:
    cmd = _current.get()
    if cmd and (cmd.tenant_id != tenant_id or cmd.feature_id != feature_id):
        raise ValueError("Command scope mismatch")
    return cmd


@contextmanager
def studio_connection(tenant_id: str, feature_id: str):
    cmd = current_command(tenant_id, feature_id)
    if cmd is not None:
        yield cmd.conn
    else:
        with db_conn() as conn:
            yield conn
