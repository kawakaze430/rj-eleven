"""Centralized fail-closed server-side auth, tenant isolation, and RBAC guard.

Enforces real database-backed credentials (keyed API key digests and HMAC-SHA256
verified Bearer/cookie sessions checked against active tenant memberships) and
validated environment secrets. Never trusts raw spoofable identity/role headers
(x-tenant-id, x-actor-id, x-actor-roles, x-actor-permissions).
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.kdf.hkdf import HKDF
from fastapi import HTTPException, Request, WebSocket, WebSocketException
from starlette.concurrency import run_in_threadpool

from core.db import db_conn
from core.prod_transaction import current_command, studio_connection
from core.csrf import SAFE_HTTP_METHODS, cookie_csrf_allowed, origin_allowed

ENV_SIGNING_SECRET_VAR = "RJ_ELEVEN_SIGNING_SECRET"
MIN_SECRET_LENGTH = 32
NO_STORE_HEADERS = {"Cache-Control": "no-store"}

ROLE_HIERARCHY: dict[str, int] = {
    "viewer": 10,
    "member": 20,
    "operator": 30,
    "admin": 40,
    "owner": 50,
}

PROD_AUTH_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS prod_api_keys (
    key_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    key_hash TEXT NOT NULL UNIQUE,
    roles_json TEXT NOT NULL,
    revoked INTEGER NOT NULL DEFAULT 0,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prod_api_keys_tenant_hash
    ON prod_api_keys (tenant_id, key_hash);

CREATE TABLE IF NOT EXISTS prod_tenant_memberships (
    membership_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    roles_json TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    created_at TEXT NOT NULL,
    UNIQUE(tenant_id, actor_id)
);
CREATE INDEX IF NOT EXISTS idx_prod_memberships_tenant_actor
    ON prod_tenant_memberships (tenant_id, actor_id);

CREATE TABLE IF NOT EXISTS prod_usage_ledger (
    entry_id TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL,
    feature_id TEXT NOT NULL,
    actor_id TEXT NOT NULL,
    operation TEXT NOT NULL,
    units INTEGER NOT NULL,
    created_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_prod_usage_ledger_tenant_feature
    ON prod_usage_ledger (tenant_id, feature_id, created_at);
"""


@dataclass(frozen=True)
class AuthenticatedPrincipal:
    tenant_id: str
    actor_id: str
    roles: frozenset[str]
    auth_method: str
    credential_id: str


def get_validated_signing_secret() -> bytes:
    """Return validated signing secret from environment; fail closed if absent or weak."""
    raw = os.environ.get(ENV_SIGNING_SECRET_VAR, "").strip()
    if len(raw) < MIN_SECRET_LENGTH:
        raise RuntimeError(
            f"{ENV_SIGNING_SECRET_VAR} must be configured with at least {MIN_SECRET_LENGTH} characters"
        )
    return raw.encode("utf-8")


def derive_aes256_key(purpose: str) -> bytes:
    """Derive a 32-byte AES-256-GCM key via HMAC-SHA256 from validated env secret."""
    secret = get_validated_signing_secret()
    return hmac.new(
        secret, f"rj-eleven:aes256:{purpose}".encode("utf-8"), hashlib.sha256
    ).digest()


def hash_api_key(raw_key: str) -> str:
    """Derive a stable, domain-separated lookup key from a server-generated token."""
    return (
        HKDF(
            algorithm=hashes.SHA256(),
            length=32,
            salt=get_validated_signing_secret(),
            info=b"rj-eleven:api-key:v1",
        )
        .derive(raw_key.encode("utf-8"))
        .hex()
    )


def init_prod_auth_tables(conn: sqlite3.Connection) -> None:
    """Ensure production auth, membership, and immutable usage ledger tables exist."""
    conn.executescript(PROD_AUTH_SCHEMA_SQL)


def provision_api_key(
    tenant_id: str,
    actor_id: str,
    roles: Iterable[str],
) -> tuple[str, str]:
    """Create a database-backed API key and return (key_id, raw_key)."""
    role_list = sorted({r.strip().lower() for r in roles if r.strip()})
    if (
        not tenant_id.strip()
        or not actor_id.strip()
        or set(role_list).difference(ROLE_HIERARCHY)
    ):
        raise ValueError("Invalid tenant, actor or roles")
    key_id = f"key_{secrets.token_hex(8)}"
    # API credentials always have 256 bits of entropy, never a caller-chosen password.
    plaintext = f"rje_{secrets.token_urlsafe(32)}"
    digest = hash_api_key(plaintext)
    now = datetime.now(timezone.utc).isoformat()
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        conn.execute(
            """
            INSERT INTO prod_api_keys (key_id, tenant_id, actor_id, key_hash, roles_json, revoked, created_at)
            VALUES (?, ?, ?, ?, ?, 0, ?)
            """,
            (key_id, tenant_id, actor_id, digest, json.dumps(role_list), now),
        )
    return key_id, plaintext


def provision_membership(
    tenant_id: str,
    actor_id: str,
    roles: Iterable[str],
    *,
    active: bool = True,
) -> str:
    """Upsert a tenant membership record in SQLite."""
    role_list = sorted({r.strip().lower() for r in roles if r.strip()})
    if (
        not tenant_id.strip()
        or not actor_id.strip()
        or set(role_list).difference(ROLE_HIERARCHY)
    ):
        raise ValueError("Invalid tenant, actor or roles")
    membership_id = f"mem_{secrets.token_hex(8)}"
    now = datetime.now(timezone.utc).isoformat()
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        conn.execute(
            """
            INSERT INTO prod_tenant_memberships (membership_id, tenant_id, actor_id, roles_json, active, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(tenant_id, actor_id) DO UPDATE SET
                roles_json = excluded.roles_json,
                active = excluded.active
            """,
            (
                membership_id,
                tenant_id,
                actor_id,
                json.dumps(role_list),
                1 if active else 0,
                now,
            ),
        )
        return conn.execute(
            "SELECT membership_id FROM prod_tenant_memberships WHERE tenant_id=? AND actor_id=?",
            (tenant_id, actor_id),
        ).fetchone()[0]


def _b64url_encode(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(token: str) -> bytes:
    padding = "=" * (-len(token) % 4)
    return base64.urlsafe_b64decode(token + padding)


def issue_signed_token(
    tenant_id: str,
    actor_id: str,
    *,
    ttl_seconds: int = 3600,
) -> str:
    """Mint an HMAC-SHA256 signed session/Bearer token."""
    secret = get_validated_signing_secret()
    payload = {
        "sub": actor_id,
        "tid": tenant_id,
        "iat": int(time.time()),
        "exp": int(time.time()) + ttl_seconds,
        "jti": secrets.token_hex(8),
    }
    encoded_payload = _b64url_encode(
        json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")
    )
    sig = hmac.new(secret, encoded_payload.encode("ascii"), hashlib.sha256).digest()
    return f"{encoded_payload}.{_b64url_encode(sig)}"


def verify_signed_token(token: str) -> dict[str, object] | None:
    """Verify HMAC-SHA256 signature and expiration of a Bearer/session token."""
    parts = token.split(".")
    if len(parts) != 2 or not token.isascii() or len(token) > 4096:
        return None
    encoded_payload, encoded_sig = parts
    try:
        secret = get_validated_signing_secret()
    except RuntimeError:
        return None
    expected_sig = hmac.new(
        secret, encoded_payload.encode("ascii"), hashlib.sha256
    ).digest()
    try:
        supplied_sig = _b64url_decode(encoded_sig)
    except Exception:
        return None
    if (
        not hmac.compare_digest(expected_sig, supplied_sig)
        or _b64url_encode(supplied_sig) != encoded_sig
    ):
        return None
    try:
        payload = json.loads(_b64url_decode(encoded_payload).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    exp = payload.get("exp")
    if type(exp) is not int or exp <= int(time.time()):
        return None
    return payload


def _fail(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail={"code": code, "message": message},
        headers=NO_STORE_HEADERS,
    )


@contextmanager
def _credential_reader(transaction: sqlite3.Connection | None):
    # executescript commits an open transaction. Only bootstrap on initial auth.
    if transaction is not None:
        yield transaction
        return
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        yield conn


def _authenticate_api_key(
    raw_key: str, transaction: sqlite3.Connection | None
) -> AuthenticatedPrincipal:
    try:
        digest = hash_api_key(raw_key)
    except RuntimeError as exc:
        raise _fail(
            503, "AUTH_UNAVAILABLE", "Credential verification is unavailable"
        ) from exc
    with _credential_reader(transaction) as conn:
        row = conn.execute(
            """
            SELECT k.*, m.active, m.roles_json AS membership_roles
            FROM prod_api_keys AS k LEFT JOIN prod_tenant_memberships AS m
              ON k.tenant_id = m.tenant_id AND k.actor_id = m.actor_id
            WHERE k.key_hash = ?
            """,
            (digest,),
        ).fetchone()
    if row is None or row["revoked"] or row["active"] == 0:
        raise _fail(401, "UNAUTHENTICATED", "Invalid or revoked API key")
    if not hmac.compare_digest(str(row["key_hash"]), digest):
        raise _fail(401, "UNAUTHENTICATED", "Invalid API key digest")
    roles = frozenset(json.loads(str(row["roles_json"])))
    if row["membership_roles"] is not None:
        ceiling = max(
            (ROLE_HIERARCHY.get(r, -1) for r in json.loads(row["membership_roles"])),
            default=-1,
        )
        roles = frozenset(
            r
            for r in ROLE_HIERARCHY
            if ROLE_HIERARCHY[r] <= ceiling
            and any(
                ROLE_HIERARCHY.get(key_role, -1) >= ROLE_HIERARCHY[r]
                for key_role in roles
            )
        )
    return AuthenticatedPrincipal(
        tenant_id=str(row["tenant_id"]),
        actor_id=str(row["actor_id"]),
        roles=roles,
        auth_method="api_key",
        credential_id=str(row["key_id"]),
    )


def _authenticate_signed_token(
    token: str, method: str, transaction: sqlite3.Connection | None
) -> AuthenticatedPrincipal:
    payload = verify_signed_token(token)
    if payload is None:
        raise _fail(401, "UNAUTHENTICATED", "Invalid or expired bearer/session token")
    tenant_id = str(payload.get("tid", "")).strip()
    actor_id = str(payload.get("sub", "")).strip()
    jti = str(payload.get("jti", "")).strip()
    if not tenant_id or not actor_id:
        raise _fail(401, "UNAUTHENTICATED", "Malformed token claims")
    with _credential_reader(transaction) as conn:
        row = conn.execute(
            """
            SELECT membership_id, roles_json, active
            FROM prod_tenant_memberships
            WHERE tenant_id = ? AND actor_id = ?
            """,
            (tenant_id, actor_id),
        ).fetchone()
    if row is None or int(row["active"]) != 1:
        raise _fail(
            401, "UNAUTHENTICATED", "No active tenant membership for token subject"
        )
    roles = frozenset(json.loads(str(row["roles_json"])))
    return AuthenticatedPrincipal(
        tenant_id=tenant_id,
        actor_id=actor_id,
        roles=roles,
        auth_method=method,
        credential_id=jti or str(row["membership_id"]),
    )


def authenticate_request(request: Request) -> AuthenticatedPrincipal:
    """Extract and verify real credentials; fail closed on missing/spoofed headers."""
    return _authenticate(request, None)


def recheck_command_access(
    request: Request, principal: AuthenticatedPrincipal, transaction: sqlite3.Connection
) -> None:
    """Abort record, event and billing changes if authorization changed during I/O."""
    if not transaction.in_transaction:
        raise RuntimeError("Studio authorization must run under the write lock")
    if _authenticate(request, transaction) != principal:
        raise _fail(403, "AUTH_CHANGED", "Authorization changed during the command")


def _authenticate(
    request: Request, transaction: sqlite3.Connection | None
) -> AuthenticatedPrincipal:
    api_key = (
        request.headers.get("x-api-key") or request.headers.get("xi-api-key") or ""
    ).strip()
    auth_header = (request.headers.get("authorization") or "").strip()
    session_cookie = (request.cookies.get("rj_session") or "").strip()

    principal: AuthenticatedPrincipal | None = None
    if api_key:
        principal = _authenticate_api_key(api_key, transaction)
    elif auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()
        if not token:
            raise _fail(401, "UNAUTHENTICATED", "Empty bearer token")
        principal = _authenticate_signed_token(token, "bearer", transaction)
    elif session_cookie:
        if request.method not in SAFE_HTTP_METHODS and not cookie_csrf_allowed(request):
            raise _fail(
                403, "CSRF_REJECTED", "Invalid session request origin or CSRF marker"
            )
        principal = _authenticate_signed_token(
            session_cookie, "session_cookie", transaction
        )
    else:
        raise _fail(
            401,
            "UNAUTHENTICATED",
            "Valid API key, Bearer token, or signed session cookie required",
        )

    claimed_tenant = (request.headers.get("x-tenant-id") or "").strip()
    if claimed_tenant and claimed_tenant != principal.tenant_id:
        raise _fail(
            403,
            "TENANT_HEADER_MISMATCH",
            "Supplied x-tenant-id does not match authenticated tenant",
        )

    if request.url.path.startswith("/api/v2/rj_eleven/"):
        minimum = {
            "GET": "viewer",
            "HEAD": "viewer",
            "POST": "member",
            "PUT": "member",
            "PATCH": "member",
            "DELETE": "admin",
        }
        require_roles(principal, {minimum.get(request.method, "")})
    return principal


def enforce_tenant_access(
    principal: AuthenticatedPrincipal, target_tenant_id: str
) -> None:
    """Enforce strict tenant isolation on resource reads/writes."""
    if not target_tenant_id or principal.tenant_id != target_tenant_id:
        raise _fail(403, "TENANT_MISMATCH", "Cross-tenant resource access is forbidden")


def require_roles(
    principal: AuthenticatedPrincipal, allowed_roles: Iterable[str]
) -> None:
    """Enforce fail-closed RBAC: empty roles or insufficient tier return 403 FORBIDDEN_ROLE."""
    if not principal.roles:
        raise _fail(403, "FORBIDDEN_ROLE", "Principal has no assigned roles")
    allowed = {r.strip().lower() for r in allowed_roles if r.strip()}
    if not allowed or allowed.difference(ROLE_HIERARCHY):
        raise _fail(403, "FORBIDDEN_ROLE", "No allowed roles configured")
    min_required = min(ROLE_HIERARCHY.get(r, 999) for r in allowed)
    max_held = max((ROLE_HIERARCHY.get(r, -1) for r in principal.roles), default=-1)
    if principal.roles.isdisjoint(allowed) and max_held < min_required:
        raise _fail(403, "FORBIDDEN_ROLE", "Insufficient role for requested operation")


def record_immutable_usage(
    tenant_id: str,
    feature_id: str,
    actor_id: str,
    operation: str,
    units: int = 1,
) -> str:
    """Append an immutable usage/quota ledger row (never decremented on DELETE)."""
    entry_id = f"usg_{secrets.token_hex(8)}"
    now = datetime.now(timezone.utc).isoformat()
    cmd = current_command(tenant_id, feature_id)
    with studio_connection(tenant_id, feature_id) as conn:
        if cmd is None:
            init_prod_auth_tables(conn)
        else:
            if not cmd.changed or cmd.metered:
                raise ValueError("Duplicate usage or missing record mutation")
            actor_id = cmd.actor_id
            cmd.metered = True
        conn.execute(
            """
            INSERT INTO prod_usage_ledger (entry_id, tenant_id, feature_id, actor_id, operation, units, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                entry_id,
                tenant_id,
                feature_id,
                actor_id,
                operation,
                max(1, int(units)),
                now,
            ),
        )
    return entry_id


def get_tenant_usage_total(tenant_id: str, feature_id: str) -> int:
    """Return total immutable usage units consumed by tenant for a feature."""
    cmd = current_command(tenant_id, feature_id)
    with studio_connection(tenant_id, feature_id) as conn:
        if cmd is None:
            init_prod_auth_tables(conn)
        row = conn.execute(
            """
            SELECT COALESCE(SUM(units), 0) AS total_units
            FROM prod_usage_ledger
            WHERE tenant_id = ? AND feature_id = ?
            """,
            (tenant_id, feature_id),
        ).fetchone()
    return int(row["total_units"]) if row is not None else 0


async def authenticate_studio_socket(
    socket: WebSocket,
) -> tuple[AuthenticatedPrincipal, Request]:
    """Authenticate via a bounded first frame. Never put credentials in the URL."""
    if "origin" in socket.headers and not origin_allowed(socket):
        raise WebSocketException(code=1008)
    await socket.accept()
    try:
        frame = await asyncio.wait_for(socket.receive(), timeout=5)
        key = frame.get("text")
        if (
            not isinstance(key, str)
            or not 1 <= len(key) <= 512
            or not key.isascii()
            or not key.isprintable()
        ):
            raise WebSocketException(code=1008)
        request = Request(
            {
                "type": "http",
                "method": "GET",
                "path": socket.url.path,
                "scheme": "https" if socket.url.scheme == "wss" else "http",
                "query_string": b"",
                "headers": [(b"x-api-key", key.encode("ascii"))],
            }
        )
        principal = await run_in_threadpool(authenticate_request, request)
        return principal, request
    except (HTTPException, TimeoutError) as exc:
        raise WebSocketException(code=1008) from exc
