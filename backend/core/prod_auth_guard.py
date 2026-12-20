"""Centralized fail-closed server-side auth, tenant isolation, and RBAC guard.

Enforces real database-backed credentials (SHA-256 API keys and HMAC-SHA256
verified Bearer/cookie sessions checked against active tenant memberships) and
validated environment secrets. Never trusts raw spoofable identity/role headers
(x-tenant-id, x-actor-id, x-actor-roles, x-actor-permissions).
"""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import secrets
import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Iterable

from fastapi import HTTPException, Request

from core.db import db_conn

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
    return hmac.new(secret, f"rj-eleven:aes256:{purpose}".encode("utf-8"), hashlib.sha256).digest()


def hash_api_key(raw_key: str) -> str:
    """Compute canonical SHA-256 hex digest for API key lookup."""
    return hashlib.sha256(raw_key.encode("utf-8")).hexdigest()


def init_prod_auth_tables(conn: sqlite3.Connection) -> None:
    """Ensure production auth, membership, and immutable usage ledger tables exist."""
    conn.executescript(PROD_AUTH_SCHEMA_SQL)


def provision_api_key(
    tenant_id: str,
    actor_id: str,
    roles: Iterable[str],
    *,
    raw_key: str | None = None,
) -> tuple[str, str]:
    """Create a database-backed API key and return (key_id, raw_key)."""
    role_list = sorted({r.strip().lower() for r in roles if r.strip()})
    key_id = f"key_{secrets.token_hex(8)}"
    plaintext = raw_key or f"rje_{secrets.token_urlsafe(32)}"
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
            (membership_id, tenant_id, actor_id, json.dumps(role_list), 1 if active else 0, now),
        )
    return membership_id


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
    encoded_payload = _b64url_encode(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8"))
    sig = hmac.new(secret, encoded_payload.encode("ascii"), hashlib.sha256).digest()
    return f"{encoded_payload}.{_b64url_encode(sig)}"


def verify_signed_token(token: str) -> dict[str, object] | None:
    """Verify HMAC-SHA256 signature and expiration of a Bearer/session token."""
    parts = token.split(".")
    if len(parts) != 2:
        return None
    encoded_payload, encoded_sig = parts
    try:
        secret = get_validated_signing_secret()
    except RuntimeError:
        return None
    expected_sig = hmac.new(secret, encoded_payload.encode("ascii"), hashlib.sha256).digest()
    try:
        supplied_sig = _b64url_decode(encoded_sig)
    except Exception:
        return None
    if not hmac.compare_digest(expected_sig, supplied_sig):
        return None
    try:
        payload = json.loads(_b64url_decode(encoded_payload).decode("utf-8"))
    except Exception:
        return None
    if not isinstance(payload, dict):
        return None
    exp = payload.get("exp")
    if not isinstance(exp, int) or exp < int(time.time()):
        return None
    return payload


def _fail(status_code: int, code: str, message: str) -> HTTPException:
    return HTTPException(
        status_code=status_code,
        detail={"code": code, "message": message},
        headers=NO_STORE_HEADERS,
    )


def _authenticate_api_key(raw_key: str) -> AuthenticatedPrincipal:
    digest = hash_api_key(raw_key)
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        row = conn.execute(
            """
            SELECT key_id, tenant_id, actor_id, key_hash, roles_json, revoked
            FROM prod_api_keys
            WHERE key_hash = ?
            """,
            (digest,),
        ).fetchone()
    if row is None or int(row["revoked"]) != 0:
        raise _fail(401, "UNAUTHENTICATED", "Invalid or revoked API key")
    if not hmac.compare_digest(str(row["key_hash"]), digest):
        raise _fail(401, "UNAUTHENTICATED", "Invalid API key digest")
    roles = frozenset(json.loads(str(row["roles_json"])))
    return AuthenticatedPrincipal(
        tenant_id=str(row["tenant_id"]),
        actor_id=str(row["actor_id"]),
        roles=roles,
        auth_method="api_key",
        credential_id=str(row["key_id"]),
    )


def _authenticate_signed_token(token: str, method: str) -> AuthenticatedPrincipal:
    payload = verify_signed_token(token)
    if payload is None:
        raise _fail(401, "UNAUTHENTICATED", "Invalid or expired bearer/session token")
    tenant_id = str(payload.get("tid", "")).strip()
    actor_id = str(payload.get("sub", "")).strip()
    jti = str(payload.get("jti", "")).strip()
    if not tenant_id or not actor_id:
        raise _fail(401, "UNAUTHENTICATED", "Malformed token claims")
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        row = conn.execute(
            """
            SELECT membership_id, roles_json, active
            FROM prod_tenant_memberships
            WHERE tenant_id = ? AND actor_id = ?
            """,
            (tenant_id, actor_id),
        ).fetchone()
    if row is None or int(row["active"]) != 1:
        raise _fail(401, "UNAUTHENTICATED", "No active tenant membership for token subject")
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
    api_key = (request.headers.get("x-api-key") or request.headers.get("xi-api-key") or "").strip()
    auth_header = (request.headers.get("authorization") or "").strip()
    session_cookie = (request.cookies.get("rj_session") or "").strip()

    principal: AuthenticatedPrincipal | None = None
    if api_key:
        principal = _authenticate_api_key(api_key)
    elif auth_header.lower().startswith("bearer "):
        token = auth_header[7:].strip()
        if not token:
            raise _fail(401, "UNAUTHENTICATED", "Empty bearer token")
        principal = _authenticate_signed_token(token, "bearer")
    elif session_cookie:
        principal = _authenticate_signed_token(session_cookie, "session_cookie")
    else:
        raise _fail(401, "UNAUTHENTICATED", "Valid API key, Bearer token, or signed session cookie required")

    claimed_tenant = (request.headers.get("x-tenant-id") or "").strip()
    if claimed_tenant and not hmac.compare_digest(claimed_tenant, principal.tenant_id):
        raise _fail(403, "TENANT_HEADER_MISMATCH", "Supplied x-tenant-id does not match authenticated tenant")

    return principal


def enforce_tenant_access(principal: AuthenticatedPrincipal, target_tenant_id: str) -> None:
    """Enforce strict tenant isolation on resource reads/writes."""
    if not target_tenant_id or not hmac.compare_digest(principal.tenant_id, target_tenant_id):
        raise _fail(403, "TENANT_MISMATCH", "Cross-tenant resource access is forbidden")


def require_roles(principal: AuthenticatedPrincipal, allowed_roles: Iterable[str]) -> None:
    """Enforce fail-closed RBAC: empty roles or insufficient tier return 403 FORBIDDEN_ROLE."""
    if not principal.roles:
        raise _fail(403, "FORBIDDEN_ROLE", "Principal has no assigned roles")
    allowed = {r.strip().lower() for r in allowed_roles if r.strip()}
    if not allowed:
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
    with db_conn() as conn:
        init_prod_auth_tables(conn)
        conn.execute(
            """
            INSERT INTO prod_usage_ledger (entry_id, tenant_id, feature_id, actor_id, operation, units, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (entry_id, tenant_id, feature_id, actor_id, operation, max(1, int(units)), now),
        )
    return entry_id


def get_tenant_usage_total(tenant_id: str, feature_id: str) -> int:
    """Return total immutable usage units consumed by tenant for a feature."""
    with db_conn() as conn:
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
