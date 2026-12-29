"""Positive and negative regression tests for centralized fail-closed ProdAuthGuard."""

from __future__ import annotations

import secrets

from fastapi import Depends, FastAPI
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
import pytest

from core import config as core_config
from core import db as core_db
from core.prod_auth_guard import (
    AuthenticatedPrincipal,
    ENV_SIGNING_SECRET_VAR,
    NO_STORE_HEADERS,
    authenticate_request,
    derive_aes256_key,
    enforce_tenant_access,
    get_tenant_usage_total,
    issue_signed_token,
    provision_api_key,
    provision_membership,
    record_immutable_usage,
    require_roles,
)


@pytest.fixture()
def isolated_env(tmp_path, monkeypatch):
    db_file = tmp_path / "prod_auth_test.db"
    monkeypatch.setattr(core_config, "DB_PATH", str(db_file))
    monkeypatch.setattr(core_db, "DB_PATH", str(db_file))
    core_db._WAL_INITIALIZED_PATHS.clear()
    monkeypatch.setenv(ENV_SIGNING_SECRET_VAR, secrets.token_urlsafe(48))
    return db_file


def _build_test_app() -> FastAPI:
    app = FastAPI()

    @app.get("/protected")
    def protected(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"member"})
        return JSONResponse(
            content={
                "tenant_id": principal.tenant_id,
                "actor_id": principal.actor_id,
                "roles": sorted(principal.roles),
                "auth_method": principal.auth_method,
            },
            headers=NO_STORE_HEADERS,
        )

    @app.get("/admin-only")
    def admin_only(principal: AuthenticatedPrincipal = Depends(authenticate_request)):
        require_roles(principal, {"admin"})
        return JSONResponse(content={"ok": True}, headers=NO_STORE_HEADERS)

    @app.get("/tenants/{tenant_id}/resource")
    def tenant_resource(
        tenant_id: str,
        principal: AuthenticatedPrincipal = Depends(authenticate_request),
    ):
        enforce_tenant_access(principal, tenant_id)
        return JSONResponse(content={"tenant_id": tenant_id}, headers=NO_STORE_HEADERS)

    return app


def test_rejects_missing_or_spoofed_only_headers_with_401_no_store(isolated_env):
    client = TestClient(_build_test_app())
    r1 = client.get("/protected")
    assert r1.status_code == 401
    assert r1.headers.get("cache-control") == "no-store"
    assert r1.json()["detail"]["code"] == "UNAUTHENTICATED"

    r2 = client.get(
        "/protected",
        headers={
            "x-tenant-id": "tenant-a",
            "x-actor-id": "attacker",
            "x-actor-roles": "owner,admin",
            "x-actor-permissions": "*",
        },
    )
    assert r2.status_code == 401
    assert r2.headers.get("cache-control") == "no-store"


def test_api_key_lookup_and_role_enforcement(isolated_env):
    _, member_key = provision_api_key("tenant-alpha", "user-1", ["member"])
    _, empty_role_key = provision_api_key("tenant-alpha", "user-empty", [])
    client = TestClient(_build_test_app())

    ok = client.get("/protected", headers={"X-API-Key": member_key})
    assert ok.status_code == 200
    assert ok.headers.get("cache-control") == "no-store"
    assert ok.json()["tenant_id"] == "tenant-alpha"
    assert ok.json()["auth_method"] == "api_key"

    # Empty roles must fail closed with 403 FORBIDDEN_ROLE
    r_empty = client.get("/protected", headers={"X-API-Key": empty_role_key})
    assert r_empty.status_code == 403
    assert r_empty.json()["detail"]["code"] == "FORBIDDEN_ROLE"
    assert r_empty.headers.get("cache-control") == "no-store"

    # Member cannot access admin-only even if spoofing x-actor-roles
    r_admin = client.get(
        "/admin-only",
        headers={"X-API-Key": member_key, "x-actor-roles": "admin,owner"},
    )
    assert r_admin.status_code == 403
    assert r_admin.json()["detail"]["code"] == "FORBIDDEN_ROLE"


def test_tenant_header_mismatch_and_cross_tenant_resource_return_403(isolated_env):
    _, key = provision_api_key("tenant-alpha", "user-1", ["admin"])
    client = TestClient(_build_test_app())

    r_hdr = client.get(
        "/protected",
        headers={"X-API-Key": key, "x-tenant-id": "tenant-beta"},
    )
    assert r_hdr.status_code == 403
    assert r_hdr.json()["detail"]["code"] == "TENANT_HEADER_MISMATCH"
    assert r_hdr.headers.get("cache-control") == "no-store"

    r_cross = client.get("/tenants/tenant-beta/resource", headers={"X-API-Key": key})
    assert r_cross.status_code == 403
    assert r_cross.json()["detail"]["code"] == "TENANT_MISMATCH"

    r_same = client.get("/tenants/tenant-alpha/resource", headers={"X-API-Key": key})
    assert r_same.status_code == 200


def test_bearer_and_session_cookie_verified_against_db_membership(isolated_env):
    provision_membership("tenant-alpha", "alice", ["admin"], active=True)
    token = issue_signed_token("tenant-alpha", "alice")
    client = TestClient(_build_test_app())

    r_bearer = client.get("/admin-only", headers={"Authorization": f"Bearer {token}"})
    assert r_bearer.status_code == 200

    client.cookies.set("rj_session", token)
    r_cookie = client.get("/admin-only")
    assert r_cookie.status_code == 200

    # Tampered signature rejected
    tampered = token[:-4] + "AAAA"
    r_tampered = client.get(
        "/admin-only", headers={"Authorization": f"Bearer {tampered}"}
    )
    assert r_tampered.status_code == 401

    # Deactivated membership rejected immediately
    provision_membership("tenant-alpha", "alice", ["admin"], active=False)
    r_inactive = client.get("/admin-only", headers={"Authorization": f"Bearer {token}"})
    assert r_inactive.status_code == 401


def test_aes256_key_derivation_fails_closed_without_env_secret(
    isolated_env, monkeypatch
):
    key = derive_aes256_key("voice-cloning")
    assert len(key) == 32
    monkeypatch.delenv(ENV_SIGNING_SECRET_VAR, raising=False)
    with pytest.raises(RuntimeError):
        derive_aes256_key("voice-cloning")


def test_immutable_usage_ledger_tracks_consumption(isolated_env):
    record_immutable_usage("tenant-alpha", "R02-F01", "alice", "create", units=3)
    record_immutable_usage("tenant-alpha", "R02-F01", "alice", "update", units=2)
    assert get_tenant_usage_total("tenant-alpha", "R02-F01") == 5
    assert get_tenant_usage_total("tenant-beta", "R02-F01") == 0
