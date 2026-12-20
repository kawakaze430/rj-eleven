"""Isolated 4-layer regression tests for R02-F66 (prod_f66_accent_regression_harness)."""

from __future__ import annotations

import importlib
import inspect
import sqlite3
from pathlib import Path

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from core.prod_auth_guard import (
    init_prod_auth_tables,
    provision_api_key,
    provision_membership,
)
from services.prod_batch1_domain import reset_resilience_state


def _build_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, str, str, str, str, Path]:
    db_file = tmp_path / "r02_f66.sqlite3"
    monkeypatch.setenv("OMNIVOICE_DB_PATH", str(db_file))
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", "test-signing-secret-at-least-32-bytes-long-0001")
    reset_resilience_state()

    conn = sqlite3.connect(str(db_file))
    conn.row_factory = sqlite3.Row
    init_prod_auth_tables(conn)
    repo_mod = importlib.import_module("services.prod_batch14_repo")
    schema_sql = getattr(repo_mod, "BATCH14_SCHEMA_SQL", None)
    if isinstance(schema_sql, str):
        conn.executescript(schema_sql)
    init_fn = getattr(repo_mod, "init_batch14_tables", None)
    if callable(init_fn):
        if len(inspect.signature(init_fn).parameters) >= 1:
            init_fn(conn)
            conn.commit()
            conn.close()
        else:
            conn.commit()
            conn.close()
            init_fn()
    else:
        conn.commit()
        conn.close()

    provision_membership("tenant-a", "actor-a", ["admin", "member", "viewer"], active=True)
    _, member_key = provision_api_key("tenant-a", "actor-a", ["admin", "member", "viewer"])
    provision_membership("tenant-a", "viewer-a", ["viewer"], active=True)
    _, viewer_key = provision_api_key("tenant-a", "viewer-a", ["viewer"])

    router_mod = importlib.import_module("api.routers.prod_f66_accent_regression_harness")
    app = FastAPI()
    app.include_router(router_mod.router)
    app.include_router(router_mod.alias_router)
    primary_prefix = router_mod.router.prefix
    alias_prefix = router_mod.alias_router.prefix
    return TestClient(app), member_key, viewer_key, primary_prefix, alias_prefix, db_file


def test_r02_f66_isolated_auth_validation_and_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, member_key, viewer_key, primary_prefix, alias_prefix, db_file = _build_client(
        tmp_path, monkeypatch
    )

    # 1. Fail-closed 401 without credentials
    assert client.get(primary_prefix).status_code == 401
    assert client.post(primary_prefix, json={}).status_code == 401

    # 2. Spoofed x-tenant-id header mismatch rejected with 403
    spoof_resp = client.get(
        primary_prefix,
        headers={"x-api-key": member_key, "x-tenant-id": "tenant-evil"},
    )
    assert spoof_resp.status_code == 403

    # 3. Authenticated list on primary and exact roadmap slug alias with Cache-Control: no-store
    list_primary = client.get(primary_prefix, headers={"x-api-key": member_key})
    assert list_primary.status_code == 200
    assert "no-store" in list_primary.headers.get("cache-control", "").lower()

    list_alias = client.get(alias_prefix, headers={"x-api-key": member_key})
    assert list_alias.status_code == 200
    assert "no-store" in list_alias.headers.get("cache-control", "").lower()

    # 4. Viewer role cannot mutate via POST (403 or 422 before/after auth)
    viewer_post = client.post(primary_prefix, headers={"x-api-key": viewer_key}, json={})
    assert viewer_post.status_code in (403, 422)

    # 5. Empty invalid payload rejected with 422
    bad_post = client.post(primary_prefix, headers={"x-api-key": member_key}, json={})
    assert bad_post.status_code == 422

    # 6. Unknown record returns 404
    missing = client.get(
        f"{primary_prefix}/nonexistent-record-id",
        headers={"x-api-key": member_key},
    )
    assert missing.status_code == 404
    assert db_file.exists()
