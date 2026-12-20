"""Isolated 4-layer regression tests for R02-F08 (prod_f08_podcast)."""

from __future__ import annotations

import importlib
import inspect
import secrets
import sqlite3
from pathlib import Path

import pytest
from api.prod_routes import install_studio_routes
from core import config, db
from core.prod_auth_guard import (
    init_prod_auth_tables,
    provision_api_key,
    provision_membership,
)
from fastapi import FastAPI
from fastapi.testclient import TestClient
from services.prod_batch1_domain import reset_resilience_state


def _build_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, str, str, str, str, Path]:
    db_file = tmp_path / "r02_f08.sqlite3"
    for module in (db, config):
        monkeypatch.setattr(module, "DB_PATH", str(db_file))
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", secrets.token_hex(32))
    reset_resilience_state()

    conn = sqlite3.connect(str(db_file))
    conn.row_factory = sqlite3.Row
    init_prod_auth_tables(conn)
    repo_mod = importlib.import_module("services.prod_batch2_repo")
    schema_sql = getattr(repo_mod, "BATCH2_SCHEMA_SQL", None)
    if isinstance(schema_sql, str):
        conn.executescript(schema_sql)
    init_fn = getattr(repo_mod, "init_batch2_tables", None)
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

    provision_membership(
        "tenant-a", "actor-a", ["admin", "member", "viewer"], active=True
    )
    _, member_key = provision_api_key(
        "tenant-a", "actor-a", ["admin", "member", "viewer"]
    )
    provision_membership("tenant-a", "viewer-a", ["viewer"], active=True)
    _, viewer_key = provision_api_key("tenant-a", "viewer-a", ["viewer"])

    router_mod = importlib.import_module("api.routers.prod_f08_podcast")
    app = FastAPI()
    install_studio_routes(app)
    primary_prefix = router_mod.router.prefix
    alias_prefix = router_mod.alias_router.prefix
    return (
        TestClient(app),
        member_key,
        viewer_key,
        primary_prefix,
        alias_prefix,
        db_file,
    )


def test_r02_f08_isolated_auth_validation_and_routes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    client, member_key, viewer_key, primary_prefix, alias_prefix, db_file = (
        _build_client(tmp_path, monkeypatch)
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
    viewer_post = client.post(
        primary_prefix, headers={"x-api-key": viewer_key}, json={}
    )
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


@pytest.fixture
def speech_worker(monkeypatch):
    import base64
    import io
    import json
    import wave
    from http.server import BaseHTTPRequestHandler, HTTPServer
    from threading import Thread

    from services.prod_batch1_domain import canonical_sha256

    with io.BytesIO() as dst:
        with wave.open(dst, "wb") as writer:
            writer.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
            writer.writeframes(b"\x01\x10\xff\xef" * 12000)
        encoded = base64.b64encode(dst.getvalue()).decode()
    token = secrets.token_hex(24)
    seen = []

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            payload = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Authorization"] == "Bearer " + token
            assert self.headers["X-Request-SHA256"] == canonical_sha256(payload)
            assert payload["tenant"] == "tenant-a"
            seen.append(payload["inputs"])
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {"audio_b64": encoded, "request_sha256": canonical_sha256(payload)}
                ).encode()
            )

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        prefix = "RJ_ELEVEN_F08"
        url = f"http://127.0.0.1:{server.server_port}"
        monkeypatch.setenv(prefix + "_TOKEN", token)
        monkeypatch.setenv(prefix + "_URL", url)
        monkeypatch.setenv(prefix + "_FALLBACK_URL", url)
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            yield seen
        finally:
            server.shutdown()
            thread.join()


def test_quota_prevents_oversized_mix():
    from api.routers.prod_f08_podcast import _check_budget
    from fastapi import HTTPException

    _check_budget(24000 * 60, 128)
    with pytest.raises(HTTPException) as error:
        _check_budget(24000 * 120, 128)
    assert error.value.status_code == 413
    with pytest.raises(HTTPException):
        _check_budget(24000 * 601, 2048)


def test_episode_and_aligned_stems(tmp_path, monkeypatch, speech_worker):
    from core.prod_auth_guard import get_tenant_usage_total
    from core.prod_state import set_tenant_degraded

    client, key, viewer, path, alias, database = _build_client(tmp_path, monkeypatch)
    headers = {"X-API-Key": key, "Idempotency-Key": secrets.token_hex(12)}
    body = {
        "episode_title": "Test",
        "turns": [
            {"speaker_id": "A", "text": "First", "pause_before_ms": 0},
            {"speaker_id": "B", "text": "Second", "pause_before_ms": 250},
        ],
    }
    assert client.post(path, json=body, headers={"X-API-Key": key}).status_code == 422
    assert (
        client.post(
            path, json=body, headers=headers | {"X-API-Key": viewer}
        ).status_code
        == 403
    )
    with monkeypatch.context() as env:
        env.delenv("RJ_ELEVEN_F08_URL")
        assert client.post(path, json=body, headers=headers).status_code == 503
        assert get_tenant_usage_total("tenant-a", "R02-F08") == 0
    res = client.post(path, json=body, headers=headers)
    assert res.status_code == 201, res.text
    rec = res.json()
    assert rec["total_duration_ms"] == 2250 and "audio_b64" not in res.text
    assert [row["voice_profile_id"] for row in speech_worker] == ["A", "B"]
    url = alias + "/" + rec["id"]
    mix = client.get(url + "/audio", headers=headers).content[44:]
    a = client.get(url + "/audio?speaker_id=A", headers=headers).content[44:]
    b = client.get(url + "/audio?speaker_id=B", headers=headers).content[44:]
    assert len(a) == len(b) == len(mix) == 108000
    assert any(a[:48000]) and not any(a[48000:])
    assert any(b[60000:]) and not any(b[:60000])
    assert a[:48000] + bytes(12000) + b[60000:] == mix
    assert client.get(url + "/audio?speaker_id=C", headers=headers).status_code == 404
    assert "id: 1" in client.get(url + "/events", headers=headers).text
    assert client.post(alias, json=body, headers=headers).status_code == 200
    assert (
        client.post(
            path, json=body | {"episode_title": "Changed"}, headers=headers
        ).status_code
        == 409
    )
    assert len(speech_worker) == 2
    provision_membership("other", "actor", ["admin"])
    other = provision_api_key("other", "actor", ["admin"])[1]
    assert client.get(
        url + "/audio?speaker_id=A", headers={"X-API-Key": other}
    ).status_code in (403, 404)
    with sqlite3.connect(database) as conn:
        assert conn.execute(
            "SELECT count(*) FROM rj_eleven_core_f08_turns"
        ).fetchone() == (2,)
    update = {
        "expected_version": 1,
        "episode_title": "Published",
        "status": "published",
    }
    assert client.put(url, json=update, headers=headers).status_code == 200
    assert client.put(url, json=update, headers=headers).status_code == 409
    assert get_tenant_usage_total("tenant-a", "R02-F08") == 2
    set_tenant_degraded("tenant-a", True)
    degraded = client.post(
        alias, json=body, headers=headers | {"Idempotency-Key": secrets.token_hex(12)}
    )
    assert degraded.status_code == 201 and degraded.json()["degraded_fallback"]
    assert client.delete(url, headers=headers).status_code == 200
    assert client.get(url + "/audio", headers=headers).status_code == 404
