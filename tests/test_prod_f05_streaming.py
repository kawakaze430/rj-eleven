"""Isolated 4-layer regression tests for R02-F05 (prod_f05_streaming)."""

from __future__ import annotations

import asyncio
import base64
import hashlib
import importlib
import inspect
import io
import secrets
import sqlite3
import wave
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
from starlette.websockets import WebSocketDisconnect


def _build_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, str, str, str, str, Path]:
    db_file = tmp_path / "r02_f05.sqlite3"
    for target in (db, config):
        monkeypatch.setattr(target, "DB_PATH", str(db_file))
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", secrets.token_hex(32))
    reset_resilience_state()

    conn = sqlite3.connect(str(db_file))
    conn.row_factory = sqlite3.Row
    init_prod_auth_tables(conn)
    repo_mod = importlib.import_module("services.prod_batch1_repo")
    schema_sql = getattr(repo_mod, "BATCH1_SCHEMA_SQL", None)
    if isinstance(schema_sql, str):
        conn.executescript(schema_sql)
    init_fn = getattr(repo_mod, "init_batch1_tables", None)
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

    router_mod = importlib.import_module("api.routers.prod_f05_streaming")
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


def test_r02_f05_isolated_auth_validation_and_routes(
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


@pytest.mark.parametrize("codec", ["pcm_16k", "pcm_24k", "ulaw_8000", "opus"])
def test_binary_stream_and_fallback(tmp_path, monkeypatch, codec):
    client, key, _, path, alias, _ = _build_client(tmp_path, monkeypatch)
    source = io.BytesIO()
    pcm = b"\x00\x01\x00\xff" * 2400
    with wave.open(source, "wb") as stream:
        stream.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        stream.writeframes(pcm)
    body = {
        "stream_label": "clip",
        "codec": codec,
        "source_wav_b64": base64.b64encode(source.getvalue()).decode(),
    }
    headers = {"x-api-key": key, "Idempotency-Key": secrets.token_hex(16)}
    assert (
        client.post(path, json=body | {"policy_edges": []}, headers=headers).status_code
        == 422
    )
    result = client.post(path, json=body, headers=headers)
    assert result.status_code == 201, result.text
    record = result.json()
    assert "audio_b64" not in record["payload"]
    assert client.post(alias, json=body, headers=headers).status_code == 200
    listed = client.get(alias, headers=headers).json()["items"]
    assert len(listed) == 1 and listed[0]["usage_total"] == 1
    assert "audio_b64" not in listed[0]["payload"]
    url = alias + "/" + record["id"]
    with client.websocket_connect(url + "/ws") as channel:
        channel.send_text(key)
        metadata = channel.receive_json()
        size = {"pcm_16k": 640, "pcm_24k": 960, "ulaw_8000": 160, "opus": 4096}[codec]
        frames = b"".join(
            channel.receive_bytes() for _ in range(0, metadata["bytes"], size)
        )
    assert hashlib.sha256(frames).hexdigest() == metadata["sha256"]
    assert frames == client.get(url + "/audio", headers=headers).content
    if codec == "pcm_24k":
        assert frames == pcm
    provision_membership("tenant-b", "other", ["viewer"])
    foreign = provision_api_key("tenant-b", "other", ["viewer"])[1]
    for bad in [foreign, "invalid"]:
        with client.websocket_connect(url + "/ws") as channel:
            channel.send_text(bad)
            with pytest.raises(WebSocketDisconnect) as denied:
                channel.receive_json()
            assert denied.value.code == 1008
    assert (
        client.put(
            url,
            json={
                "expected_version": 1,
                "codec": codec,
                "target_ttfa_ms": 100,
                "status": "paused",
            },
            headers=headers,
        ).status_code
        == 200
    )
    assert client.get(url + "/audio", headers=headers).status_code == 409
    with client.websocket_connect(url + "/ws") as channel:
        channel.send_text(key)
        with pytest.raises(WebSocketDisconnect) as denied:
            channel.receive_json()
        assert denied.value.code == 1008


def test_socket_dependency_and_first_frame_policy(tmp_path, monkeypatch):
    import runpy
    from types import SimpleNamespace

    script = Path(__file__).resolve().parents[1] / "scripts" / "dump_route_auth.py"
    auth_dependencies = runpy.run_path(str(script))["auth_dependencies"]
    impostor = SimpleNamespace(__name__="authenticate_studio_socket")
    fake_route = SimpleNamespace(
        dependant=SimpleNamespace(dependencies=[SimpleNamespace(call=impostor)])
    )
    assert auth_dependencies(fake_route) == []

    client, _, _, path, alias, _ = _build_client(tmp_path, monkeypatch)
    routes = {
        route.path: auth_dependencies(route)
        for route in getattr(client.app, "routes")
        if route.path.endswith("/{record_id}/ws")
    }
    for prefix in (path, alias):
        assert routes[prefix + "/{record_id}/ws"] == [
            "core.prod_auth_guard.authenticate_studio_socket"
        ]
        url = prefix + "/missing/ws"
        with pytest.raises(WebSocketDisconnect) as blocked:
            with client.websocket_connect(
                url, headers={"Origin": "https://invalid.example"}
            ):
                pytest.fail("foreign origin upgraded")
        assert blocked.value.code == 1008
        for malformed in ("", "x" * 513, "a\nb", "é", b"binary"):
            with client.websocket_connect(
                url, headers={"Origin": "http://testserver"}
            ) as ws:
                if isinstance(malformed, bytes):
                    ws.send_bytes(malformed)
                else:
                    ws.send_text(malformed)
                with pytest.raises(WebSocketDisconnect) as denied:
                    ws.receive_json()
                assert denied.value.code == 1008


@pytest.mark.parametrize("operation", ["pause", "delete", "revoke"])
@pytest.mark.parametrize("transport", ["ws", "http"])
def test_interrupt_during_delivery(tmp_path, monkeypatch, operation, transport):
    from starlette.concurrency import run_in_threadpool

    client, key, _, path, alias, _ = _build_client(tmp_path, monkeypatch)
    headers = {"x-api-key": key, "Idempotency-Key": secrets.token_hex(16)}
    source = io.BytesIO()
    with wave.open(source, "wb") as stream:
        stream.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        stream.writeframes(b"\x00\x01\x00\xff" * 12000)
    response = client.post(
        path,
        headers=headers,
        json={
            "stream_label": "interrupt",
            "codec": "pcm_24k",
            "source_wav_b64": base64.b64encode(source.getvalue()).decode(),
        },
    )
    assert response.status_code == 201
    url = alias + "/" + response.json()["id"]
    delivered = []

    def interrupt():
        if operation == "pause":
            result = client.put(
                url,
                headers=headers,
                json={
                    "codec": "pcm_24k",
                    "status": "paused",
                    "target_ttfa_ms": 100,
                    "expected_version": 1,
                },
            )
            assert result.status_code == 200
        elif operation == "delete":
            assert client.delete(url, headers=headers).status_code == 200
        else:
            provision_membership("tenant-a", "actor-a", ["member"], active=False)

    async def observe(scope, receive, send):
        async def after_first_packet(message):
            await send(message)
            packet = message.get("bytes") or message.get("body")
            if packet:
                delivered.append(len(packet))
                if len(delivered) == 1:
                    await run_in_threadpool(interrupt)

        await client.app(scope, receive, after_first_packet)

    observer = TestClient(observe)
    if transport == "http":
        partial = observer.get(url + "/audio", headers=headers)
        assert len(partial.content) == 16384
        assert (
            hashlib.sha256(partial.content).hexdigest()
            != partial.headers["X-Audio-SHA256"]
        )
    else:
        with observer.websocket_connect(url + "/ws") as ws:
            ws.send_text(key)
            assert ws.receive_json()["bytes"] == 48000
            for _ in range(5):
                assert len(ws.receive_bytes()) == 960
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_bytes()
            assert closed.value.code == 1008
    assert (
        client.get(url + "/audio", headers=headers).status_code
        == {"pause": 409, "delete": 404, "revoke": 401}[operation]
    )


def test_corrupt_record_cannot_start_playback(tmp_path, monkeypatch):
    client, key, _, path, _, db_file = _build_client(tmp_path, monkeypatch)
    source = io.BytesIO()
    with wave.open(source, "wb") as stream:
        stream.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        stream.writeframes(b"\x00\x01\x00\xff" * 2400)
    headers = {"x-api-key": key, "Idempotency-Key": secrets.token_hex(16)}
    r = client.post(
        path,
        headers=headers,
        json={
            "codec": "pcm_24k",
            "stream_label": "integrity",
            "source_wav_b64": base64.b64encode(source.getvalue()).decode(),
        },
    )
    assert r.status_code == 201
    rid = r.json()["id"]
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            "UPDATE rj_eleven_core_f05_state_f05 SET payload_json=json_set(payload_json,'$.audio_b64','!') WHERE id=?",
            (rid,),
        )
    assert client.get(path + "/" + rid + "/audio", headers=headers).status_code == 409


@pytest.mark.parametrize("blocked", ["text", "bytes"])
def test_stalled_consumer_is_cancelled_and_can_reconnect(
    tmp_path, monkeypatch, blocked
):
    from api.routers import prod_f05_streaming

    client, key, _, path, alias, _ = _build_client(tmp_path, monkeypatch)
    headers = {"x-api-key": key, "Idempotency-Key": secrets.token_hex(16)}
    source = io.BytesIO()
    pcm = b"\x00\x01\x00\xff" * 2400
    with wave.open(source, "wb") as stream:
        stream.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        stream.writeframes(pcm)
    result = client.post(
        path,
        headers=headers,
        json={
            "stream_label": "slow receiver",
            "codec": "pcm_24k",
            "source_wav_b64": base64.b64encode(source.getvalue()).decode(),
        },
    )
    assert result.status_code == 201
    url = alias + "/" + result.json()["id"] + "/ws"
    cancelled = []

    async def congested(scope, receive, send):
        async def blocked_send(message):
            if message["type"] == "websocket.send" and message.get(blocked):
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    cancelled.append(blocked)
                    raise
            await send(message)

        await client.app(scope, receive, blocked_send)

    with monkeypatch.context() as timing:
        timing.setattr(prod_f05_streaming, "SEND_TIMEOUT_SECONDS", 0.1)
        with TestClient(congested).websocket_connect(url) as ws:
            ws.send_text(key)
            if blocked == "bytes":
                assert ws.receive_json()["bytes"] == len(pcm)
            with pytest.raises(WebSocketDisconnect) as closed:
                ws.receive_bytes()
            assert closed.value.code == 1013
    assert cancelled == [blocked]
    with client.websocket_connect(url) as resumed:
        resumed.send_text(key)
        assert resumed.receive_json()["version"] == 1
        assert b"".join(resumed.receive_bytes() for _ in range(10)) == pcm
    assert client.get(alias, headers=headers).json()["items"][0]["usage_total"] == 1
