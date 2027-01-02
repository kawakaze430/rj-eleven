"""Isolated 4-layer regression tests for R02-F03 (prod_f03_prosody)."""

from __future__ import annotations

import base64
import hashlib
import importlib
import inspect
import io
import json
import secrets
import sqlite3
import wave
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread
from typing import Any

import numpy as np
import pytest
from api.prod_routes import install_studio_routes
from core import config, db
from core.prod_auth_guard import (
    get_tenant_usage_total,
    init_prod_auth_tables,
    provision_api_key,
    provision_membership,
)
from fastapi import FastAPI
from fastapi.testclient import TestClient
from starlette.websockets import WebSocketDisconnect
from services.prod_batch1_domain import canonical_sha256, reset_resilience_state


def _build_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, str, str, str, str, Path]:
    db_file = tmp_path / "r02_f03.sqlite3"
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

    router_mod = importlib.import_module("api.routers.prod_f03_prosody")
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


def test_r02_f03_isolated_auth_validation_and_routes(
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
        primary_prefix,
        headers={"x-api-key": viewer_key, "Idempotency-Key": "viewer"},
        json={},
    )
    assert viewer_post.status_code in (403, 422)

    # 5. Empty invalid payload rejected with 422
    bad_post = client.post(
        primary_prefix,
        headers={"x-api-key": member_key, "Idempotency-Key": "empty"},
        json={},
    )
    assert bad_post.status_code == 422

    # 6. Unknown record returns 404
    missing = client.get(
        f"{primary_prefix}/nonexistent-record-id",
        headers={"x-api-key": member_key},
    )
    assert missing.status_code == 404
    assert db_file.exists()


def _audio() -> tuple[str, bytes]:
    samples = np.zeros(48000, dtype="<i2")
    samples[8000:40000] = (5000 * np.sin(np.arange(32000) * 0.13)).astype("<i2")
    buf = io.BytesIO()
    with wave.open(buf, "wb") as out:
        out.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
        out.writeframes(samples.tobytes())
    return base64.b64encode(buf.getvalue()).decode(), samples.tobytes()


def test_worker_contract_and_transaction(tmp_path, monkeypatch):
    """Exercise the installed router, loopback HTTP contract, SQLite, metering and alias replay."""
    client, member, viewer, path, alias, db_file = _build_client(tmp_path, monkeypatch)
    key = secrets.token_hex(12)
    headers = {"x-api-key": member, "Idempotency-Key": key}
    token = secrets.token_hex(24)
    prefix = "RJ_ELEVEN_F03"
    monkeypatch.delenv(prefix + "_URL", raising=False)
    monkeypatch.setenv(prefix + "_TOKEN", token)
    seen: list[dict[str, Any]] = []
    audio, pcm = _audio()
    body: dict[str, Any]
    body = {
        "session_name": "scene",
        "emotion": "warm",
        "pitch_semitones": 2.5,
        "speaking_rate": 1.25,
        "energy_db": -3.0,
        "incoming_lamport_clock": 9,
        "text": "Read this",
        "voice_profile_id": "voice",
        "language_code": "en",
    }
    reply = {"audio_b64": audio}
    assert (
        client.post(
            path, headers=headers, json=body | {"speaking_rate": 0.1}
        ).status_code
        == 422
    )
    assert (
        client.post(
            path, headers=headers, json=body | {"incoming_lamport_clock": 2**63}
        ).status_code
        == 422
    )

    assert (
        client.post(path, headers={"x-api-key": member}, json=body).status_code == 422
    )
    assert (
        client.post(
            path, headers=headers | {"x-api-key": viewer}, json=body
        ).status_code
        == 403
    )
    assert client.post(path, headers=headers, json=body).status_code == 503

    curve = [
        {"position": 0, "semitones": -3},
        {"position": 0.5, "semitones": 1},
        {"position": 1, "semitones": -1},
    ]
    for bad_curve in [
        curve[::-1],
        curve[:2],
        [curve[0], *curve],
        [*curve[:2], {"position": 1, "semitones": 14}],
    ]:
        assert (
            client.post(
                path, headers=headers, json=body | {"pitch_curve": bad_curve}
            ).status_code
            == 422
        )
    body["pitch_curve"] = curve

    # Fill the real database bucket with a future timestamp so slow CI cannot
    # refill it between the write and the HTTP request.
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO prod_rate_buckets VALUES (?, ?, 0, 4102444800)",
            ("tenant-a", "R02-F03"),
        )
    throttled = client.post(alias, headers=headers, json=body)
    assert throttled.status_code == 429
    assert int(throttled.headers["Retry-After"]) > 0
    reset_resilience_state()

    revoke = False

    class Worker(BaseHTTPRequestHandler):
        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Authorization"] == "Bearer " + token
            assert self.headers["X-Request-SHA256"] == canonical_sha256(data)
            assert data["tenant"] == "tenant-a" and data["feature"] == "R02-F03"
            if revoke:
                provision_membership("tenant-a", "actor-a", ["member"], active=False)
                digest = canonical_sha256(data)
            else:
                seen.append(data)
                digest = canonical_sha256(data) if len(seen) > 1 else "wrong"
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({**reply, "request_sha256": digest}).encode())

    with HTTPServer(("127.0.0.1", 0), Worker) as server:
        monkeypatch.setenv(prefix + "_URL", f"http://127.0.0.1:{server.server_port}")
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            assert client.post(path, headers=headers, json=body).status_code == 502
            assert client.get(alias, headers=headers).json()["items"] == []
            assert get_tenant_usage_total("tenant-a", "R02-F03") == 0
            # The worker returns a valid result after membership is revoked.
            # The same idempotency key must remain reusable after restoration.
            revoke = True
            rejected = client.post(alias, headers=headers, json=body)
            assert rejected.status_code == 401, rejected.text
            with sqlite3.connect(db_file) as conn:
                assert (
                    conn.execute("SELECT COUNT(*) FROM prod_record_events").fetchone()[
                        0
                    ]
                    == 0
                )
            assert get_tenant_usage_total("tenant-a", "R02-F03") == 0
            assert client.get(path, headers={"x-api-key": viewer}).json()["items"] == []
            provision_membership("tenant-a", "actor-a", ["admin", "member", "viewer"])
            revoke = False
            response = client.post(path, headers=headers, json=body)
            assert response.status_code == 201, response.text
            record = response.json()
            rid = record["id"]
            stream = f"{alias}/{rid}/events"
            initial = client.get(stream, headers=headers)
            assert initial.status_code == 200 and "id: 1" in initial.text
            assert (
                client.get(stream, headers=headers | {"Last-Event-ID": "1"}).text == ""
            )
            assert (
                client.get(
                    stream, headers=headers | {"Last-Event-ID": "-1"}
                ).status_code
                == 422
            )
            assert record["version"] == 1 and record["usage_total"] == 1
            listed = client.get(alias, headers=headers).json()["items"]
            assert len(listed) == 1 and listed[0]["usage_total"] == 1
            assert audio not in response.text
            catalog = client.get(alias, headers=headers).json()["items"]
            assert len(catalog) == 1 and catalog[0]["id"] == rid
            assert "audio_b64" not in catalog[0]["payload"]
            replay = client.post(alias, headers=headers, json=body)
            assert replay.status_code == 200 and replay.json()["id"] == rid
            changed = dict(body)
            changed[next(iter(body))] = "different"
            assert client.post(alias, headers=headers, json=changed).status_code == 409
            assert len(seen) == 2
            assert get_tenant_usage_total("tenant-a", "R02-F03") == 1
            provision_membership("tenant-b", "actor-b", ["admin"])
            other = provision_api_key("tenant-b", "actor-b", ["admin"])[1]
            assert client.get(alias, headers={"x-api-key": other}).json()["items"] == []
            assert client.get(
                f"{path}/{rid}", headers={"x-api-key": other}
            ).status_code in (403, 404)

            url = f"{alias}/{rid}/audio"
            assert client.get(url, headers={"x-api-key": other}).status_code == 404
            media = client.get(url, headers=headers)
            assert media.status_code == 200 and media.content[:4] == b"RIFF"
            assert "no-store" in media.headers["cache-control"]
            assert (
                hashlib.sha256(media.content).hexdigest()
                == record["payload"]["audio_sha256"]
            )
            assert record["lamport_clock"] == 10
            assert seen[-1]["inputs"]["pitch_semitones"] == 2.5
            provision_membership("tenant-a", "second", ["member"])
            second = provision_api_key("tenant-a", "second", ["member"])[1]
            update = {
                "expected_version": 1,
                "emotion": "calm",
                "incoming_lamport_clock": 5,
            }
            with (
                client.websocket_connect(f"{path}/{rid}/ws") as listener,
                client.websocket_connect(f"{alias}/{rid}/ws") as revoked,
            ):
                revoked.send_text(member)
                assert json.loads(revoked.receive_bytes())["version"] == 1
                provision_membership("tenant-a", "actor-a", ["member"], active=False)
                listener.send_text(viewer)
                initial_frame = json.loads(listener.receive_bytes())
                assert initial_frame["version"] == 1
                assert initial_frame["controls"]["pitch_curve"] == curve
                assert "text" not in initial_frame["controls"]
                assert "audio_b64" not in initial_frame["controls"]
                res = client.put(
                    f"{alias}/{rid}", headers={"x-api-key": second}, json=update
                )
                assert res.status_code == 200, res.text
                revised = json.loads(listener.receive_bytes())
                assert revised["version"] == 2
                assert revised["vector_clock"] == res.json()["vector_clock"]
                assert revised["controls"]["emotion"] == "calm"
                # Changing only emotion must preserve all other authored controls.
                for field in (
                    "pitch_semitones",
                    "speaking_rate",
                    "energy_db",
                    "pitch_curve",
                ):
                    assert revised["controls"][field] == body[field]
                    assert res.json()["payload"][field] == body[field]
                    assert seen[-1]["inputs"][field] == body[field]
                with pytest.raises(WebSocketDisconnect) as disconnected:
                    revoked.receive_bytes()
                assert disconnected.value.code == 1008
                provision_membership(
                    "tenant-a", "actor-a", ["admin", "member", "viewer"]
                )
            with client.websocket_connect(f"{alias}/{rid}/ws?since=1") as reconnect:
                reconnect.send_text(member)
                assert json.loads(reconnect.receive_bytes()) == revised
            for user, cursor in [(other, 0), (member, -1), (viewer, 3)]:
                with client.websocket_connect(
                    f"{alias}/{rid}/ws?since={cursor}"
                ) as blocked:
                    blocked.send_text(user)
                    with pytest.raises(WebSocketDisconnect) as denied:
                        blocked.receive_bytes()
                    assert denied.value.code == 1008
            assert res.status_code == 200 and res.json()["lamport_clock"] == 11
            assert res.json()["vector_clock"] == {"actor-a": 1, "second": 1}
            assert seen[-1]["inputs"]["emotion"] == "calm"
            assert seen[-1]["inputs"]["pitch_curve"] == curve
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=update).status_code
                == 409
            )
            assert len(seen) == 3
            from core.prod_state import set_tenant_degraded

            set_tenant_degraded("tenant-a", True)
            monkeypatch.delenv(prefix + "_FALLBACK_URL", raising=False)
            fallback_headers = headers | {"Idempotency-Key": secrets.token_hex(12)}
            assert (
                client.post(alias, headers=fallback_headers, json=body).status_code
                == 503
            )
            assert len(seen) == 3
            monkeypatch.setenv(
                prefix + "_FALLBACK_URL", f"http://127.0.0.1:{server.server_port}/cpu"
            )
            degraded = client.post(path, headers=fallback_headers, json=body)
            assert degraded.status_code == 201 and degraded.json()["degraded_fallback"]
            assert (
                client.post(alias, headers=fallback_headers, json=body).status_code
                == 200
            )
            assert len(seen) == 4
            queries: list[str] = []
            connect = db.get_db

            def traced_connection():
                connection = connect()
                connection.set_trace_callback(queries.append)
                return connection

            with monkeypatch.context() as trace:
                trace.setattr(db, "get_db", traced_connection)
                page = client.get(alias, headers=headers).json()["items"]
            assert len(page) == 2
            assert {row["usage_total"] for row in page} == {3}
            assert sum("SUM(units)" in sql for sql in queries) == 1

            with sqlite3.connect(db_file) as conn:
                conn.execute(
                    "UPDATE rj_eleven_core_f03_state_f03 SET payload_json=json_set(payload_json, '$.audio_b64', ?) WHERE id=?",
                    ("QUJD", rid),
                )
            assert client.get(url, headers=headers).status_code == 500
            assert client.delete(f"{path}/{rid}", headers=headers).status_code == 200
            assert client.post(alias, headers=headers, json=body).status_code == 409
        finally:
            server.shutdown()
            thread.join()


def test_slow_listener_compacts_revisions_and_revocation_is_terminal():
    import asyncio
    from api.routers.prod_f03_prosody import _Listener
    from core.prod_auth_guard import AuthenticatedPrincipal
    from fastapi import Request

    async def exercise():
        session = _Listener(
            AuthenticatedPrincipal(
                "tenant", "viewer", frozenset({"viewer"}), "api_key", "id"
            ),
            Request({"type": "http"}),
            asyncio.get_running_loop(),
            asyncio.Event(),
        )
        session.offer((4, b"current"))
        session.offer((3, b"late"))
        assert session.revision == (4, b"current")
        session.offer(None)
        session.offer((5, b"after"))
        assert session.denied and session.event.is_set()

    asyncio.run(exercise())
