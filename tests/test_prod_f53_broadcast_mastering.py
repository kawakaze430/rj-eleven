"""Isolated 4-layer regression tests for R02-F53 (prod_f53_broadcast_mastering)."""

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
from services.prod_batch1_domain import canonical_sha256, reset_resilience_state


def _build_client(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[TestClient, str, str, str, str, Path]:
    db_file = tmp_path / "r02_f53.sqlite3"
    for target in (db, config):
        monkeypatch.setattr(target, "DB_PATH", str(db_file))
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", secrets.token_hex(32))
    reset_resilience_state()

    conn = sqlite3.connect(str(db_file))
    conn.row_factory = sqlite3.Row
    init_prod_auth_tables(conn)
    repo_mod = importlib.import_module("services.prod_batch11_repo")
    schema_sql = getattr(repo_mod, "BATCH11_SCHEMA_SQL", None)
    if isinstance(schema_sql, str):
        conn.executescript(schema_sql)
    init_fn = getattr(repo_mod, "init_batch11_tables", None)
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

    router_mod = importlib.import_module("api.routers.prod_f53_broadcast_mastering")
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


def test_r02_f53_isolated_auth_validation_and_routes(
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
    prefix = "RJ_ELEVEN_F53"
    monkeypatch.delenv(prefix + "_URL", raising=False)
    monkeypatch.setenv(prefix + "_TOKEN", token)
    seen: list[dict[str, Any]] = []
    audio, pcm = _audio()
    body: dict[str, Any]
    body = {"audio_b64": audio, "reference_text": "Check these words"}
    reply = {"transcript": "Check these words."}
    for invalid in (
        {},
        {"rms_db": -20},
        {"audio_b64": audio},
        body | {"audio_b64": "!" * 120},
        body | {"whisper_wer_pct": 0},
    ):
        assert client.post(path, headers=headers, json=invalid).status_code == 422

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

    # Fill the real database bucket with a future timestamp so slow CI cannot
    # refill it between the write and the HTTP request.
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO prod_rate_buckets VALUES (?, ?, 0, 4102444800)",
            ("tenant-a", "R02-F53"),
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
            assert data["tenant"] == "tenant-a" and data["feature"] == "R02-F53"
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
            assert get_tenant_usage_total("tenant-a", "R02-F53") == 0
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
            assert get_tenant_usage_total("tenant-a", "R02-F53") == 0
            assert client.get(path, headers={"x-api-key": viewer}).json()["items"] == []
            provision_membership("tenant-a", "actor-a", ["admin", "member", "viewer"])
            revoke = False
            response = client.post(path, headers=headers, json=body)
            assert response.status_code == 201, response.text
            record = response.json()
            rid = record["id"]
            stream = f"{alias}/{rid}/stream"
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
            changed[next(iter(body))] = audio[:-2] + "AA"
            assert client.post(alias, headers=headers, json=changed).status_code == 409
            assert len(seen) == 2
            assert get_tenant_usage_total("tenant-a", "R02-F53") == 1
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
            assert hashlib.sha256(media.content).hexdigest() == record["master_sha256"]
            assert set(seen[-1]["inputs"]) == {"audio_b64"}
            assert record["qc_passed"]
            assert len(record["payload"]["checks"]) == 4
            update = {"expected_version": 1, "status": "distributed"}
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=update).status_code
                == 409
            )
            assert (
                client.put(
                    f"{alias}/{rid}",
                    headers=headers,
                    json=update | {"status": "certified"},
                ).status_code
                == 200
            )

            with sqlite3.connect(db_file) as conn:
                conn.execute(
                    "UPDATE rj_eleven_mastering_qc_f53 SET payload_json=json_set(payload_json, '$.audio_b64', ?) WHERE id=?",
                    ("QUJD", rid),
                )
            assert client.get(url, headers=headers).status_code == 500
            distribute = {"expected_version": 2, "status": "distributed"}
            billed = get_tenant_usage_total("tenant-a", "R02-F53")
            assert (
                client.put(
                    f"{path}/{rid}", headers=headers, json=distribute
                ).status_code
                == 409
            )
            assert get_tenant_usage_total("tenant-a", "R02-F53") == billed
            with sqlite3.connect(db_file) as conn:
                conn.execute(
                    "UPDATE rj_eleven_mastering_qc_f53 SET payload_json=json_set(payload_json, '$.audio_b64', ?) WHERE id=?",
                    (base64.b64encode(media.content).decode("ascii"), rid),
                )
            sent = client.put(f"{alias}/{rid}", headers=headers, json=distribute)
            assert sent.status_code == 200 and sent.json()["status"] == "distributed"
            assert sent.json()["version"] == 3
            assert (
                client.put(
                    f"{path}/{rid}", headers=headers, json=distribute
                ).status_code
                == 409
            )
            assert get_tenant_usage_total("tenant-a", "R02-F53") == billed + 1
            assert client.delete(f"{path}/{rid}", headers=headers).status_code == 200
            assert client.post(alias, headers=headers, json=body).status_code == 409
        finally:
            server.shutdown()
            thread.join()


def test_ebu_r128_and_word_error_boundaries(monkeypatch):
    # The verification runner has the packaged FFmpeg binary but no system package.
    monkeypatch.setenv("PATH", "")
    from core.studio_master import master, wer

    for target in (-16, -23):
        data, metrics = master(_audio()[0], "EBU_R128", target)
        assert data.startswith(b"RIFF")
        assert metrics["lufs"] == pytest.approx(target, abs=0.5)
    assert wer("one two three four", "One, TWO three!") == 25
    assert wer("one two", "one extra two") == 50
    with pytest.raises(ValueError):
        wer("...", "check")


def test_repair_is_bounded_and_never_bills_rejected_audio(tmp_path, monkeypatch):
    from core.studio_master import RepairRequired, master

    client, member, _, path, alias, _ = _build_client(tmp_path, monkeypatch)
    audio, _ = _audio()
    raw = bytearray(base64.b64decode(audio))
    raw[44:46] = b"\xff\x7f"
    clipped = base64.b64encode(raw).decode()
    with pytest.raises(RepairRequired):
        master(clipped, "ACX", -23)
    calls = []
    issued = set()
    can_pass = False

    class Processor(BaseHTTPRequestHandler):
        def do_POST(self):
            request = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Idempotency-Key"] not in issued
            issued.add(self.headers["Idempotency-Key"])
            data = request["inputs"]
            calls.append(self.path)
            if self.path == "/repair":
                assert (
                    data["reference_text"] == "read this" and 1 <= data["attempt"] <= 3
                )
                result = {"audio_b64": audio}
            else:
                assert set(data) == {"audio_b64"}
                result = {"transcript": "read this" if can_pass else "different words"}
            self.send_response(200)
            self.end_headers()
            self.wfile.write(
                json.dumps(
                    {**result, "request_sha256": canonical_sha256(request)}
                ).encode()
            )

    with HTTPServer(("127.0.0.1", 0), Processor) as server:
        for prefix, suffix in [("F53", "qc"), ("F53REPAIR", "repair")]:
            monkeypatch.setenv(
                "RJ_ELEVEN_" + prefix + "_URL",
                f"http://127.0.0.1:{server.server_port}/{suffix}",
            )
            monkeypatch.setenv("RJ_ELEVEN_" + prefix + "_TOKEN", secrets.token_hex(24))
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            headers = {"x-api-key": member, "Idempotency-Key": secrets.token_hex(16)}
            payload = {"reference_text": "read this", "audio_b64": audio}
            assert client.post(path, headers=headers, json=payload).status_code == 422
            assert calls == [
                "/qc",
                "/repair",
                "/qc",
                "/repair",
                "/qc",
                "/repair",
                "/qc",
            ]
            assert get_tenant_usage_total("tenant-a", "R02-F53") == 0
            assert client.get(alias, headers=headers).json()["items"] == []
            can_pass = True
            calls.clear()
            headers["Idempotency-Key"] = secrets.token_hex(16)
            payload["audio_b64"] = clipped
            result = client.post(alias, headers=headers, json=payload)
            assert (
                result.status_code == 201
                and result.json()["payload"]["repair_attempts"] == 1
            )
            assert client.post(path, headers=headers, json=payload).status_code == 200
            assert calls == ["/repair", "/qc"]
            assert get_tenant_usage_total("tenant-a", "R02-F53") == 1
        finally:
            server.shutdown()
            thread.join()


@pytest.mark.parametrize("polarity", [1, -1])
def test_master_checks_both_pcm_rails_after_quantization(polarity):
    from core.studio_master import RepairRequired, master

    # A one-second signal whose normalized peak is 32767.692 PCM units:
    # below unity before rounding, on or over a rail after rounding.
    samples = np.full(24000, 504, dtype="<i2")
    samples[1::2] *= -1
    samples[0] = polarity * 5351

    def encode():
        buf = io.BytesIO()
        with wave.open(buf, "wb") as output:
            output.setparams((1, 2, 24000, 0, "NONE", "not compressed"))
            output.writeframes(samples.tobytes())
        return base64.b64encode(buf.getvalue()).decode()

    with pytest.raises(RepairRequired, match="Mastering would clip"):
        master(encode(), "ACX", -23)
    samples[0] = polarity * 5350
    data, metrics = master(encode(), "ACX", -23)
    assert metrics["peak_db"] < 0
    with wave.open(io.BytesIO(data), "rb") as output:
        first = int.from_bytes(output.readframes(1), "little", signed=True)
    assert 32760 <= polarity * first < 32767
