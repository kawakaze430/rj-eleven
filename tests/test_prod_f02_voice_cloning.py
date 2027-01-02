"""Isolated 4-layer regression tests for R02-F02 (prod_f02_voice_cloning)."""

from __future__ import annotations

import base64
import hashlib
import hmac
import importlib
import inspect
import io
import json
import secrets
import sqlite3
import time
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
    db_file = tmp_path / "r02_f02.sqlite3"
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

    router_mod = importlib.import_module("api.routers.prod_f02_voice_cloning")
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


def test_r02_f02_isolated_auth_validation_and_routes(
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
    prefix = "RJ_ELEVEN_F02"
    monkeypatch.delenv(prefix + "_URL", raising=False)
    monkeypatch.setenv(prefix + "_TOKEN", token)
    seen: list[dict[str, Any]] = []
    audio, pcm = _audio()
    body: dict[str, Any]
    issuer = secrets.token_hex(32)
    aes = secrets.token_bytes(32)
    monkeypatch.setenv(prefix + "_CONSENT_SECRET", issuer)
    monkeypatch.setenv(prefix + "_KEY_ID", "rotation-one")
    monkeypatch.setenv(prefix + "_AES_KEY", base64.b64encode(aes).decode())
    expires = int(time.time()) + 300
    digest = canonical_sha256(
        [
            "F02:v1",
            "tenant-a",
            "actor-a",
            hashlib.sha256(pcm).hexdigest(),
            24000,
            "narrator",
            "en",
            expires,
            key,
        ]
    )
    body = {
        "voice_name": "narrator",
        "reference_duration_ms": 2000,
        "reference_audio_b64": audio,
        "consent_expires_at": expires,
        "consent_token_sha256": hmac.digest(
            issuer.encode(), digest.encode(), "sha256"
        ).hex(),
    }
    reply = {"model_id": "speaker-v1", "vector": [1.0] * 64}
    assert (
        client.post(
            path, headers=headers, json=body | {"voice_name": "other"}
        ).status_code
        == 403
    )
    assert (
        client.post(
            path, headers=headers, json=body | {"reference_duration_ms": 1000}
        ).status_code
        == 422
    )
    assert (
        client.post(
            path, headers=headers, json=body | {"reference_audio_b64": "!!!!!!!!"}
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

    # Fill the real database bucket with a future timestamp so slow CI cannot
    # refill it between the write and the HTTP request.
    with sqlite3.connect(db_file) as conn:
        conn.execute(
            "INSERT OR REPLACE INTO prod_rate_buckets VALUES (?, ?, 0, 4102444800)",
            ("tenant-a", "R02-F02"),
        )
    throttled = client.post(alias, headers=headers, json=body)
    assert throttled.status_code == 429
    assert int(throttled.headers["Retry-After"]) > 0
    reset_resilience_state()

    revoke_during_inference = False

    class Worker(BaseHTTPRequestHandler):
        def do_POST(self):
            data = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            assert self.headers["Authorization"] == "Bearer " + token
            assert self.headers["X-Request-SHA256"] == canonical_sha256(data)
            assert data["tenant"] == "tenant-a" and data["feature"] == "R02-F02"
            if revoke_during_inference:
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
            assert get_tenant_usage_total("tenant-a", "R02-F02") == 0
            # The worker returns a valid result after membership is revoked.
            # The same idempotency key must remain reusable after restoration.
            revoke_during_inference = True
            rejected = client.post(alias, headers=headers, json=body)
            assert rejected.status_code == 401, rejected.text
            with sqlite3.connect(db_file) as conn:
                assert (
                    conn.execute("SELECT COUNT(*) FROM prod_record_events").fetchone()[
                        0
                    ]
                    == 0
                )
            assert get_tenant_usage_total("tenant-a", "R02-F02") == 0
            assert client.get(path, headers={"x-api-key": viewer}).json()["items"] == []
            provision_membership("tenant-a", "actor-a", ["admin", "member", "viewer"])
            revoke_during_inference = False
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
            replay = client.post(alias, headers=headers, json=body)
            assert replay.status_code == 200 and replay.json()["id"] == rid
            changed = dict(body)
            changed[next(iter(body))] = "different"
            assert client.post(alias, headers=headers, json=changed).status_code == 409
            assert len(seen) == 2
            assert get_tenant_usage_total("tenant-a", "R02-F02") == 1
            provision_membership("tenant-b", "actor-b", ["admin"])
            other = provision_api_key("tenant-b", "actor-b", ["admin"])[1]
            assert client.get(alias, headers={"x-api-key": other}).json()["items"] == []
            assert client.get(
                f"{path}/{rid}", headers={"x-api-key": other}
            ).status_code in (403, 404)
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM

            with sqlite3.connect(db_file) as conn:
                enc, nonce = conn.execute(
                    "SELECT encrypted_embedding_b64,embedding_nonce_b64 FROM rj_eleven_core_f02_state_f02 WHERE id=?",
                    (rid,),
                ).fetchone()
            aad = canonical_sha256(
                ["tenant-a", rid, "rotation-one", "speaker-v1"]
            ).encode()
            raw = AESGCM(aes).decrypt(
                base64.b64decode(nonce), base64.b64decode(enc), aad
            )
            assert np.linalg.norm(np.frombuffer(raw, dtype="<f4")) == pytest.approx(1)
            revoke = {
                "expected_version": 1,
                "status": "revoked",
                "voice_name": "narrator",
                "target_language": "en",
            }
            edit = revoke | {"status": "ready", "voice_name": "dialogue"}
            next_key = secrets.token_bytes(32)
            monkeypatch.setenv(prefix + "_KEY_ID", "rotation-two")
            monkeypatch.setenv(prefix + "_AES_KEY", base64.b64encode(next_key).decode())
            monkeypatch.delenv(prefix + "_PREVIOUS_KEYS", raising=False)
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=edit).status_code
                == 503
            )
            monkeypatch.setenv(
                prefix + "_PREVIOUS_KEYS",
                json.dumps(
                    {"rotation-one": base64.b64encode(secrets.token_bytes(32)).decode()}
                ),
            )
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=edit).status_code
                == 409
            )
            assert get_tenant_usage_total("tenant-a", "R02-F02") == 1
            monkeypatch.setenv(
                prefix + "_PREVIOUS_KEYS",
                json.dumps({"rotation-one": base64.b64encode(aes).decode()}),
            )
            rotated = client.put(f"{alias}/{rid}", headers=headers, json=edit)
            assert rotated.status_code == 200 and rotated.json()["version"] == 2
            assert rotated.json()["payload"]["embedding_key_id"] == "rotation-two"
            with sqlite3.connect(db_file) as conn:
                new_enc, new_nonce = conn.execute(
                    "SELECT encrypted_embedding_b64,embedding_nonce_b64 FROM rj_eleven_core_f02_state_f02 WHERE id=?",
                    (rid,),
                ).fetchone()
            assert enc != new_enc and nonce != new_nonce
            assert (
                AESGCM(next_key).decrypt(
                    base64.b64decode(new_nonce),
                    base64.b64decode(new_enc),
                    canonical_sha256(
                        ["tenant-a", rid, "rotation-two", "speaker-v1"]
                    ).encode(),
                )
                == raw
            )
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=edit).status_code
                == 409
            )
            monkeypatch.delenv(prefix + "_AES_KEY")
            revoke["expected_version"] = 2
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=revoke).status_code
                == 200
            )
            assert (
                client.put(
                    f"{path}/{rid}",
                    headers=headers,
                    json=revoke | {"expected_version": 3, "status": "ready"},
                ).status_code
                == 409
            )

            with sqlite3.connect(db_file) as conn:
                assert conn.execute(
                    "SELECT encrypted_embedding_b64,embedding_nonce_b64 FROM rj_eleven_core_f02_state_f02 WHERE id=?",
                    (rid,),
                ).fetchone() == ("", "")
            assert client.delete(f"{path}/{rid}", headers=headers).status_code == 200
            assert client.post(alias, headers=headers, json=body).status_code == 409

            # A direct delete must erase live biometric material without first
            # requiring revocation or access to the encryption service.
            monkeypatch.setenv(prefix + "_AES_KEY", base64.b64encode(next_key).decode())
            new_idem = secrets.token_hex(12)
            receipt = canonical_sha256(
                [
                    "F02:v1",
                    "tenant-a",
                    "actor-a",
                    hashlib.sha256(pcm).hexdigest(),
                    24000,
                    "narrator",
                    "en",
                    expires,
                    new_idem,
                ]
            )
            other_record = client.post(
                path,
                headers=headers | {"Idempotency-Key": new_idem},
                json=body
                | {
                    "consent_token_sha256": hmac.digest(
                        issuer.encode(), receipt.encode(), "sha256"
                    ).hex()
                },
            )
            assert other_record.status_code == 201
            fresh_id = other_record.json()["id"]
            monkeypatch.delenv(prefix + "_AES_KEY")
            assert (
                client.delete(f"{alias}/{fresh_id}", headers=headers).status_code == 200
            )
            with sqlite3.connect(db_file) as conn:
                assert conn.execute(
                    "SELECT status, encrypted_embedding_b64, embedding_nonce_b64 FROM rj_eleven_core_f02_state_f02 WHERE id=?",
                    (fresh_id,),
                ).fetchone() == ("deleted", "", "")
        finally:
            server.shutdown()
            thread.join()
