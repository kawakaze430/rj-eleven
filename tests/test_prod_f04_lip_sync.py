"""Isolated 4-layer regression tests for R02-F04 (prod_f04_lip_sync)."""

from __future__ import annotations

import base64
import importlib
import inspect
import io
import hmac
import os
import ssl
import subprocess
import sys
import json
import secrets
import sqlite3
import wave
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Event, Thread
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
    db_file = tmp_path / "omnivoice.db"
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

    router_mod = importlib.import_module("api.routers.prod_f04_lip_sync")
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


def test_r02_f04_isolated_auth_validation_and_routes(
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
    prefix = "RJ_ELEVEN_F04"
    monkeypatch.delenv(prefix + "_URL", raising=False)
    monkeypatch.setenv(prefix + "_TOKEN", token)
    seen: list[dict[str, Any]] = []
    audio, pcm = _audio()
    body: dict[str, Any]
    span = {"start_ms": 0, "end_ms": 100, "transcript": "First"}
    body = {
        "video_asset_id": "video-a",
        "source_language": "en",
        "target_language": "fr",
        "source_spans": [
            span,
            {"start_ms": 100, "end_ms": 400, "transcript": "Second"},
        ],
    }
    reply = {
        "output_asset_id": "output",
        "duration_ms": 400,
        "span_confidences": [0.4, 0.8],
    }
    assert (
        client.post(
            path, headers=headers, json=body | {"source_spans": [span, span]}
        ).status_code
        == 422
    )
    assert (
        client.post(
            path, headers=headers, json=body | {"webhook_url": "https://other.invalid"}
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
            ("tenant-a", "R02-F04"),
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
            assert data["tenant"] == "tenant-a" and data["feature"] == "R02-F04"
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
            assert get_tenant_usage_total("tenant-a", "R02-F04") == 0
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
            assert get_tenant_usage_total("tenant-a", "R02-F04") == 0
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
            replay = client.post(alias, headers=headers, json=body)
            assert replay.status_code == 200 and replay.json()["id"] == rid
            changed = dict(body)
            changed[next(iter(body))] = "different"
            assert client.post(alias, headers=headers, json=changed).status_code == 409
            assert len(seen) == 2
            assert get_tenant_usage_total("tenant-a", "R02-F04") == 1
            provision_membership("tenant-b", "actor-b", ["admin"])
            other = provision_api_key("tenant-b", "actor-b", ["admin"])[1]
            assert client.get(alias, headers={"x-api-key": other}).json()["items"] == []
            assert client.get(
                f"{path}/{rid}", headers={"x-api-key": other}
            ).status_code in (403, 404)
            assert record["confidence_score"] == pytest.approx(0.7)
            assert record["payload"]["output_asset_id"] == "output"
            update = {
                "expected_version": 1,
                "target_language": "de",
                "status": "reviewed",
            }
            assert (
                client.put(f"{path}/{rid}", headers=headers, json=update).status_code
                == 409
            )

            _exercise_recovery(tmp_path, monkeypatch, rid, record["cloudevent"])
            assert client.delete(f"{path}/{rid}", headers=headers).status_code == 200
            assert client.post(alias, headers=headers, json=body).status_code == 409
        finally:
            server.shutdown()
            thread.join()


def test_signed_notification_retries_with_stable_id():
    from api.routers.prod_f04_lip_sync import _deliver

    key = secrets.token_bytes(32)
    received = []

    class Sink(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            received.append(
                (self.headers["Idempotency-Key"], self.headers["X-RJ-Signature"], data)
            )
            self.send_response(503 if len(received) < 3 else 204)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Sink) as server:
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        try:
            _deliver(f"http://127.0.0.1:{server.server_port}", key, {"id": "event-1"})
        finally:
            server.shutdown()
            thread.join()
    assert len(received) == 3 and len(set(received)) == 1
    identifier, signature, data = received[0]
    assert identifier == "event-1"
    assert hmac.compare_digest(
        signature, "sha256=" + hmac.digest(key, data, "sha256").hex()
    )


def _https_context(directory: Path) -> ssl.SSLContext:
    from datetime import datetime, timedelta, timezone
    from ipaddress import ip_address

    from cryptography import x509
    from cryptography.hazmat.primitives import hashes, serialization
    from cryptography.hazmat.primitives.asymmetric import ec

    secret = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(x509.NameOID.COMMON_NAME, "localhost")])
    now = datetime.now(timezone.utc)
    issuer = x509.Name(
        [x509.NameAttribute(x509.NameOID.COMMON_NAME, "Test receiver CA")]
    )
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_id = x509.SubjectKeyIdentifier.from_public_key(ca_key.public_key())
    ca = (
        x509.CertificateBuilder()
        .subject_name(issuer)
        .issuer_name(issuer)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .add_extension(ca_id, critical=False)
        .add_extension(
            x509.KeyUsage(False, False, False, False, False, True, True, False, False),
            critical=True,
        )
        .sign(ca_key, hashes.SHA256())
    )
    # Trust only a dedicated test issuer. The receiver is a separate TLS
    # leaf, including the constraints required by strict OpenSSL policies.
    (directory / "receiver-ca.pem").write_bytes(
        ca.public_bytes(serialization.Encoding.PEM)
    )
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(issuer)
        .public_key(secret.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=1))
        .not_valid_after(now + timedelta(days=1))
        .add_extension(x509.BasicConstraints(ca=False, path_length=None), critical=True)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_subject_key_identifier(ca_id),
            critical=False,
        )
        .add_extension(
            x509.SubjectKeyIdentifier.from_public_key(secret.public_key()),
            critical=False,
        )
        .add_extension(
            x509.ExtendedKeyUsage([x509.ExtendedKeyUsageOID.SERVER_AUTH]),
            critical=False,
        )
        .add_extension(
            x509.SubjectAlternativeName([x509.IPAddress(ip_address("127.0.0.1"))]),
            critical=False,
        )
        .sign(ca_key, hashes.SHA256())
    )
    cert_path = directory / "receiver.pem"
    cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
    key_path = directory / "receiver.key"
    key_path.write_bytes(
        secret.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
    )
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(cert_path, key_path)
    return context


def _exercise_recovery(directory, monkeypatch, rid, event):
    from api.routers.prod_f04_lip_sync import _enqueue, recover_deliveries

    key = secrets.token_hex(32)
    received = []
    posted, release = Event(), Event()

    class Receiver(BaseHTTPRequestHandler):
        def do_POST(self):
            data = self.rfile.read(int(self.headers["Content-Length"]))
            received.append(
                (self.headers["Idempotency-Key"], self.headers["X-RJ-Signature"], data)
            )
            if len(received) == 1:
                posted.set()
                release.wait(timeout=15)
                return
            self.send_response(204)
            self.end_headers()

    with HTTPServer(("127.0.0.1", 0), Receiver) as server:
        server.socket = _https_context(directory).wrap_socket(
            server.socket, server_side=True
        )
        destination = f"https://127.0.0.1:{server.server_port}/receive"
        prefix = "RJ_ELEVEN_F04_WEBHOOK_"
        monkeypatch.setenv(prefix + "SECRET", key)
        monkeypatch.setenv(prefix + "TENANT", "tenant-b")
        monkeypatch.setenv(prefix + "URL", destination)
        monkeypatch.setenv(prefix + "CA_FILE", str(directory / "receiver-ca.pem"))
        _enqueue("tenant-a", rid, destination, event)
        empty = {"delivered": 0, "failed": 0, "unavailable": 0}
        assert recover_deliveries() == empty
        with pytest.raises(ValueError):
            recover_deliveries(0)
        monkeypatch.setenv(prefix + "TENANT", "tenant-a")
        monkeypatch.setenv(prefix + "URL", destination + "/changed")
        assert recover_deliveries() == empty
        monkeypatch.setenv(prefix + "URL", destination)
        # A broken private CA must fail closed and yield to the next due
        # record. Expire its retry deadline explicitly before crash recovery.
        monkeypatch.setenv(prefix + "CA_FILE", str(directory / "missing.pem"))
        assert recover_deliveries(1) == empty | {"failed": 1}
        assert recover_deliveries(1) == empty
        with db.db_conn() as conn:
            assert (
                conn.execute(
                    "UPDATE prod_dubbing_delivery SET lease_until=1 WHERE record_id=? AND lease_until>1 AND delivered=0",
                    (rid,),
                ).rowcount
                == 1
            )
        monkeypatch.setenv(prefix + "CA_FILE", str(directory / "receiver-ca.pem"))
        thread = Thread(target=server.serve_forever, kwargs={"poll_interval": 0.02})
        thread.start()
        command = [
            sys.executable,
            "-m",
            "api.routers.prod_f04_lip_sync",
            "--recover",
            "--limit",
            "1",
        ]
        cwd = Path(__file__).resolve().parents[1] / "backend"
        # Run the operator entry point with only the test receiver and database.
        # Do not inherit pytest plugin settings, provider secrets or user paths.
        environment = {
            name: os.environ[name]
            for name in ("PATH", "SYSTEMROOT", "WINDIR", "LD_LIBRARY_PATH")
            if name in os.environ
        }
        environment.update(
            {
                prefix + suffix: os.environ[prefix + suffix]
                for suffix in ("SECRET", "TENANT", "URL", "CA_FILE")
            }
        )
        environment.update(
            OMNIVOICE_DATA_DIR=str(directory),
            HOME=str(directory),
            PYTHONPATH=str(cwd),
            HF_HUB_OFFLINE="1",
            OPENBLAS_NUM_THREADS="1",
            OMP_NUM_THREADS="1",
        )
        try:
            # Stop only the test child between receiver acceptance and acknowledgement.
            with subprocess.Popen(
                command, cwd=cwd, env=environment, stderr=subprocess.PIPE, text=True
            ) as child:
                try:
                    accepted = posted.wait(timeout=30)
                finally:
                    child.kill()
                    _, diagnostics = child.communicate(timeout=10)
                    release.set()
            assert accepted, diagnostics
            assert child.returncode != 0
            assert recover_deliveries() == empty
            # Advance the persisted lease to expiry without a wall-clock delay.
            with db.db_conn() as conn:
                changed = conn.execute(
                    "UPDATE prod_dubbing_delivery SET lease_until=1 WHERE record_id=? AND lease_until>1 AND delivered=0",
                    (rid,),
                )
                assert changed.rowcount == 1
            result = subprocess.run(
                command,
                cwd=cwd,
                env=environment,
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            assert json.loads(result.stdout) == empty | {"delivered": 1}
            assert recover_deliveries() == empty
        finally:
            server.shutdown()
            thread.join()
        assert len(received) == 2 and received[0] == received[1]
        identifier, signature, data = received[0]
        assert identifier == event["id"] and json.loads(data) == event
        assert hmac.compare_digest(
            signature, "sha256=" + hmac.digest(key.encode(), data, "sha256").hex()
        )
