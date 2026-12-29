"""Exercise Studio against real SQLite connections, migrations and FastAPI dependencies."""

from concurrent.futures import ThreadPoolExecutor
import json
import secrets
from types import ModuleType, SimpleNamespace
from typing import Any

from alembic import command
from alembic.config import Config
from fastapi import FastAPI, Depends
from fastapi.routing import APIRoute
from fastapi.testclient import TestClient
import pytest

from api.prod_routes import PREFIX, _stream, install_studio_routes
from core import config, db, prod_state
from core.prod_auth_guard import (
    authenticate_request,
    get_tenant_usage_total,
    issue_signed_token,
    provision_api_key,
    provision_membership,
    record_immutable_usage,
)
from core.prod_records import (
    CrossTenantAccessError,
    IdempotencyConflictError,
    OptimisticLockError,
    RecordNotFoundError,
)
from core.prod_transaction import studio_command
from services.prod_batch1_domain import canonical_sha256, compute_audit_checksum
from services.prod_batch2_domain import validate_ssml_markup
from services.prod_batch3_domain import detect_schema_drift
from services.prod_batch4_domain import compute_partition_bucket
from services.prod_batch5_domain import mint_embed_jwt, verify_embed_jwt
from services.prod_batch6_domain import map_scim_groups_to_rebac
from services.prod_batch7_domain import verify_airgapped_helm_bundle
from services.prod_batch8_domain import validate_standalone_web_manifest
from services.prod_batch9_domain import (
    attest_biometric_voice_consent,
    verify_consent_receipt,
)
from services.prod_batch10_domain import plan_hybrid_edge_tts_job
from services.prod_batch11_domain import emit_telephony_codec_frames
from services.prod_batch12_domain import chunk_longform_with_continuity
from services.prod_batch13_domain import plan_tiered_audio_route
from services.prod_batch14_domain import plan_edge_phrase_cache
from services.prod_batch15_domain import generate_synced_subtitles
from services.prod_batch16_domain import evaluate_model_strategy
from services.prod_batch1_repo import SqliteBatch1Repository
from services.prod_batch2_repo import SqliteBatch2Repository
from services.prod_batch3_repo import SqliteBatch3Repository
from services.prod_batch4_repo import SqliteBatch4Repository
from services.prod_batch5_repo import SqliteBatch5Repository
from services.prod_batch6_repo import SqliteBatch6Repository
from services.prod_batch7_repo import SqliteBatch7Repository
from services.prod_batch8_repo import SqliteBatch8Repository
from services.prod_batch9_repo import SqliteBatch9Repository
from services.prod_batch10_repo import SqliteBatch10Repository
from services.prod_batch11_repo import SqliteBatch11Repository
from services.prod_batch12_repo import SqliteBatch12Repository
from services.prod_batch13_repo import SqliteBatch13Repository
from services.prod_batch14_repo import SqliteBatch14Repository
from services.prod_batch15_repo import SqliteBatch15Repository
from services.prod_batch16_repo import SqliteBatch16Repository

BATCHES = (
    SqliteBatch1Repository,
    SqliteBatch2Repository,
    SqliteBatch3Repository,
    SqliteBatch4Repository,
    SqliteBatch5Repository,
    SqliteBatch6Repository,
    SqliteBatch7Repository,
    SqliteBatch8Repository,
    SqliteBatch9Repository,
    SqliteBatch10Repository,
    SqliteBatch11Repository,
    SqliteBatch12Repository,
    SqliteBatch13Repository,
    SqliteBatch14Repository,
    SqliteBatch15Repository,
    SqliteBatch16Repository,
)
FEATURES = {fid: repo for repo in BATCHES for fid in repo.specs}


@pytest.fixture(autouse=True)
def isolated_db(tmp_path, monkeypatch):
    path = str(tmp_path / "studio.sqlite")
    for target in (db, config):
        monkeypatch.setattr(target, "DB_PATH", path)
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", secrets.token_hex(32))
    return path


def create(repo, **changes):
    args = dict(
        tenant_id="team",
        idempotency_key="op",
        request_hash="digest",
        status="active",
        payload={"value": 1},
        degraded_fallback=False,
        latency_ms=1,
        extras={col: 1 for col in repo.extra_cols},
    )
    return repo.create(**(args | changes))


@pytest.mark.parametrize("fid", sorted(FEATURES))
def test_record_lifecycle(fid):
    repo = FEATURES[fid](fid)
    first = create(repo)
    rec, inserted = first
    assert inserted and first.created and not first.replayed
    assert rec.audit_checksum == compute_audit_checksum(
        "team", fid, rec.id, 1, rec.payload
    )
    replay, inserted_again = create(repo)
    assert not inserted_again and replay == rec
    with pytest.raises(IdempotencyConflictError):
        create(repo, request_hash="changed")
    assert not repo.list_records("other")
    assert create(repo, tenant_id="other").record.id != rec.id
    with pytest.raises(CrossTenantAccessError):
        repo.get("other", rec.id)
    params: dict[str, Any] = dict(
        record_id=rec.id,
        tenant_id="team",
        expected_version=1,
        payload_patch={"extra": 2},
        status="updated",
    )
    updated = repo.update(**params)
    assert updated.version == 2 and updated.payload == rec.payload | {"extra": 2}
    assert updated.audit_checksum == compute_audit_checksum(
        "team", fid, rec.id, 2, updated.payload, prev_checksum=rec.audit_checksum
    )
    with pytest.raises(OptimisticLockError):
        repo.update(**params)
    with pytest.raises(CrossTenantAccessError):
        repo.soft_delete("other", rec.id)
    deleted = repo.soft_delete("team", rec.id)
    assert deleted.version == 3 and deleted.status == "deleted"
    with pytest.raises(RecordNotFoundError):
        params["expected_version"] = 3
        repo.update(**params)
    with pytest.raises(IdempotencyConflictError):
        create(repo)
    assert repo.list_records("team") == []
    with db.db_conn() as conn:
        chain = conn.execute(
            "SELECT previous,checksum FROM prod_record_events WHERE tenant_id='team' ORDER BY version"
        ).fetchall()
    assert [tuple(row) for row in chain] == [
        ("GENESIS", rec.audit_checksum),
        (rec.audit_checksum, updated.audit_checksum),
        (updated.audit_checksum, deleted.audit_checksum),
    ]


def test_migrate_upgrade_downgrade_and_reopen(isolated_db):
    assert sorted(FEATURES) == [f"R02-F{i:02d}" for i in range(1, 81)]
    with db.db_conn() as conn:
        conn.executescript(db._BASE_SCHEMA)
    cfg = Config("alembic.ini")
    cfg.attributes["configure_logger"] = False
    cfg.set_main_option("sqlalchemy.url", f"sqlite:///{isolated_db}")
    command.upgrade(cfg, "head")
    with db.db_conn() as conn:
        for fid, batch in FEATURES.items():
            repo = batch(fid)
            cols = {
                row[1]
                for row in conn.execute(
                    "SELECT * FROM pragma_table_info(?)", (repo.table,)
                )
            }
            assert {
                "version",
                "tenant_id",
                "deleted_at",
                "audit_checksum",
                *repo.extra_cols,
            } <= cols
            assert conn.execute(
                "SELECT 1 FROM pragma_index_list(?) i JOIN pragma_index_info(i.name) c WHERE c.name='record_id'",
                (repo.child_table,),
            ).fetchone(), fid
    repo = SqliteBatch7Repository("R02-F34")
    create(repo, children=[dict(mutation_id="one", entity_type="clip", op_type="add")])
    command.downgrade(cfg, "0036_prod_batch16_f76_f80")
    command.upgrade(cfg, "head")
    with pytest.raises(IdempotencyConflictError):
        create(repo, idempotency_key="new", children=[dict(mutation_id="one")])
    assert len(repo.list_records("team")) == 1


def test_concurrent_creation_and_rollback():
    repo = SqliteBatch1Repository("R02-F01")
    repo.list_records("team")
    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = list(pool.map(lambda _: create(repo), range(12)))
    assert sum(o.created for o in outcomes) == 1
    assert len({o.record.id for o in outcomes}) == 1
    with pytest.raises(ValueError, match="child owner"):
        create(
            repo,
            idempotency_key="other",
            child_rows=[("ignored", ("id", "wrong", "other"))],
        )
    with pytest.raises(RuntimeError, match="commit together"):
        with studio_command("team", "actor", repo.feature_id, "POST"):
            create(repo, idempotency_key="bill")
    with pytest.raises(ValueError, match="Duplicate usage"):
        with studio_command("team", "actor", repo.feature_id, "POST"):
            create(repo, idempotency_key="bill")
            for _ in range(2):
                record_immutable_usage("team", repo.feature_id, "actor", "create")
    assert get_tenant_usage_total("team", repo.feature_id) == 0
    assert len(repo.list_records("team")) == 1
    with studio_command("team", "actor", repo.feature_id, "POST"):
        create(repo, idempotency_key="bill")
        record_immutable_usage("team", repo.feature_id, "actor", "create")
    assert get_tenant_usage_total("team", repo.feature_id) == 1
    with db.db_conn() as conn:
        assert (
            conn.execute("SELECT count(*) FROM prod_record_events").fetchone()[0] == 2
        )


def test_shared_admission_and_circuit(monkeypatch):
    now = 1000.0
    monkeypatch.setattr(prod_state, "time", SimpleNamespace(time=lambda: now))
    prod_state.set_tenant_degraded("other", True)

    def debit(_):
        return prod_state.consume_rate_token(
            "team", "feature", capacity=3, refill_per_sec=0.5
        )

    with ThreadPoolExecutor(max_workers=5) as pool:
        outcomes = list(pool.map(debit, range(9)))
    assert outcomes.count((True, 0)) == 3 and outcomes.count((False, 2)) == 6
    now += 2
    assert debit(0)[0]
    assert prod_state.consume_rate_token("other", "feature")[0]
    with pytest.raises(ValueError):
        prod_state.consume_rate_token("a", "b", refill_per_sec=0)
    assert [prod_state.record_tenant_pool_failure("team") for _ in range(5)] == [
        False
    ] * 4 + [True]
    now += prod_state.CIRCUIT_WINDOW_SECONDS
    assert not prod_state.is_tenant_degraded("team")
    assert prod_state.is_tenant_degraded("other")
    prod_state.set_tenant_degraded("other", False)
    assert not prod_state.is_tenant_degraded("other")


def test_catalog_membership_cookie_and_event_resume():
    app = FastAPI()
    install_studio_routes(app)
    repo = SqliteBatch1Repository("R02-F01")
    rec = create(repo).record
    repo.update(record_id=rec.id, tenant_id="team", expected_version=1, status="done")
    path = PREFIX + "/records/{record_id}/events"
    module = ModuleType("studio_events")
    module.__dict__.update(
        _REPO=repo,
        FEATURE_ID=repo.feature_id,
        EVENT_TYPE="studio.record",
        EVENT_SOURCE="/studio",
    )
    app.get(path)(_stream(module))

    @app.delete(PREFIX + "/records")
    def remove(principal=Depends(authenticate_request)):
        return principal.actor_id

    headers = {"x-api-key": provision_api_key("team", "operator", ["admin"])[1]}
    url = path.replace("{record_id}", rec.id)
    with TestClient(app) as client:
        assert client.get(PREFIX + "/catalog").status_code == 401
        resp = client.get(PREFIX + "/catalog", headers=headers)
        assert "no-store" in resp.headers["cache-control"] and isinstance(
            resp.json()["features"], list
        )
        assert client.delete(PREFIX + "/records", headers=headers).status_code == 200
        provision_membership("team", "operator", ["viewer"])
        assert client.delete(PREFIX + "/records", headers=headers).status_code == 403
        response = client.get(url, headers=headers | {"Last-Event-ID": "1"})
        assert response.headers["content-type"].startswith("text/event-stream")
        assert response.text.startswith("id: 2\nevent: studio.record\n")
        event = json.loads(response.text.split("data: ")[1])
        assert event["specversion"] == "1.0" and event["subject"] == rec.id
        assert event["data"]["status"] == "done" and "payload" not in event["data"]
        assert client.get(url, headers=headers | {"Last-Event-ID": "2"}).text == ""
        assert (
            client.get(url, headers=headers | {"Last-Event-ID": "-1"}).status_code
            == 422
        )
        foreign = provision_api_key("other", "operator", ["admin"])[1]
        assert client.get(url, headers={"x-api-key": foreign}).status_code == 403
        provision_membership("team", "operator", ["viewer"], active=False)
        assert client.get(url, headers=headers).status_code == 401
        provision_membership("team", "owner", ["admin"])
        client.cookies.set("rj_session", issue_signed_token("team", "owner"))
        assert client.get(url).status_code == 200
        assert client.delete(PREFIX + "/records").status_code == 403


def test_grant_bound_to_active_dashboard():
    token, expiry = mint_embed_jwt("team", "board")
    repo = SqliteBatch5Repository("R02-F23")
    grant = create(
        repo,
        extras=dict(
            dashboard_id="board",
            expires_at_epoch=expiry,
            embed_token_sha256=canonical_sha256({"jwt": token}),
        ),
    )

    def verify(tenant="team", dashboard="board"):
        return verify_embed_jwt(
            token, expected_tenant_id=tenant, expected_dashboard_id=dashboard
        )

    assert verify()["sub"] == "team"
    with pytest.raises(ValueError):
        verify("other")
    with pytest.raises(ValueError):
        verify(dashboard="other")
    repo.soft_delete("team", grant.record.id)
    with pytest.raises(ValueError, match="Inactive"):
        verify()


def test_scim_uses_persisted_predecessor_and_sync_deduplicates():
    scim = SqliteBatch6Repository("R02-F27")
    first = create(scim).record
    second = create(
        scim, idempotency_key="next", payload={"audit_chain_sha256": "client"}
    ).record
    _, chain = map_scim_groups_to_rebac(
        "team", [], prev_chain_hash=first.extras["audit_chain_sha256"]
    )
    assert (
        second.payload["audit_chain_sha256"]
        == chain
        == second.extras["audit_chain_sha256"]
    )
    repo = SqliteBatch7Repository("R02-F34")
    rows = [dict(mutation_id="one", entity_type="clip", op_type="add")]
    rec = create(repo, children=rows).record
    assert repo.count_children("team", rec.id) == 1
    assert repo.soft_delete_cascade("team", rec.id)["cascaded_children"] == 1
    with pytest.raises(IdempotencyConflictError):
        create(repo, idempotency_key="next", children=rows)
    assert create(repo, tenant_id="other", children=rows).created


@pytest.mark.parametrize(
    ("fmt", "timestamp"),
    [("srt", "00:01:00,150"), ("vtt", "00:01:00.150"), ("ass", "0:01:00.15")],
)
def test_subtitle_rollover(fmt, timestamp):
    doc, _, _ = generate_synced_subtitles("a " * 401, fmt, 150, "ltr")
    assert timestamp in doc


def test_degradation_and_domain_boundaries():
    pool, cost, ttfa, margin, legs, _ = plan_tiered_audio_route(
        "realtime", 900, 200, True, True, 90, degraded=True
    )
    assert (pool, ttfa, margin) == ("cpu-kokoro-82m", 140, 95.8)
    assert (
        len(legs) == 1
        and legs[0]["pool_name"] == pool
        and legs[0]["estimated_cost_usd"] == cost
    )
    repo = SqliteBatch13Repository("R02-F62")
    rec = create(
        repo,
        degraded_fallback=True,
        payload=dict(workload_type="realtime", char_count=900),
    ).record
    assert rec.payload["legs"] == legs and rec.extras["projected_ttfa_ms"] == ttfa
    assert detect_schema_drift({"field": "int"}, {"field": "str"})[1]
    assert emit_telephony_codec_frames("ulaw_8000", True, "text")[0] == 8000

    def key(tenant):
        return plan_edge_phrase_cache(tenant, "voice", "hello", "plain", ["us-east"])[0]

    assert key("one") != key("two")
    with pytest.raises(ValueError):
        validate_ssml_markup("<!DOCTYPE speak><speak/>")
    with pytest.raises(ValueError):
        compute_partition_bucket("team", "window", num_buckets=0)
    with pytest.raises(ValueError):
        verify_airgapped_helm_bundle(
            "team",
            "v1",
            [
                dict(
                    image_ref="GHCR.io:443/org/tool", digest_sha256="sha256:" + "f" * 64
                )
            ],
        )
    with pytest.raises(ValueError):
        validate_standalone_web_manifest("team", [], [], sonora_cloud_dependency=True)
    with pytest.raises(ValueError):
        attest_biometric_voice_consent(
            "team", "speaker", "phrase", 1.0, rebac_tuple_granted=False
        )
    with pytest.raises(ValueError):
        plan_hybrid_edge_tts_job("local_draft", "unknown", "hello", 4)
    with pytest.raises(ValueError):
        chunk_longform_with_continuity("book", "voice", 14)
    with pytest.raises(ValueError):
        evaluate_model_strategy("unknown", [], 0.5)


def test_studio_catalog_through_main(isolated_db):
    # Exercise the actual startup, browser and bearer gates on the loopback transport.
    from main import app

    key = provision_api_key("team", "reader", ["viewer"])[1]
    with TestClient(
        app, base_url="http://127.0.0.1", client=("127.0.0.1", 30001)
    ) as client:
        path = PREFIX + "/catalog"
        denied = client.get(path)
        assert (
            denied.status_code == 401 and "no-store" in denied.headers["cache-control"]
        )
        headers = {"X-API-Key": key}
        result = client.get(path, headers=headers)
        assert result.status_code == 200
        assert "no-store" in result.headers["cache-control"]
        features = result.json()["features"]
        assert len(features) == len({f["id"] for f in features})
        assert {f["id"] for f in features} <= FEATURES.keys()
        mounted = {
            route.path
            for route in app.routes
            if isinstance(route, APIRoute)
            and route.path.startswith(PREFIX)
            and route.path != path
            and "{" not in route.path
        }
        assert {f[p] for f in features for p in ("endpoint", "alias")} == mounted
        for feature in features:
            assert feature["update"] in {"PUT", "PATCH"}
            for endpoint in (feature["endpoint"], feature["alias"]):
                assert client.get(endpoint, headers=headers).status_code == 200
                assert (
                    client.post(endpoint, headers=headers, json={}).status_code == 403
                )


def test_challenge_is_bound_to_speaker_and_replay_stable():
    challenge = secrets.token_urlsafe(18)

    def attest(speaker):
        return attest_biometric_voice_consent(
            "team", speaker, challenge, 0.9, rebac_tuple_granted=True
        )

    digest, signature = attest("speaker")
    assert attest("speaker") == (digest, signature)
    assert attest("other")[0] != digest
    assert verify_consent_receipt("team", "speaker", digest, 0.9, signature)
    assert not verify_consent_receipt("team", "other", digest, 0.9, signature)
    assert not verify_consent_receipt("team", "speaker", digest, 0.95, signature)


def test_issued_keys_are_unique_and_bound_to_the_service_secret(monkeypatch):
    from core.prod_auth_guard import hash_api_key

    key1, key2 = (provision_api_key("team", "operator", ["admin"])[1] for _ in range(2))
    assert key1 != key2 and len(key1) >= 43
    digest = hash_api_key(key1)
    with db.db_conn() as conn:
        assert conn.execute(
            "SELECT 1 FROM prod_api_keys WHERE key_hash=?", (digest,)
        ).fetchone()
        assert not conn.execute(
            "SELECT 1 FROM prod_api_keys WHERE key_hash=?", (key1,)
        ).fetchone()
    monkeypatch.setenv("RJ_ELEVEN_SIGNING_SECRET", secrets.token_hex(32))
    assert hash_api_key(key1) != digest


def test_inventory_recognizes_only_the_real_studio_dependency():
    from pathlib import Path
    import runpy

    script = Path(__file__).resolve().parents[1] / "scripts" / "dump_route_auth.py"
    auth_dependencies = runpy.run_path(str(script))["auth_dependencies"]

    app = FastAPI()
    install_studio_routes(app)
    route = next(
        r
        for r in app.routes
        if isinstance(r, APIRoute) and r.path == PREFIX + "/catalog"
    )
    assert auth_dependencies(route) == ["core.prod_auth_guard.authenticate_request"]
    impostor = SimpleNamespace(__name__="authenticate_request")
    wrapper = SimpleNamespace(
        dependant=SimpleNamespace(dependencies=[SimpleNamespace(call=impostor)])
    )
    assert auth_dependencies(wrapper) == []
