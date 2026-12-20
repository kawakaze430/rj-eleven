# RJ Eleven Verification & 4-Layer Production Standard

Every production feature batch on `kawakaze430/rj-eleven` must satisfy **all four vertical layers** with **zero code-level gaps** before committing.

## Exact Local & CI Verification Baseline

```bash
# 1. Python lint & strict typecheck (0 errors, 0 warnings)
ruff check backend tests scripts
ty check --extra-search-path /opt/spark/local/lib/python3.11/dist-packages backend/core/prod_auth_guard.py

# 2. Standalone checkout & commit-identity hygiene
python3 scripts/verify_standalone.py
python3 scripts/check_commit_identities.py

# 3. PR evidence & diff validator unit tests
node --test scripts/ci/verify-pr-evidence.test.mjs

# 4. Automated test suite with JSON report (100% pass, 0 failed, 0 skipped)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 PYTHONPATH=backend:. python3 scripts/ci/run_pytest_json.py \
  --report artifacts/ci/pytest-report.json \
  tests/test_prod_auth_guard.py tests/test_no_hardcoded_cjk.py

# 5. Fail-closed PR evidence & test-report gate
node scripts/ci/verify-pr-evidence.mjs --test-report artifacts/ci/pytest-report.json
```

## 4-Layer 100% Production Completion Checklist

1. **Layer 1 — Real Persistence & Migrations:** Normalized SQLite tables with composite tenant-scoped indexes, optimistic `version`, soft-delete `deleted_at`, Alembic migration (`down_revision` chained cleanly), and live SQLite repository classes (`backend/core/db.py` `db_conn()`). Zero volatile in-memory Map/dict runtime adapters in production routes.
2. **Layer 2 — Complete Domain Logic & Real Cryptography:** Standard cryptography only (`hashlib.sha256`, `hmac` SHA-256 + `hmac.compare_digest`, AES-256-GCM via `cryptography.hazmat.primitives.ciphers.aead.AESGCM`). Zero FNV-1a, zero MD5, zero plaintext signing secrets. Strict per-tenant isolation, `Idempotency-Key` deduplication, optimistic locking (`expected_version` -> `409 Conflict`), immutable usage ledgers (DELETE never refunds quota), cascading deletes preventing resurrection, server-measured `time.perf_counter()` latency, Kahn's DAG cycle rejection, CloudEvents 1.0 envelopes, and SSE progress streaming.
3. **Layer 3 — Centralized Fail-Closed Auth & Dedicated Validated Routes:** `ProdAuthGuard` (`backend/core/prod_auth_guard.py`) wired to real SQLite `prod_api_keys` (SHA-256 lookup) + `prod_tenant_memberships` + validated `RJ_ELEVEN_SIGNING_SECRET` env secret. Never trust raw `x-tenant-id`, `x-actor-id`, `x-actor-roles`, or `x-actor-permissions`. Dedicated Pydantic-v2-validated FastAPI router per feature PLUS exact roadmap slug alias route, enforcing `400/422`, `401`, `403`, `404`, `409`, `429`, `200/201` with `Cache-Control: no-store`.
4. **Layer 4 — Mounted Interactive CRUD UI & Positive/Negative Regression Tests:** Accessible React CRUD components wired via authenticated `fetch()` mounted in `electron/src/renderer/src/routes/index.ts` (`/prod-studio`), plus positive and negative automated tests covering live DB repositories, auth fail-closed behavior, every route and alias, security invariants, and UI states.

## Tracker Safety Rules

- NEVER use `Closes #2`, `Fixes #2`, `Closes #3`, or `Fixes #3` on master tracker issues.
- ALWAYS reference `Part of #<tracker> (<FEATURE_IDs>)` in commits and PR bodies.
- Keep incomplete PRs in Draft until all checklist items and negative-case proofs pass.
