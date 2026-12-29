# RJ Eleven Verification & 4-Layer Production Standard

Every production feature batch on `kawakaze430/rj-eleven` must satisfy **all four vertical layers** with **zero code-level gaps** before committing.

## Exact Local & CI Verification Baseline

```bash
# 1. Python lint & strict typecheck (0 errors, 0 warnings)
ruff check backend tests scripts
ty check backend/api/prod_routes.py backend/core/prod*.py backend/services/prod*.py tests/test_prod_*.py

# 2. Standalone checkout & commit-identity hygiene
python3 scripts/verify_standalone.py
python3 scripts/check_commit_identities.py

# 3. PR evidence & diff validator unit tests
node --test scripts/ci/verify-pr-evidence.test.mjs

# 4. Automated test suite with JSON report (100% pass, 0 failed, 0 skipped)
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 PYTHONPATH=backend:. python3 scripts/ci/run_pytest_json.py \
  --report artifacts/ci/pytest-report.json \
  tests/test_prod_*.py tests/test_no_hardcoded_cjk.py

# 5. Fail-closed PR evidence & test-report gate
node scripts/ci/verify-pr-evidence.mjs --test-report artifacts/ci/pytest-report.json
```

## 4-Layer 100% Production Completion Checklist

1. **Layer 1 — Real Persistence & Migrations:** Normalized SQLite tables with composite tenant-scoped indexes, optimistic `version`, soft-delete `deleted_at`, Alembic migration (`down_revision` chained cleanly), and live SQLite repository classes (`backend/core/db.py` `db_conn()`). Zero volatile in-memory Map/dict runtime adapters in production routes.
2. **Layer 2 — Complete Domain Logic & Real Cryptography:** Standard cryptography only (`hashlib.sha256`, `hmac` SHA-256 + `hmac.compare_digest`, AES-256-GCM via `cryptography.hazmat.primitives.ciphers.aead.AESGCM`). Zero FNV-1a, zero MD5, zero plaintext signing secrets. Strict per-tenant isolation, `Idempotency-Key` deduplication, optimistic locking (`expected_version` -> `409 Conflict`), immutable usage ledgers (DELETE never refunds quota), cascading deletes preventing resurrection, server-measured `time.perf_counter()` latency, Kahn's DAG cycle rejection, CloudEvents 1.0 envelopes, and SSE progress streaming.
3. **Layer 3 — Centralized Fail-Closed Auth & Dedicated Validated Routes:** `ProdAuthGuard` (`backend/core/prod_auth_guard.py`) wired to real SQLite `prod_api_keys` (HKDF-SHA256 lookup) + `prod_tenant_memberships` + validated `RJ_ELEVEN_SIGNING_SECRET` env secret. Never trust raw `x-tenant-id`, `x-actor-id`, `x-actor-roles`, or `x-actor-permissions`. Dedicated Pydantic-v2-validated FastAPI router per feature PLUS exact roadmap slug alias route, enforcing `400/422`, `401`, `403`, `404`, `409`, `429`, `200/201` with `Cache-Control: no-store`.
4. **Layer 4 — Mounted Interactive CRUD UI & Positive/Negative Regression Tests:** Accessible React CRUD components wired via authenticated `fetch()` mounted in `electron/src/renderer/src/routes/index.ts` (`/prod-studio`), plus positive and negative automated tests covering live DB repositories, auth fail-closed behavior, every route and alias, security invariants, and UI states.

## Running Studio

Use the version in `.nvmrc` and the repository's pinned Bun. Install the CPU backend with `uv sync --locked --no-group cuda --group cpu`. Use `uv run --no-sync` for subsequent commands to preserve that selection. For the full CI suite add `--all-extras` to sync, install FFmpeg and squashfs-tools and use an empty Hugging Face cache in offline mode.

1. Stop writers. Back up the database with the SQLite online backup API and keep the matching signing material in a separate secret store. Start the backend once to run the existing migration runner through `0037_prod_state`. The new revision indexes children, remembers applied PWA mutations and stores admission limits and record events. It cannot reconstruct historical events that were never stored. Downgrading drops those new tables. Restore a matched backup and application version before accepting writes if rollback is necessary.
2. Configure `OMNIVOICE_DATA_DIR` and a random `RJ_ELEVEN_SIGNING_SECRET` of at least 32 characters through the deployment's secret manager. Keep the secret stable across workers. HKDF-SHA256 digests for server-generated 256-bit API keys invalidate the old development hashes. Reissue those keys before rollout. Preserve old encryption material for existing ciphertext during any rotation. Use `core.prod_auth_guard.provision_membership` and `provision_api_key` from a trusted backend administration context with the same environment. Store the returned raw key once in the operator's secret vault and never log it. Revoking a membership blocks its keys. A membership can narrow a key's permissions.
3. Build with `bun run check:electron` and open `/#/prod-studio`. The web host's existing authentication or PIN still applies. Enter the independent Studio key. The authenticated `GET /api/v2/rj_eleven/catalog` lists only installed router pairs. The foundation by itself returns an empty array. Install a feature branch to operate it. Use its OpenAPI request schema for the JSON editor. Do not deploy a feature merely because its route appears.
4. Requests require viewer access for reads and events, at least member for create and edit, and admin for deletion. Sensitive operations can require admin even on POST or PUT. Send a stable `Idempotency-Key` on POST and the last read `expected_version` on PUT or PATCH. A conflicting key, deleted key or stale revision returns 409. A lost create response can be retried unchanged. Refresh before reapplying a conflicted edit.
5. Register both routes through `api.prod_routes.install_studio_routes` in the main app. Return a synchronous handler result so record, children, event and usage share a transaction. Read `result.record` and `result.created` from repository creation. Direct repository unpacking means `(record, created)`. For compatibility with the original F11–30 and F61–80 handlers, only the installed HTTP command context adapts tuple unpacking to `(record, replayed)`. Remove the adapter once those callers use the named fields.
6. Read each router's `/stream` or `/events` over authenticated SSE. `Last-Event-ID` is the numeric version within that record. `follow` accepts 0 to 30 seconds. Reconnect after the deadline. The event envelope carries a status and checksum, with no application payload. Admission control and events are shared by workers on the same SQLite database. Independent replicas require a coordinated store before scaling out.

The verification job exercises real SQLite transactions, all 80 schemas and the application catalog. On a checkout with feature routers, it checks both installed paths. A complete feature review must additionally exercise provider-specific success, failure, billing and recovery through the actual client.

## Tracker Safety Rules

- NEVER use `Closes #2`, `Fixes #2`, `Closes #3`, or `Fixes #3` on master tracker issues.
- ALWAYS reference `Part of #<tracker> (<FEATURE_IDs>)` in commits and PR bodies.
- Keep incomplete PRs in Draft until all checklist items and negative-case proofs pass.
