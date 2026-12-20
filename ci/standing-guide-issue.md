# Standing Engineering & Verification Guide (`kawakaze430/rj-eleven`)

All pull requests targeting `main` must pass the required status check **`RJ Eleven Verification Gate`** and satisfy all 4 production layers:

1. **Real Persistence & Migrations:** SQLite tables + Alembic migration + live `db_conn()` repositories (zero in-memory Map/dict runtime adapters).
2. **Real Cryptography & Domain Invariants:** SHA-256, HMAC-SHA256, AES-256-GCM, `hmac.compare_digest`, idempotency deduplication, optimistic locking (`409`), immutable usage ledgers, cascading deletes, server-measured latency, Kahn's DAG cycle check, CloudEvents 1.0, and SSE streaming.
3. **Centralized Fail-Closed Auth & Dedicated Routes:** `backend/core/prod_auth_guard.py` wired to DB `prod_api_keys` + `prod_tenant_memberships` + validated `RJ_ELEVEN_SIGNING_SECRET`, dedicated Pydantic-v2-validated FastAPI router per feature + exact roadmap slug alias.
4. **Mounted Interactive CRUD UI & Positive/Negative Regression Tests:** Mounted `/prod-studio` React CRUD UI + 100% passing test suite verified via `scripts/ci/verify-pr-evidence.mjs`.

See `docs/engineering/verification.md`, `docs/engineering/incidents.md`, and `docs/engineering/controls.md`.
