# RJ Eleven Engineering Incident & Root-Cause Catalog

This catalog records concrete defects identified during the Phase 0 repository audit of `kawakaze430/rj-eleven` (`main` @ `171d938`) and the permanent controls implemented to prevent recurrence.

## INC-001: Volatile In-Memory Adapters & Missing End-to-End Persistence
- **Finding:** Initial prototype feature branches stored runtime state in process-local Python dicts rather than normalized SQLite tables with Alembic migrations, composite tenant indexes, optimistic locking, and immutable usage ledgers.
- **Root Cause:** No repository-level enforcement gate verifying live DB persistence across all 4 vertical layers.
- **Permanent Control:** Every production batch requires SQLite DDL + Alembic migration + live `db_conn()` repository class + negative persistence tests verifying restart durability, optimistic locking (`409`), and immutable usage ledgers.

## INC-002: Missing Centralized Fail-Closed Tenant & RBAC Auth Guard
- **Finding:** `backend/core/auth.py` authenticates local/API-key/admin-session principals for single-tenant desktop use, but lacked a centralized multi-tenant fail-closed guard enforcing DB-backed SHA-256 API key lookup, tenant membership roles, and rejection of spoofable headers (`x-tenant-id`, `x-actor-id`, `x-actor-roles`, `x-actor-permissions`).
- **Root Cause:** Multi-tenant SaaS routes had no shared composition root wired to database-backed credentials and validated env signing secrets.
- **Permanent Control:** `backend/core/prod_auth_guard.py` + `tests/test_prod_auth_guard.py` + static header-spoof check in `scripts/ci/verify-pr-evidence.mjs`.

## INC-003: Unmounted Frontend UI Components for Roadmap Features
- **Finding:** Backend feature endpoints were not wired to an interactive CRUD view mounted in the Electron/React TanStack Router (`electron/src/renderer/src/routes/index.ts`).
- **Root Cause:** UI delivery was omitted from earlier backend-only iterations.
- **Permanent Control:** Every 5-feature production batch mounts interactive CRUD controls with authenticated `fetch()` inside `/prod-studio` (`electron/src/renderer/src/features/prod-studio/`).

## INC-004: `continue-on-error: true` in Existing CI & Security Workflows
- **Finding:** Audit of `.github/workflows/` revealed `continue-on-error: true` in `.github/workflows/ci.yml:836`, `.github/workflows/security.yml:192,205,235,249`, `.github/workflows/docs-drift.yml:71`, `.github/workflows/action-contracts.yml:63`, and `.github/workflows/mobile.yml:174,328,364,618`.
- **Root Cause:** Advisory steps were placed inside primary workflows without a separate fail-closed required status check.
- **Permanent Control:** Hardened two-job `.github/workflows/rj-eleven-verification-gate.yml` with zero `continue-on-error: true`, SHA-pinned actions, `step-security/harden-runner`, and `scripts/ci/verify-pr-evidence.mjs` diff scanner rejecting `continue-on-error: true` in required workflows.

## INC-005: Open Dependabot Action Pinning Drift (PR #4)
- **Finding:** Live GitHub API audit identified open PR #4 (`dependabot/github_actions/github-actions-b0dbf50583 -> main`) updating 7 GitHub Actions across `.github/workflows/`.
- **Permanent Control:** `.github/workflows/rj-eleven-verification-gate.yml` pins all actions to full 40-char commit SHAs with `persist-credentials: false` and explicit `timeout-minutes`.
