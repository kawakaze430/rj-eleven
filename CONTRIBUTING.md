# Contributing to RJ Eleven (`kawakaze430/rj-eleven`)

All human contributors and autonomous agents must adhere to the 4-layer production standard documented in `docs/engineering/verification.md`.

## Mandatory Rules

1. **No Shortcuts:** Production API routes must use real SQLite/Alembic persistence (`backend/core/db.py`), real cryptography (SHA-256, HMAC-SHA256, AES-256-GCM), centralized fail-closed auth (`backend/core/prod_auth_guard.py`), and mounted interactive UI (`electron/src/renderer/src/features/prod-studio/`).
2. **Zero Spoofable Headers:** Never trust raw `x-tenant-id`, `x-actor-id`, `x-actor-roles`, or `x-actor-permissions` headers for authentication or authorization.
3. **Tracker Safety:** Reference `Part of #2 (<FEATURE_IDs>)` or `Part of #3 (<FEATURE_IDs>)` — never `Closes #2` or `Fixes #3`.
4. **ASCII-Only Source & Tests:** All source files, comments, and tests must pass `tests/test_no_hardcoded_cjk.py`.
5. **Verification Gate:** Every PR must pass `ruff check`, `ty check`, `scripts/verify_standalone.py`, `scripts/check_commit_identities.py`, `node --test scripts/ci/verify-pr-evidence.test.mjs`, `pytest` (100% pass, 0 skipped), and `node scripts/ci/verify-pr-evidence.mjs --test-report <report.json>`.
