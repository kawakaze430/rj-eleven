# RJ Eleven Engineering Controls Inventory

## In-Repo Controls (Active on Foundation Branch)

| Control | Path | Enforcement |
| --- | --- | --- |
| Fail-closed PR evidence & diff validator | `scripts/ci/verify-pr-evidence.mjs` | Rejects missing PR sections, tracker auto-close keywords, skipped tests, `continue-on-error: true`, spoofable headers, toy hashes, and 0/failing/skipped test reports |
| Validator unit tests | `scripts/ci/verify-pr-evidence.test.mjs` | Positive & negative regression coverage via `node --test` |
| Pytest JSON report runner | `scripts/ci/run_pytest_json.py` | Emits structured JSON test report consumed by `verify-pr-evidence.mjs --test-report` |
| Hardened 2-job GitHub Actions gate | `.github/workflows/rj-eleven-verification-gate.yml` | Stable required status check (`RJ Eleven Verification Gate`) with `contents: read`, SHA-pinned actions, and zero `continue-on-error: true` |
| Centralized fail-closed auth guard | `backend/core/prod_auth_guard.py` | DB-backed SHA-256 API keys + tenant memberships + HMAC-SHA256 verified Bearer/cookie tokens + `Cache-Control: no-store` |
| Auth guard regression suite | `tests/test_prod_auth_guard.py` | Covers 401/403/200, spoofed header rejection, tenant mismatch, empty/insufficient roles |
| PR template & CODEOWNERS | `.github/pull_request_template.md`, `CODEOWNERS` | Protects workflows, CI scripts, engineering docs, and auth guard |

## Host-Side Controls (Run Locally with Authenticated `gh`)

1. Apply branch protection / ruleset on `main`:
   ```bash
   bash ci/protect-main.sh kawakaze430/rj-eleven
   ```
2. Publish standing engineering guide issue:
   ```bash
   bash ci/install-standing-guide.sh kawakaze430/rj-eleven
   ```
