<!--
First pull request? Unless exempt under the CLA checker’s policy, sign the
Contributor License Agreement once, before or after
opening it: https://github.com/VoiceStudio-Labs/VoiceStudio/issues/2586
Your signature covers your future contributions. Every other non-exempt human commit
author and co-author must also sign before merge. If this pull request contains
`Supersedes #N`, that also includes the non-exempt human opener, commit authors
and co-authors of pull request #N. Until the opener signs, the CLA check keeps
the pull request a draft and its heavy CI waits. Signing restarts CI and marks
the pull request ready for review, except one you made a draft yourself: that
stays a draft until you mark it ready.
-->

<details>
<summary>Using an AI agent? Give it this</summary>

```text
Before changing anything, read https://github.com/VoiceStudio-Labs/VoiceStudio/blob/main/.github/AGENT_PR_GUIDE.md and follow every step in it. Finish every step before you ask for review.
```

</details>

## Summary

<!-- Brief description of what this PR does. -->

## Tracker Reference

Part of #2 (<FEATURE_IDs>)
<!-- Reference master trackers with Part of, never auto-close them. Keep incomplete PRs in Draft. -->

## Acceptance Evidence

| Feature ID | Layer 1 (DB/Migration) | Layer 2 (Domain/Crypto) | Layer 3 (Auth/Routes) | Layer 4 (UI/Tests) |
| --- | --- | --- | --- | --- |
| R02-FXX | SQLite table + Alembic + live repo | Real SHA-256/HMAC/AES-GCM | ProdAuthGuard + dedicated route + slug alias | Mounted `/prod-studio` CRUD + pytest |

## Before-Fix / Negative-Case Proof

- Unauthenticated / spoofed-header requests (`x-actor-roles`, `x-actor-permissions`, mismatched `x-tenant-id`) return `401` / `403` with `Cache-Control: no-store`.
- Stale `expected_version` returns `409 Conflict`; rate-limit exhaustion returns `429 Too Many Requests`; invalid schema/cyclic DAG returns `400/422`.
- DELETE soft-deletes target records without refunding immutable usage ledger entries and prevents deleted record resurrection.

## Exact Verification Commands & Results

```bash
ruff check backend tests scripts
node --test scripts/ci/verify-pr-evidence.test.mjs
HF_HUB_OFFLINE=1 TRANSFORMERS_OFFLINE=1 PYTHONPATH=backend:. python3 scripts/ci/run_pytest_json.py --report artifacts/ci/pytest-report.json tests/
node scripts/ci/verify-pr-evidence.mjs --test-report artifacts/ci/pytest-report.json
```

## 8-Item Production Checklist

- [ ] Real SQLite schema + Alembic migration + live repository classes (zero in-memory Map/dict runtime adapters)
- [ ] Real cryptography only (SHA-256, HMAC-SHA256, AES-256-GCM; zero FNV-1a/MD5/hardcoded secrets)
- [ ] Centralized fail-closed `ProdAuthGuard` wired to DB API keys & memberships (zero spoofable identity/role headers)
- [ ] Dedicated validated REST route per feature PLUS exact roadmap slug alias route
- [ ] Interactive CRUD UI mounted in real router (`/prod-studio`) with authenticated `fetch()`
- [ ] Positive & negative regression tests pass 100% (0 failed, 0 skipped) with JSON report verified
- [ ] Formatter, linter (`ruff`), typecheck (`ty`), standalone check, and commit identity check pass with 0 errors
- [ ] Master tracker reference uses `Part of #<tracker>` (no auto-close keywords)
