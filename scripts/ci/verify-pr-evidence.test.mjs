import test from 'node:test';
import assert from 'node:assert/strict';
import { validatePrBody, validateDiff, validateTestReport } from './verify-pr-evidence.mjs';

const VALID_PR_BODY = `
## Tracker Reference
Part of #2 (R02-F01, R02-F02)

## Acceptance Evidence
| Feature ID | Layer 1 | Layer 2 | Layer 3 | Layer 4 |
| --- | --- | --- | --- | --- |
| R02-F01 | SQLite + Alembic | SHA-256 + AES-GCM | ProdAuthGuard | Mounted UI + pytest |

## Before-Fix / Negative-Case Proof
- Verified 401/403 on missing credentials and spoofed headers; 409 on stale version.

## Exact Verification Commands & Results
- pytest: 45 passed, 0 failed, 0 skipped.

## 8-Item Production Checklist
- [x] Item 1
- [x] Item 2
`;

test('validatePrBody passes valid PR body', () => {
  assert.deepEqual(validatePrBody(VALID_PR_BODY), []);
});

test('validatePrBody rejects auto-close keywords on master trackers #2 and #3', () => {
  const bad = VALID_PR_BODY.replace('Part of #2', 'Closes #2 and Fixes #3');
  const errs = validatePrBody(bad);
  assert.ok(errs.some((e) => e.includes('#2')));
  assert.ok(errs.some((e) => e.includes('#3')));
});

test('validatePrBody rejects unchecked checklist items and missing sections', () => {
  const bad = '## Acceptance Evidence\n- [ ] Incomplete\n';
  const errs = validatePrBody(bad);
  assert.ok(errs.some((e) => e.includes('unchecked')));
  assert.ok(errs.some((e) => e.includes('Missing required PR template section')));
});

test('validateDiff passes clean production diff', () => {
  const cleanDiff = [
    '+++ b/backend/services/prod_repo.py',
    '+import hashlib',
    '+digest = hashlib.sha256(b"payload").hexdigest()',
  ].join('\n');
  assert.deepEqual(validateDiff(cleanDiff), []);
});

test('validateDiff rejects skipped tests, continue-on-error, spoofable headers, and weak hashes', () => {
  const badDiff = [
    '+++ b/tests/test_sample.py',
    '+@pytest.mark.skip(reason="flaky")',
    '+++ b/.github/workflows/rj-eleven-verification-gate.yml',
    '+        continue-on-error: true',
    '+++ b/backend/api/routers/sample.py',
    '+roles = request.headers.get("x-actor-roles")',
    '+++ b/backend/services/seal.py',
    '+h = hashlib.md5(b"abc").hexdigest()',
    '+val = 2166136261 # fnv1a',
    '+# TODO: finish later',
  ].join('\n');
  const errs = validateDiff(badDiff);
  assert.ok(errs.some((e) => e.includes('skipped')));
  assert.ok(errs.some((e) => e.includes('continue-on-error')));
  assert.ok(errs.some((e) => e.includes('spoofable header')));
  assert.ok(errs.some((e) => e.includes('non-cryptographic/weak hash')));
  assert.ok(errs.some((e) => e.includes('TODO/FIXME')));
});

test('validateTestReport passes non-empty 100% passing report and rejects 0/failed/skipped', () => {
  assert.deepEqual(validateTestReport({ total: 20, passed: 20, failed: 0, skipped: 0 }), []);
  assert.deepEqual(validateTestReport({ numTotalTests: 10, numFailedTests: 0, numPendingTests: 0 }), []);
  assert.ok(validateTestReport({ total: 0, passed: 0, failed: 0, skipped: 0 }).length > 0);
  assert.ok(validateTestReport({ total: 10, passed: 9, failed: 1, skipped: 0 }).length > 0);
  assert.ok(validateTestReport({ total: 10, passed: 9, failed: 0, skipped: 1 }).length > 0);
});
