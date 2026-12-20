#!/usr/bin/env node
/**
 * Fail-closed PR Evidence, Diff Hygiene, and JSON Test Report Validator.
 * Supports:
 *   --pr-body <file>
 *   --diff <file>
 *   --test-report <file>
 * Exits non-zero on ANY policy violation.
 */

import fs from 'node:fs';
import process from 'node:process';

const MASTER_TRACKER_IDS = new Set(['2', '3']);

export function validatePrBody(body) {
  const errors = [];
  if (!body || !body.trim()) {
    return ['PR body is empty'];
  }

  const requiredSections = [
    '## Acceptance Evidence',
    '## Before-Fix / Negative-Case Proof',
    '## Exact Verification Commands & Results',
    '## 8-Item Production Checklist',
  ];
  for (const section of requiredSections) {
    if (!body.includes(section)) {
      errors.push(`Missing required PR template section: ${section}`);
    }
  }

  const unchecked = body.match(/^- \[ \]/gm);
  if (unchecked && unchecked.length > 0) {
    errors.push(`PR checklist has ${unchecked.length} unchecked item(s)`);
  }

  const autoCloseRegex = /\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\s+#(\d+)\b/gi;
  let match;
  while ((match = autoCloseRegex.exec(body)) !== null) {
    if (MASTER_TRACKER_IDS.has(match[1])) {
      errors.push(`Forbidden auto-close keyword on master tracker #${match[1]}: "${match[0]}" (use "Part of #${match[1]}")`);
    }
  }

  const negSectionIdx = body.indexOf('## Before-Fix / Negative-Case Proof');
  if (negSectionIdx !== -1) {
    const afterNeg = body.slice(negSectionIdx).split(/^## /m)[1] || '';
    if (!/(401|403|409|429|negative|before-fix|fail|reject)/i.test(afterNeg)) {
      errors.push('Before-Fix / Negative-Case Proof section lacks concrete negative-case evidence');
    }
  }

  return errors;
}

export function validateDiff(diffText) {
  const errors = [];
  if (!diffText) return errors;

  let currentFile = '';
  const lines = diffText.split(/\r?\n/);

  for (let i = 0; i < lines.length; i += 1) {
    const line = lines[i];
    if (line.startsWith('+++ b/')) {
      currentFile = line.slice(6).trim();
      continue;
    }
    if (!line.startsWith('+') || line.startsWith('+++')) {
      continue;
    }
    const added = line.slice(1);
    const isValidatorSelf =
      currentFile.endsWith('verify-pr-evidence.mjs') ||
      currentFile.endsWith('verify-pr-evidence.test.mjs') ||
      currentFile.endsWith('docs/engineering/incidents.md') ||
      currentFile.endsWith('docs/engineering/verification.md') ||
      currentFile.endsWith('docs/engineering/controls.md') ||
      currentFile.endsWith('CONTRIBUTING.md') ||
      currentFile.endsWith('AGENTS.md') ||
      currentFile.endsWith('pull_request_template.md') ||
      currentFile.endsWith('standing-guide-issue.md');
    if (isValidatorSelf) continue;

    if (/\b(?:it|test|describe)\.(?:skip|only)\s*\(/.test(added) || /@pytest\.mark\.skip\b/.test(added)) {
      errors.push(`${currentFile}: forbidden skipped/focused test construct in added line: ${added.trim()}`);
    }

    if (currentFile.startsWith('.github/workflows/') && /continue-on-error\s*:\s*true/i.test(added)) {
      errors.push(`${currentFile}: forbidden continue-on-error: true in workflow`);
    }

    const isSource = /\.(?:py|ts|tsx|js|mjs|cjs)$/.test(currentFile) && !/\.test\.|test_/.test(currentFile);
    if (isSource && /\b(?:TODO|FIXME)\b/.test(added)) {
      errors.push(`${currentFile}: unresolved TODO/FIXME in added source line: ${added.trim()}`);
    }

    const isApiHandler =
      (currentFile.includes('backend/api/') || currentFile.includes('routers/')) &&
      currentFile.endsWith('.py') &&
      !currentFile.includes('test_');
    if (isApiHandler && /["']x-(?:actor-roles|actor-permissions|actor-id|tenant-id)["']/i.test(added)) {
      errors.push(`${currentFile}: API handler must not directly read spoofable header (${added.trim()}); use ProdAuthGuard`);
    }

    if (isSource && /(?:fnv1a|2166136261|hashlib\.md5|createHash\(\s*["']md5["'])/i.test(added)) {
      errors.push(`${currentFile}: forbidden non-cryptographic/weak hash (FNV-1a/MD5) in added source line`);
    }
  }

  return errors;
}

export function validateTestReport(report) {
  const errors = [];
  if (!report || typeof report !== 'object') {
    return ['Test report is missing or invalid JSON object'];
  }

  let total = 0;
  let failed = 0;
  let skipped = 0;

  if (typeof report.numTotalTests === 'number') {
    total = report.numTotalTests;
    failed = Number(report.numFailedTests || 0);
    skipped = Number(report.numPendingTests || 0) + Number(report.numTodoTests || 0);
  } else if (typeof report.total === 'number') {
    total = report.total;
    failed = Number(report.failed || 0) + Number(report.errors || 0);
    skipped = Number(report.skipped || 0);
  } else {
    return ['Test report does not contain recognizable total/numTotalTests fields'];
  }

  if (total <= 0) {
    errors.push(`Test report has 0 executed tests (total=${total})`);
  }
  if (failed > 0) {
    errors.push(`Test report has ${failed} failing test(s)`);
  }
  if (skipped > 0) {
    errors.push(`Test report has ${skipped} skipped test(s)`);
  }

  return errors;
}

function parseArgs(argv) {
  const opts = { prBody: null, diff: null, testReport: null };
  for (let i = 0; i < argv.length; i += 1) {
    if (argv[i] === '--pr-body' && argv[i + 1]) opts.prBody = argv[++i];
    else if (argv[i] === '--diff' && argv[i + 1]) opts.diff = argv[++i];
    else if (argv[i] === '--test-report' && argv[i + 1]) opts.testReport = argv[++i];
  }
  return opts;
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const opts = parseArgs(process.argv.slice(2));
  if (!opts.prBody && !opts.diff && !opts.testReport) {
    console.error('Usage: node scripts/ci/verify-pr-evidence.mjs [--pr-body <file>] [--diff <file>] [--test-report <file>]');
    process.exit(2);
  }

  const allErrors = [];
  if (opts.prBody) {
    const content = fs.readFileSync(opts.prBody, 'utf8');
    allErrors.push(...validatePrBody(content));
  }
  if (opts.diff) {
    const content = fs.readFileSync(opts.diff, 'utf8');
    allErrors.push(...validateDiff(content));
  }
  if (opts.testReport) {
    const raw = fs.readFileSync(opts.testReport, 'utf8');
    allErrors.push(...validateTestReport(JSON.parse(raw)));
  }

  if (allErrors.length > 0) {
    console.error('PR EVIDENCE GATE FAILED:');
    for (const err of allErrors) {
      console.error(`  - ${err}`);
    }
    process.exit(1);
  }

  console.log('PR EVIDENCE GATE PASSED');
}
