#!/usr/bin/env bash
set -euo pipefail

REPO="${1:-kawakaze430/rj-eleven}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Applying main branch protection ruleset to ${REPO}..."
gh api \
  --method POST \
  -H "Accept: application/vnd.github+json" \
  "/repos/${REPO}/rulesets" \
  --input "${SCRIPT_DIR}/main-rules.json"
echo "Done."
