#!/usr/bin/env bash
set -euo pipefail

REPO="${1:-kawakaze430/rj-eleven}"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

echo "Creating standing engineering guide issue on ${REPO}..."
gh issue create \
  --repo "${REPO}" \
  --title "Standing Engineering & Verification Standards (4-Layer Production Gate)" \
  --body-file "${SCRIPT_DIR}/standing-guide-issue.md"
echo "Done."
