#!/usr/bin/env bash
# One-command Unified MDN Foundry (MondayV2 on http://127.0.0.1:4780) sync entrypoint
# for Q-1's consolidated R1..R8 seam, Aliyun Tokyo discovery, and baseline RSI directives.
# Usage:
#   ./sync_to_unified_foundry.sh [--dry-run]
set -Eeuo pipefail

PIPE_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MFS_DIR="$(cd "$PIPE_DIR/.." && pwd)"
RESEARCH_ROOT="${RSI_RESEARCH_ROOT:-$PIPE_DIR}"
SEAM_DIR="${RSI_SEAM_DIR:-$RESEARCH_ROOT/consolidated-seam}"
EXTRA_ARGS=("$@")

# Load unified MDN Foundry target & 0600 credentials from ~/.config/monday/
# shellcheck source=/dev/null
source "$PIPE_DIR/foundry_env.sh" operator

if [[ ! -r "$FOUNDRY_TOKEN_FILE" ]]; then
  echo "Missing readable FOUNDRY_TOKEN_FILE: $FOUNDRY_TOKEN_FILE" >&2
  exit 1
fi
if [[ -z "${FOUNDRY_INVENTORY_DATABASE_URL:-}" ]]; then
  echo "Missing FOUNDRY_INVENTORY_DATABASE_URL (expected ~/.config/monday/inventory-writer.dsn)" >&2
  exit 1
fi

echo "=== Target: $FOUNDRY_URL (org=$FOUNDRY_ORG, ontology=$FOUNDRY_ONTOLOGY, secretRef=$FOUNDRY_INVENTORY_SECRET_REF) ==="

echo "=== [1/4] Consolidate & SHA-256 index monday-foundry-seam/v1 manifests ==="
python3 "$PIPE_DIR/consolidate_seam.py" --base-dir "$RESEARCH_ROOT" "$SEAM_DIR"

echo "=== [2/4] Sync Data + Research domains (--require-index strict SHA-256 verification) ==="
(cd "$MFS_DIR" && node scripts/sync-domains.mjs \
  --domain Data --domain Research \
  --manifest-dir "$SEAM_DIR" \
  --require-index "${EXTRA_ARGS[@]}")

echo "=== [3/4] Run read-only Aliyun Tokyo discovery (bybit-100usd-paper-tokyo only; eigos-tokyo-mvp excluded) ==="
(cd "$MFS_DIR" && node scripts/discover.mjs \
  --provider aliyun --aliyun-region ap-northeast-1 "${EXTRA_ARGS[@]}")

echo "=== [4/4] Idempotently seed baseline RSI LearningDirectives ==="
(cd "$MFS_DIR" && node scripts/seed-rsi-directives.mjs "${EXTRA_ARGS[@]}")

echo "=== Unified MDN Foundry (4780 / MondayV2) sync complete ==="
