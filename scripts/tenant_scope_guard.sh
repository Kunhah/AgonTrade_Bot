#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT_DIR"

if ! command -v rg >/dev/null 2>&1; then
  echo "rg is required"
  exit 2
fi

# Guard intent:
# Flag obvious Postgres query blocks that appear to target tenant tables
# without user/org predicates. This is heuristic and should be reviewed.

PATTERN_TABLES='users|auth_tokens|user_api_keys|api_product_usage|business_requests|limit_orders|audit_events|order_lifecycle_events|credential_vault|credential_access_log|risk_limits|risk_daily_metrics|org_'

echo "Running tenant scope guard..."

FAILED=0

while IFS= read -r line; do
  file="${line%%:*}"
  lineno="${line#*:}"
  lineno="${lineno%%:*}"

  # Look ahead a small window for predicates.
  block="$(sed -n "${lineno},$((lineno+30))p" "$file")"

  if ! grep -Eq 'user_id|org_id' <<<"$block"; then
    echo "Potential unscoped tenant query: ${file}:${lineno}"
    FAILED=1
  fi
done < <(rg -n "sqlx::query(_as|_scalar)?\\(.*(${PATTERN_TABLES}).*" src/api src/security src/observability src/risk || true)

if [[ "$FAILED" -eq 1 ]]; then
  echo "tenant_scope_guard: FAILED"
  exit 1
fi

echo "tenant_scope_guard: PASSED"
