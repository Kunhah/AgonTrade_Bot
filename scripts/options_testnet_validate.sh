#!/usr/bin/env bash
#
# Validate the crypto-options path against Deribit TESTNET end-to-end.
#
# Part A (no server / no DB needed) runs the `options_probe` binary, which
# exercises the REAL library code — market data, VRP signal, chain, strategy
# intent, single order, and an atomic straddle — against live Deribit. With
# testnet credentials set, the order + straddle legs route for real on testnet;
# without them they fill on paper.
#
# Part B lists the authenticated HTTP checks to run once the bot server is up
# (positions / risk / hedge / close / roll need Postgres + Cassandra + auth, so
# they can't run from the probe).
#
# Usage:
#   export DERIBIT_BASE_URL=https://test.deribit.com/api/v2
#   export DERIBIT_CLIENT_ID=...        # from a Deribit TESTNET account
#   export DERIBIT_CLIENT_SECRET=...
#   ./scripts/options_testnet_validate.sh
#
# Safety: point DERIBIT_BASE_URL at test.deribit.com. The script refuses to run
# order tests against production (www.deribit.com) unless you pass --i-mean-prod.

set -euo pipefail
cd "$(dirname "$0")/.."

BASE="${DERIBIT_BASE_URL:-https://www.deribit.com/api/v2}"
ALLOW_PROD="${1:-}"

echo "== Options testnet validation =="
echo "DERIBIT_BASE_URL : $BASE"
if [[ -n "${DERIBIT_CLIENT_ID:-}" && -n "${DERIBIT_CLIENT_SECRET:-}" ]]; then
  echo "credentials      : present (orders route LIVE on the above venue)"
  LIVE=1
else
  echo "credentials      : absent (orders fill on PAPER)"
  LIVE=0
fi

if [[ "$LIVE" == "1" && "$BASE" == *"www.deribit.com"* && "$ALLOW_PROD" != "--i-mean-prod" ]]; then
  echo "REFUSING to run live order tests against PRODUCTION."
  echo "Set DERIBIT_BASE_URL=https://test.deribit.com/api/v2 (recommended) or pass --i-mean-prod."
  exit 2
fi

echo
echo "-- Part A: probe (real library code vs live Deribit) --"
for U in BTC ETH; do
  echo "### $U signal + chain + intent + single order"
  cargo run --quiet --bin options_probe -- "$U" --order
  echo "### $U atomic straddle"
  cargo run --quiet --bin options_probe -- "$U" --straddle
done

echo
echo "-- Part B: authenticated HTTP checks (run against a live bot server) --"
cat <<'CHECKS'
With the bot running and a valid JWT cookie/token, exercise:

  GET  /api/options/vrp?underlying=BTC          -> iv/rv/spread/zscore/verdict
  GET  /api/options/chain?underlying=BTC        -> spot, atm_strike, legs[]
  GET  /api/options/intent?underlying=BTC       -> has_signal, legs[]
  POST /api/options/order        {instrument_name, side, quantity}        -> fill
  POST /api/options/order/multi  {legs:[...], strategy:"straddle"}         -> all-or-nothing
  GET  /api/options/positions                   -> net, avg, mark, realized, unrealized
  GET  /api/options/orders                      -> fill log
  GET  /api/options/risk?underlying=BTC         -> net greeks, suggested_hedge, exit recs
  POST /api/options/hedge        {underlying}                             -> perp hedge
  POST /api/options/positions/close {instrument_name}                    -> flatten
  POST /api/options/positions/roll  {instrument_name,target_expiry_days} -> close+reopen

Risk-gate checks (set a tight limit via /api/risk/limits first):
  - max_position_size: an oversized order should 403 "Risk check failed: ..."
  - max_daily_notional: cumulative orders should eventually 403
  - kill_switch / is_paused: any open order should 403

Autonomous manager (optional, OFF by default):
  OPTIONS_AUTO_MANAGE=1 OPTIONS_AUTO_MANAGE_INTERVAL_SECS=30  -> watch logs for
  "auto-managed exit" / "auto-hedged delta".
CHECKS

echo
echo "Part A complete. Run Part B against a deployed server."
