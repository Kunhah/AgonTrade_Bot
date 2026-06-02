#!/usr/bin/env bash
# Run param_search across every catalog symbol with the same trial budget.
# Each call produces a CSV in /tmp/eq_param_search/<symbol>.csv plus
# top-N printed to stdout. Default: 500 trials per symbol, all CPU cores.

set -u
BIN="/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/param_search"
# Persisted under the repo so reboots don't wipe results. Override with
# OUT_DIR=/some/other/path for one-off runs.
OUT_DIR="${OUT_DIR:-/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/saved_results/param_search_latest}"
mkdir -p "$OUT_DIR"

TRIALS="${TRIALS:-5000}"
SEGMENTS="${SEGMENTS:-6}"
TOP="${TOP:-10}"
WORKERS="${WORKERS:-}"           # empty = all cores
# With the 22-dim search space + IS/OOS train-test split, 5000 trials per
# symbol is the recommended floor. ~500s per symbol on 12 cores.

# (symbol, quantity) — matches scripts/validate_seeds.py
declare -a TARGETS=(
    "BTCUSDT 0.0005"
    "ETHUSDT 0.05"
    "DOTUSDT 30.0"
    "ADAUSDT 500.0"
    "SOLUSDT 2.0"
    "DOGEUSDT 1000.0"
    "BNBUSDT 0.2"
)

# MATICUSDT excluded — no local past_data. Add manually if data appears.

for entry in "${TARGETS[@]}"; do
    set -- $entry
    SYMBOL="$1"; QTY="$2"
    echo
    echo "===== $SYMBOL (qty=$QTY) ====="
    args=(--symbol "$SYMBOL" --quantity "$QTY" --trials "$TRIALS" --segments "$SEGMENTS" --top "$TOP" --out "$OUT_DIR/$SYMBOL.csv")
    [[ -n "$WORKERS" ]] && args+=(--workers "$WORKERS")
    "$BIN" "${args[@]}" || echo "  [FAILED] $SYMBOL"
done

echo
echo "Per-symbol CSVs: $OUT_DIR/"
