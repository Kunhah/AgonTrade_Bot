#!/bin/bash
# Multi-market GPU parameter sweep — runs gpu_param_search for every
# symbol in the catalog. Different seed per market so we explore distinct
# regions of the search space (we want the best config FOR EACH MARKET,
# not the config that works on all markets — that's a different question
# and a future portfolio-combination tool).
#
# Output: one CSV per symbol at $OUT_DIR/<SYMBOL>.csv, top 100 configs each.
# Log:    $OUT_DIR/sweep.log
#
# Usage:
#   scripts/sweep_all_markets_gpu.sh                 # default: 500k trials each
#   TRIALS=1000000 scripts/sweep_all_markets_gpu.sh  # bigger sweep
set -euo pipefail

ROOT="/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot"
BIN="$ROOT/target-local/release/gpu_param_search"
DATA_DIR="$ROOT/past_data"
OUT_DIR="${OUT_DIR:-/tmp/gpu_search_all}"
TRIALS="${TRIALS:-500000}"
SEGMENTS="${SEGMENTS:-6}"
TOP="${TOP:-100}"

mkdir -p "$OUT_DIR"
LOG="$OUT_DIR/sweep.log"
: > "$LOG"

export CUDA_PATH=/opt/cuda
export PATH=/opt/cuda/bin:$PATH

declare -A QUANTITY SEED
QUANTITY[BTCUSDT]=0.0005;  SEED[BTCUSDT]=1
QUANTITY[ETHUSDT]=0.05;    SEED[ETHUSDT]=2
QUANTITY[DOGEUSDT]=1000;   SEED[DOGEUSDT]=3
QUANTITY[SOLUSDT]=2.0;     SEED[SOLUSDT]=4
QUANTITY[BNBUSDT]=0.2;     SEED[BNBUSDT]=5
QUANTITY[ADAUSDT]=500;     SEED[ADAUSDT]=6
QUANTITY[DOTUSDT]=30;      SEED[DOTUSDT]=7

start=$(date +%s)
echo "=== Multi-market GPU sweep — $(date) ===" | tee -a "$LOG"
echo "trials=$TRIALS segments=$SEGMENTS top=$TOP out=$OUT_DIR"   | tee -a "$LOG"
echo                                                              | tee -a "$LOG"

for sym in BTCUSDT ETHUSDT DOGEUSDT SOLUSDT BNBUSDT ADAUSDT DOTUSDT; do
    qty="${QUANTITY[$sym]}"
    seed="${SEED[$sym]}"
    out_csv="$OUT_DIR/${sym}.csv"
    echo "----- $sym (qty=$qty, seed=$seed) -----" | tee -a "$LOG"
    sym_start=$(date +%s)
    "$BIN" \
        --symbol "$sym" --quantity "$qty" \
        --data-dir "$DATA_DIR" \
        --trials "$TRIALS" --segments "$SEGMENTS" \
        --seed "$seed" \
        --top "$TOP" \
        --out "$out_csv" 2>&1 | tee -a "$LOG" | grep -E "(Loaded|Sampled|Kernel|score|Wrote|Total)" || true
    elapsed=$(( $(date +%s) - sym_start ))
    echo "$sym done in ${elapsed}s" | tee -a "$LOG"
    echo                            | tee -a "$LOG"
done

total=$(( $(date +%s) - start ))
echo "=== ALL MARKETS DONE in ${total}s === $(date)" | tee -a "$LOG"
echo "Top-line summary (rank 1 from each market):"  | tee -a "$LOG"
for sym in BTCUSDT ETHUSDT DOGEUSDT SOLUSDT BNBUSDT ADAUSDT DOTUSDT; do
    csv="$OUT_DIR/${sym}.csv"
    [ -f "$csv" ] || continue
    head -2 "$csv" | tail -1 | awk -F',' \
        -v s="$sym" '{printf "  %-9s rank1 score=%-7s mode=%-14s IS_mean=%6s%%  OOS_mean=%6s%%  worst_dd=%6s%%\n", s, $2, $15, $5, $6, $14}' \
        | tee -a "$LOG"
done
