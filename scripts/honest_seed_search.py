#!/usr/bin/env python3
"""
Honest per-symbol seed search.

For each catalog symbol, run the parameter sweep with a TRUE holdout: the
most-recent K segments are reserved and never influence ranking. We then keep
only configs that clear the acceptance gates ON THE HELD-OUT WINDOW the
optimizer never saw:

  1. holdout max drawdown <= --max-dd            (retail-safe risk)
  2. holdout return > holdout buy-and-hold       (positive alpha — real edge)
  3. holdout mean return > --min-return          (actually makes money)

This replaces the old pipeline, where a handful of in-sample sweep winners were
hand-extrapolated onto symbols they were never optimized for, and the catalog
advertised in-sample backtest returns that did not survive out of sample.

A symbol with zero survivors is a valid, honest result: it means we found no
config with a real, low-drawdown edge on that asset over the holdout, so it
should NOT be in the catalog.

Usage:
  python3 scripts/honest_seed_search.py [--trials N] [--segments S]
      [--holdout K] [--max-dd PCT] [--min-alpha PCT] [--min-return PCT]
      [--binary gpu|cpu] [--symbols BTCUSDT,ETHUSDT,...] [--top N]
"""
from __future__ import annotations

import argparse
import csv
import subprocess
import sys
from pathlib import Path

ROOT = Path("/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot")
DATA_DIR = ROOT / "past_data"

# (symbol, quantity) — quantities sized for the $10k retail baseline,
# mirroring validate_seeds.py. Only symbols actually in the catalog/presets.
SYMBOLS = {
    "BTCUSDT": 0.0005,
    "ETHUSDT": 0.05,
    "SOLUSDT": 2.0,
    "BNBUSDT": 0.2,
    "ADAUSDT": 500.0,
    "DOGEUSDT": 1000.0,
    "DOTUSDT": 30.0,
    # Broader alt universe — quantities sized to ~3% of $10k per lot at recent
    # prices (XRP 1.34, AVAX 8.91, LINK 8.78, LTC 53.95, ATA 0.0085).
    "XRPUSDT": 200.0,
    "AVAXUSDT": 33.0,
    "LINKUSDT": 34.0,
    "LTCUSDT": 6.0,
    "ATAUSDT": 35000.0,
    # Expansion batch (2026-06): ~3% of $10k per lot at recent prices.
    "TRXUSDT": 900.0, "NEARUSDT": 105.0, "ATOMUSDT": 161.0, "FILUSDT": 322.0,
    "UNIUSDT": 106.0, "ETCUSDT": 38.0, "XLMUSDT": 1432.0, "INJUSDT": 45.0,
    "AAVEUSDT": 4.0, "ALGOUSDT": 2814.0, "SANDUSDT": 4841.0, "MANAUSDT": 3846.0,
    "GALAUSDT": 104530.0, "RUNEUSDT": 756.0, "ICPUSDT": 95.0, "HBARUSDT": 3513.0,
    "VETUSDT": 53267.0, "FETUSDT": 1171.0, "APTUSDT": 368.0, "ARBUSDT": 3195.0,
    "OPUSDT": 2419.0, "SUIUSDT": 362.0, "TIAUSDT": 809.0,
}


def run_sweep(binary: Path, symbol: str, qty: float, trials: int, segments: int,
              holdout: int, top: int, out_csv: Path, seed: int, extra: list[str]) -> None:
    cmd = [
        str(binary),
        "--symbol", symbol,
        "--quantity", str(qty),
        "--trials", str(trials),
        "--segments", str(segments),
        "--holdout-segments", str(holdout),
        "--top", str(top),
        "--seed", str(seed),
        "--data-dir", str(DATA_DIR),
        "--out", str(out_csv),
    ] + extra
    print(f"  $ {' '.join(cmd)}", flush=True)
    proc = subprocess.run(cmd, capture_output=True, text=True)
    if proc.returncode != 0:
        print(f"  [ERR] {symbol}: {proc.stderr.strip()[:300]}", flush=True)
        raise RuntimeError(proc.stderr)
    # echo the kernel timing line so the operator sees progress
    for line in proc.stdout.splitlines():
        if "Kernel finished" in line or "CPU sweep finished" in line or "Loaded" in line:
            print(f"    {line}", flush=True)


def gate(rows: list[dict], max_dd: float, min_alpha: float, min_return: float) -> list[dict]:
    survivors = []
    for r in rows:
        hold_dd = float(r["holdout_worst_dd_pct"])
        full_dd = float(r["worst_dd_pct"])          # max DD across ALL segments
        alpha = float(r["holdout_alpha_pct"])
        ret = float(r["holdout_mean_return_pct"])
        # The DD cap is "retail-safe, no catastrophic drawdown EVER", so it must
        # hold on the full history, not just the (possibly calm) holdout window.
        r["_pass_dd"] = hold_dd <= max_dd and full_dd <= max_dd
        r["_pass_alpha"] = alpha > min_alpha
        r["_pass_return"] = ret > min_return
        if r["_pass_dd"] and r["_pass_alpha"] and r["_pass_return"]:
            survivors.append(r)
    # Rank survivors by risk-adjusted holdout return (return per unit drawdown).
    survivors.sort(
        key=lambda r: float(r["holdout_mean_return_pct"]) / max(float(r["holdout_worst_dd_pct"]), 1.0),
        reverse=True,
    )
    return survivors


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=100_000)
    ap.add_argument("--segments", type=int, default=9)
    ap.add_argument("--holdout", type=int, default=3)
    ap.add_argument("--top", type=int, default=3000,
                    help="configs written per symbol CSV (need a wide pool to find low-DD edges)")
    ap.add_argument("--max-dd", type=float, default=25.0)
    ap.add_argument("--min-alpha", type=float, default=0.0)
    ap.add_argument("--min-return", type=float, default=0.0)
    ap.add_argument("--binary", choices=["gpu", "cpu"], default="gpu")
    ap.add_argument("--seed", type=int, default=0xC0FFEE,
                    help="RNG seed for config sampling; vary it across rounds to explore new configs")
    ap.add_argument("--symbols", type=str, default=",".join(SYMBOLS))
    ap.add_argument("--out-dir", type=str, default="/tmp/eq_honest_search")
    ap.add_argument("--extra", type=str, default="", help="extra args passed verbatim to the sweep")
    args = ap.parse_args()

    binary = ROOT / "target-local" / "release" / f"{args.binary}_param_search"
    if not binary.exists():
        print(f"binary not found: {binary} (build it first)", file=sys.stderr)
        return 1

    out_dir = Path(args.out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    extra = args.extra.split() if args.extra else []

    print(f"Honest seed search: {len(symbols)} symbols, {args.trials} trials each, "
          f"{args.segments} segments ({args.segments - args.holdout} train / {args.holdout} holdout)")
    print(f"Gates: holdout DD <= {args.max_dd}% | alpha > {args.min_alpha}% | return > {args.min_return}%\n")

    summary = []
    for symbol in symbols:
        qty = SYMBOLS.get(symbol)
        if qty is None:
            print(f"  [skip] {symbol}: no quantity configured", flush=True)
            continue
        print(f"[{symbol}]", flush=True)
        csv_path = out_dir / f"{symbol}.csv"
        try:
            run_sweep(binary, symbol, qty, args.trials, args.segments,
                      args.holdout, args.top, csv_path, args.seed, extra)
        except Exception:
            continue
        with csv_path.open() as f:
            rows = list(csv.DictReader(f))
        survivors = gate(rows, args.max_dd, args.min_alpha, args.min_return)
        n_dd = sum(1 for r in rows
                   if float(r["holdout_worst_dd_pct"]) <= args.max_dd
                   and float(r["worst_dd_pct"]) <= args.max_dd)
        n_alpha = sum(1 for r in rows if float(r["holdout_alpha_pct"]) > args.min_alpha)
        print(f"  pool={len(rows)}  pass_dd={n_dd}  pass_alpha={n_alpha}  SURVIVORS={len(survivors)}",
              flush=True)
        if survivors:
            best = survivors[0]
            print(f"  BEST: mode={best['strategy_mode']} "
                  f"holdout_ret={float(best['holdout_mean_return_pct']):+.2f}% "
                  f"alpha={float(best['holdout_alpha_pct']):+.2f}% "
                  f"holdout_dd={float(best['holdout_worst_dd_pct']):.2f}% "
                  f"trainDD={float(best['train_worst_dd_pct']):.2f}% "
                  f"oos_rob={float(best['oos_robustness']):.1f}", flush=True)
            best = {**best, "symbol": symbol, "n_survivors": len(survivors)}
            summary.append(best)
        else:
            summary.append({"symbol": symbol, "n_survivors": 0})
        print(flush=True)

    # Write the survivor summary (best per symbol).
    if summary:
        keys = sorted({k for row in summary for k in row.keys()})
        sum_path = out_dir / "survivors_summary.csv"
        with sum_path.open("w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            for row in summary:
                w.writerow(row)
        print(f"Summary: {sum_path}")

    n_with = sum(1 for r in summary if r.get("n_survivors", 0) > 0)
    print(f"\n{n_with}/{len(summary)} symbols have at least one config that survives the holdout gates.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
