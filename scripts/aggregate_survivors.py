#!/usr/bin/env python3
"""
Aggregate honest_seed_search survivors across multiple sweep rounds.

Each round (run with a different --seed) explores fresh config space. This
merges every round's per-symbol CSV, applies the SAME acceptance gates, dedups
identical configs, and ranks the per-symbol survivor pool by risk-adjusted
holdout return (holdout return per unit of full-period drawdown).

Usage:
  python3 scripts/aggregate_survivors.py DIR1 DIR2 ... \
      [--max-dd 25] [--min-alpha 0] [--min-return 0] [--per-symbol 5] [--out FILE]
"""
from __future__ import annotations

import argparse
import csv
import glob
import os
import sys

# The 25 swept params — used to dedup identical configs across rounds.
CONFIG_KEYS = [
    "strategy_mode", "threshold", "sensitivity_buy", "sensitivity_sell",
    "ema_exponent", "bollinger_exponent", "macd_exponent", "rsi_exponent",
    "vwap_exponent", "ichimoku_exponent", "buying_exponent", "selling_exponent",
    "adx_filter_min", "adx_filter_max", "regime_adx_threshold",
    "ema_short_period", "ema_long_period", "signal_period", "bollinger_period",
    "tenkan_period", "kijun_period", "senkou_span_b_period", "donchian_period", "adx_period",
]


def sig(r: dict) -> tuple:
    return tuple(r[k] for k in CONFIG_KEYS)


def passes(r: dict, max_dd: float, min_alpha: float, min_return: float) -> bool:
    return (
        float(r["holdout_worst_dd_pct"]) <= max_dd
        and float(r["worst_dd_pct"]) <= max_dd          # full-period DD cap
        and float(r["holdout_alpha_pct"]) > min_alpha
        and float(r["holdout_mean_return_pct"]) > min_return
    )


def risk_adj(r: dict) -> float:
    return float(r["holdout_mean_return_pct"]) / max(float(r["worst_dd_pct"]), 1.0)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("dirs", nargs="+", help="round output dirs (each holds <SYMBOL>.csv)")
    ap.add_argument("--max-dd", type=float, default=25.0)
    ap.add_argument("--min-alpha", type=float, default=0.0)
    ap.add_argument("--min-return", type=float, default=0.0)
    ap.add_argument("--per-symbol", type=int, default=5, help="top configs kept per symbol")
    ap.add_argument("--out", type=str, default="/tmp/agon_honest_search/aggregated_survivors.csv")
    args = ap.parse_args()

    by_symbol: dict[str, dict[tuple, dict]] = {}
    n_rounds = len(args.dirs)
    for d in args.dirs:
        for path in sorted(glob.glob(os.path.join(d, "*.csv"))):
            base = os.path.basename(path)
            if base in ("survivors_summary.csv", "aggregated_survivors.csv"):
                continue
            symbol = base[:-4]
            for r in csv.DictReader(open(path)):
                if not passes(r, args.max_dd, args.min_alpha, args.min_return):
                    continue
                pool = by_symbol.setdefault(symbol, {})
                k = sig(r)
                # keep the row with the best risk-adjusted score on dup
                if k not in pool or risk_adj(r) > risk_adj(pool[k]):
                    pool[k] = r

    print(f"Aggregated {n_rounds} round(s). Gates: full+holdout DD <= {args.max_dd}%, "
          f"alpha > {args.min_alpha}%, return > {args.min_return}%\n")
    out_rows = []
    for symbol in sorted(by_symbol):
        survivors = sorted(by_symbol[symbol].values(), key=risk_adj, reverse=True)
        print(f"[{symbol}] unique survivors across rounds: {len(survivors)}")
        for i, r in enumerate(survivors[:args.per_symbol], 1):
            print(f"   {i}. mode={r['strategy_mode']:14} "
                  f"hret={float(r['holdout_mean_return_pct']):+6.2f}% "
                  f"alpha={float(r['holdout_alpha_pct']):+6.2f}% "
                  f"holdDD={float(r['holdout_worst_dd_pct']):5.2f}% "
                  f"fullDD={float(r['worst_dd_pct']):5.2f}% "
                  f"oos_rob={float(r['oos_robustness']):4.0f} "
                  f"holdrob={float(r['holdout_robustness']):4.0f}")
            out_rows.append({"symbol": symbol, "rank": i, **r})
        print()

    symbols_with = [s for s in by_symbol if by_symbol[s]]
    print(f"{len(symbols_with)} symbols have at least one survivor: {', '.join(sorted(symbols_with))}")

    if out_rows:
        keys = ["symbol", "rank"] + [k for k in out_rows[0] if k not in ("symbol", "rank")]
        with open(args.out, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=keys)
            w.writeheader()
            w.writerows(out_rows)
        print(f"\nWrote {len(out_rows)} ranked survivors to {args.out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
