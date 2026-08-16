#!/usr/bin/env python3
"""
Multi-timeframe robustness sweep.

For each timeframe in {5m,15m,1h,4h}, run the honest per-symbol sweep
(out-of-sample holdout + full-period DD <=25% + positive alpha gates) over the
FULL ~4.25y history, across N seed rounds. Then:

  1. Aggregate survivors per (symbol, timeframe).
  2. TF-ROBUSTNESS GATE: a config is "timeframe-robust" only if the symbol has a
     qualifying survivor on >=2 timeframes (edge isn't a single-sampling fluke).
  3. Emit a per-symbol × per-timeframe summary so we can SEE which assets carry
     edge across timeframes vs which are fragile to the sampling choice.

Uniform trial count per timeframe (equal search intensity → fair comparison and
less overfitting than piling trials onto the cheap timeframes).

Usage:
  python3 scripts/multi_timeframe_sweep.py [--trials 30000] [--seeds 3]
      [--timeframes 5m,15m,1h,4h] [--symbols ...] [--out-root /tmp/eq_mtf]
"""
from __future__ import annotations
import argparse, csv, subprocess, sys
from pathlib import Path

ROOT = Path("/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot")
SCRIPTS = ROOT / "scripts"

# Same retail-baseline quantities as honest_seed_search.py
SYMBOLS = {
    "BTCUSDT": 0.0005, "ETHUSDT": 0.05, "SOLUSDT": 2.0, "BNBUSDT": 0.2,
    "ADAUSDT": 500.0, "DOGEUSDT": 1000.0, "DOTUSDT": 30.0,
    "XRPUSDT": 200.0, "AVAXUSDT": 33.0, "LINKUSDT": 34.0, "LTCUSDT": 6.0,
}
# 500k cap covers full 5m history (~446k); all coarser TFs use everything.
MAX_CANDLES = 500000


def gate_count(csv_path: Path, max_dd: float) -> tuple[int, dict | None]:
    """Count survivors (full+holdout DD<=max_dd, alpha>0, ret>0); return best."""
    if not csv_path.exists():
        return 0, None
    rows = list(csv.DictReader(open(csv_path)))
    surv = []
    for r in rows:
        try:
            if (float(r["holdout_worst_dd_pct"]) <= max_dd
                    and float(r["worst_dd_pct"]) <= max_dd
                    and float(r["holdout_alpha_pct"]) > 0
                    and float(r["holdout_mean_return_pct"]) > 0):
                surv.append(r)
        except (KeyError, ValueError):
            continue
    if not surv:
        return 0, None
    surv.sort(key=lambda r: float(r["holdout_mean_return_pct"]) / max(float(r["worst_dd_pct"]), 1.0),
              reverse=True)
    return len(surv), surv[0]


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--trials", type=int, default=30000)
    ap.add_argument("--seeds", type=int, default=3)
    ap.add_argument("--timeframes", default="5m,15m,1h,4h")
    ap.add_argument("--symbols", default=",".join(SYMBOLS))
    ap.add_argument("--segments", type=int, default=9)
    ap.add_argument("--holdout", type=int, default=3)
    ap.add_argument("--max-dd", type=float, default=25.0)
    ap.add_argument("--out-root", default="/tmp/eq_mtf")
    args = ap.parse_args()

    tfs = [t.strip() for t in args.timeframes.split(",") if t.strip()]
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]
    out_root = Path(args.out_root); out_root.mkdir(parents=True, exist_ok=True)

    print(f"Multi-timeframe sweep: {len(symbols)} symbols × {len(tfs)} timeframes "
          f"× {args.seeds} seeds, {args.trials} trials each.", flush=True)

    # grid[symbol][tf] = (survivor_count, best_row)
    grid: dict[str, dict[str, tuple]] = {s: {} for s in symbols}
    for tf in tfs:
        for seed in range(args.seeds):
            out_dir = out_root / f"{tf}_s{seed}"
            cmd = [sys.executable, str(SCRIPTS / "honest_seed_search.py"),
                   "--trials", str(args.trials), "--segments", str(args.segments),
                   "--holdout", str(args.holdout), "--top", "3000", "--binary", "gpu",
                   "--seed", str(seed), "--symbols", ",".join(symbols),
                   "--out-dir", str(out_dir), "--max-dd", str(args.max_dd),
                   "--extra", f"--timeframe {tf} --max-candles {MAX_CANDLES}"]
            print(f"\n=== timeframe {tf} seed {seed} ===", flush=True)
            subprocess.run(cmd)
        # aggregate this timeframe across seeds
        agg = out_root / f"agg_{tf}.csv"
        round_dirs = [str(out_root / f"{tf}_s{s}") for s in range(args.seeds)]
        subprocess.run([sys.executable, str(SCRIPTS / "aggregate_survivors.py"),
                        *round_dirs, "--per-symbol", "10", "--out", str(agg)])
        for sym in symbols:
            n, best = gate_count(out_root / f"{tf}_s0" / f"{sym}.csv", args.max_dd)
            # better: re-gate the aggregated pool for the richest count
            grid[sym][tf] = gate_count_from_agg(agg, sym, args.max_dd)

    # ---- Report: per-symbol × per-timeframe survivor counts + TF-robustness ----
    print("\n\n================ MULTI-TIMEFRAME ROBUSTNESS ================", flush=True)
    header = f"{'symbol':9} " + " ".join(f"{tf:>10}" for tf in tfs) + f" {'TF-robust?':>12}"
    print(header)
    summary_rows = []
    for sym in symbols:
        cells, tfs_with_edge = [], 0
        for tf in tfs:
            n, best = grid[sym].get(tf, (0, None))
            if n > 0:
                tfs_with_edge += 1
                ret = float(best["holdout_mean_return_pct"]); dd = float(best["worst_dd_pct"])
                cells.append(f"{n}:{ret:+.0f}%/{dd:.0f}dd")
            else:
                cells.append("—")
        robust = "YES" if tfs_with_edge >= 2 else ("fragile" if tfs_with_edge == 1 else "none")
        print(f"{sym:9} " + " ".join(f"{c:>10}" for c in cells) + f" {robust:>12}", flush=True)
        summary_rows.append({"symbol": sym, **{tf: grid[sym].get(tf,(0,None))[0] for tf in tfs},
                             "tfs_with_edge": tfs_with_edge, "tf_robust": robust})

    sp = out_root / "tf_robustness_summary.csv"
    with sp.open("w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["symbol", *tfs, "tfs_with_edge", "tf_robust"])
        w.writeheader(); w.writerows(summary_rows)
    print(f"\nSummary CSV: {sp}", flush=True)
    print("TF-robust = qualifying survivor on >=2 timeframes (edge survives the "
          "sampling choice, not a single-timeframe fluke).", flush=True)
    return 0


def gate_count_from_agg(agg: Path, symbol: str, max_dd: float) -> tuple[int, dict | None]:
    if not agg.exists():
        return 0, None
    rows = [r for r in csv.DictReader(open(agg)) if r.get("symbol") == symbol]
    if not rows:
        return 0, None
    rows.sort(key=lambda r: float(r["holdout_mean_return_pct"]) / max(float(r["worst_dd_pct"]), 1.0),
              reverse=True)
    return len(rows), rows[0]


if __name__ == "__main__":
    sys.exit(main())
