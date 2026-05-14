#!/usr/bin/env python3
"""
Random-sample backtest distribution.

Unlike `optimize.py` (which biases toward winners via epsilon-greedy
exploit), this script does PURE random sampling within the spec's
`param_ranges` and reports the full distribution of net profits — so you
can see the variance of the strategy surface itself, not just the peak.

Use it to verify "small parameter changes still produce profitable
results" after engine tweaks. If the distribution is mostly positive,
the strategy surface is robust. If half the random configs lose money,
the optimizer's winner is a needle in a haystack.

Usage:
    python3 scripts/distribution_sample.py SPEC --iterations 100 [--parallel 4]

Outputs:
    - One line per trial with key metrics (live, as they complete)
    - Per-symbol summary: median, p25/p75/p95, % profitable
    - ASCII histogram of net profits
    - JSONL of all trial results at <out_dir>/distribution.jsonl
"""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import json
import random
import statistics
import subprocess
import sys
from collections import defaultdict
from pathlib import Path
from typing import Any

REPO_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_DIR / "scripts"))
import optimize as opt  # type: ignore


def random_sample(rng: random.Random, ranges: dict[str, dict]) -> dict[str, Any]:
    return {p: opt.sample_param(rng, spec) for p, spec in ranges.items()}


def histogram(values: list[float], bins: int = 12, width: int = 50) -> str:
    if not values:
        return "  (no data)"
    lo, hi = min(values), max(values)
    if lo == hi:
        return f"  all values = ${lo:+,.0f}"
    step = (hi - lo) / bins
    counts = [0] * bins
    for v in values:
        idx = min(int((v - lo) / step), bins - 1)
        counts[idx] += 1
    peak = max(counts)
    lines = []
    for i, c in enumerate(counts):
        edge_lo = lo + i * step
        edge_hi = edge_lo + step
        bar = "█" * int(width * c / peak) if peak else ""
        zero_marker = "  ◀ zero" if edge_lo <= 0 <= edge_hi else ""
        lines.append(
            f"  ${edge_lo:>+10,.0f} .. ${edge_hi:>+10,.0f}  [{c:>3}]  {bar}{zero_marker}"
        )
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("spec", type=Path)
    ap.add_argument("--iterations", type=int, default=100,
                    help="Number of random samples per symbol (default: 100)")
    ap.add_argument("--parallel", type=int, default=4,
                    help="Concurrent backtests across all symbols")
    ap.add_argument("--out", type=Path, default=None,
                    help="Output directory (default: spec.out_dir + '/distribution')")
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    spec = opt.load_spec(args.spec)
    out_dir = args.out or (spec.out_dir / "distribution")
    out_dir.mkdir(parents=True, exist_ok=True)
    tmpdir = out_dir / "tmp"
    tmpdir.mkdir(exist_ok=True)

    rng = random.Random(args.seed) if args.seed is not None else random.Random()

    total = len(spec.symbols) * args.iterations
    print(f"[distribution] {total} random samples across {spec.symbols}", flush=True)
    print(f"[distribution] out_dir={out_dir}", flush=True)
    print(f"[distribution] all params: pure random within spec ranges", flush=True)

    plan = []
    for sym in spec.symbols:
        for _ in range(args.iterations):
            plan.append((sym, random_sample(rng, spec.param_ranges)))

    results_path = out_dir / "distribution.jsonl"
    results_path.write_text("")  # truncate

    by_sym: dict[str, list[dict]] = defaultdict(list)
    completed = 0

    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futs = {
            pool.submit(opt.run_backtest, spec, sym, params, tmpdir): (sym, params)
            for sym, params in plan
        }
        for fut in concurrent.futures.as_completed(futs):
            sym, params = futs[fut]
            try:
                metrics = fut.result()
            except Exception as exc:
                metrics = {"error": str(exc)}
            completed += 1
            row = {"symbol": sym, "params": params, "metrics": metrics}
            by_sym[sym].append(row)
            with results_path.open("a") as fh:
                fh.write(json.dumps(row) + "\n")
            net = metrics.get("net_profit")
            tag = "ok" if net is not None and net > 0 else ("loss" if net is not None else "err")
            ret = metrics.get("return_pct", 0)
            dd = metrics.get("max_drawdown_pct", 0)
            trades = metrics.get("trade_events", 0)
            print(
                f"  [{completed:>4}/{total}] {sym:<10} {tag:>4} "
                f"net=${(net or 0):>+10,.0f} ret={ret:>+6.2f}% dd={dd:>5.1f}% trades={trades}",
                flush=True,
            )

    # Per-symbol distribution summary.
    print("\n=== Distribution summary ===\n")
    print(f"{'symbol':<10}  {'n':>5}  {'profit%':>8}  {'median':>10}  {'p25':>10}  {'p75':>10}  {'p95':>10}")
    print("-" * 70)
    for sym in spec.symbols:
        rows = by_sym[sym]
        nets = [r["metrics"].get("net_profit") for r in rows]
        nets = [n for n in nets if n is not None]
        if not nets:
            print(f"{sym:<10}  (no successful backtests)")
            continue
        nets_sorted = sorted(nets)
        n = len(nets_sorted)
        pos = sum(1 for n_ in nets_sorted if n_ > 0)
        pct_pos = pos / n * 100.0
        median = statistics.median(nets_sorted)
        p25 = nets_sorted[max(0, int(n * 0.25))]
        p75 = nets_sorted[min(n - 1, int(n * 0.75))]
        p95 = nets_sorted[min(n - 1, int(n * 0.95))]
        print(
            f"{sym:<10}  {n:>5}  {pct_pos:>7.1f}%  ${median:>+10,.0f}  ${p25:>+10,.0f}  ${p75:>+10,.0f}  ${p95:>+10,.0f}"
        )

    # ASCII histogram per symbol.
    for sym in spec.symbols:
        rows = by_sym[sym]
        nets = [r["metrics"].get("net_profit") for r in rows]
        nets = [n for n in nets if n is not None]
        if not nets:
            continue
        print(f"\n--- {sym} histogram ({len(nets)} trials) ---")
        print(histogram(nets))

    print(f"\nWrote full trial data to {results_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
