#!/usr/bin/env python3
"""
Monte-Carlo-driven random-search optimizer.

Sister of `scripts/optimize.py`. The key difference is what the scoring
function rewards:

  - `optimize.py` scores each config by the BACKTEST's net profit. The
    backtest is a single realised path through historical data, so it's
    vulnerable to "lucky window" overfitting.

  - `optimize_mc.py` scores each config by a Monte Carlo PROJECTION
    calibrated on the strategy's realised per-bar drift over the
    backtest. We then run a high-iteration MC (1e6+ paths on GPU,
    1e3-1e4 on CPU) and rank configs by a composite robustness score:

        score = mc_profit_probability * geo_growth * (1 / vol_ratio)

    where `geo_growth = ln(mc_median / initial) / months` is the
    compound monthly growth rate the median MC path produces, and
    `vol_ratio = mc_std / mc_avg` is dispersion. The score rewards
    configs that are likely to make money (high profit_prob), grow at
    a decent monthly rate (high geo_growth), and don't depend on
    extreme paths (low vol_ratio).

GPU vs CPU
==========

The CUDA kernel at `kernels/monte_carlo.cu` is built into the
`gpu_monte_carlo` binary when you compile with `--features gpu`:

    cargo build --release --features gpu --bin gpu_monte_carlo

That binary runs 1e6+ iterations in seconds on any Volta/Turing/
Ampere/Ada GPU. The script auto-detects it at
`target-local/release/gpu_monte_carlo`. If it's not present (no CUDA
toolkit, etc.) we fall back to the CPU MC inside `historical_console`,
which caps iterations at whatever the config asks for (default 1000).

The CPU fallback is slower per iteration but still useful — just lower
`--mc-iterations` to keep wall-clock manageable.

Workflow per trial
==================

  1. Sample a random config from the spec's `param_ranges` (same shape
     `optimize.py` consumes).
  2. Run `historical_console` once to get the backtest stats + the
     strategy-aware `calibrated_mu`/`calibrated_sigma` (these now reflect
     the bot's edge, not buy-and-hold).
  3. If `gpu_monte_carlo` is available, run a HIGH-iteration MC
     (default 1e6) on those (mu, sigma). Otherwise rely on the CPU MC
     already inside the historical_console output.
  4. Compose the robustness score. If it's the new best, persist
     `best_<SYMBOL>.json` (the full HistoricalRunnerConfig) and append
     a row to `results.jsonl`.

Resumable: re-running picks up from the leaderboard.

Usage
=====

    python3 scripts/optimize_mc.py <spec.json>
        [--iterations N]            # total trials, default forever
        [--mc-iterations 1000000]   # MC paths per config
        [--mc-horizon-steps 8760]   # 1-year forward at 1h timeframe
        [--parallel 4]              # symbols evaluated in parallel
        [--seed S]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import json
import math
import os
import random
import re
import signal
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

# Reuse spec loading + param sampling from the existing backtest optimizer.
SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))
import optimize as bt_optimize  # type: ignore

REPO_DIR = SCRIPT_DIR.parent
HISTORICAL_CONSOLE = REPO_DIR / "target-local" / "release" / "historical_console"
GPU_MC_BIN = REPO_DIR / "target-local" / "release" / "gpu_monte_carlo"


# ── Output parsing ──────────────────────────────────────────────────────────

# Historical_console prints both backtest and MC reports. We pull out the
# backtest's bottom line + the calibrated MC drift so we can re-run the MC
# at higher iteration counts on the GPU.
BT_PROFIT = re.compile(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)")
BT_DRAWDOWN_SHARPE = re.compile(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)")
BT_TRADES = re.compile(r"trade events:\s+(\d+)")
BT_WIN_RATE = re.compile(r"win rate:\s+([\-0-9.]+)%")
MC_CALIBRATION = re.compile(r"historical calibration:\s+mu=([\-0-9.e+]+),\s+sigma=([\-0-9.e+]+)")
MC_PROFIT_PROB = re.compile(r"profit probability:\s+([\-0-9.]+)%")
MC_AVG = re.compile(r"average ending balance:\s+\$([\-0-9.]+)")
MC_MEDIAN = re.compile(r"median ending balance:\s+\$([\-0-9.]+)")
MC_STD = re.compile(r"standard deviation:\s+\$([\-0-9.]+)")
MC_P05_P95 = re.compile(r"5th-95th percentile:\s+\$([\-0-9.]+) to \$([\-0-9.]+)")
MC_MAX_DD_SHARPE = re.compile(r"max drawdown seen:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)")

# gpu_monte_carlo output has its own format.
GPU_FINAL_AVG = re.compile(r"final_avg:\s+([\-0-9.]+)")
GPU_FINAL_STD = re.compile(r"final_std:\s+([\-0-9.]+)")
GPU_WIN_RATE = re.compile(r"win_rate:\s+([\-0-9.]+)")
GPU_MAX_DRAWDOWN = re.compile(r"max_drawdown:\s+([\-0-9.]+)")
GPU_FINAL_P05 = re.compile(r"final_p05:\s+([\-0-9.]+)")
GPU_FINAL_P50 = re.compile(r"final_p50:\s+([\-0-9.]+)")
GPU_FINAL_P95 = re.compile(r"final_p95:\s+([\-0-9.]+)")
GPU_KERNEL_TIME = re.compile(r"kernel time:\s+(.+)")


def parse_historical(stdout: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if m := BT_PROFIT.search(stdout):
        out["bt_net_profit"] = float(m.group(1))
        out["bt_return_pct"] = float(m.group(2))
    if m := BT_DRAWDOWN_SHARPE.search(stdout):
        out["bt_max_drawdown_pct"] = float(m.group(1))
        out["bt_sharpe"] = float(m.group(2))
    if m := BT_TRADES.search(stdout):
        out["bt_trade_events"] = int(m.group(1))
    if m := BT_WIN_RATE.search(stdout):
        out["bt_win_rate_pct"] = float(m.group(1))
    if m := MC_CALIBRATION.search(stdout):
        out["mc_mu"] = float(m.group(1))
        out["mc_sigma"] = float(m.group(2))
    if m := MC_PROFIT_PROB.search(stdout):
        out["mc_profit_probability"] = float(m.group(1))
    if m := MC_AVG.search(stdout):
        out["mc_avg_ending"] = float(m.group(1))
    if m := MC_MEDIAN.search(stdout):
        out["mc_median_ending"] = float(m.group(1))
    if m := MC_STD.search(stdout):
        out["mc_std_dev"] = float(m.group(1))
    if m := MC_P05_P95.search(stdout):
        out["mc_p05"] = float(m.group(1))
        out["mc_p95"] = float(m.group(2))
    if m := MC_MAX_DD_SHARPE.search(stdout):
        out["mc_max_drawdown_pct"] = float(m.group(1))
        out["mc_sharpe"] = float(m.group(2))
    return out


def parse_gpu_mc(stdout: str, initial_balance: float) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if m := GPU_FINAL_AVG.search(stdout):
        out["mc_avg_ending"] = float(m.group(1))
    if m := GPU_FINAL_STD.search(stdout):
        out["mc_std_dev"] = float(m.group(1))
    if m := GPU_WIN_RATE.search(stdout):
        out["mc_profit_probability"] = float(m.group(1)) * 100.0
    if m := GPU_MAX_DRAWDOWN.search(stdout):
        out["mc_max_drawdown_pct"] = float(m.group(1)) * 100.0
    if m := GPU_FINAL_P05.search(stdout):
        out["mc_p05"] = float(m.group(1))
    if m := GPU_FINAL_P50.search(stdout):
        out["mc_median_ending"] = float(m.group(1))
    if m := GPU_FINAL_P95.search(stdout):
        out["mc_p95"] = float(m.group(1))
    if m := GPU_KERNEL_TIME.search(stdout):
        out["gpu_kernel_time"] = m.group(1).strip()
    out["initial_balance_for_score"] = initial_balance
    return out


# ── Backtest + MC pipeline ─────────────────────────────────────────────────


def run_backtest(spec: bt_optimize.Spec, symbol: str, params: dict[str, Any], tmpdir: Path) -> dict[str, Any]:
    """Call historical_console once. Returns parsed backtest + CPU MC stats."""
    config = bt_optimize.make_config(spec, symbol, params)
    cfg_path = tmpdir / f"trial_{symbol}.json"
    with cfg_path.open("w") as fh:
        json.dump(config, fh)
    try:
        proc = subprocess.run(
            [str(HISTORICAL_CONSOLE), str(cfg_path)],
            capture_output=True, text=True, timeout=300,
        )
    except subprocess.TimeoutExpired:
        return {"error": "historical_console timed out"}
    if proc.returncode != 0:
        return {"error": f"historical_console failed: {proc.stderr[:300]}"}
    return parse_historical(proc.stdout)


def run_gpu_mc(
    mu: float, sigma: float,
    iterations: int, steps: int,
    initial_balance: float,
    cost_rate: float = 0.0,  # fees already baked into mu via strategy-aware calibration
    gas_cost: float = 0.0,
    trades_per_step: float = 0.0,
    funding_bps_per_day: float = 0.0,
    days_per_step: float = 1.0 / 24.0,  # 1h timeframe default
    seed: int = 0,
) -> dict[str, Any]:
    """Invoke the CUDA GPU binary for high-iteration MC on a fixed mu/sigma."""
    if not GPU_MC_BIN.exists():
        return {"error": "gpu_monte_carlo binary not present"}
    if seed == 0:
        seed = int(time.time()) & 0xFFFFFFFF
    cmd = [
        str(GPU_MC_BIN),
        "--iterations", str(iterations),
        "--steps", str(steps),
        "--initial", str(initial_balance),
        "--mu-log", str(mu),
        "--sigma-log", str(sigma),
        "--cost-rate", str(cost_rate),
        "--gas-cost", str(gas_cost),
        "--trades-per-step", str(trades_per_step),
        "--funding-bps-per-day", str(funding_bps_per_day),
        "--days-per-step", str(days_per_step),
        "--seed", str(seed),
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=300)
    except subprocess.TimeoutExpired:
        return {"error": "gpu_monte_carlo timed out"}
    if proc.returncode != 0:
        return {"error": f"gpu_monte_carlo failed: {proc.stderr[:300]}"}
    return parse_gpu_mc(proc.stdout, initial_balance)


def days_per_step_for_timeframe(tf: str) -> float:
    """Mirror the Rust `infer_days_per_step` so MC funding math is consistent."""
    tf = tf.strip().lower()
    if not tf:
        return 1.0
    digits = "".join(c for c in tf if c.isdigit() or c == ".")
    unit = "".join(c for c in tf if c.isalpha())
    n = float(digits) if digits else 1.0
    minutes_per_day = 1440.0
    if unit in ("m", "min", "mins"):
        return n / minutes_per_day
    if unit in ("h", "hr", "hrs"):
        return n * 60.0 / minutes_per_day
    if unit in ("d", "day", "days"):
        return n
    if unit in ("w", "wk", "wks"):
        return n * 7.0
    return 1.0


# ── Scoring ────────────────────────────────────────────────────────────────


def compose_score(metrics: dict[str, Any]) -> float | None:
    """Composite robustness score.

    Reward (a) high probability of profit over the MC horizon,
           (b) decent compound growth rate on the median path,
           (c) low dispersion relative to the mean (less luck-dependent).

    Returns None if any required field is missing or invalid.
    """
    pp = metrics.get("mc_profit_probability")
    median = metrics.get("mc_median_ending")
    avg = metrics.get("mc_avg_ending")
    std = metrics.get("mc_std_dev")
    initial = metrics.get("initial_balance_for_score", 10_000.0)
    if pp is None or median is None or avg is None or std is None:
        return None
    if initial <= 0 or median <= 0 or avg <= 0:
        return None
    pp_unit = max(pp / 100.0, 0.0)
    geo_growth = math.log(max(median / initial, 1e-6))
    vol_ratio = (std / avg) if avg > 0 else 1.0
    # Penalise high vol_ratio (volatility-of-outcomes) sublinearly.
    vol_term = 1.0 / max(1.0 + vol_ratio, 1e-6)
    # Refuse to credit a strategy that just doesn't lose — require some growth.
    if geo_growth <= 0.0:
        return pp_unit * 0.01 * vol_term  # near-zero score
    return pp_unit * geo_growth * vol_term


# ── Leaderboard persistence ────────────────────────────────────────────────


def load_leaderboard(out_dir: Path, symbols: list[str]) -> dict[str, dict | None]:
    leaderboard: dict[str, dict | None] = {sym: None for sym in symbols}
    results_path = out_dir / "results.jsonl"
    if not results_path.exists():
        return leaderboard
    with results_path.open() as fh:
        for line in fh:
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            sym = rec.get("symbol")
            if sym not in leaderboard:
                continue
            score = rec.get("metrics", {}).get("composite_score")
            if score is None:
                continue
            cur = leaderboard[sym]
            if cur is None or score > cur["metrics"]["composite_score"]:
                leaderboard[sym] = rec
    return leaderboard


def append_result(out_dir: Path, record: dict) -> None:
    with (out_dir / "results.jsonl").open("a") as fh:
        fh.write(json.dumps(record) + "\n")


def save_best_config(out_dir: Path, symbol: str, record: dict, spec: bt_optimize.Spec) -> None:
    config = bt_optimize.make_config(spec, symbol, record["params"])
    with (out_dir / f"best_{symbol}.json").open("w") as fh:
        json.dump(config, fh, indent=2)


# ── Main ──────────────────────────────────────────────────────────────────


STOP = False


def _on_sigint(signum, frame):  # noqa: ARG001
    global STOP
    STOP = True
    print("\n[optimize_mc] caught Ctrl-C; finishing current trial then exiting", flush=True)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("spec", type=Path)
    ap.add_argument("--iterations", type=int, default=None,
                    help="Stop after this many trials (default: run forever)")
    ap.add_argument("--mc-iterations", type=int, default=1_000_000,
                    help="MC paths per trial (GPU). Default 1e6.")
    ap.add_argument("--mc-horizon-steps", type=int, default=8760,
                    help="Forward MC horizon in bars. 8760 = 1 year at 1h.")
    ap.add_argument("--parallel", type=int, default=4)
    ap.add_argument("--seed", type=int, default=None)
    args = ap.parse_args()

    spec = bt_optimize.load_spec(args.spec)
    spec.out_dir.mkdir(parents=True, exist_ok=True)
    tmpdir = spec.out_dir / "tmp"
    tmpdir.mkdir(exist_ok=True)

    rng = random.Random(args.seed) if args.seed is not None else random.Random()
    signal.signal(signal.SIGINT, _on_sigint)

    has_gpu = GPU_MC_BIN.exists()
    print(f"[optimize_mc] {'GPU MC enabled' if has_gpu else 'CPU MC only (GPU binary not built)'}", flush=True)
    if not has_gpu:
        print(f"             To enable: cd EpochalQuant_Bot && cargo build --release --features gpu --bin gpu_monte_carlo", flush=True)
    print(f"[optimize_mc] backtest binary: {HISTORICAL_CONSOLE}", flush=True)
    if not HISTORICAL_CONSOLE.exists():
        print(f"[optimize_mc] ERROR: missing historical_console. Run: cargo build --release --bin historical_console", flush=True)
        return 1

    timeframe = spec.base_config.get("timeframe", "1h")
    days_per_step = days_per_step_for_timeframe(timeframe)
    initial_balance = (
        spec.base_config.get("monte_carlo", {}).get("initial_balance")
        or spec.base_config.get("backtest", {}).get("initial_balance")
        or 10_000.0
    )

    leaderboard = load_leaderboard(spec.out_dir, spec.symbols)
    for sym in spec.symbols:
        if leaderboard[sym]:
            score = leaderboard[sym]["metrics"]["composite_score"]
            print(f"[optimize_mc]   {sym}: warm-start best score = {score:.4f}", flush=True)

    trial_count = 0
    max_workers = min(len(spec.symbols), max(1, args.parallel))
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        while not STOP:
            if args.iterations is not None and trial_count >= args.iterations:
                break
            trial_count += 1
            plan: list[tuple[str, dict, str]] = []
            for sym in spec.symbols:
                best = leaderboard.get(sym)
                if best is None or rng.random() < spec.explore_pct:
                    params = bt_optimize.random_params(rng, spec.param_ranges)
                    policy = "explore"
                else:
                    params = bt_optimize.perturb_params(rng, spec.param_ranges, best["params"], spec.explore_radius)
                    policy = "exploit"
                plan.append((sym, params, policy))

            futures = {
                pool.submit(run_backtest, spec, sym, params, tmpdir): (sym, params, policy)
                for sym, params, policy in plan
            }
            for fut in concurrent.futures.as_completed(futures):
                sym, params, policy = futures[fut]
                t0 = time.time()
                bt = fut.result()
                if "error" in bt:
                    print(f"[trial {trial_count:>5}] {sym} ERR: {bt['error']}", flush=True)
                    continue

                # Strategy-aware MC params from the backtest.
                mu = bt.get("mc_mu")
                sigma = bt.get("mc_sigma")
                if mu is None or sigma is None:
                    print(f"[trial {trial_count:>5}] {sym} ERR: no MC calibration in historical output", flush=True)
                    continue

                # High-iteration GPU run (or stick with the CPU MC numbers).
                if has_gpu:
                    gpu = run_gpu_mc(
                        mu=mu, sigma=sigma,
                        iterations=args.mc_iterations,
                        steps=args.mc_horizon_steps,
                        initial_balance=initial_balance,
                        days_per_step=days_per_step,
                        seed=rng.randint(1, 2**31 - 1),
                    )
                    if "error" in gpu:
                        print(f"[trial {trial_count:>5}] {sym} GPU err: {gpu['error']} — using CPU MC", flush=True)
                        gpu = None
                else:
                    gpu = None

                if gpu:
                    metrics = {**bt, **gpu, "mc_source": "gpu", "mc_iterations": args.mc_iterations}
                else:
                    metrics = {**bt, "mc_source": "cpu", "initial_balance_for_score": initial_balance}

                score = compose_score(metrics)
                metrics["composite_score"] = score
                elapsed = time.time() - t0
                record = {
                    "ts": time.time(), "trial": trial_count, "symbol": sym,
                    "policy": policy, "elapsed_s": round(elapsed, 2),
                    "params": params, "metrics": metrics,
                }
                append_result(spec.out_dir, record)

                pp = metrics.get("mc_profit_probability", 0)
                med = metrics.get("mc_median_ending", 0)
                ret = metrics.get("bt_return_pct", 0)
                improved = False
                if score is not None:
                    cur = leaderboard[sym]
                    if cur is None or score > cur["metrics"]["composite_score"]:
                        leaderboard[sym] = record
                        save_best_config(spec.out_dir, sym, record, spec)
                        improved = True
                tag = "★ NEW BEST" if improved else policy
                score_str = f"{score:.4f}" if score is not None else "—"
                print(
                    f"[trial {trial_count:>5}] {sym} {tag:<10} score={score_str} "
                    f"profit-prob={pp:.1f}% median=${med:,.0f} bt_ret={ret:+.2f}%",
                    flush=True,
                )

    print(f"\n[optimize_mc] stopped after {trial_count} trials. Best configs:", flush=True)
    for sym in spec.symbols:
        best = leaderboard[sym]
        if best is None:
            print(f"  {sym}: no successful trials")
            continue
        m = best["metrics"]
        print(
            f"  {sym}: score={m['composite_score']:.4f} "
            f"profit-prob={m.get('mc_profit_probability', 0):.1f}% "
            f"median=${m.get('mc_median_ending', 0):,.0f} "
            f"bt_ret={m.get('bt_return_pct', 0):+.2f}%"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
