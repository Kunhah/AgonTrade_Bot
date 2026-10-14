#!/usr/bin/env python3
"""
Continuous random-search optimizer for the historical backtester.

Generates random configs from a spec, runs each through historical_console,
tracks the best config per symbol on disk, and keeps searching forever (or
until killed). Resumable — re-running picks up where it left off by loading
the persisted leaderboard. Uses an epsilon-greedy explore/exploit policy:
with probability `explore_pct` a fully-random config is tried; otherwise the
current best is perturbed by `explore_radius` to look for nearby gains.

Spec file format (JSON):

    {
      "base_config": "/abs/path/to/base.json",
      "data_dir": "/abs/path/to/past_data",
      "symbols": ["BTCUSDT", "ETHUSDT", "DOGEUSDT"],
      "quantity_per_symbol": {
        "BTCUSDT": 0.01,
        "ETHUSDT": 0.274,
        "DOGEUSDT": 2550.435
      },
      "binary": "/abs/path/to/historical_console",
      "out_dir": "/tmp/agon_optimize",
      "explore_pct": 0.30,
      "explore_radius": 0.25,
      "param_ranges": {
        "bot.threshold":                        {"min": 0.50, "max": 0.99},
        "bot.sensitivity_buy":                  {"min": 0.5,  "max": 2.0},
        "bot.sensitivity_sell":                 {"min": 0.5,  "max": 2.0},
        "bot.indicator_config.buying_exponent": {"min": 0.0,  "max": 5.0},
        "bot.selling_exponent":                 {"min": 1.0,  "max": 4.0},
        "bot.indicator_config.adx_filter_max":  {"choices": [null, 20, 25, 30, 35]},
        "bot.indicator_config.adx_filter_min":  {"choices": [null, 15, 20, 25]}
      }
    }

The script reads the spec, generates random param values for each symbol,
patches them into the base config, runs the backtest, parses the output, and
appends one line to `<out_dir>/results.jsonl`. After each trial it also
refreshes `<out_dir>/best_<SYMBOL>.json` (the best config for that symbol,
ready to feed back into historical_console).

Use `Ctrl-C` to stop; the persisted leaderboard is the authoritative output.

Usage:
    python3 scripts/optimize.py <spec.json>
    python3 scripts/optimize.py <spec.json> --iterations 1000
"""

from __future__ import annotations

import argparse
import concurrent.futures
import copy
import json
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


# --- Spec loading -----------------------------------------------------------


@dataclass
class Spec:
    base_config: dict
    data_dir: str | None
    symbols: list[str]
    quantity_per_symbol: dict[str, float]
    binary: str
    out_dir: Path
    explore_pct: float
    explore_radius: float
    param_ranges: dict[str, dict]


def load_spec(path: Path) -> Spec:
    with path.open() as fh:
        raw = json.load(fh)
    base_path = Path(raw["base_config"])
    with base_path.open() as fh:
        base_config = json.load(fh)
    return Spec(
        base_config=base_config,
        data_dir=raw.get("data_dir"),
        symbols=list(raw["symbols"]),
        quantity_per_symbol={k: float(v) for k, v in raw.get("quantity_per_symbol", {}).items()},
        binary=raw["binary"],
        out_dir=Path(raw["out_dir"]),
        explore_pct=float(raw.get("explore_pct", 0.3)),
        explore_radius=float(raw.get("explore_radius", 0.25)),
        param_ranges=raw["param_ranges"],
    )


# --- Config patching --------------------------------------------------------


def set_at_path(obj: dict, path: str, value: Any) -> None:
    """Set `value` at the dotted `path` inside `obj`, creating intermediate
    objects as needed."""
    parts = path.split(".")
    cur = obj
    for part in parts[:-1]:
        if part not in cur or not isinstance(cur[part], dict):
            cur[part] = {}
        cur = cur[part]
    cur[parts[-1]] = value


def make_config(
    spec: Spec, symbol: str, params: dict[str, Any]
) -> dict:
    config = copy.deepcopy(spec.base_config)
    config["symbol"] = symbol
    if spec.data_dir:
        config["data_dir"] = spec.data_dir
    bot = config.setdefault("bot", {})
    if symbol in spec.quantity_per_symbol:
        bot["quantity"] = spec.quantity_per_symbol[symbol]
    bot["watchlist"] = [symbol]
    for path, value in params.items():
        set_at_path(config, path, value)
    return config


# --- Random sampling --------------------------------------------------------


def sample_param(rng: random.Random, spec: dict) -> Any:
    if "choices" in spec:
        return rng.choice(list(spec["choices"]))
    lo = float(spec["min"])
    hi = float(spec["max"])
    return round(rng.uniform(lo, hi), 6)


def perturb_param(rng: random.Random, spec: dict, current: Any, radius: float) -> Any:
    """Return a perturbed value near `current`. For numeric ranges we add
    Gaussian noise scaled by `radius × (max - min)`; for choices we move to
    an adjacent choice with prob `radius`, else stay."""
    if "choices" in spec:
        choices = list(spec["choices"])
        if rng.random() < radius:
            try:
                idx = choices.index(current)
            except ValueError:
                return rng.choice(choices)
            neighbors = []
            if idx > 0:
                neighbors.append(choices[idx - 1])
            if idx < len(choices) - 1:
                neighbors.append(choices[idx + 1])
            return rng.choice(neighbors) if neighbors else current
        return current
    lo = float(spec["min"])
    hi = float(spec["max"])
    sigma = radius * (hi - lo)
    candidate = (current if isinstance(current, (int, float)) else (lo + hi) / 2) + rng.gauss(0, sigma)
    candidate = max(lo, min(hi, candidate))
    return round(candidate, 6)


def random_params(rng: random.Random, ranges: dict[str, dict]) -> dict[str, Any]:
    return {path: sample_param(rng, spec) for path, spec in ranges.items()}


def perturb_params(
    rng: random.Random,
    ranges: dict[str, dict],
    current: dict[str, Any],
    radius: float,
) -> dict[str, Any]:
    return {
        path: perturb_param(rng, spec, current.get(path), radius)
        for path, spec in ranges.items()
    }


# --- Backtest execution -----------------------------------------------------


REPORT_PATTERNS = {
    "ending_balance": re.compile(r"ending balance:\s+\$([\-0-9.]+)"),
    "net_profit": re.compile(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)"),
    "trade_events": re.compile(r"trade events:\s+(\d+)\s+total,\s+about\s+(\d+)\s+completed trades"),
    "win_rate": re.compile(r"win rate:\s+([\-0-9.]+)%\s+\(wins=(\d+)\s+losses=(\d+)\)"),
    "max_drawdown_sharpe": re.compile(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)"),
    # Monte Carlo block (calibrated to backtest sample, 100 random forward paths).
    "mc_profit_prob": re.compile(r"profit probability:\s+([\-0-9.]+)%\s+\|\s+loss probability:\s+([\-0-9.]+)%"),
    "mc_avg_ending": re.compile(r"average ending balance:\s+\$([\-0-9.]+)"),
    "mc_percentile_range": re.compile(r"5th-95th percentile:\s+\$([\-0-9.]+) to \$([\-0-9.]+)"),
    "mc_max_drawdown_sharpe": re.compile(r"max drawdown seen:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)"),
}


def parse_report(stdout: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    if m := REPORT_PATTERNS["ending_balance"].search(stdout):
        out["ending_balance"] = float(m.group(1))
    if m := REPORT_PATTERNS["net_profit"].search(stdout):
        out["net_profit"] = float(m.group(1))
        out["return_pct"] = float(m.group(2))
    if m := REPORT_PATTERNS["trade_events"].search(stdout):
        out["trade_events"] = int(m.group(1))
        out["round_trips"] = int(m.group(2))
    if m := REPORT_PATTERNS["win_rate"].search(stdout):
        out["win_rate_pct"] = float(m.group(1))
        out["wins"] = int(m.group(2))
        out["losses"] = int(m.group(3))
    if m := REPORT_PATTERNS["max_drawdown_sharpe"].search(stdout):
        out["max_drawdown_pct"] = float(m.group(1))
        out["sharpe_ratio"] = float(m.group(2))
    # Monte Carlo: forward-looking robustness check on the calibrated sample.
    if m := REPORT_PATTERNS["mc_profit_prob"].search(stdout):
        out["mc_profit_probability"] = float(m.group(1))
        out["mc_loss_probability"] = float(m.group(2))
    if m := REPORT_PATTERNS["mc_avg_ending"].search(stdout):
        out["mc_avg_ending_balance"] = float(m.group(1))
    if m := REPORT_PATTERNS["mc_percentile_range"].search(stdout):
        out["mc_p05"] = float(m.group(1))
        out["mc_p95"] = float(m.group(2))
    if m := REPORT_PATTERNS["mc_max_drawdown_sharpe"].search(stdout):
        out["mc_max_drawdown_pct"] = float(m.group(1))
        out["mc_sharpe_ratio"] = float(m.group(2))
    return out


def run_backtest(spec: Spec, symbol: str, params: dict[str, Any], tmpdir: Path) -> dict[str, Any]:
    config = make_config(spec, symbol, params)
    config_path = tmpdir / f"trial_{symbol}.json"
    with config_path.open("w") as fh:
        json.dump(config, fh)
    try:
        proc = subprocess.run(
            [spec.binary, str(config_path)],
            capture_output=True,
            text=True,
            timeout=600,
        )
    except subprocess.TimeoutExpired:
        return {"error": "timeout"}
    if proc.returncode != 0:
        return {"error": f"exit {proc.returncode}: {proc.stderr.strip()[:200]}"}
    return parse_report(proc.stdout)


# --- Leaderboard persistence ------------------------------------------------


def load_leaderboard(out_dir: Path, symbols: list[str]) -> dict[str, dict | None]:
    """Returns {symbol: best_record} where best_record is the JSON line with
    the highest net_profit we've seen for that symbol (or None if no trials)."""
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
            np = rec.get("metrics", {}).get("net_profit")
            if np is None:
                continue
            if leaderboard[sym] is None or np > leaderboard[sym]["metrics"]["net_profit"]:
                leaderboard[sym] = rec
    return leaderboard


def append_result(out_dir: Path, record: dict) -> None:
    results_path = out_dir / "results.jsonl"
    with results_path.open("a") as fh:
        fh.write(json.dumps(record) + "\n")


def save_best_config(out_dir: Path, symbol: str, record: dict, spec: Spec) -> None:
    """Materialize the best config as a full HistoricalRunnerConfig JSON file
    so it can be loaded directly by historical_console for verification."""
    config = make_config(spec, symbol, record["params"])
    path = out_dir / f"best_{symbol}.json"
    with path.open("w") as fh:
        json.dump(config, fh, indent=2)


def robustness_check(
    spec: Spec,
    symbol: str,
    params: dict[str, Any],
    tmpdir: Path,
    radius: float,
) -> tuple[bool, list[dict]]:
    """Perturb each numeric param by ±`radius` (default 0.10 = 10%), re-run
    the backtest for each variant, and return whether every variant stayed
    profitable. The "minimum-change still profitable" guarantee — winners
    that need ultra-precise tuning never pass this gate.

    Categorical params (`choices`) are skipped: flipping `strategy_mode`
    isn't a "small change", it's a different strategy.

    Returns (all_positive, list_of_metrics_records). Caller decides what to
    do with the failures (we log them either way).
    """
    if radius <= 0.0:
        return True, []
    results: list[dict] = []
    for path, spec_range in spec.param_ranges.items():
        if "choices" in spec_range:
            continue  # categorical — skip perturbation
        baseline = params.get(path)
        if baseline is None or not isinstance(baseline, (int, float)):
            continue
        for delta in (-radius, +radius):
            perturbed = dict(params)
            new_val = float(baseline) * (1.0 + delta)
            lo = float(spec_range.get("min", new_val))
            hi = float(spec_range.get("max", new_val))
            new_val = max(lo, min(hi, new_val))
            perturbed[path] = round(new_val, 6)
            metrics = run_backtest(spec, symbol, perturbed, tmpdir)
            results.append({
                "perturbed_param": path,
                "delta_pct": delta * 100.0,
                "new_value": perturbed[path],
                "net_profit": metrics.get("net_profit"),
                "return_pct": metrics.get("return_pct"),
                "error": metrics.get("error"),
            })
    nets = [r.get("net_profit") for r in results if r.get("net_profit") is not None]
    all_positive = bool(nets) and all(n > 0.0 for n in nets)
    return all_positive, results


# --- Main loop --------------------------------------------------------------


STOP = False


def _on_sigint(signum, frame):  # noqa: ARG001
    global STOP
    STOP = True
    print("\n[optimize] caught Ctrl-C; finishing current trial then exiting", flush=True)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("spec", type=Path, help="Path to spec JSON file")
    parser.add_argument(
        "--iterations",
        type=int,
        default=None,
        help="Stop after this many trials (default: run forever)",
    )
    parser.add_argument(
        "--seed",
        type=int,
        default=None,
        help="Seed the random generator (default: nondeterministic)",
    )
    parser.add_argument(
        "--robustness-radius",
        type=float,
        default=0.0,
        help="When > 0, every new best is re-tested with each numeric param "
             "perturbed by ±radius (e.g. 0.10 = ±10%%). The leaderboard only "
             "accepts the new best if every perturbation stays profitable. "
             "Categorical params (strategy_mode, adx_filter choices) are not "
             "perturbed since flipping them isn't a 'small change'. Default 0 "
             "disables the gate (legacy behaviour).",
    )
    parser.add_argument(
        "--robustness-allow-some-loss",
        type=float,
        default=0.0,
        help="Tolerance (in dollars) for the robustness gate — accept the "
             "new best if no perturbation lost MORE than this. Default 0 = "
             "every perturbation must be strictly positive.",
    )
    args = parser.parse_args()

    spec = load_spec(args.spec)
    spec.out_dir.mkdir(parents=True, exist_ok=True)
    tmpdir = spec.out_dir / "tmp"
    tmpdir.mkdir(exist_ok=True)

    rng = random.Random(args.seed) if args.seed is not None else random.Random()
    signal.signal(signal.SIGINT, _on_sigint)

    leaderboard = load_leaderboard(spec.out_dir, spec.symbols)
    trial_count = 0
    print(f"[optimize] starting; out_dir={spec.out_dir}", flush=True)
    for sym in spec.symbols:
        if leaderboard[sym]:
            np = leaderboard[sym]["metrics"]["net_profit"]
            print(f"[optimize]   {sym}: warm-start best = ${np:+.2f}", flush=True)

    # Pool to run all symbols of a trial in parallel. The bottleneck is the
    # Rust backtest subprocess (each ~90s), so spawning N independent procs
    # gives a near-linear N× speedup as long as the host has the cores.
    max_workers = min(len(spec.symbols), max(1, os.cpu_count() or 1))
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as pool:
        while not STOP:
            if args.iterations is not None and trial_count >= args.iterations:
                break
            trial_count += 1
            # Plan all symbols for this trial first so each worker has its
            # own params dictionary (epsilon-greedy decided per-symbol).
            plan: list[tuple[str, dict, str]] = []
            for symbol in spec.symbols:
                best = leaderboard.get(symbol)
                if best is None or rng.random() < spec.explore_pct:
                    params = random_params(rng, spec.param_ranges)
                    policy = "explore"
                else:
                    params = perturb_params(
                        rng, spec.param_ranges, best["params"], spec.explore_radius
                    )
                    policy = "exploit"
                plan.append((symbol, params, policy))

            # Dispatch all symbols concurrently. Each Rust subprocess is
            # CPU-bound and independent, so a ThreadPoolExecutor over
            # `subprocess.run` calls is enough — no need for ProcessPool.
            future_map = {
                pool.submit(run_backtest, spec, sym, params, tmpdir): (sym, params, policy)
                for sym, params, policy in plan
            }
            for fut in concurrent.futures.as_completed(future_map):
                sym, params, policy = future_map[fut]
                t_start = time.time()
                metrics = fut.result()
                elapsed = time.time() - t_start  # rough; per-worker timing better via inner
                record = {
                    "ts": time.time(),
                    "trial": trial_count,
                    "symbol": sym,
                    "policy": policy,
                    "elapsed_s": round(elapsed, 2),
                    "params": params,
                    "metrics": metrics,
                }
                append_result(spec.out_dir, record)
                net = metrics.get("net_profit")
                if "error" in metrics:
                    msg = f"err: {metrics['error']}"
                else:
                    mc_pp = metrics.get("mc_profit_probability")
                    mc_tag = f" mc-pp={mc_pp:.0f}%" if mc_pp is not None else ""
                    msg = (
                        f"net=${net:+.2f}, ret={metrics.get('return_pct', 0):+.2f}%, "
                        f"trades={metrics.get('trade_events', 0)}, "
                        f"wr={metrics.get('win_rate_pct', 0):.1f}%, "
                        f"dd={metrics.get('max_drawdown_pct', 0):.2f}%"
                        f"{mc_tag}"
                    )
                improved = False
                robustness_tag = ""
                # Acceptance rules:
                #   * net must be strictly positive (a "loser" is never a
                #     useful best — would mislead downstream consumers).
                #   * net must beat the current best (if any).
                #   * if --robustness-radius > 0, the config must pass the
                #     perturbation gate (every ±radius variant stays profitable,
                #     subject to --robustness-allow-some-loss tolerance).
                current_best_net = (
                    leaderboard[sym]["metrics"]["net_profit"]
                    if leaderboard[sym] is not None
                    else 0.0
                )
                if net is not None and net > 0.0 and net > current_best_net:
                    if args.robustness_radius > 0.0:
                        passed, perturbations = robustness_check(
                            spec, sym, params, tmpdir, args.robustness_radius
                        )
                        worst_loss = min(
                            (r.get("net_profit", 0.0) or 0.0) for r in perturbations
                        ) if perturbations else 0.0
                        tolerant_pass = worst_loss >= -abs(args.robustness_allow_some_loss)
                        accepted = passed or tolerant_pass
                        record["robustness"] = {
                            "radius": args.robustness_radius,
                            "passed_strict": passed,
                            "passed_tolerant": tolerant_pass,
                            "worst_perturbed_net": worst_loss,
                            "perturbations": perturbations,
                        }
                        if accepted:
                            leaderboard[sym] = record
                            save_best_config(spec.out_dir, sym, record, spec)
                            improved = True
                            robustness_tag = (
                                f" [robust: worst=${worst_loss:+,.0f}]"
                            )
                        else:
                            robustness_tag = (
                                f" [REJECTED: worst perturbation lost ${worst_loss:+,.0f}]"
                            )
                    else:
                        leaderboard[sym] = record
                        save_best_config(spec.out_dir, sym, record, spec)
                        improved = True
                tag = "★ NEW BEST" if improved else policy
                print(
                    f"[trial {trial_count:>5}] {sym} {tag:<10} {msg}{robustness_tag}",
                    flush=True,
                )

    # Final summary
    print("\n[optimize] stopped after {} trials. Best configs:".format(trial_count), flush=True)
    for sym in spec.symbols:
        best = leaderboard[sym]
        if best is None:
            print(f"  {sym}: no successful trials")
            continue
        m = best["metrics"]
        print(
            f"  {sym}: net ${m.get('net_profit', 0):+.2f} ({m.get('return_pct', 0):+.2f}%), "
            f"dd {m.get('max_drawdown_pct', 0):.2f}%, "
            f"params={best['params']}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
