#!/usr/bin/env python3
"""
Robustness sweep — run walk-forward on every catalog seed AND every frontend
preset. Each strategy is split into 6 contiguous segments; we report
per-strategy: positive segments, mean/worst/best return %, worst drawdown,
robustness score (0-100), and a Robust/Marginal/Fragile verdict.

This tells us which strategies have an edge that survives across different
slices of history (real edge) vs the ones that ride one lucky window
(fragile / curve-fit).

Outputs:
  /tmp/eq_robustness/<NAME>.json  — config used
  /tmp/eq_robustness/<NAME>.txt   — raw walk_forward_console output
  /tmp/eq_robustness/results.csv  — one row per strategy with verdict

Usage: python3 scripts/walk_forward_seeds.py [--parallel N] [--segments K]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import re
import subprocess
import sys
from pathlib import Path

DATA_DIR = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data"
BINARY = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/walk_forward_console"
OUT_DIR = Path("/tmp/eq_robustness")

# ── Recipe definitions — keep in sync with copy_trading.rs / validate_seeds.py
TREND_FOLLOW_BTC = {
    "strategy_mode": "mean_reversion",
    "threshold": 0.50,
    "buying_exponent": 1.64,
    "adx_filter_min": 20.0,
    "adx_filter_max": None,
    "regime_adx_threshold": 27.0,
    "sensitivity_buy": 1.20,
    "sensitivity_sell": 0.40,
    "selling_exponent": 1.50,
}
ADAPTIVE_ETH = {
    "strategy_mode": "trend_follow",
    "threshold": 0.50,
    "buying_exponent": 2.50,
    "adx_filter_min": 15.0,
    "adx_filter_max": None,
    "regime_adx_threshold": 23.0,
    "sensitivity_buy": 1.20,
    "sensitivity_sell": 0.40,
    "selling_exponent": 3.98,
}
MEAN_REV_DOGE = {
    "strategy_mode": "adaptive",
    "threshold": 0.50,
    "buying_exponent": 0.88,
    "adx_filter_min": 10.0,
    "adx_filter_max": 30.0,
    "regime_adx_threshold": 23.0,
    "sensitivity_buy": 1.20,
    "sensitivity_sell": 0.40,
    "selling_exponent": 1.96,
}

# ── Catalog seeds (mirrors PUBLIC_COPY_SOURCE_SEEDS in copy_trading.rs)
CATALOG_SEEDS = [
    ("Momentum_Relay",        "BTCUSDT",  0.0005, MEAN_REV_DOGE),
    ("Kraken_Cross_Signal",   "BTCUSDT",  0.0005, MEAN_REV_DOGE),
    ("Polkadot_Conviction",   "DOTUSDT",  30.0,   TREND_FOLLOW_BTC),
    ("Cardano_Steady_Trend",  "ADAUSDT",  500.0,  TREND_FOLLOW_BTC),
    ("Mean_Reversion_Desk",   "ETHUSDT",  0.05,   ADAPTIVE_ETH),
    ("Breakout_Atlas",        "SOLUSDT",  2.0,    MEAN_REV_DOGE),
    ("Pyramid_Alpha",         "DOGEUSDT", 1000.0, MEAN_REV_DOGE),
    ("Rapid_Scalp_Engine",    "BNBUSDT",  0.2,    MEAN_REV_DOGE),
]

# ── Frontend presets (mirrors advanced_*_payload() in bot_form.rs)
# All four use MEAN_REV_DOGE-style recipe per the latest preset bake; only the
# symbol / quantity differ. If a preset later diverges, copy its recipe here.
FRONTEND_PRESETS = [
    ("Preset_BTC_Trend",     "BTCUSDT",  0.0005, MEAN_REV_DOGE),
    ("Preset_ETH_Swing",     "ETHUSDT",  0.05,   ADAPTIVE_ETH),
    ("Preset_DOGE_Scalping", "DOGEUSDT", 1000.0, MEAN_REV_DOGE),
    ("Preset_SOL_Example",   "SOLUSDT",  2.0,    MEAN_REV_DOGE),
]


def build_config(name: str, symbol: str, quantity: float, recipe: dict) -> dict:
    ic = {
        "rsi_period": 14,
        "macd_fast": 24,
        "macd_slow": 168,
        "macd_signal": 30,
        "adx_period": 14,
        "bollinger_stddev": 2.0,
        "strategy_mode": recipe["strategy_mode"],
        "buying_exponent": recipe["buying_exponent"],
        "regime_adx_threshold": recipe["regime_adx_threshold"],
    }
    if recipe.get("adx_filter_min") is not None:
        ic["adx_filter_min"] = recipe["adx_filter_min"]
    if recipe.get("adx_filter_max") is not None:
        ic["adx_filter_max"] = recipe["adx_filter_max"]
    return {
        "data_dir": DATA_DIR,
        "symbol": symbol,
        "timeframe": "1h",
        "data_timeframe": "5m",
        "max_candles": 17520,
        "bot": {
            "name": name,
            "broker": "binance_spot",
            "watchlist": [symbol],
            "only_best_signal": False,
            "is_minimal": False,
            "simulation_mode": True,
            "sensitivity_buy": recipe["sensitivity_buy"],
            "sensitivity_sell": recipe["sensitivity_sell"],
            "threshold": recipe["threshold"],
            "quantity": quantity,
            "position_sizing_mode": "fixed_quantity",
            "balance_allocation_pct": None,
            "risk_per_trade_pct": None,
            "stop_loss_partial": 0.0,
            "stop_loss_lower_half_average": 0.0,
            "stop_loss_last": 0.0,
            "stop_loss_trailing_start": 0.0,
            "stop_loss_trailing_end": 0.0,
            "take_profit_partial": 0.0,
            "take_profit_lower_half_average": 0.0,
            "take_profit_last": 0.0,
            "take_profit_trailing_start": 0.0,
            "take_profit_trailing_end": 0.0,
            "ema_short_period": 24,
            "ema_long_period": 168,
            "bollinger_period": 48,
            "signal_period": 30,
            "tenkan_period": 24,
            "kijun_period": 60,
            "senkou_span_b_period": 120,
            "chikou_span_period": 60,
            "ema_exponent": 1.5,
            "bollinger_exponent": 1.15,
            "macd_exponent": 1.25,
            "rsi_exponent": 1.15,
            "vwap_exponent": 1.2,
            "ichimoku_exponent": 1.2,
            "selling_exponent": recipe["selling_exponent"],
            "indicator_config": ic,
        },
        "backtest": {
            "initial_balance": 10000.0,
            "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
        },
        # Walk-forward ignores monte_carlo block, but include it for parity
        # with validate_seeds.py so the same config can be re-used.
        "monte_carlo": {
            "initial_balance": 10000.0,
            "iterations": 1000,
            "horizon_steps": 8760,
            "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
            "trades_per_step": 0.05,
        },
    }


def parse_output(stdout: str) -> dict:
    """Extract aggregate metrics from walk_forward_console output."""
    out: dict = {}
    if m := re.search(r"positive periods:\s+(\d+)/(\d+)\s+\(([\-0-9.]+)%\)", stdout):
        out["positive"] = int(m.group(1))
        out["total"] = int(m.group(2))
        out["positive_pct"] = float(m.group(3))
    if m := re.search(r"mean return %:\s+([\-+0-9.]+)", stdout):
        out["mean_return_pct"] = float(m.group(1))
    if m := re.search(r"std return %:\s+([\-+0-9.]+)", stdout):
        out["std_return_pct"] = float(m.group(1))
    if m := re.search(r"worst segment %:\s+([\-+0-9.]+)", stdout):
        out["worst_return_pct"] = float(m.group(1))
    if m := re.search(r"best segment %:\s+([\-+0-9.]+)", stdout):
        out["best_return_pct"] = float(m.group(1))
    if m := re.search(r"worst max DD %:\s+([\-+0-9.]+)", stdout):
        out["worst_dd_pct"] = float(m.group(1))
    if m := re.search(r"mean sharpe:\s+([\-+0-9.]+)", stdout):
        out["mean_sharpe"] = float(m.group(1))
    if m := re.search(r"robustness score:\s+([\-+0-9.]+)/100", stdout):
        out["robustness"] = float(m.group(1))
    if m := re.search(r"verdict:\s+(\w+)", stdout):
        out["verdict"] = m.group(1)
    return out


def run_one(name: str, symbol: str, quantity: float, recipe: dict, segments: int) -> dict:
    config = build_config(name, symbol, quantity, recipe)
    cfg_path = OUT_DIR / f"{name}.json"
    cfg_path.write_text(json.dumps(config, indent=2))
    proc = subprocess.run(
        [BINARY, str(cfg_path), str(segments)],
        capture_output=True,
        text=True,
        timeout=600,
    )
    (OUT_DIR / f"{name}.txt").write_text(proc.stdout)
    if proc.returncode != 0:
        return {"name": name, "symbol": symbol, "error": proc.stderr.strip()[:200]}
    metrics = parse_output(proc.stdout)
    return {"name": name, "symbol": symbol, **metrics}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parallel", type=int, default=4, help="Concurrent runs (default: 4)")
    ap.add_argument("--segments", type=int, default=6, help="Walk-forward segments (default: 6)")
    args = ap.parse_args()

    OUT_DIR.mkdir(exist_ok=True, parents=True)
    strategies = [
        (name, sym, qty, recipe, "catalog")
        for name, sym, qty, recipe in CATALOG_SEEDS
    ] + [
        (name, sym, qty, recipe, "preset")
        for name, sym, qty, recipe in FRONTEND_PRESETS
    ]

    print(
        f"Running walk-forward ({args.segments} segments) on {len(strategies)} strategies "
        f"with {args.parallel}-way parallelism\n"
    )
    rows: list[dict] = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futs = {
            pool.submit(run_one, name, sym, qty, recipe, args.segments): (name, kind)
            for name, sym, qty, recipe, kind in strategies
        }
        for fut in concurrent.futures.as_completed(futs):
            name, kind = futs[fut]
            try:
                row = fut.result()
                row["kind"] = kind
                rows.append(row)
                if "error" in row:
                    print(f"  [ERR ] {name:<24} {row['error']}", flush=True)
                else:
                    verdict_color = {
                        "ROBUST": "\033[32m",
                        "MARGINAL": "\033[33m",
                        "FRAGILE": "\033[31m",
                    }.get(row.get("verdict", ""), "")
                    reset = "\033[0m" if verdict_color else ""
                    print(
                        f"  [{kind:>7}] {name:<24} "
                        f"{row.get('positive', '?')}/{row.get('total', '?')} pos · "
                        f"mean {row.get('mean_return_pct', 0):+6.2f}% · "
                        f"worst {row.get('worst_return_pct', 0):+6.2f}% · "
                        f"DD {row.get('worst_dd_pct', 0):5.2f}% · "
                        f"score {row.get('robustness', 0):5.1f} "
                        f"{verdict_color}{row.get('verdict', '?')}{reset}",
                        flush=True,
                    )
            except Exception as exc:
                print(f"  [EXC ] {name}: {exc}", flush=True)

    # CSV output
    if rows:
        cols = [
            "name", "kind", "symbol",
            "positive", "total", "positive_pct",
            "mean_return_pct", "std_return_pct",
            "worst_return_pct", "best_return_pct",
            "worst_dd_pct", "mean_sharpe",
            "robustness", "verdict",
        ]
        csv_path = OUT_DIR / "results.csv"
        with csv_path.open("w") as f:
            f.write(",".join(cols) + "\n")
            for row in sorted(rows, key=lambda r: -r.get("robustness", 0.0)):
                f.write(",".join(str(row.get(c, "")) for c in cols) + "\n")
        print(f"\nCSV: {csv_path}")

    # Sorted summary
    valid = [r for r in rows if "robustness" in r]
    if valid:
        valid.sort(key=lambda r: -r["robustness"])
        print("\nRanked by robustness:")
        print(f"  {'rank':<5} {'name':<24} {'kind':<8} {'score':>6}  {'verdict':<8} {'pos':>5}")
        for i, r in enumerate(valid, 1):
            print(
                f"  {i:<5} {r['name']:<24} {r['kind']:<8} "
                f"{r['robustness']:>5.1f}  {r['verdict']:<8} {r['positive']}/{r['total']}"
            )

    return 0 if rows else 1


if __name__ == "__main__":
    sys.exit(main())
