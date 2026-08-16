#!/usr/bin/env python3
"""
Build a multi-bot portfolio catalog from post-bugfix sweep CSVs.

For each (symbol, strategy_mode) pair, picks the top-scored config from the
sweep, then validates it via historical_console (backtest + Monte Carlo).
Outputs:
  /tmp/eq_multibot/<SYMBOL>_<MODE>.json   — runner config
  /tmp/eq_multibot/<SYMBOL>_<MODE>.txt    — console output
  /tmp/eq_multibot/results.csv            — flat summary of all 21 candidates

Usage:
  python3 scripts/build_multi_bot_portfolio.py [--parallel N]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import csv
import json
import re
import subprocess
import sys
from pathlib import Path

DATA_DIR = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data"
BINARY = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/historical_console"
SWEEP_DIR = Path("/tmp/gpu_search_postbugfix_2026-05-28")
OUT_DIR = Path("/tmp/eq_multibot")

# Symbol → (USD-side quantity per lot). Same scaling as validate_seeds.py.
QUANTITIES = {
    "BTCUSDT": 0.0005,
    "ETHUSDT": 0.05,
    "DOGEUSDT": 1000.0,
    "SOLUSDT": 2.0,
    "BNBUSDT": 0.2,
    "ADAUSDT": 500.0,
    "DOTUSDT": 30.0,
}

STRATEGY_MODES = ("trend_follow", "mean_reversion", "adaptive")


def best_by_mode(csv_path: Path, mode: str) -> dict | None:
    """Return the highest-ranking_score row in csv_path with strategy_mode==mode."""
    best = None
    with csv_path.open() as f:
        reader = csv.DictReader(f)
        for row in reader:
            if row["strategy_mode"] != mode:
                continue
            score = float(row["ranking_score"])
            if best is None or score > float(best["ranking_score"]):
                best = row
    return best


def row_to_runner_config(row: dict, symbol: str, name: str) -> dict:
    """Turn a sweep CSV row into a HistoricalRunnerConfig JSON.

    Mirrors `compose_regime_strategy::build_bot_config` so the validation
    here matches what the kernel scored.
    """
    qty = QUANTITIES[symbol]
    pf = lambda k: float(row[k])
    pu = lambda k: int(row[k])
    pi = lambda k: int(float(row[k]))  # adx_filter_* are floats in CSV

    ic = {
        "rsi_period": 14,
        "macd_fast": pu("ema_short_period"),
        "macd_slow": pu("ema_long_period"),
        "macd_signal": max(9, pu("ema_long_period") // 5),
        "adx_period": pu("adx_period"),
        "bollinger_stddev": 2.0,
        "strategy_mode": row["strategy_mode"],
        "buying_exponent": pf("buying_exponent"),
        "regime_adx_threshold": pf("regime_adx_threshold"),
    }
    if pf("adx_filter_min") > 0:
        ic["adx_filter_min"] = pf("adx_filter_min")
    if pf("adx_filter_max") > 0:
        ic["adx_filter_max"] = pf("adx_filter_max")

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
            "sensitivity_buy": pf("sensitivity_buy"),
            "sensitivity_sell": pf("sensitivity_sell"),
            "threshold": pf("threshold"),
            "quantity": qty,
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
            "ema_short_period": pu("ema_short_period"),
            "ema_long_period": pu("ema_long_period"),
            "bollinger_period": pu("bollinger_period"),
            "signal_period": pu("signal_period"),
            "tenkan_period": pu("tenkan_period"),
            "kijun_period": pu("kijun_period"),
            "senkou_span_b_period": pu("senkou_span_b_period"),
            "chikou_span_period": pu("kijun_period"),
            "ema_exponent": pf("ema_exponent"),
            "bollinger_exponent": pf("bollinger_exponent"),
            "macd_exponent": pf("macd_exponent"),
            "rsi_exponent": pf("rsi_exponent"),
            "vwap_exponent": pf("vwap_exponent"),
            "ichimoku_exponent": pf("ichimoku_exponent"),
            "selling_exponent": pf("selling_exponent"),
            "indicator_config": ic,
        },
        "backtest": {
            "initial_balance": 10000.0,
            "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
        },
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
    out = {}
    if m := re.search(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)", stdout):
        out["bt_net_profit"] = float(m.group(1))
        out["bt_return_pct"] = float(m.group(2))
    if m := re.search(r"win rate:\s+([\-0-9.]+)%\s+\(wins=(\d+)\s+losses=(\d+)\)", stdout):
        out["bt_win_rate_pct"] = float(m.group(1))
    if m := re.search(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", stdout):
        out["bt_max_drawdown_pct"] = float(m.group(1))
        out["bt_sharpe"] = float(m.group(2))
    if m := re.search(r"trade events:\s+(\d+)\s+total", stdout):
        out["bt_trade_events"] = int(m.group(1))
    if m := re.search(r"profit probability:\s+([\-0-9.]+)%", stdout):
        out["mc_profit_probability"] = float(m.group(1))
    if m := re.search(r"average ending balance:\s+\$([\-0-9.]+)", stdout):
        out["mc_avg_ending"] = float(m.group(1))
    if m := re.search(r"median ending balance:\s+\$([\-0-9.]+)", stdout):
        out["mc_median_ending"] = float(m.group(1))
    if m := re.search(r"standard deviation:\s+\$([\-0-9.]+)", stdout):
        out["mc_std_dev"] = float(m.group(1))
    if m := re.search(r"5th-95th percentile:\s+\$([\-0-9.]+) to \$([\-0-9.]+)", stdout):
        out["mc_p05"] = float(m.group(1))
        out["mc_p95"] = float(m.group(2))
    if m := re.search(r"best/worst simulation:\s+\$([\-0-9.]+) / \$([\-0-9.]+)", stdout):
        out["mc_best"] = float(m.group(1))
        out["mc_worst"] = float(m.group(2))
    if m := re.search(r"max drawdown seen:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", stdout):
        out["mc_max_drawdown_pct"] = float(m.group(1))
        out["mc_sharpe"] = float(m.group(2))
    return out


def run_one(symbol: str, mode: str) -> dict | None:
    csv_path = SWEEP_DIR / f"{symbol}.csv"
    row = best_by_mode(csv_path, mode)
    if row is None:
        print(f"  [skip] {symbol} {mode}: no config of that mode in sweep CSV", flush=True)
        return None
    name = f"{symbol}_{mode}"
    runner = row_to_runner_config(row, symbol, name)
    cfg_path = OUT_DIR / f"{name}.json"
    cfg_path.write_text(json.dumps(runner, indent=2))
    proc = subprocess.run([BINARY, str(cfg_path)], capture_output=True, text=True, timeout=300)
    (OUT_DIR / f"{name}.txt").write_text(proc.stdout)
    metrics = parse_output(proc.stdout)
    return {
        "symbol": symbol,
        "mode": mode,
        "sweep_score": float(row["ranking_score"]),
        "sweep_oos_mean_pct": float(row["oos_mean_return_pct"]),
        "sweep_worst_dd_pct": float(row["worst_dd_pct"]),
        **metrics,
    }


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parallel", type=int, default=4)
    args = ap.parse_args()

    OUT_DIR.mkdir(exist_ok=True, parents=True)

    pairs = [(s, m) for s in QUANTITIES for m in STRATEGY_MODES]
    print(f"Validating {len(pairs)} (symbol, mode) candidates with {args.parallel}-way parallelism")

    rows = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futs = {pool.submit(run_one, s, m): (s, m) for s, m in pairs}
        for fut in concurrent.futures.as_completed(futs):
            try:
                row = fut.result()
            except Exception as exc:
                print(f"  [ERR] {futs[fut]}: {exc}", flush=True)
                continue
            if row is None:
                continue
            rows.append(row)
            print(
                f"  {row['symbol']:<9} {row['mode']:<15} "
                f"bt {row.get('bt_return_pct', 0):+7.2f}%  "
                f"dd {row.get('bt_max_drawdown_pct', 0):>5.1f}%  "
                f"trades {row.get('bt_trade_events', 0):>4}  "
                f"MC prof-prob {row.get('mc_profit_probability', 0):>5.1f}%",
                flush=True,
            )

    # Persist a flat CSV.
    cols = ["symbol", "mode", "sweep_score", "sweep_oos_mean_pct",
            "bt_return_pct", "bt_max_drawdown_pct", "bt_sharpe", "bt_trade_events", "bt_win_rate_pct",
            "mc_profit_probability", "mc_avg_ending", "mc_p05", "mc_p95",
            "mc_median_ending", "mc_std_dev", "mc_best", "mc_worst",
            "mc_max_drawdown_pct", "mc_sharpe"]
    out_csv = OUT_DIR / "results.csv"
    with out_csv.open("w") as f:
        f.write(",".join(cols) + "\n")
        for r in sorted(rows, key=lambda r: (r["symbol"], r["mode"])):
            f.write(",".join(str(r.get(c, "")) for c in cols) + "\n")
    print(f"\nWrote summary to {out_csv}")

    winners = sorted([r for r in rows if r.get("bt_return_pct", 0) > 0 and r.get("mc_profit_probability", 0) >= 50.0],
                     key=lambda r: -r["bt_return_pct"])
    print(f"\n=== WINNERS (positive return + MC profit-prob ≥ 50%) — {len(winners)} of {len(rows)} ===")
    for r in winners:
        print(f"  {r['symbol']:<9} {r['mode']:<15} "
              f"+{r.get('bt_return_pct', 0):.2f}%  "
              f"dd {r.get('bt_max_drawdown_pct', 0):.1f}%  "
              f"MC {r.get('mc_profit_probability', 0):.1f}%")
    return 0


if __name__ == "__main__":
    sys.exit(main())
