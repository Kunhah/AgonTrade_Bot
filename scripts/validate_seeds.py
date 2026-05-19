#!/usr/bin/env python3
"""
Validate every copy-trade seed by running its config through historical_console
and capturing both backtest and Monte Carlo metrics. Outputs:

  - /tmp/eq_seed_validation/<SEED>.json  — full HistoricalRunnerConfig used
  - /tmp/eq_seed_validation/<SEED>.txt   — raw historical_console output
  - /tmp/eq_seed_validation/results.csv  — one row per seed with metrics

Seeds are defined inline below (mirror copy_trading.rs PUBLIC_COPY_SOURCE_SEEDS).
This is the "honest go/no-go per seed" check requested after the catalog
was expanded — only 3 of the 12 catalog seeds had been directly validated
in the optimizer sweep; the other 9 were recipe extrapolations.

Usage: python3 scripts/validate_seeds.py [--parallel N]
"""
from __future__ import annotations

import argparse
import concurrent.futures
import copy
import json
import re
import subprocess
import sys
from pathlib import Path

DATA_DIR = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data"
BINARY = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/historical_console"
OUT_DIR = Path("/tmp/eq_seed_validation")

# Archetype recipes — keep in sync with copy_trading.rs.
# 1h sweep winners from the all-knobs optimizer run (smoothed-blend engine
# + asymmetric exponent caps + robustness gate). Each survived ±10%
# perturbation on every numeric param. ADX filters are soft weights now.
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

# Each seed: (name, symbol, quantity, recipe, optional overrides).
# Symbol substitution: XBTUSD (Kraken BTC) and MATICUSDT (no local data)
# both fall back to a similar symbol so the recipe gets some data to chew.
SEEDS = [
    # BTC trend-follow lineage (now: BTC mean-reversion archetype)
    ("Momentum_Relay",         "BTCUSDT", 0.01,   TREND_FOLLOW_BTC, {}),
    ("Kraken_Cross_Signal",    "BTCUSDT", 0.01,   TREND_FOLLOW_BTC, {}),  # XBTUSD ≡ BTCUSDT data-wise
    ("Polkadot_Conviction",    "DOTUSDT", 100.0,  TREND_FOLLOW_BTC, {}),
    ("Cardano_Steady_Trend",   "ADAUSDT", 1000.0, TREND_FOLLOW_BTC, {}),

    # ETH trend-follow lineage (now the ETH archetype)
    ("Mean_Reversion_Desk",    "ETHUSDT", 0.274,  ADAPTIVE_ETH, {}),
    ("Breakout_Atlas",         "SOLUSDT", 100.0,  ADAPTIVE_ETH, {}),

    # DOGE adaptive lineage
    ("Pyramid_Alpha",          "DOGEUSDT", 2550.435, MEAN_REV_DOGE, {}),
    ("Rapid_Scalp_Engine",     "BNBUSDT", 100.0, MEAN_REV_DOGE, {}),
]


def build_config(seed_name: str, symbol: str, quantity: float, recipe: dict, overrides: dict) -> dict:
    """Materialize a full HistoricalRunnerConfig matching the seed."""
    params = {**recipe, **overrides}
    ic = {
        "rsi_period": 14,
        "macd_fast": 24,
        "macd_slow": 168,
        "macd_signal": 30,
        "adx_period": 14,
        "bollinger_stddev": 2.0,
        "strategy_mode": params["strategy_mode"],
        "buying_exponent": params["buying_exponent"],
        "regime_adx_threshold": params["regime_adx_threshold"],
    }
    if params.get("adx_filter_min") is not None:
        ic["adx_filter_min"] = params["adx_filter_min"]
    if params.get("adx_filter_max") is not None:
        ic["adx_filter_max"] = params["adx_filter_max"]
    return {
        "data_dir": DATA_DIR,
        "symbol": symbol,
        "timeframe": "1h",
        "data_timeframe": "5m",
        "max_candles": 17520,
        "bot": {
            "name": seed_name,
            "broker": "binance_spot",
            "watchlist": [symbol],
            "only_best_signal": False,
            "is_minimal": False,
            "simulation_mode": True,
            "sensitivity_buy": params["sensitivity_buy"],
            "sensitivity_sell": params["sensitivity_sell"],
            "threshold": params["threshold"],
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
            "selling_exponent": params["selling_exponent"],
            "indicator_config": ic,
        },
        "backtest": {
            "initial_balance": 200000.0,
            "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
        },
        "monte_carlo": {
            "initial_balance": 200000.0,
            "iterations": 100,
            "horizon_steps": 720,
            "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
            "trades_per_step": 0.05,
        },
    }


def parse_output(stdout: str) -> dict:
    """Pull both backtest and Monte Carlo metrics from historical_console output."""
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
    if m := re.search(r"iterations=(\d+)\s+horizon_steps=(\d+)", stdout):
        out["mc_iterations"] = int(m.group(1))
        out["mc_horizon_steps"] = int(m.group(2))
    if m := re.search(r"profit probability:\s+([\-0-9.]+)%\s+\|\s+loss probability:\s+([\-0-9.]+)%", stdout):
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


def run_one(seed_name: str, symbol: str, quantity: float, recipe: dict, overrides: dict) -> dict:
    config = build_config(seed_name, symbol, quantity, recipe, overrides)
    cfg_path = OUT_DIR / f"{seed_name}.json"
    cfg_path.write_text(json.dumps(config, indent=2))
    proc = subprocess.run([BINARY, str(cfg_path)], capture_output=True, text=True, timeout=300)
    out_path = OUT_DIR / f"{seed_name}.txt"
    out_path.write_text(proc.stdout)
    metrics = parse_output(proc.stdout)
    return {"seed": seed_name, "symbol": symbol, **metrics}


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--parallel", type=int, default=4, help="Concurrent backtests (default: 4)")
    args = ap.parse_args()

    OUT_DIR.mkdir(exist_ok=True, parents=True)

    print(f"Validating {len(SEEDS)} seeds with {args.parallel}-way parallelism")
    rows = []
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.parallel) as pool:
        futs = {pool.submit(run_one, n, s, q, r, o): n for n, s, q, r, o in SEEDS}
        for fut in concurrent.futures.as_completed(futs):
            try:
                row = fut.result()
            except Exception as exc:
                print(f"  [ERR] {futs[fut]}: {exc}", flush=True)
                continue
            rows.append(row)
            np = row.get("bt_net_profit", 0)
            pct = row.get("bt_return_pct", 0)
            wr = row.get("bt_win_rate_pct", 0)
            dd = row.get("bt_max_drawdown_pct", 0)
            mc = row.get("mc_profit_probability", 0)
            print(
                f"  {row['seed']:<24} {row['symbol']:<10} "
                f"net ${np:>+10.2f} ({pct:+.2f}%)  wr {wr:>5.1f}%  dd {dd:>5.2f}%  MC profit-prob {mc:>5.1f}%",
                flush=True,
            )

    # Persist a CSV summary.
    csv_path = OUT_DIR / "results.csv"
    cols = ["seed", "symbol", "bt_net_profit", "bt_return_pct", "bt_win_rate_pct",
            "bt_max_drawdown_pct", "bt_sharpe", "bt_trade_events",
            "mc_profit_probability", "mc_avg_ending", "mc_p05", "mc_p95", "mc_max_drawdown_pct"]
    with csv_path.open("w") as f:
        f.write(",".join(cols) + "\n")
        for r in rows:
            f.write(",".join(str(r.get(c, "")) for c in cols) + "\n")
    print(f"\nWrote summary to {csv_path}")

    # Quick rollup: winners + losers by archetype.
    wins = sorted([r for r in rows if r.get("bt_net_profit", 0) > 0], key=lambda r: -r["bt_net_profit"])
    losses = sorted([r for r in rows if r.get("bt_net_profit", 0) <= 0], key=lambda r: r["bt_net_profit"])
    print("\nWINNERS:")
    for r in wins:
        print(f"  {r['seed']:<24} {r['symbol']:<10} +${r['bt_net_profit']:>10.2f} ({r['bt_return_pct']:+.2f}%)  MC profit-prob {r.get('mc_profit_probability', 0):.1f}%")
    print("\nLOSERS / break-even:")
    for r in losses:
        print(f"  {r['seed']:<24} {r['symbol']:<10} ${r['bt_net_profit']:>+11.2f} ({r['bt_return_pct']:+.2f}%)  MC profit-prob {r.get('mc_profit_probability', 0):.1f}%")
    return 0


if __name__ == "__main__":
    sys.exit(main())
