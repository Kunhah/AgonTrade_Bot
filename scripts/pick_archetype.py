#!/usr/bin/env python3
"""
Meta-strategy picker. For a given symbol, runs all three sweep-validated
archetypes (BTC trend-follow, ETH adaptive, DOGE mean-reversion) through
historical_console and reports which archetype performs best.

This is the per-symbol equivalent of the seed-validation step: rather than
assuming a recipe transfers across symbols (which the validation showed is
false for ~50% of attempts), we test all three recipes on the actual
symbol's 2024 path and let the data decide.

Output:
  - Prints a ranked table per symbol
  - Writes /tmp/eq_archetype_pick/<SYMBOL>_<ARCHETYPE>.json (the config)
  - Writes /tmp/eq_archetype_pick/<SYMBOL>_winner.json (the best config)
  - Writes /tmp/eq_archetype_pick/<SYMBOL>_summary.json (metrics + winner)

Usage:
    python3 scripts/pick_archetype.py SYMBOL [SYMBOL ...]
    python3 scripts/pick_archetype.py --all     # tests every symbol with local data
"""
from __future__ import annotations

import argparse
import concurrent.futures
import json
import re
import subprocess
import sys
from pathlib import Path

DATA_DIR = Path("/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data")
BINARY = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/historical_console"
OUT_DIR = Path("/tmp/eq_archetype_pick")

# Archetype recipes — mirror copy_trading.rs constants.
ARCHETYPES = {
    "trend_follow_BTC": {
        "strategy_mode": "trend_follow",
        "threshold": 0.40,
        "buying_exponent": 7.62,
        "adx_filter_min": 20.0,
        "regime_adx_threshold": 25.0,
        "sensitivity_buy": 0.66,
        "sensitivity_sell": 1.67,
        "selling_exponent": 4.32,
    },
    "adaptive_ETH": {
        "strategy_mode": "adaptive",
        "threshold": 0.40,
        "buying_exponent": 1.09,
        "adx_filter_min": None,
        "regime_adx_threshold": 15.0,
        "sensitivity_buy": 1.00,
        "sensitivity_sell": 0.95,
        "selling_exponent": 3.82,
    },
    "mean_reversion_DOGE": {
        "strategy_mode": "mean_reversion",
        "threshold": 0.40,
        "buying_exponent": 7.45,
        "adx_filter_min": 15.0,
        "regime_adx_threshold": 20.0,
        "sensitivity_buy": 1.65,
        "sensitivity_sell": 2.50,
        "selling_exponent": 2.67,
    },
}

# Per-symbol default lot size keyed off the dollar-notional scale we used
# in the optimizer ($600-$800 per lot). Missing symbols default to 1.0.
QUANTITIES = {
    "BTCUSDT": 0.01, "ETHUSDT": 0.274, "DOGEUSDT": 2550.435,
    "SOLUSDT": 100.0, "AVAXUSDT": 50.0, "LINKUSDT": 100.0,
    "ADAUSDT": 1000.0, "XRPUSDT": 500.0, "BNBUSDT": 100.0,
    "DOTUSDT": 100.0, "LTCUSDT": 5.0, "ATAUSDT": 1000.0,
}


def build_config(symbol: str, archetype: str, recipe: dict, max_candles: int = 105000) -> dict:
    quantity = QUANTITIES.get(symbol, 1.0)
    ic = {
        "rsi_period": 14,
        "macd_fast": 128,
        "macd_slow": 500,
        "macd_signal": 100,
        "adx_period": 14,
        "bollinger_stddev": 2.0,
        "strategy_mode": recipe["strategy_mode"],
        "buying_exponent": recipe["buying_exponent"],
        "regime_adx_threshold": recipe["regime_adx_threshold"],
    }
    if recipe.get("adx_filter_min") is not None:
        ic["adx_filter_min"] = recipe["adx_filter_min"]
    return {
        "data_dir": str(DATA_DIR),
        "symbol": symbol,
        "timeframe": "5m",
        "max_candles": max_candles,
        "bot": {
            "name": f"{symbol}_{archetype}",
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
            "ema_short_period": 128,
            "ema_long_period": 500,
            "bollinger_period": 125,
            "signal_period": 100,
            "tenkan_period": 65,
            "kijun_period": 140,
            "senkou_span_b_period": 280,
            "chikou_span_period": 140,
            "ema_exponent": 1.5,
            "bollinger_exponent": 1.15,
            "macd_exponent": 1.25,
            "rsi_exponent": 1.15,
            "vwap_exponent": 1.2,
            "ichimoku_exponent": 1.2,
            "selling_exponent": recipe["selling_exponent"],
            "indicator_config": ic,
        },
        "backtest": {"initial_balance": 200000.0, "broker_fee_bps": 0.0, "slippage_bps": 0.0},
        "monte_carlo": {
            "initial_balance": 200000.0, "iterations": 100, "horizon_steps": 288,
            "broker_fee_bps": 0.0, "slippage_bps": 0.0, "trades_per_step": 0.15,
        },
    }


PATTERNS = {
    "net_profit": re.compile(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)"),
    "win_rate": re.compile(r"win rate:\s+([\-0-9.]+)%"),
    "dd_sharpe": re.compile(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)"),
    "trades": re.compile(r"trade events:\s+(\d+)\s+total"),
    "mc_prob": re.compile(r"profit probability:\s+([\-0-9.]+)%"),
}


def parse_metrics(stdout: str) -> dict:
    out: dict = {}
    if m := PATTERNS["net_profit"].search(stdout):
        out["net_profit"] = float(m.group(1))
        out["return_pct"] = float(m.group(2))
    if m := PATTERNS["win_rate"].search(stdout):
        out["win_rate_pct"] = float(m.group(1))
    if m := PATTERNS["dd_sharpe"].search(stdout):
        out["max_drawdown_pct"] = float(m.group(1))
        out["sharpe_ratio"] = float(m.group(2))
    if m := PATTERNS["trades"].search(stdout):
        out["trade_events"] = int(m.group(1))
    if m := PATTERNS["mc_prob"].search(stdout):
        out["mc_profit_probability"] = float(m.group(1))
    return out


def run_archetype(symbol: str, archetype: str, recipe: dict) -> tuple[str, str, dict, dict]:
    config = build_config(symbol, archetype, recipe)
    cfg_path = OUT_DIR / f"{symbol}_{archetype}.json"
    cfg_path.write_text(json.dumps(config, indent=2))
    proc = subprocess.run([BINARY, str(cfg_path)], capture_output=True, text=True, timeout=300)
    metrics = parse_metrics(proc.stdout)
    return symbol, archetype, config, metrics


def evaluate_symbol(symbol: str) -> dict:
    """Run all 3 archetypes on `symbol`, return ranked summary + winner config."""
    OUT_DIR.mkdir(exist_ok=True, parents=True)
    print(f"\n=== {symbol} ===", flush=True)
    results: list[tuple[str, dict, dict]] = []
    for archetype, recipe in ARCHETYPES.items():
        _, arche_name, config, metrics = run_archetype(symbol, archetype, recipe)
        results.append((arche_name, config, metrics))
        np = metrics.get("net_profit", 0)
        pct = metrics.get("return_pct", 0)
        wr = metrics.get("win_rate_pct", 0)
        dd = metrics.get("max_drawdown_pct", 0)
        mc = metrics.get("mc_profit_probability", 0)
        print(
            f"  {arche_name:<22} net=${np:>+11.2f} ({pct:+6.2f}%)  "
            f"wr={wr:>5.1f}%  dd={dd:>5.2f}%  MC-pp={mc:>5.1f}%",
            flush=True,
        )

    # Rank by net profit. (Could weight by Sharpe / MC profit-prob later.)
    results.sort(key=lambda r: -r[2].get("net_profit", float("-inf")))
    winner_name, winner_config, winner_metrics = results[0]
    runner_name, _, runner_metrics = results[1]
    print(
        f"  → winner: {winner_name} (+${winner_metrics.get('net_profit', 0):,.2f}, "
        f"runner-up: {runner_name} +${runner_metrics.get('net_profit', 0):,.2f})",
        flush=True,
    )

    # Persist outputs.
    (OUT_DIR / f"{symbol}_winner.json").write_text(json.dumps(winner_config, indent=2))
    summary = {
        "symbol": symbol,
        "winner": winner_name,
        "ranked": [
            {"archetype": name, "metrics": metrics} for name, _, metrics in results
        ],
    }
    (OUT_DIR / f"{symbol}_summary.json").write_text(json.dumps(summary, indent=2))
    return summary


def discover_local_symbols() -> list[str]:
    return sorted(
        d.name for d in DATA_DIR.iterdir()
        if d.is_dir() and (d / "5m").exists()
    )


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("symbols", nargs="*", help="Symbols to evaluate (e.g. BTCUSDT)")
    ap.add_argument("--all", action="store_true", help="Evaluate every symbol with local 5m data")
    ap.add_argument("--parallel", type=int, default=3, help="Concurrent backtests (default: 3)")
    args = ap.parse_args()

    if args.all:
        symbols = discover_local_symbols()
    elif args.symbols:
        symbols = args.symbols
    else:
        ap.error("provide one or more symbols, or --all")

    print(f"Evaluating archetypes for {len(symbols)} symbol(s): {', '.join(symbols)}")
    summaries: list[dict] = []
    for sym in symbols:
        summaries.append(evaluate_symbol(sym))

    # Cross-symbol summary.
    print("\n=== WINNERS BY SYMBOL ===")
    for s in summaries:
        winner = s["winner"]
        winner_m = s["ranked"][0]["metrics"]
        np = winner_m.get("net_profit", 0)
        pct = winner_m.get("return_pct", 0)
        print(f"  {s['symbol']:<10} → {winner:<22} +${np:>+11.2f} ({pct:+6.2f}%)")

    print(f"\nConfig + summary JSONs in {OUT_DIR}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
