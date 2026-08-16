#!/usr/bin/env python3
"""Pick diverse winning configs from sweep CSVs.

For each (symbol, strategy_mode), groups the top-100 by ADX-window character:
  - "chop-trader"  (adx_filter_max > 0, adx_filter_min == 0)
  - "trend-trader" (adx_filter_min > 0, adx_filter_max == 0)
  - "windowed"     (both min and max > 0)
  - "all-regime"   (no ADX filter)

Picks the highest-scoring config in each bucket. Writes one validation
JSON per (symbol, mode, bucket) for downstream backtesting.

Usage: python3 scripts/pick_diverse_variants.py [SYMBOL ...]
       (defaults to all 7 symbols)
"""
from __future__ import annotations

import csv
import json
import sys
from pathlib import Path

SWEEP_DIR = Path("/tmp/gpu_search_postbugfix_2026-05-28")
OUT_DIR = Path("/tmp/eq_diverse_variants")
DATA_DIR = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data"
QUANTITIES = {
    "BTCUSDT": 0.0005, "ETHUSDT": 0.05, "DOGEUSDT": 1000.0,
    "SOLUSDT": 2.0, "BNBUSDT": 0.2, "ADAUSDT": 500.0, "DOTUSDT": 30.0,
}
STRATEGY_MODES = ("trend_follow", "mean_reversion", "adaptive")


def adx_bucket(row: dict) -> str:
    mn = float(row.get("adx_filter_min", 0))
    mx = float(row.get("adx_filter_max", 0))
    if mn > 0 and mx > 0:
        return "windowed"
    if mn > 0:
        return "trend-trader"
    if mx > 0:
        return "chop-trader"
    return "all-regime"


def best_per_bucket(rows: list[dict]) -> dict:
    """Return {bucket: best_row} for one (symbol, mode) slice."""
    out: dict[str, dict] = {}
    for row in rows:
        b = adx_bucket(row)
        cur = out.get(b)
        if cur is None or float(row["ranking_score"]) > float(cur["ranking_score"]):
            out[b] = row
    return out


def row_to_config(row: dict, symbol: str, name: str) -> dict:
    qty = QUANTITIES[symbol]
    pf = lambda k: float(row[k])
    pu = lambda k: int(row[k])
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
            "name": name, "broker": "binance_spot",
            "watchlist": [symbol], "only_best_signal": False,
            "is_minimal": False, "simulation_mode": True,
            "sensitivity_buy": pf("sensitivity_buy"),
            "sensitivity_sell": pf("sensitivity_sell"),
            "threshold": pf("threshold"),
            "quantity": qty,
            "position_sizing_mode": "fixed_quantity",
            "balance_allocation_pct": None, "risk_per_trade_pct": None,
            "stop_loss_partial": 0.0, "stop_loss_lower_half_average": 0.0,
            "stop_loss_last": 0.0, "stop_loss_trailing_start": 0.0,
            "stop_loss_trailing_end": 0.0, "take_profit_partial": 0.0,
            "take_profit_lower_half_average": 0.0, "take_profit_last": 0.0,
            "take_profit_trailing_start": 0.0, "take_profit_trailing_end": 0.0,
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
            "initial_balance": 10000.0, "broker_fee_bps": 6.0,
            "slippage_bps": 10.0,
        },
        "monte_carlo": {
            "initial_balance": 10000.0, "iterations": 1000,
            "horizon_steps": 8760, "broker_fee_bps": 6.0,
            "slippage_bps": 10.0, "trades_per_step": 0.05,
        },
    }


def main() -> int:
    symbols = sys.argv[1:] or list(QUANTITIES.keys())
    OUT_DIR.mkdir(exist_ok=True, parents=True)
    written = 0
    for symbol in symbols:
        csv_path = SWEEP_DIR / f"{symbol}.csv"
        if not csv_path.exists():
            print(f"  [skip] no sweep CSV for {symbol}", file=sys.stderr)
            continue
        with csv_path.open() as f:
            all_rows = list(csv.DictReader(f))
        for mode in STRATEGY_MODES:
            mode_rows = [r for r in all_rows if r["strategy_mode"] == mode]
            if not mode_rows:
                continue
            best = best_per_bucket(mode_rows)
            for bucket, row in best.items():
                name = f"{symbol}_{mode}_{bucket}"
                cfg = row_to_config(row, symbol, name)
                (OUT_DIR / f"{name}.json").write_text(json.dumps(cfg, indent=2))
                adx_min = float(row.get("adx_filter_min", 0))
                adx_max = float(row.get("adx_filter_max", 0))
                print(
                    f"  {symbol:<9} {mode:<15} {bucket:<13} rank={row['rank']:>3} "
                    f"adx=[{adx_min:>5.1f}, {adx_max:>5.1f}] "
                    f"ema=({row['ema_short_period']:>3},{row['ema_long_period']:>3}) "
                    f"oos_mean={float(row['oos_mean_return_pct']):>6.2f}%"
                )
                written += 1
    print(f"\nWrote {written} diverse variant configs to {OUT_DIR}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
