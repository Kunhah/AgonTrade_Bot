#!/usr/bin/env python3
"""Render PublicCopySourceSeed Rust struct literals for regime-specialist
bots. Reads the winners.json from find_regime_specialists.py and each
winner's full historical_console output (run by validate_winners_with_hc.py).

Output: Rust struct literals to stdout — copy into copy_trading.rs.
"""
from __future__ import annotations

import json
import re
from pathlib import Path

SPECIALISTS_DIR = Path("/tmp/agon_regime_specialists")
HC_DIR = Path("/tmp/agon_regime_specialists_hc")  # historical_console outputs

# Map regime → human label + trade-toggle dict for SeedRegimeFilter.
REGIME_LABELS = {
    "bull": "Bull-Only",
    "chop": "Chop-Only",
    "bear": "Bear-Only",
}
REGIME_TOGGLES = {
    "bull": dict(trade_bull_trending=True, trade_bear_trending=False,
                 trade_choppy_low_vol=False, trade_choppy_high_vol=False),
    "chop": dict(trade_bull_trending=False, trade_bear_trending=False,
                 trade_choppy_low_vol=True, trade_choppy_high_vol=True),
    "bear": dict(trade_bull_trending=False, trade_bear_trending=True,
                 trade_choppy_low_vol=False, trade_choppy_high_vol=False),
}
SYMBOL_NAMES = {
    "BTCUSDT": "Bitcoin",  "ETHUSDT": "Ethereum",  "DOGEUSDT": "Dogecoin",
    "SOLUSDT": "Solana",   "BNBUSDT": "BNB",       "ADAUSDT": "Cardano",
    "DOTUSDT": "Polkadot",
}


def parse_hc_stats(txt: str) -> dict:
    out = {}
    if m := re.search(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)", txt):
        out["return_pct"] = float(m.group(2))
    if m := re.search(r"win rate:\s+([\-0-9.]+)%\s+\(wins=(\d+)\s+losses=(\d+)\)", txt):
        out["win_rate_pct"] = float(m.group(1))
    if m := re.search(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", txt):
        out["max_drawdown_pct"] = float(m.group(1))
        out["sharpe"] = float(m.group(2))
    if m := re.search(r"trade events:\s+(\d+)\s+total", txt):
        out["trade_events"] = int(m.group(1))
    if m := re.search(r"profit probability:\s+([\-0-9.]+)%", txt):
        out["mc_profit_probability"] = float(m.group(1))
    if m := re.search(r"average ending balance:\s+\$([\-0-9.]+)", txt):
        out["mc_avg_ending"] = float(m.group(1))
    if m := re.search(r"median ending balance:\s+\$([\-0-9.]+)", txt):
        out["mc_median_ending"] = float(m.group(1))
    if m := re.search(r"standard deviation:\s+\$([\-0-9.]+)", txt):
        out["mc_std_dev"] = float(m.group(1))
    if m := re.search(r"5th-95th percentile:\s+\$([\-0-9.]+) to \$([\-0-9.]+)", txt):
        out["mc_p05"] = float(m.group(1))
        out["mc_p95"] = float(m.group(2))
    if m := re.search(r"best/worst simulation:\s+\$([\-0-9.]+) / \$([\-0-9.]+)", txt):
        out["mc_best"] = float(m.group(1))
        out["mc_worst"] = float(m.group(2))
    if m := re.search(r"max drawdown seen:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", txt):
        out["mc_max_drawdown_pct"] = float(m.group(1))
        out["mc_sharpe"] = float(m.group(2))
    return out


def monthly_from_2y(ret_pct: float) -> float:
    return ((1.0 + ret_pct / 100.0) ** (1.0 / 24.0) - 1.0) * 100.0


def render_seed(name: str, symbol: str, regime: str, cfg_path: Path,
                hc_txt_path: Path) -> str:
    cfg = json.loads(cfg_path.read_text())
    bot = cfg["bot"]
    ic = bot["indicator_config"]
    hc_txt = hc_txt_path.read_text() if hc_txt_path.exists() else ""
    s = parse_hc_stats(hc_txt) if hc_txt else {}

    sym_human = SYMBOL_NAMES.get(symbol, symbol)
    regime_label = REGIME_LABELS[regime]
    toggles = REGIME_TOGGLES[regime]
    ret = s.get("return_pct", 0.0)
    monthly = monthly_from_2y(ret)

    adx_min = ic.get("adx_filter_min", 0.0)
    adx_max = ic.get("adx_filter_max", 0.0)

    desc = (
        f"{sym_human} {regime_label.lower()} regime specialist. Sits in cash "
        f"when the market is not in a confirmed {regime} regime (ADX-15 + 3-day hysteresis). "
        f"2y backtest (2024-04 → 2026-04): {ret:+.2f}% / {s.get('max_drawdown_pct', 0):.1f}% DD / "
        f"Sharpe {s.get('sharpe', 0):.2f}. MC 1y: {s.get('mc_profit_probability', 0):.1f}% profit probability. "
        f"Use alongside opposite-regime specialists on the same pair for low-correlation diversification."
    )

    return f"""    PublicCopySourceSeed {{
        name: "{name}",
        symbol: "{symbol}",
        broker: "binance_spot",
        description: "{desc}",
        strategy_mode: "{ic['strategy_mode']}",
        quantity: {bot['quantity']},
        ema_short_period: {bot['ema_short_period']},
        ema_long_period: {bot['ema_long_period']},
        bollinger_period: {bot['bollinger_period']},
        signal_period: {bot['signal_period']},
        tenkan_period: {bot['tenkan_period']},
        kijun_period: {bot['kijun_period']},
        senkou_span_b_period: {bot['senkou_span_b_period']},
        ema_exponent: {bot['ema_exponent']},
        bollinger_exponent: {bot['bollinger_exponent']},
        macd_exponent: {bot['macd_exponent']},
        rsi_exponent: {bot['rsi_exponent']},
        vwap_exponent: {bot['vwap_exponent']},
        ichimoku_exponent: {bot['ichimoku_exponent']},
        threshold: {bot['threshold']},
        sensitivity_buy: {bot['sensitivity_buy']},
        sensitivity_sell: {bot['sensitivity_sell']},
        buying_exponent: {ic['buying_exponent']},
        selling_exponent: {bot['selling_exponent']},
        adx_filter_min: {adx_min},
        adx_filter_max: {adx_max},
        regime_adx_threshold: {ic['regime_adx_threshold']},
        stats: BacktestStats {{
            return_pct: {ret:.4f}, monthly_return_pct: {monthly:.4f},
            max_drawdown_pct: {s.get('max_drawdown_pct', 0):.4f}, sharpe: {s.get('sharpe', 0):.4f},
            win_rate_pct: {s.get('win_rate_pct', 0):.4f}, trade_events: {s.get('trade_events', 0)},
            mc_iterations: 1000, mc_horizon_steps: 8760,
            mc_profit_probability: {s.get('mc_profit_probability', 0):.4f},
            mc_p05: {s.get('mc_p05', 0):.4f}, mc_median_ending: {s.get('mc_median_ending', 0):.4f},
            mc_avg_ending: {s.get('mc_avg_ending', 0):.4f}, mc_p95: {s.get('mc_p95', 0):.4f},
            mc_std_dev: {s.get('mc_std_dev', 0):.4f},
            mc_best: {s.get('mc_best', 0):.4f}, mc_worst: {s.get('mc_worst', 0):.4f},
            mc_max_drawdown_pct: {s.get('mc_max_drawdown_pct', 0):.4f},
            mc_sharpe: {s.get('mc_sharpe', 0):.4f},
            wf_robustness_score: 0.0, wf_verdict: "",
            wf_positive_periods: 0, wf_total_periods: 0,
        }},
        regime_filter: Some(SeedRegimeFilter {{
            hysteresis_days: 3,
            adx_trending_threshold_bp: 150,   // 15.0
            vol_high_threshold_bp: 85,        // 0.85
            classification_window_bars: 168,
            trade_bull_trending: {str(toggles['trade_bull_trending']).lower()},
            trade_bear_trending: {str(toggles['trade_bear_trending']).lower()},
            trade_choppy_low_vol: {str(toggles['trade_choppy_low_vol']).lower()},
            trade_choppy_high_vol: {str(toggles['trade_choppy_high_vol']).lower()},
        }}),
    }},"""


def main() -> int:
    winners_path = SPECIALISTS_DIR / "winners.json"
    if not winners_path.exists():
        print(f"ERROR: missing {winners_path}. Run find_regime_specialists.py first.", file=sys.stderr)
        return 1
    winners = json.loads(winners_path.read_text())
    print("// AUTOGENERATED by scripts/render_regime_specialists_rust.py")
    print("// Source: /tmp/agon_regime_specialists/winners.json")
    print("// Validation: portfolio_backtest + historical_console on the bug-fixed engine.\n")
    for w in winners:
        # base = e.g. "SOLUSDT_adaptive", regime = "bull"
        base = w["base"]; regime = w["regime"]
        cfg = SPECIALISTS_DIR / f"{base}_{regime}.json"
        hc_txt = HC_DIR / f"{base}_{regime}.txt"
        symbol = w["symbol"]
        # Display name: e.g. "Solana Adaptive — Bull-Only"
        mode = base.split("_", 1)[1].replace("_", " ").title()
        sym_human = SYMBOL_NAMES.get(symbol, symbol)
        display = f"{sym_human} {mode} — {REGIME_LABELS[regime]}"
        print(render_seed(display, symbol, regime, cfg, hc_txt))
    return 0


if __name__ == "__main__":
    import sys
    raise SystemExit(main())
