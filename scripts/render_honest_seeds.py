#!/usr/bin/env python3
"""
Render honest catalog seeds from aggregated sweep survivors.

For each top survivor (from aggregate_survivors.py), this:
  1. Renders a FAITHFUL historical_console config — every one of the 25 swept
     params is mapped to its real JSON field (MACD is driven by the EMA/signal
     periods, matching the kernel; we also mirror them into indicator_config so
     the config is correct whichever path the engine reads).
  2. Runs a CONTINUOUS full-history backtest + Monte Carlo. The continuous run
     is the honest tradeable picture: drawdown can span segment boundaries, so
     we RE-CHECK the DD cap on the real equity curve here, not just per-segment.
  3. Applies a final honest gate: continuous max DD <= --max-dd AND continuous
     return > 0.
  4. Emits Rust `PublicCopySourceSeed` literals (with honest stats + an
     out-of-sample description) and a markdown report.

Usage:
  python3 scripts/render_honest_seeds.py AGG_CSV [--max-dd 25] [--per-symbol 2]
      [--out-rs FILE] [--out-md FILE]
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import subprocess
import sys
from pathlib import Path

ROOT = Path("/home/kunhah/Code/AgonTrade/AgonTrade_Bot")
DATA_DIR = ROOT / "past_data"
HC = ROOT / "target-local" / "release" / "historical_console"
WORK = Path("/tmp/agon_render_seeds")


def f(r, k):
    return float(r[k])


def i(r, k):
    return int(float(r[k]))


def build_config(symbol: str, qty: float, r: dict) -> dict:
    """Faithful HistoricalRunnerConfig for one swept survivor row."""
    ema_short, ema_long, sig = i(r, "ema_short_period"), i(r, "ema_long_period"), i(r, "signal_period")
    ic = {
        "rsi_period": 14,
        # MACD = EMA(short)/EMA(long), signal over signal_period (see kernel).
        "macd_fast": ema_short,
        "macd_slow": ema_long,
        "macd_signal": sig,
        "adx_period": i(r, "adx_period"),
        "bollinger_stddev": 2.0,
        "strategy_mode": r["strategy_mode"],
        "buying_exponent": f(r, "buying_exponent"),
        "regime_adx_threshold": f(r, "regime_adx_threshold"),
        "donchian_period": i(r, "donchian_period"),
    }
    if f(r, "adx_filter_min") > 0.0:
        ic["adx_filter_min"] = f(r, "adx_filter_min")
    if f(r, "adx_filter_max") > 0.0:
        ic["adx_filter_max"] = f(r, "adx_filter_max")
    return {
        "data_dir": str(DATA_DIR),
        "symbol": symbol,
        "timeframe": "1h",
        "data_timeframe": "5m",
        "max_candles": 40000,  # cover the full ~4.25y history
        "bot": {
            "name": f"{symbol}_honest",
            "broker": "binance_spot",
            "watchlist": [symbol],
            "only_best_signal": False,
            "is_minimal": False,
            "simulation_mode": True,
            "sensitivity_buy": f(r, "sensitivity_buy"),
            "sensitivity_sell": f(r, "sensitivity_sell"),
            "threshold": f(r, "threshold"),
            "quantity": qty,
            "position_sizing_mode": "fixed_quantity",
            "balance_allocation_pct": None,
            "risk_per_trade_pct": None,
            "stop_loss_partial": 0.0, "stop_loss_lower_half_average": 0.0,
            "stop_loss_last": 0.0, "stop_loss_trailing_start": 0.0,
            "stop_loss_trailing_end": 0.0,
            "take_profit_partial": 0.0, "take_profit_lower_half_average": 0.0,
            "take_profit_last": 0.0, "take_profit_trailing_start": 0.0,
            "take_profit_trailing_end": 0.0,
            "ema_short_period": ema_short,
            "ema_long_period": ema_long,
            "bollinger_period": i(r, "bollinger_period"),
            "signal_period": sig,
            "tenkan_period": i(r, "tenkan_period"),
            "kijun_period": i(r, "kijun_period"),
            "senkou_span_b_period": i(r, "senkou_span_b_period"),
            "chikou_span_period": 60,
            "ema_exponent": f(r, "ema_exponent"),
            "bollinger_exponent": f(r, "bollinger_exponent"),
            "macd_exponent": f(r, "macd_exponent"),
            "rsi_exponent": f(r, "rsi_exponent"),
            "vwap_exponent": f(r, "vwap_exponent"),
            "ichimoku_exponent": f(r, "ichimoku_exponent"),
            "selling_exponent": f(r, "selling_exponent"),
            "indicator_config": ic,
        },
        "backtest": {"initial_balance": 10000.0, "broker_fee_bps": 6.0, "slippage_bps": 10.0},
        "monte_carlo": {
            "initial_balance": 10000.0, "iterations": 1000, "horizon_steps": 8760,
            "broker_fee_bps": 6.0, "slippage_bps": 10.0, "trades_per_step": 0.05,
        },
    }


def parse_hc(stdout: str) -> dict:
    out = {}
    if m := re.search(r"net profit/loss:\s+\$([\-0-9.]+)\s+\(([\-+0-9.]+)%\)", stdout):
        out["return_pct"] = float(m.group(2))
    if m := re.search(r"win rate:\s+([\-0-9.]+)%\s+\(wins=(\d+)\s+losses=(\d+)\)", stdout):
        out["win_rate_pct"] = float(m.group(1))
    if m := re.search(r"max drawdown:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", stdout):
        out["max_drawdown_pct"] = float(m.group(1)); out["sharpe"] = float(m.group(2))
    if m := re.search(r"trade events:\s+(\d+)\s+total", stdout):
        out["trade_events"] = int(m.group(1))
    if m := re.search(r"profit probability:\s+([\-0-9.]+)%", stdout):
        out["mc_profit_probability"] = float(m.group(1))
    if m := re.search(r"average ending balance:\s+\$([\-0-9.]+)", stdout):
        out["mc_avg_ending"] = float(m.group(1))
    if m := re.search(r"median ending balance:\s+\$([\-0-9.]+)", stdout):
        out["mc_median_ending"] = float(m.group(1))
    if m := re.search(r"standard deviation:\s+\$([\-0-9.]+)", stdout):
        out["mc_std_dev"] = float(m.group(1))
    if m := re.search(r"5th-95th percentile:\s+\$([\-0-9.]+) to \$([\-0-9.]+)", stdout):
        out["mc_p05"] = float(m.group(1)); out["mc_p95"] = float(m.group(2))
    if m := re.search(r"best/worst simulation:\s+\$([\-0-9.]+) / \$([\-0-9.]+)", stdout):
        out["mc_best"] = float(m.group(1)); out["mc_worst"] = float(m.group(2))
    if m := re.search(r"max drawdown seen:\s+([\-0-9.]+)%\s+\|\s+sharpe ratio:\s+([\-0-9.]+)", stdout):
        out["mc_max_drawdown_pct"] = float(m.group(1)); out["mc_sharpe"] = float(m.group(2))
    return out


# quantities mirror honest_seed_search.py
QTY = {"BTCUSDT": 0.0005, "ETHUSDT": 0.05, "SOLUSDT": 2.0, "BNBUSDT": 0.2,
       "ADAUSDT": 500.0, "DOGEUSDT": 1000.0, "DOTUSDT": 30.0,
       "XRPUSDT": 200.0, "AVAXUSDT": 33.0, "LINKUSDT": 34.0, "LTCUSDT": 6.0,
       "ATAUSDT": 35000.0}


def verdict(score: float) -> str:
    if score >= 65: return "ROBUST"
    if score >= 35: return "MARGINAL"
    return "FRAGILE"


def rust_seed(name: str, symbol: str, r: dict, hc: dict) -> str:
    monthly = ((1 + hc["return_pct"] / 100.0) ** (1 / 51.0) - 1) * 100.0  # ~51 months of history
    hold_pos = i(r, "holdout_positive"); hold_tot = i(r, "holdout_total")
    desc = (
        f"{r['strategy_mode'].replace('_', ' ').title()} on {symbol}, selected by out-of-sample "
        f"walk-forward — the optimizer never saw the last {hold_tot} segments (~17mo). "
        f"Holdout: {hold_pos}/{hold_tot} segments positive, avg {f(r,'holdout_mean_return_pct'):+.1f}%/seg, "
        f"alpha vs buy-and-hold {f(r,'holdout_alpha_pct'):+.1f}%. "
        f"Full {('~4.25y')} backtest: {hc['return_pct']:+.2f}% / {hc['max_drawdown_pct']:.1f}% max DD / "
        f"Sharpe {hc.get('sharpe',0):.2f}. MC 1y: {hc.get('mc_profit_probability',0):.1f}% profit probability."
    )
    holdrob = f(r, "holdout_robustness")
    return f"""    PublicCopySourceSeed {{
        name: "{name}",
        symbol: "{symbol}",
        broker: "binance_spot",
        description: "{desc}",
        strategy_mode: "{r['strategy_mode']}",
        quantity: {f(r,'_qty')},
        ema_short_period: {i(r,'ema_short_period')},
        ema_long_period: {i(r,'ema_long_period')},
        bollinger_period: {i(r,'bollinger_period')},
        signal_period: {i(r,'signal_period')},
        tenkan_period: {i(r,'tenkan_period')},
        kijun_period: {i(r,'kijun_period')},
        senkou_span_b_period: {i(r,'senkou_span_b_period')},
        ema_exponent: {f(r,'ema_exponent')},
        bollinger_exponent: {f(r,'bollinger_exponent')},
        macd_exponent: {f(r,'macd_exponent')},
        rsi_exponent: {f(r,'rsi_exponent')},
        vwap_exponent: {f(r,'vwap_exponent')},
        ichimoku_exponent: {f(r,'ichimoku_exponent')},
        threshold: {f(r,'threshold')},
        sensitivity_buy: {f(r,'sensitivity_buy')},
        sensitivity_sell: {f(r,'sensitivity_sell')},
        buying_exponent: {f(r,'buying_exponent')},
        selling_exponent: {f(r,'selling_exponent')},
        adx_filter_min: {f(r,'adx_filter_min')},
        adx_filter_max: {f(r,'adx_filter_max')},
        regime_adx_threshold: {f(r,'regime_adx_threshold')},
        stats: BacktestStats {{
            return_pct: {hc['return_pct']:.2f},
            monthly_return_pct: {monthly:.2f},
            max_drawdown_pct: {hc['max_drawdown_pct']:.2f},
            sharpe: {hc.get('sharpe',0):.2f},
            win_rate_pct: {hc.get('win_rate_pct',0):.2f},
            trade_events: {hc.get('trade_events',0)},
            mc_iterations: 1000,
            mc_horizon_steps: 8760,
            mc_profit_probability: {hc.get('mc_profit_probability',0):.1f},
            mc_p05: {hc.get('mc_p05',0):.2f},
            mc_median_ending: {hc.get('mc_median_ending',0):.2f},
            mc_avg_ending: {hc.get('mc_avg_ending',0):.2f},
            mc_p95: {hc.get('mc_p95',0):.2f},
            mc_std_dev: {hc.get('mc_std_dev',0):.2f},
            mc_best: {hc.get('mc_best',0):.2f},
            mc_worst: {hc.get('mc_worst',0):.2f},
            mc_max_drawdown_pct: {hc.get('mc_max_drawdown_pct',0):.2f},
            mc_sharpe: {hc.get('mc_sharpe',0):.2f},
            wf_robustness_score: {holdrob:.1f},
            wf_verdict: "{verdict(holdrob)}",
            wf_positive_periods: {hold_pos},
            wf_total_periods: {hold_tot},
        }},
        regime_filter: None,
    }},"""


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("agg_csv")
    ap.add_argument("--max-dd", type=float, default=25.0)
    ap.add_argument("--min-mc", type=float, default=0.0,
                    help="min forward MC profit-probability %% to qualify (catalog bar is 50)")
    ap.add_argument("--min-sharpe", type=float, default=0.0,
                    help="min continuous-backtest Sharpe (risk-adjusted bar; relaxes MC)")
    ap.add_argument("--per-symbol", type=int, default=2, help="candidates evaluated per symbol")
    ap.add_argument("--keep", type=int, default=3, help="final seeds kept per symbol (by Sharpe)")
    ap.add_argument("--out-rs", default="/tmp/agon_render_seeds/honest_seeds.rs")
    ap.add_argument("--out-md", default="/tmp/agon_render_seeds/honest_seeds_report.md")
    args = ap.parse_args()

    WORK.mkdir(parents=True, exist_ok=True)
    rows = list(csv.DictReader(open(args.agg_csv)))
    # group by symbol, preserve aggregator rank order
    by_sym: dict[str, list[dict]] = {}
    for r in rows:
        by_sym.setdefault(r["symbol"], []).append(r)

    seeds_rs, report = [], []
    report.append("# Honest catalog seeds — out-of-sample validated\n")
    report.append(f"\nGates: continuous-backtest max DD <= {args.max_dd}%, continuous return > 0, "
                  f"forward MC profit-prob >= {args.min_mc}%, holdout alpha > 0. "
                  f"Up to {args.keep} kept per symbol, ranked by continuous Sharpe.\n")
    for symbol in sorted(by_sym):
        qty = QTY.get(symbol, 1.0)
        report.append(f"\n## {symbol}\n")
        candidates = []  # (sharpe, r, hc)
        for r in by_sym[symbol][:args.per_symbol]:
            cfg = build_config(symbol, qty, r)
            cfg_path = WORK / f"{symbol}_{r['rank']}.json"
            cfg_path.write_text(json.dumps(cfg, indent=2))
            proc = subprocess.run([str(HC), str(cfg_path)], capture_output=True, text=True, timeout=300)
            hc = parse_hc(proc.stdout)
            (WORK / f"{symbol}_{r['rank']}.txt").write_text(proc.stdout)
            if "return_pct" not in hc or "max_drawdown_pct" not in hc:
                report.append(f"- rank {r['rank']}: historical_console parse failed, skipped\n")
                continue
            mc = hc.get("mc_profit_probability", 0.0)
            cont_ok = (hc["max_drawdown_pct"] <= args.max_dd and hc["return_pct"] > 0
                       and mc >= args.min_mc and hc.get("sharpe", 0.0) >= args.min_sharpe)
            tag = "QUALIFIES" if cont_ok else "below-bar"
            report.append(
                f"- rank {r['rank']} [{tag}] {r['strategy_mode']}: "
                f"continuous {hc['return_pct']:+.2f}% / DD {hc['max_drawdown_pct']:.1f}% / "
                f"Sharpe {hc.get('sharpe',0):.2f} / trades {hc.get('trade_events',0)} / "
                f"MC {mc:.0f}% | holdout {i(r,'holdout_positive')}/{i(r,'holdout_total')} pos, "
                f"alpha {f(r,'holdout_alpha_pct'):+.1f}%\n"
            )
            if cont_ok:
                candidates.append((hc.get("sharpe", 0.0), r, hc))
        candidates.sort(key=lambda t: t[0], reverse=True)
        kept = candidates[:args.keep]
        for n, (_, r, hc) in enumerate(kept, 1):
            r["_qty"] = qty
            name = f"{symbol[:-4]} {r['strategy_mode'].replace('_',' ').title()} {n}"
            seeds_rs.append(rust_seed(name, symbol, r, hc))
        if not kept:
            report.append(f"- **No seed clears the bar for {symbol} — excluded from catalog.**\n")
        else:
            report.append(f"- → kept {len(kept)} seed(s) for {symbol}\n")

    Path(args.out_rs).write_text(
        f"// Auto-generated by render_honest_seeds.py from {args.agg_csv}\n"
        f"// {len(seeds_rs)} seeds survive out-of-sample + continuous-DD<= {args.max_dd}% gates.\n"
        f"const PUBLIC_COPY_SOURCE_SEEDS: [PublicCopySourceSeed; {len(seeds_rs)}] = [\n"
        + "\n".join(seeds_rs) + "\n];\n"
    )
    Path(args.out_md).write_text("".join(report))
    print(f"Rendered {len(seeds_rs)} honest seeds → {args.out_rs}")
    print(f"Report → {args.out_md}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
