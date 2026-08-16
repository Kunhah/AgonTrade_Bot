#!/usr/bin/env python3
"""Price-only relative-value research with a strict chronological holdout.

This deliberately avoids funding, OI, liquidations, and arbitrage.  It tests:
  * BTC--ETH beta-hedged spread mean reversion; and
  * market-beta-neutral residual momentum across the stored alt universe.
  * volume-confirmed daily breakouts across the same liquid universe.

Each family selects ONE configuration using only the first 60% of observations,
then reports the untouched final 40%.  Returns include 10 bps per unit of
portfolio turnover.  This is research, not a deployment recommendation.

Run from EpochalQuant_Bot/:
  python3 scripts/price_relative_value_test.py
"""
from __future__ import annotations

import glob
import math
import os
import statistics

ROOT = "past_data"
FEE_PER_TURNOVER = 0.001
TRAIN_FRACTION = 0.60
LIQUID_UNIVERSE = [
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
    "ADAUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT", "ATOMUSDT", "DOTUSDT",
    "ETCUSDT", "FILUSDT", "NEARUSDT", "TRXUSDT", "UNIUSDT", "XLMUSDT",
]


def day_from_timestamp(raw: int) -> int:
    # Existing kline exports are either milliseconds, microseconds, or seconds.
    if raw > 1_000_000_000_000_000:
        raw //= 1_000_000
    elif raw > 1_000_000_000_000:
        raw //= 1_000
    return raw // 86_400


def load_daily(symbol: str) -> dict[int, float]:
    closes: dict[int, float] = {}
    for path in sorted(glob.glob(f"{ROOT}/{symbol}/5m/{symbol}-5m-*.csv")):
        with open(path) as source:
            for line in source:
                fields = line.strip().split(",")
                if len(fields) < 5:
                    continue
                try:
                    closes[day_from_timestamp(int(fields[0]))] = float(fields[4])
                except ValueError:
                    continue
    return closes


def load_daily_volume(symbol: str) -> dict[int, float]:
    volumes: dict[int, float] = {}
    for path in sorted(glob.glob(f"{ROOT}/{symbol}/5m/{symbol}-5m-*.csv")):
        with open(path) as source:
            for line in source:
                fields = line.strip().split(",")
                if len(fields) < 6:
                    continue
                try:
                    day = day_from_timestamp(int(fields[0]))
                    volumes[day] = volumes.get(day, 0.0) + float(fields[5])
                except ValueError:
                    continue
    return volumes


def aligned(symbols: list[str]) -> tuple[list[int], dict[str, list[float]]]:
    raw = {symbol: load_daily(symbol) for symbol in symbols}
    days = sorted(set.intersection(*(set(series) for series in raw.values())))
    return days, {symbol: [raw[symbol][day] for day in days] for symbol in symbols}


def sharpe(returns: list[float]) -> float:
    if len(returns) < 2:
        return 0.0
    deviation = statistics.pstdev(returns)
    return statistics.mean(returns) / deviation * math.sqrt(365) if deviation else 0.0


def summary(returns: list[float]) -> tuple[float, float, float]:
    equity = 1.0
    peak = 1.0
    max_drawdown = 0.0
    for ret in returns:
        equity *= 1.0 + ret
        peak = max(peak, equity)
        max_drawdown = max(max_drawdown, 1.0 - equity / peak)
    return equity - 1.0, sharpe(returns), max_drawdown


def rolling_beta(y: list[float], x: list[float], end: int, window: int) -> float:
    yr = [y[j] / y[j - 1] - 1.0 for j in range(end - window + 1, end + 1)]
    xr = [x[j] / x[j - 1] - 1.0 for j in range(end - window + 1, end + 1)]
    vx = statistics.pvariance(xr)
    return sum(a * b for a, b in zip(yr, xr)) / len(xr) / vx if vx else 1.0


def pair_returns(px: dict[str, list[float]], start: int, end: int, window: int,
                 entry_z: float, max_hold: int) -> list[float]:
    btc, eth = px["BTCUSDT"], px["ETHUSDT"]
    position = 0  # +1 long ETH / short BTC; -1 is the inverse
    held = 0
    output: list[float] = []
    for i in range(start, end):
        beta = rolling_beta(eth, btc, i - 1, window)
        spreads = [math.log(eth[j]) - beta * math.log(btc[j]) for j in range(i - window, i)]
        z = (spreads[-1] - statistics.mean(spreads)) / statistics.pstdev(spreads) if statistics.pstdev(spreads) else 0.0
        old_position = position
        if position and (position * z >= 0.0 or held >= max_hold):
            position, held = 0, 0
        if not position and abs(z) >= entry_z:
            position, held = (-1 if z > 0 else 1), 0
        # Unit gross: ETH and BTC legs have equal dollar weights.
        gross_return = position * 0.5 * ((eth[i] / eth[i - 1] - 1.0) - (btc[i] / btc[i - 1] - 1.0))
        turnover = abs(position - old_position)
        output.append(gross_return - FEE_PER_TURNOVER * turnover)
        held += bool(position)
    return output


def residual_momentum_returns(px: dict[str, list[float]], start: int, end: int,
                              beta_window: int, lookback: int, hold: int, k: int) -> list[float]:
    symbols = [symbol for symbol in px if symbol != "BTCUSDT"]
    btc = px["BTCUSDT"]
    output: list[float] = []
    i = start
    while i < end:
        scores: list[tuple[float, str]] = []
        for symbol in symbols:
            beta = rolling_beta(px[symbol], btc, i - 1, beta_window)
            asset_return = px[symbol][i - 1] / px[symbol][i - 1 - lookback] - 1.0
            market_return = btc[i - 1] / btc[i - 1 - lookback] - 1.0
            scores.append((asset_return - beta * market_return, symbol))
        scores.sort()
        longs = [symbol for _, symbol in scores[-k:]]
        shorts = [symbol for _, symbol in scores[:k]]
        # `end` is an exclusive array boundary; the final valid close is end - 1.
        finish = min(i + hold, end - 1)
        if finish <= i:
            break
        long_return = statistics.mean(px[s][finish] / px[s][i] - 1.0 for s in longs)
        short_return = statistics.mean(px[s][finish] / px[s][i] - 1.0 for s in shorts)
        # 2k legs enter and exit; dollar-neutral portfolio gross is one.
        trade_return = 0.5 * (long_return - short_return) - 2.0 * FEE_PER_TURNOVER
        per_day = (1.0 + trade_return) ** (1.0 / (finish - i)) - 1.0
        output.extend([per_day] * (finish - i))
        i = finish
    return output


def choose_pair(px: dict[str, list[float]], train_start: int, split: int) -> tuple[tuple[int, float, int], list[float]]:
    # Compact predeclared grid: enough variation to reject a fragile rule without
    # treating a large parameter sweep as evidence.
    candidates = [(w, z, h) for w in (60, 120) for z in (1.5, 2.0) for h in (10, 20)]
    scored = [(summary(pair_returns(px, train_start, split, *cfg))[1], cfg) for cfg in candidates]
    _, best = max(scored)
    return best, pair_returns(px, train_start, split, *best)


def choose_residual(px: dict[str, list[float]], train_start: int, split: int) -> tuple[tuple[int, int, int, int], list[float]]:
    candidates = [(b, lb, h, k) for b in (60,) for lb in (7, 28) for h in (7,) for k in (3, 5)]
    scored = [(summary(residual_momentum_returns(px, train_start, split, *cfg))[1], cfg) for cfg in candidates]
    _, best = max(scored)
    return best, residual_momentum_returns(px, train_start, split, *best)


def volume_breakout_returns(px: dict[str, list[float]], volume: dict[str, list[float]], start: int,
                            end: int, price_window: int, volume_multiple: float, hold: int) -> list[float]:
    """Long-only, equal-risk overlapping cohorts after a volume-confirmed high."""
    symbols = list(px)
    signals: dict[int, list[str]] = {}
    for i in range(start, end):
        signals[i] = [
            symbol for symbol in symbols
            if px[symbol][i - 1] > max(px[symbol][i - price_window - 1:i - 1])
            and volume[symbol][i - 1] > volume_multiple * statistics.mean(volume[symbol][i - 21:i - 1])
        ]
    output: list[float] = []
    for i in range(start, end):
        daily = 0.0
        for age in range(hold):
            cohort = signals.get(i - age, [])
            if cohort:
                daily += statistics.mean(px[s][i] / px[s][i - 1] - 1.0 for s in cohort) / hold
                if age == 0:
                    # Fee is round-trip cost; allocating each cohort 1/hold
                    # means that its whole cost is amortized into the entry day.
                    daily -= FEE_PER_TURNOVER / hold
        output.append(daily)
    return output


def choose_volume_breakout(px: dict[str, list[float]], volume: dict[str, list[float]], train_start: int,
                           split: int) -> tuple[tuple[int, float, int], list[float]]:
    candidates = [(window, multiple, hold) for window in (20, 60) for multiple in (1.25, 1.5, 2.0) for hold in (3, 7)]
    scored = [(summary(volume_breakout_returns(px, volume, train_start, split, *cfg))[1], cfg) for cfg in candidates]
    _, best = max(scored)
    return best, volume_breakout_returns(px, volume, train_start, split, *best)


def print_result(label: str, config: tuple, train: list[float], test: list[float]) -> None:
    tr, ts = summary(train), summary(test)
    print(f"{label}\n  selected from train only: {config}")
    print(f"  train: return {tr[0]:7.1%}, Sharpe {tr[1]:5.2f}, max DD {tr[2]:6.1%} ({len(train)} days)")
    print(f"  TEST:  return {ts[0]:7.1%}, Sharpe {ts[1]:5.2f}, max DD {ts[2]:6.1%} ({len(test)} days)")
    print("  verdict: " + ("candidate for further validation" if ts[1] >= 0.75 and ts[0] > 0 else "reject — no positive held-out edge"))


def main() -> None:
    print("Loading the fixed 18-coin liquid universe...", flush=True)
    days, px = aligned(LIQUID_UNIVERSE)
    raw_volume = {symbol: load_daily_volume(symbol) for symbol in LIQUID_UNIVERSE}
    volume = {symbol: [raw_volume[symbol][day] for day in days] for symbol in LIQUID_UNIVERSE}
    warmup = 180
    split = warmup + int((len(days) - warmup) * TRAIN_FRACTION)
    print(f"Price-only relative-value test: {len(LIQUID_UNIVERSE)} assets, {len(days)} common daily observations")
    print(f"Train through day {days[split - 1]}; untouched test begins day {days[split]}. Cost: 10 bps / turnover.\n")
    pair_cfg, pair_train = choose_pair(px, warmup, split)
    residual_cfg, residual_train = choose_residual(px, warmup, split)
    volume_cfg, volume_train = choose_volume_breakout(px, volume, warmup, split)
    print_result("BTC--ETH beta-hedged spread reversion", pair_cfg, pair_train, pair_returns(px, split, len(days), *pair_cfg))
    print()
    print_result("Alt residual momentum, BTC-beta neutral", residual_cfg, residual_train, residual_momentum_returns(px, split, len(days), *residual_cfg))
    print()
    print_result("Long-only volume-confirmed breakout", volume_cfg, volume_train, volume_breakout_returns(px, volume, split, len(days), *volume_cfg))


if __name__ == "__main__":
    main()
