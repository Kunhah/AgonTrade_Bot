#!/usr/bin/env python3
"""Retrospective check of the catalog's MA400/vol70 Drawdown Shield.

Uses local 5m Binance files, sampled to hourly closes. Decisions at the end
of each hour affect the next hour; exposure is sized only on entry, as in
the live gate. Five contiguous folds are reported against buy and hold on the
same dates. This is a replication check, not an untouched future holdout.
"""

import math
import statistics

from venue_cost_check import load_symbol

SYMBOLS = (
    "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "DOGEUSDT",
    "ADAUSDT", "AVAXUSDT", "LINKUSDT", "DOTUSDT", "LTCUSDT", "TRXUSDT",
    "ATOMUSDT", "NEARUSDT", "UNIUSDT", "FILUSDT", "ETCUSDT", "XLMUSDT",
)
FEE_BPS_PER_LEG = 15.0


def measure(equity, start, end):
    first = equity[start]
    peak = first
    drawdown = 0.0
    for value in equity[start:end]:
        peak = max(peak, value)
        drawdown = max(drawdown, 1.0 - value / peak)
    return equity[end - 1] / first - 1.0, drawdown


def evaluate(symbol):
    _, hourly, _ = load_symbol(symbol)
    hours = sorted(hourly)
    close = [hourly[h] for h in hours]
    if len(close) < 400 + 365 * 24:
        return None
    log_returns = [0.0] + [math.log(close[i] / close[i - 1]) for i in range(1, len(close))]
    prefix = [0.0]
    for value in close:
        prefix.append(prefix[-1] + value)
    cash, units = 1.0, 0.0
    shield_equity = [1.0] * len(close)
    hold_equity = [1.0] * len(close)
    fee = FEE_BPS_PER_LEG / 10_000
    for h in range(400, len(close)):
        price = close[h]
        ma = (prefix[h + 1] - prefix[h + 1 - 400]) / 400
        if price > ma and units == 0.0:
            vol = statistics.stdev(log_returns[h - 167:h + 1]) * math.sqrt(8760)
            weight = min(1.0, max(0.01, 0.70 / vol)) if vol > 0 else 0.70
            spend = cash * weight
            units = spend / (price * (1.0 + fee))
            cash -= spend
        elif price <= ma and units > 0.0:
            cash += units * price * (1.0 - fee)
            units = 0.0
        shield_equity[h] = cash + units * price
        hold_equity[h] = price / close[400]
    n = len(close)
    fold = (n - 400) // 5
    bounds = [(400 + k * fold, 400 + (k + 1) * fold if k < 4 else n) for k in range(5)]
    folds = [(measure(shield_equity, a, b), measure(hold_equity, a, b)) for a, b in bounds]
    full, hold = measure(shield_equity, 400, n), measure(hold_equity, 400, n)
    return symbol, hours[400], hours[-1], full, hold, folds


if __name__ == "__main__":
    rows = [row for symbol in SYMBOLS if (row := evaluate(symbol)) is not None]
    cut = sum(r[3][1] < r[4][1] for r in rows)
    fold_cut = sum(s[1] < b[1] for r in rows for s, b in r[5])
    print("symbol    shield return/DD    hold return/DD    DD-cut folds")
    for symbol, _, _, shield, hold, folds in rows:
        print(f"{symbol:9} {shield[0]*100:+7.1f}%/{shield[1]*100:5.1f}%"
              f"    {hold[0]*100:+7.1f}%/{hold[1]*100:5.1f}%"
              f"       {sum(s[1] < b[1] for s, b in folds)}/5")
    print(f"Assets with lower full-path drawdown: {cut}/{len(rows)}")
    print(f"Folds with lower drawdown: {fold_cut}/{len(rows)*5}")
    print("Retrospective replication only; data ends by 2026-07 and was available to earlier studies.")
