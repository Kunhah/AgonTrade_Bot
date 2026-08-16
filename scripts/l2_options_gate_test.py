#!/usr/bin/env python3
"""Locked forward test for flow-confirmed BTC continuation.

This is deliberately a *research gate*, not an execution bot.  It needs 90
complete UTC days of both live L2 features and Deribit option-surface snapshots.
The rule and costs are fixed before that history exists:

* enter only every five minutes, after the minute has closed;
* long when OFI >= .20 and top-book imbalance >= .55; short when both are
  bearish (OFI <= -.20, imbalance <= .45);
* require a tight book (spread <= 5 bps) and a calm option regime: DVOL below
  its causal trailing 30-day 75th percentile and put/call skew above its 25th;
* enter at the next minute's mid, exit five minutes later, net of 15 bps RT.

Every gap-related guard below is deliberately one-directional: it can only
*remove* trades or *reject* days, never admit more. Collection outages must not
be able to manufacture an edge.

The chronological 60/40 split is reporting-only: no parameters are selected.
Usage: python3 scripts/l2_options_gate_test.py [--data-dir past_data]
"""
from __future__ import annotations

import argparse
import bisect
import csv
import glob
import math
import os
import statistics

MIN_COMPLETE_DAYS = 90
DAY_MS = 86_400_000
MINUTE_MS = 60_000
HOLD_MINUTES = 5
# Binance USDT-perp taker fees are ~10 bps round trip on their own, and filling
# at mid while admitting spreads up to 5 bps ignores the crossing cost. Set to
# 15 bps before any data existed; raising it can only make the gate harder.
ROUND_TRIP_COST = 0.0015
# A UTC day only counts once it is ~83% covered, so a day holding a handful of
# rows after an outage cannot be mistaken for a collected day.
MIN_L2_ROWS_PER_DAY = 1_200  # of 1440 minutes
MIN_SURFACE_ROWS_PER_DAY = 240  # of 288 five-minute snapshots
# A regime decision older than this is treated as unknown rather than carried
# forward: a dead option collector must not silently license hours of trades.
MAX_REGIME_STALENESS_MS = 60 * 60 * 1000


def f(value: str) -> float | None:
    try:
        return float(value)
    except (TypeError, ValueError):
        return None


def l2_rows(data_dir: str) -> list[dict[str, float]]:
    rows = []
    paths = sorted(glob.glob(os.path.join(data_dir, "BTCUSDT", "microstructure", "BTCUSDT-l2feat-*.csv")))
    for path in paths:
        with open(path, newline="") as source:
            for row in csv.DictReader(source):
                values = {key: f(row.get(key, "")) for key in ("minute_ms", "mid", "spread_bps", "top_imbalance", "ofi")}
                if all(value is not None and math.isfinite(value) for value in values.values()):
                    rows.append(values)  # type: ignore[arg-type]
    return sorted(rows, key=lambda row: row["minute_ms"])


def surface_rows(data_dir: str) -> list[dict[str, float]]:
    path = os.path.join(data_dir, "BTCUSDT", "options_surface", "BTC-deribit-surface.csv")
    if not os.path.exists(path):
        return []
    rows = []
    with open(path, newline="") as source:
        for row in csv.DictReader(source):
            values = {key: f(row.get(key, "")) for key in ("time_ms", "dvol_pct", "put_call_skew_pct")}
            if all(value is not None and math.isfinite(value) for value in values.values()):
                rows.append(values)  # type: ignore[arg-type]
    return sorted(rows, key=lambda row: row["time_ms"])


def complete_days(rows: list[dict[str, float]], time_key: str, min_rows: int) -> int:
    """Count past UTC days that are actually *covered*, not merely present.

    A day that produced one row during an outage is not a collected day, so the
    day only counts once it carries `min_rows` usable rows.
    """
    if not rows:
        return 0
    today = max(row[time_key] for row in rows) // DAY_MS
    per_day: dict[int, int] = {}
    for row in rows:
        day = int(row[time_key] // DAY_MS)
        if day < today:
            per_day[day] = per_day.get(day, 0) + 1
    return sum(1 for count in per_day.values() if count >= min_rows)


def percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[round((len(ordered) - 1) * q)]


def option_regimes(surface: list[dict[str, float]]) -> dict[int, bool]:
    """Map each snapshot timestamp to its causal 30-day calm-regime decision.

    `surface` is sorted, so the trailing window is a contiguous slice and can be
    located by bisection instead of rescanning every earlier point.
    """
    output: dict[int, bool] = {}
    window_ms = 30 * DAY_MS
    times = [point["time_ms"] for point in surface]
    for i, point in enumerate(surface):
        start = bisect.bisect_left(times, point["time_ms"] - window_ms, 0, i)
        history = surface[start:i]
        if len(history) < 500:  # roughly two days at a five-minute cadence is not enough
            continue
        dvols = [p["dvol_pct"] for p in history]
        skews = [p["put_call_skew_pct"] for p in history]
        output[int(point["time_ms"])] = (
            point["dvol_pct"] <= percentile(dvols, 0.75)
            and point["put_call_skew_pct"] >= percentile(skews, 0.25)
        )
    return output


def latest_regime(times: list[int], regimes: dict[int, bool], time_ms: float) -> bool:
    """The most recent regime decision at or before `time_ms`, if it is fresh.

    A stale decision is not carried forward: if the option collector stopped,
    the regime is unknown and the filter blocks rather than assuming calm.
    """
    position = bisect.bisect_right(times, int(time_ms))
    if position == 0:
        return False
    latest = times[position - 1]
    if time_ms - latest > MAX_REGIME_STALENESS_MS:
        return False
    return regimes[latest]


def simulate(l2: list[dict[str, float]], regimes: dict[int, bool]) -> list[float]:
    returns = []
    regime_times = sorted(regimes)
    for i in range(1, len(l2) - HOLD_MINUTES - 1, HOLD_MINUTES):
        signal = l2[i]
        # Rows are per-minute but a collection outage leaves holes, so the hold
        # must be verified in TIME. Stepping by index alone would silently turn
        # "exit five minutes later" into a multi-hour position across a gap.
        entry_row, exit_row = l2[i + 1], l2[i + 1 + HOLD_MINUTES]
        if entry_row["minute_ms"] != signal["minute_ms"] + MINUTE_MS:
            continue
        if exit_row["minute_ms"] != entry_row["minute_ms"] + HOLD_MINUTES * MINUTE_MS:
            continue
        if signal["spread_bps"] > 5.0 or not latest_regime(regime_times, regimes, signal["minute_ms"]):
            continue
        direction = 1 if signal["ofi"] >= 0.20 and signal["top_imbalance"] >= 0.55 else -1 if signal["ofi"] <= -0.20 and signal["top_imbalance"] <= 0.45 else 0
        if not direction:
            continue
        returns.append(direction * (exit_row["mid"] / entry_row["mid"] - 1.0) - ROUND_TRIP_COST)
    return returns


def report(label: str, values: list[float]) -> None:
    if not values:
        print(f"{label}: no trades")
        return
    mean = statistics.mean(values)
    sd = statistics.pstdev(values)
    win = sum(value > 0 for value in values) / len(values)
    print(f"{label}: {len(values)} trades, mean {mean * 1e4:.2f} bps/trade, win {win:.1%}, t-stat {(mean / (sd / math.sqrt(len(values)))) if sd else 0.0:.2f}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="past_data")
    args = parser.parse_args()
    l2 = l2_rows(args.data_dir)
    surface = surface_rows(args.data_dir)
    l2_days = complete_days(l2, "minute_ms", MIN_L2_ROWS_PER_DAY)
    surface_days = complete_days(surface, "time_ms", MIN_SURFACE_ROWS_PER_DAY)
    print(f"L2 complete days: {l2_days}; option-surface complete days: {surface_days}; required: {MIN_COMPLETE_DAYS} each.")
    if min(l2_days, surface_days) < MIN_COMPLETE_DAYS:
        print("NOT READY: continue collection. No result is reported before the locked minimum history exists.")
        return
    regimes = option_regimes(surface)
    values = simulate(l2, regimes)
    split = int(len(values) * 0.60)
    report("Train (fixed rule)", values[:split])
    report("Untouched test", values[split:])
    test = values[split:]
    if len(test) >= 100 and statistics.mean(test) > 0 and (statistics.mean(test) / (statistics.pstdev(test) / math.sqrt(len(test)))) >= 2.0:
        print("Candidate only: advance to bootstrap, latency, and fill-model validation; do not deploy yet.")
    else:
        print("REJECT: the fixed rule did not clear the held-out statistical bar net of costs.")


if __name__ == "__main__":
    main()
