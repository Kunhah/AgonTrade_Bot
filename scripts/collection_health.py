#!/usr/bin/env python3
"""Data-quality report for the forward research collectors.

The 90-day gate in `l2_options_gate_test.py` only says how many days it has. It
cannot say whether collection is healthy *right now*, and a collector that dies
quietly costs 90 days before anyone notices. This reports, per source: how fresh
it is, how many days are genuinely complete, and which recent days fell short.

Day-completeness thresholds are deliberately identical to the gate test, so
"complete days" means the same thing in both places.

Exit status is 1 if any configured source is stale or missing, so this can run
as a cron/monitor rather than being read by hand.

Usage:
    python3 scripts/collection_health.py [--data-dir past_data] [--stale-mins 30]

On the VPS the volume can be checked without a Python image on the host:

    docker run --rm \\
      -v epochalquant-full-stack-ibvubd_past_data:/data \\
      -v "$PWD/scripts":/s python:3.12-slim \\
      python3 /s/collection_health.py --data-dir /data
"""
from __future__ import annotations

import argparse
import csv
import glob
import os
import time

DAY_MS = 86_400_000
# Kept in lockstep with l2_options_gate_test.py.
MIN_L2_ROWS_PER_DAY = 1_200  # of 1440 minutes
MIN_SURFACE_ROWS_PER_DAY = 240  # of 288 five-minute snapshots
MIN_OI_ROWS_PER_DAY = 240  # five-minute polling, same tolerance
# Rows newer than this are treated as a clock fault, not as freshness.
CLOCK_SKEW_TOLERANCE_MINS = 5.0
L2_SYMBOLS = ("BTCUSDT", "ETHUSDT", "SOLUSDT")
OI_SYMBOLS = ("BTCUSDT", "ETHUSDT")


class Source:
    """One collected stream, summarised by the timestamps it actually holds."""

    def __init__(self, label: str, paths: list[str], column: str, min_rows: int | None):
        self.label = label
        self.paths = paths
        self.column = column
        self.min_rows = min_rows
        self.per_day: dict[int, int] = {}
        self.latest_ms: float | None = None

    def scan(self) -> None:
        for path in self.paths:
            try:
                with open(path, newline="") as source:
                    for row in csv.DictReader(source):
                        raw = row.get(self.column)
                        try:
                            ts = float(raw)  # type: ignore[arg-type]
                        except (TypeError, ValueError):
                            continue
                        day = int(ts // DAY_MS)
                        self.per_day[day] = self.per_day.get(day, 0) + 1
                        if self.latest_ms is None or ts > self.latest_ms:
                            self.latest_ms = ts
            except OSError:
                continue

    def complete_days(self) -> int:
        """Past days meeting the row threshold. Event streams have no rate, so
        they report presence only and are never counted as complete days."""
        if self.min_rows is None or not self.per_day:
            return 0
        today = max(self.per_day)
        return sum(1 for day, n in self.per_day.items() if day < today and n >= self.min_rows)

    def short_days(self, limit: int = 5) -> list[tuple[int, int]]:
        if self.min_rows is None or not self.per_day:
            return []
        today = max(self.per_day)
        short = [(d, n) for d, n in self.per_day.items() if d < today and n < self.min_rows]
        return sorted(short, reverse=True)[:limit]

    def missing_days(self) -> int:
        """Days with no rows at all between the first and last day seen. A dead
        collector shows up here, not in the short-day list."""
        if len(self.per_day) < 2:
            return 0
        return (max(self.per_day) - min(self.per_day) + 1) - len(self.per_day)


def day_str(day: int) -> str:
    return time.strftime("%Y-%m-%d", time.gmtime(day * 86_400))


def build_sources(data_dir: str) -> list[Source]:
    sources: list[Source] = []

    def feature_files(root: str, symbol: str) -> list[str]:
        return sorted(
            glob.glob(os.path.join(root, symbol, "microstructure", f"{symbol}-l2feat-*.csv"))
        )

    for symbol in L2_SYMBOLS:
        sources.append(
            Source(
                f"binance L2 {symbol}",
                feature_files(data_dir, symbol),
                "minute_ms",
                MIN_L2_ROWS_PER_DAY,
            )
        )
    bybit_root = os.path.join(data_dir, "bybit")
    for symbol in L2_SYMBOLS:
        sources.append(
            Source(
                f"bybit L2 {symbol}",
                feature_files(bybit_root, symbol),
                "minute_ms",
                MIN_L2_ROWS_PER_DAY,
            )
        )
    for underlying in ("BTC", "ETH"):
        sources.append(
            Source(
                f"deribit surface {underlying}",
                [
                    os.path.join(
                        data_dir,
                        f"{underlying}USDT",
                        "options_surface",
                        f"{underlying}-deribit-surface.csv",
                    )
                ],
                "time_ms",
                MIN_SURFACE_ROWS_PER_DAY,
            )
        )
    for symbol in OI_SYMBOLS:
        sources.append(
            Source(
                f"open interest {symbol}",
                [os.path.join(data_dir, symbol, "open_interest", f"{symbol}-oi-live.csv")],
                "timeMs",
                MIN_OI_ROWS_PER_DAY,
            )
        )
    for symbol in OI_SYMBOLS:
        # Liquidations are event-driven: silence can be a calm market, so this is
        # reported for eyeballing and never gates the exit status.
        sources.append(
            Source(
                f"liquidations {symbol}",
                [os.path.join(data_dir, symbol, "liquidations", f"{symbol}-liq.csv")],
                "timeMs",
                None,
            )
        )
    return sources


def raw_day_freshness(data_dir: str) -> list[str]:
    """Before a UTC day completes there is no feature file, so the only proof an
    L2 collector is alive is a raw file whose mtime is advancing."""
    notes = []
    now = time.time()
    for label, root in (("binance", data_dir), ("bybit", os.path.join(data_dir, "bybit"))):
        for symbol in L2_SYMBOLS:
            newest = None
            for subdir in ("trades", "orderbook"):
                for path in glob.glob(os.path.join(root, symbol, subdir, "*.csv")):
                    try:
                        age = now - os.path.getmtime(path)
                    except OSError:
                        continue
                    if newest is None or age < newest:
                        newest = age
            if newest is None:
                notes.append(f"  {label} {symbol}: no raw file today")
            else:
                notes.append(f"  {label} {symbol}: raw file touched {newest / 60:.1f} min ago")
    return notes


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--data-dir", default="past_data")
    parser.add_argument(
        "--stale-mins",
        type=float,
        default=30.0,
        help="a source with no newer row than this is reported stale",
    )
    args = parser.parse_args()

    now_ms = time.time() * 1000
    sources = build_sources(args.data_dir)
    unhealthy = []

    print(f"Collection health for {os.path.abspath(args.data_dir)}")
    print(f"{'source':<26} {'complete':>8} {'missing':>8} {'age':>12}   notes")
    for source in sources:
        source.scan()
        if source.latest_ms is None:
            age = "never"
            # An event stream that has never produced a row is not evidence of
            # failure on its own, so only rate-based sources are counted.
            if source.min_rows is not None:
                unhealthy.append(f"{source.label}: no data at all")
        else:
            age_mins = (now_ms - source.latest_ms) / 60_000
            age = f"{age_mins:.1f} min"
            if age_mins < -CLOCK_SKEW_TOLERANCE_MINS:
                # Future-dated rows would otherwise read as maximally fresh.
                # It means a clock or a unit is wrong, and every day count
                # derived from these timestamps is suspect.
                unhealthy.append(
                    f"{source.label}: newest row is {-age_mins:.0f} min in the FUTURE "
                    "(clock skew or wrong timestamp unit)"
                )
            elif source.min_rows is not None and age_mins > args.stale_mins:
                unhealthy.append(f"{source.label}: stale by {age_mins:.0f} min")
        complete = source.complete_days() if source.min_rows is not None else 0
        shown = str(complete) if source.min_rows is not None else "n/a"
        note = ""
        short = source.short_days()
        if short:
            note = "short: " + ", ".join(f"{day_str(d)}({n})" for d, n in short)
        print(f"{source.label:<26} {shown:>8} {source.missing_days():>8} {age:>12}   {note}")

    print("\nRaw current-day files (the only liveness signal before a day completes):")
    for line in raw_day_freshness(args.data_dir):
        print(line)

    gate_sources = [s for s in sources if s.label in ("binance L2 BTCUSDT", "deribit surface BTC")]
    if len(gate_sources) == 2:
        ready = min(s.complete_days() for s in gate_sources)
        print(f"\n90-day gate progress (BTC L2 + BTC surface): {ready}/90 complete days.")

    if unhealthy:
        print("\nUNHEALTHY:")
        for line in unhealthy:
            print(f"  {line}")
        return 1
    print("\nAll rate-based sources are fresh.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
