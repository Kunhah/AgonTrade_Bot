#!/usr/bin/env python3
"""Fetch full Deribit DVOL daily history and write it in the same CSV shape as
past_data/macro/DVOL_{CUR}.csv  ->  observation_date,VALUE

Chunks the request so Deribit's per-call point cap can't silently truncate us.
"""
import json, sys, time, urllib.request, datetime as dt

BASE = "https://www.deribit.com/api/v2/public/get_volatility_index_data"
DAY = 86_400_000
CHUNK_DAYS = 150


def fetch(cur, start_ms, end_ms):
    url = (f"{BASE}?currency={cur}&start_timestamp={start_ms}"
           f"&end_timestamp={end_ms}&resolution=1D")
    for attempt in range(4):
        try:
            with urllib.request.urlopen(url, timeout=30) as r:
                j = json.load(r)
            return j.get("result", {}).get("data", []) or []
        except Exception as e:
            if attempt == 3:
                print(f"  ! {cur} {start_ms}: {e}", file=sys.stderr)
                return []
            time.sleep(1.5 * (attempt + 1))
    return []


def run(cur, start_iso="2021-01-01"):
    start = int(dt.datetime.fromisoformat(start_iso).replace(tzinfo=dt.timezone.utc).timestamp() * 1000)
    end = int(time.time() * 1000)
    rows = {}
    cur_start = start
    while cur_start < end:
        cur_end = min(cur_start + CHUNK_DAYS * DAY, end)
        data = fetch(cur, cur_start, cur_end)
        for row in data:
            if len(row) >= 5:
                ts, close = int(row[0]), row[4]
                if close is not None:
                    d = dt.datetime.fromtimestamp(ts / 1000, dt.timezone.utc).strftime("%Y-%m-%d")
                    rows[d] = close
        cur_start = cur_end + DAY
        time.sleep(0.15)
    out = sorted(rows.items())
    path = f"past_data/macro/DVOL_{cur}.csv"
    with open(path, "w") as f:
        f.write("observation_date,VALUE\n")
        for d, v in out:
            f.write(f"{d},{v}\n")
    print(f"{cur}: {len(out)} rows  {out[0][0]} -> {out[-1][0]}  -> {path}")


if __name__ == "__main__":
    for c in ("BTC", "ETH"):
        run(c)
