#!/usr/bin/env python3
"""
Fetch historical perpetual funding rates from Binance Futures and save per-symbol
CSV (fundingTime_ms, fundingRate). Funding settles every 8h (3/day). Paginated
backfill from a start date to now.

Funding rate = the periodic payment between perp longs and shorts. POSITIVE =
longs pay shorts = crowd is long (potential reversal-down signal); NEGATIVE =
shorts pay longs = crowd is short. Extreme funding marks crowded positioning —
information price-only timing cannot see. This is the Phase 3 non-price signal.

Usage: python3 scripts/fetch_funding.py --symbols ETHUSDT,BTCUSDT,... --start 2022-01-01
Output: past_data/<SYM>/funding/<SYM>-funding.csv
"""
from __future__ import annotations
import argparse, csv, time, urllib.request, json, os, sys
from datetime import datetime, timezone

API = "https://fapi.binance.com/fapi/v1/fundingRate"
ROOT = "/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/past_data"

def ms(dt_str):
    return int(datetime.strptime(dt_str, "%Y-%m-%d").replace(tzinfo=timezone.utc).timestamp()*1000)

def fetch(symbol, start_ms, end_ms):
    out=[]
    cur=start_ms
    while cur < end_ms:
        url=f"{API}?symbol={symbol}&startTime={cur}&endTime={end_ms}&limit=1000"
        for attempt in range(5):
            try:
                with urllib.request.urlopen(url, timeout=30) as r:
                    rows=json.load(r)
                break
            except Exception as e:
                if attempt==4: raise
                time.sleep(2*(attempt+1))
        if not rows:
            break
        for x in rows:
            out.append((int(x["fundingTime"]), float(x["fundingRate"])))
        last=rows[-1]["fundingTime"]
        if last<=cur: break
        cur=last+1
        time.sleep(0.25)  # be polite to the API
    # dedup + sort
    seen={}
    for t,f in out: seen[t]=f
    return sorted(seen.items())

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--symbols", default="ETHUSDT,BTCUSDT,ADAUSDT,XRPUSDT,SOLUSDT,DOGEUSDT")
    ap.add_argument("--start", default="2022-01-01")
    args=ap.parse_args()
    start_ms=ms(args.start); end_ms=int(time.time()*1000)
    for sym in [s.strip() for s in args.symbols.split(",") if s.strip()]:
        try:
            data=fetch(sym, start_ms, end_ms)
        except Exception as e:
            print(f"{sym}: FETCH FAILED {e}", flush=True); continue
        d=os.path.join(ROOT, sym, "funding"); os.makedirs(d, exist_ok=True)
        p=os.path.join(d, f"{sym}-funding.csv")
        with open(p,"w",newline="") as f:
            w=csv.writer(f); w.writerow(["fundingTime_ms","fundingRate"])
            w.writerows(data)
        if data:
            span=f"{datetime.fromtimestamp(data[0][0]/1000,timezone.utc):%Y-%m} .. {datetime.fromtimestamp(data[-1][0]/1000,timezone.utc):%Y-%m}"
            rates=[r for _,r in data]
            print(f"{sym}: {len(data)} points ({span})  rate min/mean/max = {min(rates):+.5f}/{sum(rates)/len(rates):+.5f}/{max(rates):+.5f}  -> {p}", flush=True)
        else:
            print(f"{sym}: NO DATA", flush=True)

if __name__=="__main__":
    sys.exit(main())
