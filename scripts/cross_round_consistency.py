#!/usr/bin/env python3
"""
Cross-round consistency check — the honest test for "did more search find real
edge, or just luck?".

Running a sweep many times with different seeds WILL eventually produce configs
that clear a fixed holdout gate by chance. The thing chance CANNOT fake is the
SAME config surviving across MANY independent seed rounds with a MEANINGFUL
margin. This aggregates per-round survivor CSVs and reports, per symbol:
  - how many configs clear the gate in >=1 round (luck-inflated count)
  - the BEST holdout alpha seen across all rounds
  - whether any config clears a MEANINGFUL alpha bar (default >3%, i.e. not noise)
  - dedup'd unique survivor configs and how many rounds each recurs in

Usage: cross_round_consistency.py ROUND_DIR1 ROUND_DIR2 ... --symbols ETHUSDT,BTCUSDT
"""
from __future__ import annotations
import argparse, csv, glob, os, sys

CONFIG_KEYS = [
    "strategy_mode","threshold","sensitivity_buy","sensitivity_sell","ema_exponent",
    "bollinger_exponent","macd_exponent","rsi_exponent","vwap_exponent","ichimoku_exponent",
    "buying_exponent","selling_exponent","adx_filter_min","adx_filter_max","regime_adx_threshold",
    "ema_short_period","ema_long_period","signal_period","bollinger_period","tenkan_period",
    "kijun_period","senkou_span_b_period","donchian_period","adx_period",
]

def fl(r,k):
    try: return float(r[k])
    except: return 0.0

def sig(r): return tuple(r[k] for k in CONFIG_KEYS)

def survivor(r, max_dd, min_alpha, min_ret):
    return (fl(r,"worst_dd_pct")<=max_dd and fl(r,"holdout_worst_dd_pct")<=max_dd
            and fl(r,"holdout_alpha_pct")>min_alpha and fl(r,"holdout_mean_return_pct")>min_ret)

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("dirs",nargs="+")
    ap.add_argument("--symbols",default="ETHUSDT,BTCUSDT")
    ap.add_argument("--max-dd",type=float,default=25.0)
    ap.add_argument("--noise-alpha",type=float,default=0.0,help="any-alpha gate (luck count)")
    ap.add_argument("--real-alpha",type=float,default=3.0,help="meaningful-alpha bar")
    args=ap.parse_args()
    syms=[s.strip() for s in args.symbols.split(",") if s.strip()]

    for sym in syms:
        # per-config: list of (round, alpha, ret, dd)
        seen={}
        rounds_present=0
        any_count=0
        for d in args.dirs:
            p=os.path.join(d,f"{sym}.csv")
            if not os.path.exists(p): continue
            rounds_present+=1
            rnd=os.path.basename(d)
            for r in csv.DictReader(open(p)):
                if survivor(r,args.max_dd,args.noise_alpha,0.0):
                    any_count+=1
                    seen.setdefault(sig(r),[]).append((rnd,fl(r,"holdout_alpha_pct"),
                                                        fl(r,"holdout_mean_return_pct"),fl(r,"worst_dd_pct")))
        best_alpha=max((v[1] for lst in seen.values() for v in lst), default=0.0)
        real=[(k,lst) for k,lst in seen.items() if max(v[1] for v in lst)>args.real_alpha]
        recurring=[(k,lst) for k,lst in seen.items() if len(set(v[0] for v in lst))>=2]
        real_recurring=[(k,lst) for k,lst in real if len(set(v[0] for v in lst))>=2]
        print(f"\n========== {sym} ({rounds_present} rounds) ==========")
        print(f"  configs clearing gate in >=1 round (any +alpha): {any_count}  [luck-inflated]")
        print(f"  unique survivor configs:                         {len(seen)}")
        print(f"  BEST holdout alpha across all rounds:            {best_alpha:+.2f}%")
        print(f"  configs with MEANINGFUL alpha (>{args.real_alpha}%):          {len(real)}")
        print(f"  configs recurring in >=2 rounds:                 {len(recurring)}")
        print(f"  configs BOTH meaningful AND recurring:           {len(real_recurring)}  <-- the only real-edge signal")
        for k,lst in sorted(real_recurring,key=lambda x:-max(v[1] for v in x[1]))[:5]:
            rs=set(v[0] for v in lst); a=max(v[1] for v in lst); rr=max(v[2] for v in lst); dd=min(v[3] for v in lst)
            mode={"0":"mean_rev","1":"trend","2":"adaptive"}.get(k[0],k[0])
            print(f"     mode={mode:9} bestAlpha={a:+.1f}% ret={rr:+.1f}% dd={dd:.0f}% rounds={len(rs)}")
    return 0

if __name__=="__main__":
    sys.exit(main())
