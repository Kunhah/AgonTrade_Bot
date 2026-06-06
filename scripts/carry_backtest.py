#!/usr/bin/env python3
"""
Delta-neutral funding-carry backtest (long spot + short perp).

Mechanics (honest model):
- Enter equal notional on both legs. Price P&L cancels by construction, so the
  equity curve is cumulative FUNDING collected minus COSTS. We DO model the
  drawdown from sustained negative-funding stretches (the real risk).
- Funding settles every 8h: short leg RECEIVES notional*rate when rate>0, PAYS
  when rate<0.
- Costs: entry+exit fees on BOTH legs; periodic rebalance fee (legs drift as
  price moves — modeled as a turnover cost every `rebalance_days`).
- We do NOT model: liquidation on a margin spike (mitigated by low leverage),
  or basis convergence P&L (≈0 if entered/exited at similar basis). These are
  flagged as residual risks, not free lunch.

Reports per symbol: net annualized %, total net %, max drawdown of the carry
equity, % of 8h periods positive, worst single 8h, and a rolling-year breakdown
(is the yield stable across years, or front-loaded?).

Usage: python3 scripts/carry_backtest.py [--fee-bps 5] [--rebalance-days 7]
"""
from __future__ import annotations
import argparse, csv, glob, os, statistics
from datetime import datetime, timezone

def load_funding(path):
    out=[]
    for r in csv.DictReader(open(path)):
        out.append((int(r["fundingTime_ms"]), float(r["fundingRate"])))
    return sorted(out)

def backtest(rates, fee_bps, rebalance_days):
    # Notional = 1.0 each leg (so returns are on the notional, i.e. unlevered ROI
    # on capital ~= notional if 1x; with the short needing margin, real capital is
    # higher → this is the OPTIMISTIC 1x-notional view, stated as such).
    fee = fee_bps/10000.0
    # entry: 2 legs in. exit: 2 legs out.
    cost_entry = 2*fee
    cost_exit  = 2*fee
    # rebalancing: assume each rebalance turns over ~ the drift; approximate as a
    # small turnover cost. With 8h periods, periods per rebalance:
    periods_per_rebal = max(1, int(rebalance_days*3))
    equity = -cost_entry  # pay to get in
    peak = 0.0; maxdd = 0.0
    curve=[]
    pos = 0
    for t,rate in rates:
        equity += rate            # short collects funding (sign-correct: +rate when positive)
        pos += 1
        if pos % periods_per_rebal == 0:
            equity -= 2*fee*0.10  # rebalance ~10% turnover both legs (conservative)
        curve.append((t,equity))
        if equity>peak: peak=equity
        dd=peak-equity
        if dd>maxdd: maxdd=dd
    equity -= cost_exit
    return equity, maxdd, curve

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--fee-bps", type=float, default=5.0, help="taker fee per leg per side")
    ap.add_argument("--rebalance-days", type=float, default=7.0)
    args=ap.parse_args()
    files=sorted(glob.glob("past_data/*/funding/*-funding.csv"))
    print(f"Delta-neutral carry backtest | fee {args.fee_bps}bps/leg | rebalance every {args.rebalance_days}d")
    print(f"(1x-notional view; net of entry/exit/rebalance fees; price legs cancel)\n")
    print(f"{'sym':9} {'years':>5} {'NET total%':>10} {'NET ann%':>9} {'maxDD%':>7} {'%pos':>5} {'worst8h%':>9} | per-year net%")
    for f in files:
        sym=os.path.basename(f).split("-")[0]
        rates=load_funding(f)
        if len(rates)<300: continue
        vals=[r for _,r in rates]
        # direction: if mean funding negative, the trade is REVERSED (short spot/long perp)
        sign = 1.0 if statistics.mean(vals)>=0 else -1.0
        srates=[(t, sign*r) for t,r in rates]
        net, maxdd, curve = backtest(srates, args.fee_bps, args.rebalance_days)
        years=(rates[-1][0]-rates[0][0])/(365.25*24*3600*1000)
        ann=( (1+net)**(1/years)-1 )*100 if net>-1 else -100
        pos=sum(1 for _,r in srates if r>0)/len(srates)*100
        worst=min(r for _,r in srates)*100
        # per-year net
        by_year={}
        for t,r in srates:
            y=datetime.fromtimestamp(t/1000,timezone.utc).year
            by_year[y]=by_year.get(y,0.0)+r
        yr=" ".join(f"{y}:{v*100:+.1f}" for y,v in sorted(by_year.items()))
        tag = "" if sign>0 else " [REV]"
        print(f"{sym:9}{tag} {years:>4.1f} {net*100:>+9.2f}% {ann:>+8.2f}% {maxdd*100:>6.2f}% {pos:>4.0f}% {worst:>+8.4f}% | {yr}")

if __name__=="__main__":
    main()
