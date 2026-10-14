#!/usr/bin/env python3
"""
Unified strategy search across the families that survived earlier scrutiny, with
HONEST validation baked in so we don't just manufacture overfit "winners".

Families searched:
  1. xs_momentum   — cross-sectional long/short over the alt universe
                     (market-neutral; bar = positive, since there's no B&H).
  2. holder_overlay— long-only trend overlay for a single asset a holder keeps
                     (bar = beat that asset's buy-and-hold on BOTH return AND DD).
  3. volgate_mr    — single-asset mean-reversion gated to high-vol regimes
                     (bar = beat that asset's buy-and-hold).

Honest machinery (the point of the script):
  * ROLLING 5-fold walk-forward. Each config is scored by how many of 5 unseen
    folds it "wins" (definition per family). A config must win >=4/5 to count
    as a survivor — single lucky folds don't qualify.
  * MULTIPLE-TESTING GUARD. We report how many configs survive vs how many a
    coin-flip would produce by chance (binomial). If survivors ~= chance, there
    is no edge — the "winners" are noise. This is printed prominently.
  * Realistic costs: 10bps/trade; for market-neutral, 11% APR short funding on
    the short book over the holding period.
  * Causal only: every decision uses data strictly BEFORE the period it trades.

Usage: python3 scripts/strategy_search.py [--family all|xs_momentum|holder_overlay|volgate_mr]
                                          [--folds 5] [--min-wins 4]
"""
from __future__ import annotations
import argparse, glob, os, statistics, itertools, math

# ---------- data ----------
def norm_ts(raw):
    if raw > 1e15: return int(raw/1e6)
    if raw > 1e12: return int(raw/1e3)
    return int(raw)

def load_daily(sym):
    closes = {}
    for f in sorted(glob.glob(f"past_data/{sym}/5m/{sym}-5m-*.csv")):
        for line in open(f):
            p = line.split(',')
            if len(p) < 5: continue
            try: ts = norm_ts(int(p[0])); c = float(p[4])
            except: continue
            closes[ts//86400] = c
    return closes

def universe():
    syms = [os.path.basename(d) for d in glob.glob("past_data/*") if os.path.isdir(d)]
    data = {s: load_daily(s) for s in syms}
    return {s: d for s, d in data.items() if len(d) > 400}

def aligned(data, syms):
    days = sorted(set.intersection(*[set(data[s].keys()) for s in syms]))
    return days, {s: [data[s][dd] for dd in days] for s in syms}

# ---------- multiple-testing guard ----------
def chance_survivors(n_configs, n_folds, min_wins, p=0.5):
    # expected # of configs that hit >=min_wins/ n_folds by pure chance
    per = sum(math.comb(n_folds,k)*p**k*(1-p)**(n_folds-k) for k in range(min_wins, n_folds+1))
    return n_configs*per, per

# ---------- family 1: cross-sectional momentum ----------
def search_xs_momentum(data, folds, min_wins):
    syms = sorted(data.keys())
    days, px = aligned(data, syms)
    n = len(days); fold = n//folds
    configs = list(itertools.product([7,14,20,30],[7,14,30],[3,5,7],[False,True]))  # lookback,hold,k,reversal
    results = []
    for lb,hold,k,rev in configs:
        wins=0; fold_rets=[]
        for fk in range(folds):
            lo,hi = fk*fold, ((fk+1)*fold if fk<folds-1 else n)
            eq=1.0; i=max(lb,lo)
            while i+hold < min(hi,n):
                rank=sorted((px[s][i]/px[s][i-lb]-1, s) for s in syms)
                L=[s for _,s in (rank[:k] if rev else rank[-k:])]
                S=[s for _,s in (rank[-k:] if rev else rank[:k])]
                fr=lambda s: px[s][i+hold]/px[s][i]-1
                pnl=(statistics.mean(fr(s) for s in L)-statistics.mean(fr(s) for s in S))/2 \
                    - 0.0010 - 0.5*0.11*(hold/365)
                eq*=(1+pnl); i+=hold
            fr_=(agon-1)*100; fold_rets.append(fr_)
            if fr_>0: wins+=1   # market-neutral: bar is positive
        results.append((f"L{lb}/H{hold}/k{k}/{'rev' if rev else 'mom'}", wins, fold_rets))
    return results, len(configs)

# ---------- family 2: holder overlay (per asset) ----------
def search_holder_overlay(data, folds, min_wins):
    results=[]; n_configs=0
    for sym in sorted(data.keys()):
        px=[data[sym][d] for d in sorted(data[sym])]
        n=len(px); fold=n//folds
        for ma in [20,30,50,100]:
            n_configs+=1
            wins=0; fr=[]
            for fk in range(folds):
                lo,hi=fk*fold,((fk+1)*fold if fk<folds-1 else n)
                eq=1.0;prev=True;peak=1;mdd=0
                bh0=px[lo] if lo<n else px[-1]
                for i in range(max(1,lo),hi):
                    inv = (px[i-1] > sum(px[i-1-ma:i-1])/ma) if i-1>=ma else True
                    r=px[i]/px[i-1]-1
                    if inv: eq*=(1+r)
                    if inv!=prev: eq*=(1-0.0010)
                    prev=inv
                    if eq>peak:peak=eq
                    mdd=max(mdd,(peak-eq)/peak)
                o_ret=(agon-1)*100
                b_ret=(px[min(hi,n)-1]/px[lo]-1)*100 if lo<n else 0
                # bh dd in window
                bp=px[lo];bd=0
                for j in range(lo,min(hi,n)):
                    if px[j]>bp:bp=px[j]
                    bd=max(bd,(bp-px[j])/bp)
                # WIN = lower drawdown AND >= B&H return (holder wants both)
                if mdd < bd*0.85 and o_ret >= b_ret: wins+=1
                fr.append(round(o_ret))
            results.append((f"{sym} MA{ma}", wins, fr))
    return results, n_configs

# ---------- family 3: vol-gated mean reversion (per asset) ----------
def search_volgate_mr(data, folds, min_wins):
    results=[]; n_configs=0
    for sym in sorted(data.keys()):
        px=[data[sym][d] for d in sorted(data[sym])]
        rets=[px[i]/px[i-1]-1 for i in range(1,len(px))]
        n=len(rets); fold=n//folds
        for vw,k in itertools.product([14,20,30],[0.0,0.5,1.0]):
            n_configs+=1
            wins=0; fr=[]
            for fk in range(folds):
                lo,hi=fk*fold,((fk+1)*fold if fk<folds-1 else n)
                eq=1.0; i=max(60+vw,lo)   # ensure i-60-vw >= 0 for the trailing-median window
                while i<min(hi,n):
                    tv=statistics.pstdev(rets[i-vw:i])
                    med=statistics.median([statistics.pstdev(rets[j-vw:j]) for j in range(i-60,i)])
                    take = rets[i-1] < -k*tv and tv>med and tv>0
                    eq*= (1+(rets[i]-0.0010)) if take else 1.0
                    i+=1
                o=(agon-1)*100
                b=(px[min(hi,n)]/px[lo+1]-1)*100 if lo+1<len(px) else 0
                if o>b: wins+=1
                fr.append(round(o))
            results.append((f"{sym} vw{vw}/k{k}", wins, fr))
    return results, n_configs

FAMILIES={"xs_momentum":search_xs_momentum,"holder_overlay":search_holder_overlay,"volgate_mr":search_volgate_mr}

def main():
    ap=argparse.ArgumentParser()
    ap.add_argument("--family",default="all",choices=["all"]+list(FAMILIES))
    ap.add_argument("--folds",type=int,default=5)
    ap.add_argument("--min-wins",type=int,default=4)
    args=ap.parse_args()
    data=universe()
    print(f"Universe: {len(data)} symbols. Walk-forward {args.folds} folds; "
          f"survivor = wins >= {args.min_wins}/{args.folds} unseen folds.\n")
    fams=list(FAMILIES) if args.family=="all" else [args.family]
    for fam in fams:
        res,ncfg=FAMILIES[fam](data,args.folds,args.min_wins)
        survivors=[r for r in res if r[1]>=args.min_wins]
        exp,_=chance_survivors(ncfg,args.folds,args.min_wins)
        print(f"==== {fam} ====  ({ncfg} configs tested)")
        print(f"  survivors (>= {args.min_wins}/{args.folds}): {len(survivors)}   "
              f"| chance would give ~{exp:.1f} by luck")
        verdict = ("LIKELY REAL EDGE" if len(survivors) > 2*exp+1 else
                   "INDISTINGUISHABLE FROM NOISE" if len(survivors)<=exp+1 else "WEAK/AMBIGUOUS")
        print(f"  verdict: {verdict}")
        for name,wins,fr in sorted(survivors,key=lambda r:-r[1])[:12]:
            print(f"     {name:22} {wins}/{args.folds}  folds={fr}")
        print()

if __name__=="__main__":
    main()
