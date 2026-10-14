#!/usr/bin/env python3
"""
Venue cost check — do the shipped strategies survive on-chain execution costs?

Re-runs the strategy families that survived honest validation
(saved_results/STRATEGY_REGISTRY.md) under each venue's cost model, so the
"should trading default to on-chain?" decision rests on numbers rather than
the 10–25 bps assumption the original research used.

Strategies (daily decisions, causal: exposure for day t uses data up to t-1):
  volgate_mr       buy 1-day dips only when trailing vol > its 60d median
                   (the same 9 configs per asset as scripts/strategy_search.py)
  hybrid           hold while price > MA50d OR the vol-gated dip fires
  holder_overlay   hold while price > MA(N) days, N in {20,30,50,100}
  drawdown_shield  hold above MA400h, sized min(1, 0.70 / realized vol 168h)
  balanced_shield  100% above MA800h, 50% below

Venues (cost per leg = fee + slippage; gas per trade; funding while held):
  binance_spot     10 + 5 bps                         reference CEX
  hyperliquid      4.5 + 8 bps, real perp funding     on-chain order book
  gmx_v2           7 + 25 bps, $0.15 gas, 11 bps/day  fee_schedules.rs values
  dex_l2           30 + 20 bps, $0.10 gas             Uniswap-style 0.3% pool on an L2
  pancakeswap      25 + 60 bps, $0.10 gas             fee_schedules.rs values

Perp funding uses the Binance funding history in past_data/*/funding as the
proxy (longs pay positive rates). Symbols without a file use that day's
cross-sectional median. Gas is charged against a $1,000 account.

Scoring mirrors the registry: 5 rolling folds; a config "survives" when it
wins >= 4/5 unseen folds (MR: beats buy&hold; holder: lower DD AND >= B&H
return), compared against the count a coin flip would produce.

Usage: python3 scripts/venue_cost_check.py [--account 1000] [--workers 12]
"""
from __future__ import annotations

import argparse
import glob
import math
import os
import statistics
from concurrent.futures import ProcessPoolExecutor

DATA = os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "past_data")

VENUES = {
    #               leg_bps  gas   funding: "real" | bps/day | None
    "binance_spot": (15.0, 0.00, None),
    "hyperliquid":  (12.5, 0.00, "real"),
    "gmx_v2":       (32.0, 0.15, 11.0),
    "dex_l2":       (50.0, 0.10, None),
    "pancakeswap":  (85.0, 0.10, None),
}
FOLDS, MIN_WINS = 5, 4


def norm_ts(raw: int) -> int:
    """Normalize ns / µs / s timestamps to milliseconds."""
    if raw > 1e17:
        return raw // 1_000_000
    if raw > 1e14:
        return raw // 1_000
    if raw < 1e11:
        return raw * 1_000
    return raw


def load_symbol(sym: str):
    """Hourly closes keyed by hour index, plus daily funding keyed by day."""
    hourly = {}
    for f in sorted(glob.glob(f"{DATA}/{sym}/5m/{sym}-5m-*.csv")):
        with open(f) as fh:
            for line in fh:
                p = line.split(",", 5)
                if len(p) < 5:
                    continue
                try:
                    ts = norm_ts(int(p[0]))
                    c = float(p[4])
                except ValueError:
                    continue
                hourly[ts // 3_600_000] = c
    funding = {}
    ff = f"{DATA}/{sym}/funding/{sym}-funding.csv"
    if os.path.exists(ff):
        with open(ff) as fh:
            next(fh, None)
            for line in fh:
                p = line.strip().split(",")
                try:
                    d = norm_ts(int(p[0])) // 86_400_000
                    funding[d] = funding.get(d, 0.0) + float(p[1])
                except (ValueError, IndexError):
                    continue
    return sym, hourly, funding


def build_daily(hourly: dict):
    """Daily close + hourly-derived gates sampled at each day's last hour."""
    hours = sorted(hourly)
    hpx = [hourly[h] for h in hours]
    hret = [0.0] + [hpx[i] / hpx[i - 1] - 1 for i in range(1, len(hpx))]
    # prefix sums for O(1) moving averages
    pre = [0.0]
    for v in hpx:
        pre.append(pre[-1] + v)
    last_idx_of_day = {}
    for i, h in enumerate(hours):
        last_idx_of_day[h // 24] = i
    days = sorted(last_idx_of_day)
    out = []
    for d in days:
        i = last_idx_of_day[d]
        ma = lambda n: (pre[i + 1] - pre[i + 1 - n]) / n if i + 1 >= n else None
        vol = None
        if i >= 168:
            w = hret[i - 167 : i + 1]
            vol = statistics.pstdev(w) * math.sqrt(24 * 365)
        out.append((d, hpx[i], ma(400), ma(800), vol))
    return out


def exposures(daily):
    """Exposure series per strategy config; w[t] applies to the return of day t."""
    px = [r[1] for r in daily]
    n = len(px)
    rets = [0.0] + [px[i] / px[i - 1] - 1 for i in range(1, n)]
    out = {}

    def dma(i, m):
        return sum(px[i - m : i]) / m if i >= m else None

    # vol-gated MR (decision for day i uses returns through i-1)
    def mr_take(i, vw, k):
        if i < 61 + vw:
            return False
        tv = statistics.pstdev(rets[i - vw : i])
        med = statistics.median(
            statistics.pstdev(rets[j - vw : j]) for j in range(i - 60, i)
        )
        return tv > 0 and tv > med and rets[i - 1] < -k * tv

    for vw in (14, 20, 30):
        for k in (0.0, 0.5, 1.0):
            out[f"volgate_mr vw{vw}/k{k}"] = [1.0 if mr_take(i, vw, k) else 0.0 for i in range(n)]

    base = out["volgate_mr vw20/k0.5"]
    out["hybrid"] = [
        1.0 if (base[i] > 0 or ((m := dma(i, 50)) is not None and px[i - 1] > m)) else 0.0
        for i in range(n)
    ]
    for m in (20, 30, 50, 100):
        out[f"holder_overlay MA{m}"] = [
            1.0 if (i < m or px[i - 1] > dma(i, m)) else 0.0 for i in range(n)
        ]
    shield, balanced = [0.0], [1.0]
    for i in range(1, n):
        _, c, ma400, ma800, vol = daily[i - 1]
        above = ma400 is not None and c > ma400
        shield.append(min(1.0, 0.70 / vol) if (above and vol) else 0.0)
        balanced.append(1.0 if (ma800 is None or c > ma800) else 0.5)
    out["drawdown_shield"] = shield
    out["balanced_shield"] = balanced
    return rets, out


def run_path(rets, w, lo, hi, venue, fund_by_idx, account):
    leg_bps, gas, funding = VENUES[venue]
    eq, peak, mdd, prev, legs, held = 1.0, 1.0, 0.0, w[lo - 1] if lo > 0 else 0.0, 0, 0.0
    for i in range(lo, hi):
        wi = w[i]
        dw = abs(wi - prev)
        cost = dw * leg_bps / 1e4
        if dw > 1e-9:
            legs += 1
            cost += gas / (account * max(eq, 1e-9))
        if funding == "real":
            cost += wi * fund_by_idx[i]
        elif funding is not None:
            cost += wi * funding / 1e4
        eq *= 1 + wi * rets[i] - cost
        eq = max(eq, 0.0)
        held += wi
        prev = wi
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak if peak > 0 else 0)
    return eq - 1, mdd, legs, held


def bh_path(rets, lo, hi):
    eq, peak, mdd = 1.0, 1.0, 0.0
    for i in range(lo, hi):
        eq *= 1 + rets[i]
        peak = max(peak, eq)
        mdd = max(mdd, (peak - eq) / peak)
    return eq - 1, mdd


def evaluate(args):
    sym, daily, fund_days, account = args
    rets, strat = exposures(daily)
    n = len(rets)
    fund_by_idx = [fund_days.get(daily[i][0], 0.0) for i in range(n)]
    fold = n // FOLDS
    bounds = [(max(1, k * fold), (k + 1) * fold if k < FOLDS - 1 else n) for k in range(FOLDS)]
    years = (n - 1) / 365
    rows = []
    bh_full = bh_path(rets, 1, n)
    bh_folds = [bh_path(rets, lo, hi) for lo, hi in bounds]
    for name, w in strat.items():
        for venue in VENUES:
            full_ret, full_dd, legs, held = run_path(rets, w, 1, n, venue, fund_by_idx, account)
            folds = [run_path(rets, w, lo, hi, venue, fund_by_idx, account)[:2] for lo, hi in bounds]
            if name.startswith("volgate_mr") or name == "hybrid":
                wins = sum(r > b[0] for (r, _), b in zip(folds, bh_folds))
            elif name.startswith("holder_overlay"):
                wins = sum(d < 0.85 * b[1] and r >= b[0] for (r, d), b in zip(folds, bh_folds))
            else:  # shields: DD cut >= 25% without giving up more than 10 pts of return
                wins = sum(d < 0.75 * b[1] and r >= b[0] - 0.10 for (r, d), b in zip(folds, bh_folds))
            cagr = (1 + full_ret) ** (1 / years) - 1 if full_ret > -1 else -1.0
            rows.append(
                dict(sym=sym, strat=name, venue=venue, cagr=cagr, dd=full_dd,
                     bh_cagr=(1 + bh_full[0]) ** (1 / years) - 1, bh_dd=bh_full[1],
                     trades_yr=legs / years, exposure=held / (n - 1), wins=wins)
            )
    return rows


def chance(n_configs):
    per = sum(math.comb(FOLDS, k) * 0.5**k * 0.5 ** (FOLDS - k) for k in range(MIN_WINS, FOLDS + 1))
    return n_configs * per


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--account", type=float, default=1000.0)
    ap.add_argument("--workers", type=int, default=os.cpu_count() or 4)
    a = ap.parse_args()

    syms = sorted(
        os.path.basename(d) for d in glob.glob(f"{DATA}/*")
        if os.path.isdir(f"{d}/5m")
    )
    with ProcessPoolExecutor(a.workers) as ex:
        loaded = list(ex.map(load_symbol, syms))
    loaded = [(s, h, f) for s, h, f in loaded if len(h) > 24 * 400]

    # cross-sectional median funding fills symbols with no funding history
    all_days = {}
    for _, _, f in loaded:
        for d, v in f.items():
            all_days.setdefault(d, []).append(v)
    med = {d: statistics.median(v) for d, v in all_days.items()}

    jobs = []
    with ProcessPoolExecutor(a.workers) as ex:
        dailies = list(ex.map(build_daily, [h for _, h, _ in loaded]))
    for (s, _, f), daily in zip(loaded, dailies):
        fd = f if f else med
        jobs.append((s, daily, fd, a.account))
    with ProcessPoolExecutor(a.workers) as ex:
        rows = [r for rs in ex.map(evaluate, jobs) for r in rs]

    print(f"Universe: {len(loaded)} symbols, {FOLDS} folds, account ${a.account:,.0f}\n")
    families = ["volgate_mr", "hybrid", "holder_overlay", "drawdown_shield", "balanced_shield"]
    hdr = f"{'strategy':<17}{'venue':<14}{'med CAGR':>9}{'>0 syms':>9}{'med DD':>8}{'trades/yr':>10}{'survivors':>14}"
    print(hdr)
    print("-" * len(hdr))
    for fam in families:
        for venue in VENUES:
            sel = [r for r in rows if r["venue"] == venue and r["strat"].startswith(fam)]
            n_cfg = len(sel)
            surv = sum(r["wins"] >= MIN_WINS for r in sel)
            print(
                f"{fam:<17}{venue:<14}"
                f"{statistics.median(r['cagr'] for r in sel)*100:>8.1f}%"
                f"{sum(r['cagr'] > 0 for r in sel)/n_cfg*100:>8.0f}%"
                f"{statistics.median(r['dd'] for r in sel)*100:>7.0f}%"
                f"{statistics.median(r['trades_yr'] for r in sel):>10.0f}"
                f"{surv:>7}/{n_cfg:<3} ~{chance(n_cfg):>3.0f}"
            )
        print()
    bh = {r["sym"]: (r["bh_cagr"], r["bh_dd"]) for r in rows}
    print(f"buy&hold          (all)         {statistics.median(v[0] for v in bh.values())*100:>8.1f}%"
          f"{sum(v[0] > 0 for v in bh.values())/len(bh)*100:>8.0f}%"
          f"{statistics.median(v[1] for v in bh.values())*100:>7.0f}%")
    print("\nsurvivors = configs winning >= 4/5 folds; the ~N after it is the coin-flip expectation.")


if __name__ == "__main__":
    main()
