#!/usr/bin/env python3
"""Parse portfolio_backtest output and find complementary bot pairs.

A "complementary pair" = both have positive return AND their P&L correlation
is low. Outputs ranked lists of pairs and a greedy multi-bot portfolio pick.
"""
from __future__ import annotations

import itertools
import re
import sys
from collections import defaultdict
from pathlib import Path

LOG = Path(sys.argv[1] if len(sys.argv) > 1 else "/tmp/portfolio_21.log")

text = LOG.read_text()

# Parse per-bot stats.
bot_re = re.compile(
    r"\s+(\S+)\s+(\S+)\s+initial \$\s*(\S+)\s+final \$\s*(\S+)\s+return\s+(\S+)%\s+dd\s+(\S+)%\s+sharpe (\S+\(.*?\)|None)"
)
bots = {}
for m in bot_re.finditer(text):
    name, symbol, init, final, ret, dd, sh = m.groups()
    bots[name] = {
        "symbol": symbol,
        "initial": float(init),
        "final": float(final),
        "return_pct": float(ret),
        "dd_pct": float(dd),
        "sharpe": None if sh == "None" else float(re.findall(r"-?\d+\.?\d*", sh)[0]),
    }

# Parse correlation matrix.
corr_re = re.compile(r"\s+(\S+)\s+↔ (\S+)\s+ρ = (\S+)")
corr = defaultdict(dict)
for m in corr_re.finditer(text):
    a, b, c = m.groups()
    c = float(c)
    corr[a][b] = c
    corr[b][a] = c

# Filter to positive-return bots.
pos_bots = {k: v for k, v in bots.items() if v["return_pct"] > 0}
print(f"Positive-return bots: {len(pos_bots)} / {len(bots)}\n")

# Anti-correlated pairs.
pairs = []
for a, b in itertools.combinations(pos_bots, 2):
    if b in corr[a]:
        pairs.append((a, b, corr[a][b]))
pairs.sort(key=lambda p: p[2])

print("=== Most anti-correlated positive-return pairs (low ρ first) ===")
for a, b, c in pairs[:15]:
    ra = pos_bots[a]["return_pct"]
    rb = pos_bots[b]["return_pct"]
    print(f"  ρ = {c:+.3f}   {a:<26} ({ra:>+5.2f}%)  ↔  {b:<26} ({rb:>+5.2f}%)")

print("\n=== Greedy build: maximize portfolio Sharpe via low-corr expansion ===")
# Start with highest-Sharpe positive bot. Add bots one-at-a-time that have
# the lowest mean correlation with the current set, plus positive return.
ranked = sorted(pos_bots.items(), key=lambda kv: -(kv[1]["sharpe"] or 0))
selected = [ranked[0][0]]
print(f"  seed:  {selected[0]} (return {pos_bots[selected[0]]['return_pct']:+.2f}%, sharpe {pos_bots[selected[0]]['sharpe']:.3f})")

def mean_corr_with(b, sel):
    return sum(corr[b].get(s, 1.0) for s in sel) / len(sel)

remaining = [k for k in pos_bots if k != selected[0]]
while remaining and len(selected) < 6:
    candidates = sorted(remaining, key=lambda b: mean_corr_with(b, selected))
    pick = candidates[0]
    mc = mean_corr_with(pick, selected)
    print(f"  add:   {pick} (return {pos_bots[pick]['return_pct']:+.2f}%, mean ρ with selected = {mc:+.3f})")
    selected.append(pick)
    remaining.remove(pick)

print(f"\nGreedy-selected portfolio of {len(selected)} bots:")
for s in selected:
    print(f"  - {s}")

# ── Alternative: brute-force search over high-return bots ────────────
RET_THRESHOLD = 3.0  # only consider bots with > 3% return
high_ret = {k: v for k, v in pos_bots.items() if v["return_pct"] > RET_THRESHOLD}
print(f"\n=== Brute-force K-subset max (return / sqrt(1 + (K-1)*mean_rho)) ===")
print(f"Candidate pool ({len(high_ret)} bots with return > {RET_THRESHOLD}%):")
for k, v in sorted(high_ret.items(), key=lambda kv: -kv[1]['return_pct']):
    print(f"  {k:<30} return {v['return_pct']:>+6.2f}%")

best = []
for K in (3, 4, 5):
    pool = list(high_ret)
    best_subset = None
    best_score = -1e9
    for combo in itertools.combinations(pool, K):
        sum_ret = sum(high_ret[b]["return_pct"] for b in combo)
        rhos = [corr[a][b] for a, b in itertools.combinations(combo, 2) if b in corr[a]]
        mean_rho = sum(rhos) / len(rhos) if rhos else 1.0
        # Risk-adjusted score: portfolio return / sqrt(variance proxy)
        denom = (1 + (K - 1) * mean_rho)
        if denom <= 0:
            continue
        score = (sum_ret / K) / (denom ** 0.5)
        if score > best_score:
            best_score = score
            best_subset = combo
            best_mean_rho = mean_rho
    if best_subset:
        print(f"\nBest K={K} pick (score = {best_score:.3f}, mean ρ = {best_mean_rho:+.3f}):")
        for s in best_subset:
            print(f"  - {s} (return {high_ret[s]['return_pct']:+.2f}%)")
        best.append(best_subset)

# Print validation commands for the best size-4 pick if any.
if best:
    pick = best[1] if len(best) > 1 else best[0]
    print("\nValidate the best high-return diversified pick with:")
    print("  ./target-local/release/portfolio_backtest \\")
    for i, s in enumerate(pick):
        sep = " \\" if i < len(pick) - 1 else ""
        print(f"    /tmp/agon_multibot/{s}.json{sep}")
