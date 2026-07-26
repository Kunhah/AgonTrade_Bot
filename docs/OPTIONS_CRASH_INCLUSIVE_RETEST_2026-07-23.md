# Options Re-test on a Crash-Inclusive Window

**Date:** 2026-07-23
**Supersedes the options section of:** `OPTIONS_AND_FUTURES_RESULTS_2026-07-23.md`
**Why:** the previous options test ran on a 2.45-year window (2023-10 → 2026-03) that structurally
**excluded every event that kills short-vol** — LUNA, FTX, and the whole 2022 bear. That was called
out as the single highest-value fix. It has now been fixed.

---

## 0. TL;DR

1. **Extended the data.** Pulled full Deribit DVOL history (2021-03 → 2026-07, 1948 rows vs the old
   1001). Aligned window is now **4.25 years (2022-01 → 2026-03)** and **contains both crypto vol
   crashes**: LUNA (DVOL 114.6, May 2022) and FTX (DVOL 114.7, Nov 2022) vs ~44 in calm 2024.
2. **Adding the crashes roughly HALVED the headline edge.** Short 25Δ strangle **+25.5 → +12.6%/yr**;
   put-skew condor **+19.9 → +7.4%/yr**; symmetric condor **+6.3 → 0.0%/yr**.
3. **The absurd t-statistic evaporated.** The old best cell (ETH strangle) showed **t = +25.52 on 6
   trades**; on the honest window that same cell is **t = +0.70**. Confirms it was a small-sample
   artifact, exactly as suspected.
4. **The ATM/OTM "sign flip" largely dissolved** — short ATM straddle went **−48.1 → −8.7%/yr**
   (and is *positive* on ETH at +22.4%/yr). So the flip was **not a structural truth about gamma**;
   it was a artifact of the short, crash-free window. That is the diagnosis: **the anomaly was the
   sample, not the structure.**
5. **The one thing that got STRONGER is the entry rule** — and it is now the clearest result in the
   entire options program (see §2).

---

## 1. Results on the honest 4.25-year window

Pooled BTC + ETH, non-overlapping 30-day trades, net of modelled bid/ask + per-leg fees:

| Structure | n OOS | mean %/trade | ann NET | (was, 2.45y no-crash) |
|---|---:|---:|---:|---:|
| short put 30Δ | 15 | +1.685 | **+18.7%/yr** | (+5.9) |
| short strangle 25Δ | 21 | +1.011 | **+12.6%/yr** | (+25.5) |
| put-skew condor | 21 | +0.546 | +7.4%/yr | (+19.9) |
| symmetric condor 20Δ | 21 | −0.032 | 0.0%/yr | (+6.3) |
| short straddle ATM | 16 | −0.396 | −8.7%/yr | (−48.1) |
| LONG straddle ATM (control) | 10 | −5.037 | −62.3%/yr | (−43.8) |

**Per-underlying t-statistics are now uniformly weak** — BTC strangle t=0.55, ETH strangle t=0.70,
BTC condor t=0.18, ETH condor t=0.90. Only ETH short-put shows t=8.59, on **9 trades** with a 100%
win rate — i.e. the same small-sample signature that the old ETH strangle had before more data
destroyed it. **Do not believe it.**

> ⚠️ **The binary currently prints "PASS."** That verdict gate keys off the *best-of-12* cell's
> t-statistic, which is precisely the multiple-comparison trap it was meant to prevent. On the
> evidence above the honest verdict is **still WEAK / UNRATIFIED**. The gate needs tightening
> (require the *median* cell to be significant, or a minimum n per cell) — logged as a fix.

---

## 2. ★ In which market moments does it actually profit?

This is the strongest, most consistent pattern in the whole options program, and the extended window
made it *clearer*, not weaker. Bucketing every OOS trade by the conditions **at entry**:

### 2.1 High implied vol at entry = profit. Low implied vol = loss.

| Structure | BTC high-IV | BTC low-IV | ETH high-IV | ETH low-IV |
|---|---:|---:|---:|---:|
| short strangle 25Δ | **+2.98%** | −0.63% | **+3.62%** | −0.02% |
| short straddle ATM | **+7.19%** | −11.12% | **+9.10%** | −1.79% |
| put-skew condor | **+1.88%** | −1.08% | **+2.60%** | +0.30% |
| symmetric condor 20Δ | −0.35% | −0.18% | **+1.09%** | −0.16% |
| short put 30Δ | **+2.64%** | −1.09% | **+2.91%** | +1.98% |
| LONG straddle *(control)* | −8.55% | −0.86% | **−13.82%** | +2.76% |

**Ten of the twelve short-vol cells are positive on high-IV entries and worse (mostly negative) on
low-IV entries.** And the long-vol control mirrors it perfectly: buying volatility when it's
expensive is the single worst trade in the table (−8.55%, −13.82%).

### 2.2 The counter-intuitive part: TURBULENT regimes pay best

| Structure | BTC calm | BTC turbulent | ETH calm | ETH turbulent |
|---|---:|---:|---:|---:|
| short strangle 25Δ | +0.23% | **+2.78%** | +0.50% | **+3.63%** |
| short straddle ATM | −5.21% | **+8.37%** | −0.28% | **+9.26%** |
| put-skew condor | −0.35% | **+1.65%** | +0.56% | **+2.85%** |
| symmetric condor | −0.60% | **+0.80%** | +0.01% | **+1.14%** |
| short put 30Δ | +0.48% | **+2.27%** | +2.05% | **+3.13%** |

**Selling volatility is most profitable in turbulent regimes, least profitable in calm ones** —
the opposite of the naive intuition ("sell vol when it's quiet because nothing will happen").

**Why this makes sense:** the vol label measures realized vol *leading into* the entry. So
"turbulent" means **you are selling AFTER a volatility spike**. That is exactly when implied vol
overshoots subsequent realized vol by the widest margin — the variance risk premium is largest in
the aftermath of stress, when everyone wants insurance and nobody wants to write it. Selling into
calm markets collects a thin premium that a single ordinary move erases.

**The critical distinction:** this says *sell after the spike*, **not** *sell into the crash*. The
trade that destroys you is being short vol at the moment the gap happens; the trade that pays is
writing expensive insurance once the panic is already priced.

### 2.3 The practical read

> **Options short-vol is a REGIME strategy, not an always-on yield product.** It profits when you
> sell rich implied volatility — concretely, in the aftermath of a vol spike — and it bleeds when
> you sell cheap vol into a calm market. Roughly half the "always-on" strategy's trades are the
> losing kind.

This directly validates the live system's z-score gate (only sell when IV−RV is rich relative to its
own history) and argues for making that gate **stricter**, not looser.

---

## 3. What changed vs. the previous report

| Claim in the 2.45y report | Status now |
|---|---|
| "+25.5%/yr short strangle" | ❌ **Halved to +12.6%/yr** once crashes are in-sample |
| "ETH strangle t=+25.52" | ❌ **Collapsed to t=+0.70** — small-sample artifact confirmed |
| "ATM/OTM sign flip = structural fragility" | ⚠️ **Mostly dissolved** (−48.1 → −8.7%/yr) — it was the *window*, not the structures |
| "High-IV entries beat low-IV" | ✅ **Strengthened** — now 10/12 cells, plus a clean long-vol mirror |
| "Unratified, don't size on it" | ✅ **Unchanged and reinforced** |

**The honest summary:** roughly **half the apparent options edge was the absence of crashes from the
sample.** What survives is a real but much smaller premium, entirely concentrated in high-IV entries.

---

## 4. The stress test — what the win-rate hides ★

**Terminal PnL (% of spot) if the month ENDS x% away from entry, held to expiry, averaged over every
entry point.** Held-to-expiry because a daily-checked stop does **not** save you in a gap — LUNA,
FTX and COVID all gapped through any stop overnight. This number is IV-independent (expiry payoff is
pure intrinsic), so it's clean of any vol-model assumption. This is the single most important table
in the options program.

| Structure (avg BTC/ETH) | −60% | −40% | −20% | 0% | +20% | +40% |
|---|---:|---:|---:|---:|---:|---:|
| short strangle 25Δ | **−44%** | **−24%** | −4% | +6% | 0% | −19% |
| short straddle ATM | **−47%** | **−27%** | −7% | +13% | −4% | −24% |
| short put 30Δ | **−48%** | **−28%** | −8% | +4% | +4% | +4% |
| put-skew condor | **−9%** | **−9%** | −7% | +4% | +1% | −6% |
| symmetric condor 20Δ | **−5%** | **−5%** | −3% | +2% | 0% | −7% |
| LONG straddle (control) | **+47%** | **+27%** | +7% | −13% | +4% | +24% |

**This is the whole story of the strategy in one table.**

- **The naked sellers (strangle, straddle, short put) lose −24% to −48% in a single crash month.**
  The strategy earns ~+13–19%/yr. So **one LUNA/FTX-scale month erases two to four YEARS of premium.**
  That is the "picking up pennies in front of a steamroller" payoff, now quantified from the actual
  crash months in the data rather than asserted.
- **The defined-risk condors cap the disaster at −5% to −9%** even in a −60% month, because the long
  wings pay off in the crash. They earn less (0–7%/yr) — you're literally paying for the wings — but
  they cannot blow up. **This is the honest version of the trade.** The naked sellers' better Sharpe
  and win-rate are entirely an artifact of *not* buying the protection that would show up as a cost.
- **The long straddle is the perfect mirror** (+47% at −60%): being long vol is how you *profit* from
  a crash, at the cost of bleeding in calm months. The clean mirror is strong evidence the whole
  model is internally consistent.

## 5. Exit-reason diagnosis — the mechanical cause of the ATM/OTM difference

% of trades ending in take-profit / stop-out / expiry, with the average loss on a stop:

| Structure (BTC) | TP% | STOP% | avg stop loss | premium collected | profit zone |
|---|---:|---:|---:|---:|---:|
| short strangle 25Δ | 92% | 8% | −16.5% | +4.8% | ±15.2% |
| **short straddle ATM** | 57% | **29%** | **−24.1%** | +12.5% | ±12.3% |
| put-skew condor | 75% | 8% | −6.3% | +3.4% | ±14.2% |
| symmetric condor 20Δ | 83% | 17% | −5.0% | +2.0% | ±15.3% |

**The ATM straddle stops out ~4× as often (29% vs 8%) and each stop is ~50% bigger (−24% vs −16%).**
Mechanism: it collects a *huge* premium (12.5% vs 4.8%), so its 200%-of-premium stop is a −25%
catastrophe, **and** its profit zone is *narrower* (±12.3% vs ±15.2%) despite collecting more —
because ATM options are breached by ordinary moves. High premium + narrow breakevens = a stop-loss
machine. That is the real reason ATM and OTM short-vol behaved so differently — not a deep truth
about gamma, just the interaction of a fat premium with a percentage-of-premium stop.

## 6. Tail statistics — the right summary for a skewed payoff

Sharpe and win-rate are the *wrong* statistics here; these are the right ones:

| Structure (BTC) | worst trade | CVaR₅ | skew | kurtosis | maxDD | 1 loss = N wins |
|---|---:|---:|---:|---:|---:|---:|
| short strangle 25Δ | −16.5% | −16.5% | **−2.95** | +6.9 | 16.5% | **6.7** |
| short straddle ATM | −25.9% | −25.9% | −0.82 | −1.2 | 29.6% | 3.8 |
| put-skew condor | −6.3% | −6.3% | −1.32 | +0.3 | 8.7% | 3.8 |
| symmetric condor 20Δ | −5.4% | −5.4% | −1.78 | +1.3 | 7.8% | 7.6 |

- **Every short-vol structure is heavily LEFT-skewed with fat tails** (skew −0.8 to −2.95, positive
  excess kurtosis). This is the mathematical fingerprint of "win small often, lose big rarely" — a
  distribution for which a Sharpe ratio is actively misleading.
- **"1 loss = N wins"**: for the strangle, one loss at the *historical* worst (−16.5%) already erases
  **6.7** winning trades. And the historical worst is not the true worst — the stress ladder shows a
  −60% month (worse than FTX for an alt) would be **−45%**, i.e. ~24 wins gone in one trade.
- **A red flag hiding in plain sight:** ETH short-put shows worst = **+1.39%** and "1 loss = 0 wins"
  — because in this sample it *never had a losing trade* (100% win, 9 trades). The tail stats
  correctly surface that there is **no loss in the sample to measure**, which is the warning, not the
  reassurance. A strategy with no measured loss is a strategy whose risk you haven't seen.

## 7. Final verdict

Selling crypto volatility collects a **real but small** premium (~+13%/yr for the OTM strangle on the
honest window), and the mechanism is sound: sell rich implied vol, ideally after a spike. **But every
naked short-vol structure carries a −25% to −50% single-month tail that one crypto crash per few
years will hit, wiping out years of premium.** The only versions that survive contact with a crash
are the **defined-risk condors**, which cap the loss at ~−9% by paying for wings — and they earn
little enough that the deflated Sharpe cannot distinguish them from zero.

**Verdict: UNRATIFIED, and now for a concrete measured reason, not just small sample.** If it is ever
offered as a product it must be the **defined-risk** version (never naked), sized for a −40% gap, and
marketed as a small premium with a capped tail — never as an "income" strategy, which is precisely
the framing that has blown up every retail vol-seller in history.

---

## 5. Reproduction

```bash
# 1. Refresh DVOL from Deribit (writes past_data/macro/DVOL_{BTC,ETH}.csv; .bak kept)
python3 scripts/fetch_dvol.py     # see marketing/ or scratchpad copy

# 2. Re-run the sweep on the extended window
cd EpochalQuant_Bot
cargo run --release --bin options_offline_verdict --target-dir target-local
```

**Data note:** `past_data/macro/DVOL_{BTC,ETH}.csv` now hold 1948 daily rows (2021-03-24 → 2026-07-23).
The originals were preserved as `*.csv.bak` before overwriting. `past_data/` is gitignored and
machine-local — back it up.
