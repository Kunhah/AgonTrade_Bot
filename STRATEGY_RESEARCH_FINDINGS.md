# Strategy Research Findings

_Last updated: 2026-06-27. Scope: the strategy/regime/allocation work done in response to the "how to fix the indicators" and "better regime filter" advice. Everything here is reproducible with the `ml_test` modes listed at the bottom._

---

## 0. TL;DR — what we tested and what's true

| # | Thing we tested | Verdict | Status |
|---|---|---|---|
| 1 | **Funding fade** (fade crowded BTC/ETH funding) | ✅ **Real, validated edge** (t=3.36, net Sharpe ~1.15) | **LIVE-WIRED** + now a catalog preset. Live orders need an operator flag |
| 2 | **Regime throttle** on the Drawdown-Shield (vol-blowoff + trend-slope cut) | ❌ **Timing drag** — doesn't beat the plain shield | Tested, **not shipped**. Harness kept as tooling |
| 3 | **Order-Flow Imbalance (OFI)** as a directional signal | ⚠️ **Real + orthogonal, but SUB-COST** — can't pay fees as a standalone trade | Vetted **feature**, not a tradeable sleeve |
| 3b | **OFI as a _divergence filter_ on the funding fade** | ❌ **REJECTED 2026-08-08** — the t=2.75 came from fold-boundary sampling, not an edge; traded continuously it adds nothing and it is flat-to-negative on untouched Apr–Jul 2026 data | **REMOVED** from the bot, form, preset and chat bots (§2.3b) |
| 4 | **Bandit allocator** (let P&L allocate capital, don't classify the regime) | ⚠️ **Works as designed, but premature** — can't beat equal-weight robustly yet | Validated **infrastructure**, not live |

**One-sentence summary:** after the 2026-08-08 audit there is **no validated new edge** — the OFI divergence filter was withdrawn (§2.3b), and the funding fade itself is now only *unrefuted*, not confirmed, pending a `--fpool` re-audit under an execution-faithful protocol.

> **Update 2026-11-22 — funding fade re-audited, NOT confirmed.** An execution-faithful replay of the live rule (hourly checks, trailing-1,000-settlement gate, 24h holds, 10 bps round trip plus perp funding payments; BTC+ETH, 2022-02→2026-03) made +15.9%/yr but bootstrap p = 0.20, −8.9%/yr at double fees, and a 59% worst drawdown. The t≈3.36 is not reproduced. The same replay shows the cash-and-carry bot's "exit when funding < 0" rule churns about 170 times a year and loses ~20%/yr after fees; its simulation charges none. Details: docs/STRATEGIES_VS_BUY_AND_HOLD.md §25, scripts/research/buy_and_hold_study/profit_gate.py.

---

## 1. The mental model that kept being confirmed

Across every experiment, the same five principles held. These are not opinions — each was *measured* here.

1. **Indicators are filters, not signals.** Price-derived indicators (RSI/MA/Bollinger/etc.) have no durable standalone edge (proven earlier across 160k configs; re-confirmed: even the OFI signal that *is* real can't be traded directly). The value of an indicator is gating *when* a real signal is allowed to act, not generating the signal.
2. **The edge lives in the risk/portfolio layer, not the entry.** The funding fade is the proof: the *same* signal loses money traded naively every 8h but makes money with a conviction gate + multi-day holds + pooling. Same signal, different risk wrapper, opposite outcome.
3. **Orthogonal information is the real lever.** The two genuine edges we've found (funding, and the OFI *feature*) are both **non-price**. Stacking more price indicators adds nothing; adding an independent information source adds something — *if* it clears costs.
4. **Equal-weight is a brutally hard baseline.** A static "run all your strategies at equal weight, never switch off" ensemble beat our adaptive bandit out-of-sample. Cleverness has to *earn* its complexity against this bar, and usually doesn't.
5. **Validate before shipping — and be willing to get a "no".** Two of the four things here got a negative/premature verdict. Not shipping them is the win: each would have bled fees or added risk in production for no gain.

---

## 2. The four findings in detail

### 2.1 Funding fade — the one real, deployable edge ✅

**What it is.** Crypto perpetual funding flips sign depending on which side (longs/shorts) is crowded. When funding gets extreme, that crowded positioning tends to partially revert. The strategy fades it: **short when longs are over-crowded, long when shorts are**, on **BTC and ETH only**, holding ~24h.

**Why it works where naive versions don't.** Trading it every 8h loses to fees. It only clears costs with three things together:
- **Conviction gate** — only trade the top ~50% of `|funding_z|` (the most extreme crowding).
- **Multi-day / 24h holds** — the reversion plays out over days, not hours.
- **Pooling BTC + ETH** — tightens significance from borderline to robust.

**The numbers (walk-forward, net of 10bps taker round-trip):** pooled BTC+ETH, top-50% gate, 1-day hold → **t = 3.36**, net **+0.19%/trade**, annualized **net Sharpe ~1.15**. Positive in 4 of 5 calendar years.

**Honest caveats:** it roughly *matches* buy-and-hold over a bull window at better risk-adjustment — it is **not** a market-beater; its value is being **direction-agnostic** (makes money up or down). It lost in the 2025 grind-down (a trend regime with no liquidation reversal). Majors only — the signal is noise on smaller alts.

**Status:** **LIVE-WIRED** — it has been a real `funding_fade` bot type (engine handler + frontend create-bot form + triple safety gate) since June. This session it was also added as a **one-click strategy-library preset** ("Funding Fade (BTC + ETH)") so users can discover it, not just hand-build it. **Live order placement still requires the operator to set `FUNDING_FADE_LIVE_ENABLED=true` on the server**; until then a "live" funding-fade bot runs as paper.

---

### 2.2 Regime throttle on the Drawdown-Shield — timing drag ❌

**Context.** The Drawdown-Shield is a validated capital-preservation overlay: hold the asset above its slow trend MA, go to cash below it, size by volatility target. It cuts max drawdown ~28 points across coins. The advice suggested adding continuous regime throttles (ADX / ATR / vol-percentile) on top.

**What we tested.** Layered a continuous throttle on the shield: step fully to cash when realized vol is in a **blow-off regime** (top decile of its own trailing history) **or** the trend MA isn't rising (a close-only trend-strength proxy, the spirit of an ADX floor). Fixed params, no tuning, walk-forwarded across 18 coins.

**Result vs the plain shield:**

| | plain shield | + throttle |
|---|---|---|
| mean max drawdown | 46% | 45% (cut on only **7/18** coins) |
| mean CAGR | +5% | **+0%** |
| mean Sharpe | 0.27 | **0.10** |

**Verdict: ❌ net timing drag.** It marginally helped drawdown on a fold basis but gutted return and Sharpe. **Root cause:** the shield's **vol-targeting already _is_ the continuous volatility throttle** (exposure ∝ 1/volatility). Bolting a hard vol-percentile cut on top is **redundant** and just costs return — the textbook "don't stack redundant indicators" mistake, now measured.

**Status:** the throttle is **not shipped**. The walk-forward harness was extended to A/B test throttle ideas (kept as tooling); the throttle itself stays off.

---

### 2.3 Order-Flow Imbalance (OFI) — real, orthogonal, but sub-cost ⚠️

**What it is.** Binance kline data carries `taker_buy_base_volume` — i.e. how much of each bar's volume was *aggressive buying* (lifting the offer) vs *aggressive selling* (hitting the bid). The imbalance `2·taker_buy/total − 1 ∈ [−1, 1]` is genuine microstructure — and it's already on disk for every symbol, **no new data source needed**. (A bug nearly hid it: the CSVs switch from millisecond to **microsecond** timestamps in 2025–2026 files; the loader was silently dropping the recent era until we normalized units.)

**Step 1 — does it predict? (Information Coefficient + permutation test).** Yes, strongly:

| feature | mean IC | p-value | sign-stability |
|---|---|---|---|
| **ofi_cum** | −0.059 | 0.002 | 88% |
| **ofi** | −0.055 | 0.002 | 88% |
| funding_z (for comparison) | −0.044 | 0.008 | 75% |

OFI has a **larger and more stable** information coefficient than funding, on BTC and ETH. The sign is **contrarian** (heavy aggressive-buying → lower forward returns: the aggressive takers get run over).

**Step 2 — can you trade it? (cost-aware holding sweep).** This is where it falls down.
- A subtlety we had to fix: `ofi_cum` isn't mean-zero (taker-buy ratio sits above 50% in an up-market), so naively fading it is structurally **short-biased** and loses to the drift. The fair test uses the mean-zero **`ofi_z`** (like funding_z is).
- With `ofi_z`, the fade is **genuinely significant at 1–3h horizons** (e.g. 3h top-50% gate: **t = +2.61**) — the edge is real.
- **But it's sub-cost:** the best real per-trade edge (~+0.03%) is **smaller than even the maker fee (0.04%)**, let alone taker (0.10%). Where it's significant (1–3h) it can't pay fees; where it might pay fees (≥12h) the significance collapses.

**Step 3 — is it just a funding proxy? (combine-gain).** No — it's genuinely **independent information**: signal correlation with funding ≈ **−0.01**, and combining the two lifts the IC slightly (+0.0065). Orthogonal, but too small to monetize, and an "only trade when both agree" gate doesn't rescue it.

**Verdict: ⚠️ a real, orthogonal microstructure edge that a fee-paying taker cannot capture** — the classic fate of order-flow signals. You'd need to be a **maker** (earning the spread instead of paying it), or use OFI as an **execution-timing / entry filter** layered on another strategy, not as a standalone signal.

**Status:** vetted **feature**, not tradeable on its own. It does **not** work as a filter on funding either — see §2.3b (rejected 2026-08-08).

---

### 2.3b OFI as a divergence filter on the funding fade — REJECTED (withdrawn 2026-08-08) ❌

> **This section previously reported a validated edge (t=2.75, 6/6 folds) and the filter was wired
> into the live `funding_fade` bot. An independent re-audit on 2026-08-08 — recomputed from the raw
> CSVs, with no reliance on the prior binaries or conclusions — found the result was an artifact of
> the research harness. The filter has been REMOVED from the bot, the create-bot form, the strategy
> library preset, and both chat bots. The original claim is preserved below as a post-mortem.**

**What was claimed.** OFI can't be traded directly (§2.3), but it is independent of funding, so the
hope was that it could filter the fade: take the trade only when live order flow is turning *against*
the crowded funding side (`sign(ofi_z) != sign(funding_z)`), and skip the "fade into momentum" entries.
The reported result at a 2-day hold on 1h bars was **+0.63%/trade, t=+2.75, 6/6 folds**, plus a
per-year table showing the 2025 loss cut from −74% to −9%.

**Why it was wrong — the harness, not the market.** `run_ofilter` never simulated trading. Inside each
of 8 chronological folds it advanced `i += hold` from the fold's boundary, sampling **one bar per
holding period starting at an arbitrary offset**. Re-running the identical protocol across every
possible offset shows the reported cell was a high-percentile draw from a lottery:

| protocol | archived offset | median offset | max | offsets reaching t≥2 | archived percentile |
|---|---:|---:|---:|---:|---:|
| 1h bars / 48h hold | **t=+2.57** | t=+0.78 | +4.06 | 10 of 48 | **90th** |
| 5m bars / 288-bar hold | **t=+2.51** | t=+0.66 | +3.00 | 34 of 288 | **96th** |

(The audit's own reimplementation reproduces the archived number to within 0.2 t — the +2.57 above vs
the +2.75 on record — and matches `--ofilter-locked` exactly, so this is a protocol effect, not a
reimplementation difference.)

**Component ladder (pre-cutoff corpus, DISAGREE variant):**

| | 1h/48h | 5m/288 |
|---|---:|---:|
| 1. fold reset + per-fold threshold refit (as archived) | t=+2.57 | t=+2.51 |
| 2. fold reset, single fixed pre-cutoff threshold | t=+2.62 | t=+2.49 |
| 3. **continuous event-driven, same threshold** | **t=+1.83** | **t=+0.48** |

Per-fold threshold re-fitting contributes essentially nothing (rows 1→2). The damage is entirely the
sampling cadence plus the ~4× loss of sample size it causes.

**Four independent failures:**

1. **Traded continuously** (evaluate every completed bar while flat, hold, repeat) the edge collapses —
   see row 3 above.
2. **On untouched data** (2026-04-01 → 2026-07-31, never used for any fitting): 1h/24h **−0.0249%/trade,
   t=−0.14** (n=165); 1h/48h **+0.0636%, t=+0.19** (n=100); 5m/288 **−0.1609%, t=−1.00** (n=170).
   Honest caveat: this window is underpowered — it would need +0.35%/trade (24h) or +0.67% (48h) to
   reach t=2 — so it cannot *confirm* a small edge either. It simply provides no support.
3. **The filter never beat the unfiltered fade.** 1h/48h pre-cutoff: unfiltered +0.2801% (t=+2.13) vs
   filtered +0.2484% (t=+1.85). Holdout: unfiltered +0.217% vs filtered +0.064%. At 5m the filter makes
   2025 *worse* (−84.8% → −106.5%), reversing the headline "rescues 2025" claim. The entire premise was
   that the filter *adds* something.
4. **Venue mismatch.** The research computed OFI from `past_data/{SYM}/5m`, which is Binance **spot**
   (`download_past_data.py` → `data.binance.vision/data/spot`), while the live filter read **perp**
   klines from `fapi.binance.com`. The claim that live was "byte-identical to `--ofilter`" was false.
   Re-run on perp price + perp flow (pre-cutoff, 1h/48h): fold stability 6/6 → **4/6**, t 2.57 → **2.03**,
   and the filter's margin over the unfiltered fade disappears (+0.2958% vs +0.2854%).

**It also already failed its own bar.** Running the unmodified `ml_test --ofilter --timeframe 1h` today,
with the four extra months now on disk, reports the 2d disagree row at **t=+1.25, 5/7 folds** — below the
`|t|≥2 AND ≥75% sign-stable` gate the tool prints beneath its own table. No reinterpretation needed.

**A second defect this exposed.** The archived headline is the **2-day** hold, but the shipped bot
defaults to `DEFAULT_HOLD_HOURS = 24`. At the 24h hold the archived protocol itself only reaches
t=+1.09 — the deployed configuration never cleared the bar even under the flattering harness. And
contrary to the "default off" note in the old text, both creation paths (`strategy_library.rs` preset
and the create-bot form) defaulted the checkbox **ON**.

**What survives.** OFI remains a vetted *feature* (§2.3) — it is simply not a filter that improves the
fade. The unfiltered funding fade at a 2-day hold is the one thing left with a pulse (pre-cutoff
+0.28%/trade t=+2.11; holdout +0.217% t=+0.66, n=101), but its pre-cutoff 95% block-bootstrap CI is
**[−0.008%, +0.570%]** — it is *not disproven*, which is not the same as validated. Paper data, not
capital.

**Process change adopted:** every candidate must be re-run across **all** sampling offsets before it is
believed. If it only survives at a handful of them, it is not real. This check costs seconds and would
have caught this before it reached a bot.

**Status: REJECTED — removed from the product 2026-08-08.** The `--ofilter` research tool is kept
deliberately, so this rejection stays reproducible.

---

### 2.4 Bandit capital allocator — sound infrastructure, premature ⚠️

**What it is (the "don't classify the regime" idea).** Instead of predicting the market regime and switching strategies, run several strategies at once and let **realized P&L** allocate the capital. We built this as a pure, tested module with three policies:
- **Equal-weight** (the baseline: "ensemble, never switch off").
- **Softmax-over-Sharpe** — weight ∝ `exp(temperature · decayed_rolling_Sharpe)`.
- **Thompson sampling** — draw each strategy's expected reward from its posterior, allocate to the winners.

It has the two safeguards the advice (correctly) insisted on: **exponential decay** (recent performance counts more, so a strategy that stops working loses capital automatically) and a **minimum-allocation floor** (no strategy is ever starved to zero and then misses the regime turn — the "premature exploitation" guard). The risk layer (caps, sizing) sits *above* the allocator.

**How we validated it.** Reconstructed four genuinely different daily strategy streams on BTC — buy&hold, drawdown-shield, a mean-reversion range strategy, and the funding fade — and walk-forwarded each policy.

**Result:**

| policy | CAGR | maxDD | Sharpe | beats equal-weight (out-of-sample) |
|---|---|---|---|---|
| equal-weight | +15% | 26% | 0.74 | — (baseline) |
| **softmax** | +21% | 22% | **0.82** | only **3/5** folds |
| thompson | +1% | 41% | 0.19 | 1/5 (too noisy with few arms) |
| _shield alone (best single)_ | +33% | 29% | _0.98_ | — |
| _buy & hold_ | +34% | 48% | _0.85_ | — |

**Verdict: ⚠️ works exactly as designed, but it's premature.** Softmax correctly down-weights the losing strategies and beats equal-weight on the full sample — but only marginally out-of-sample (3/5 folds), and **no policy beats just statically running the single best strategy** (the shield, Sharpe 0.98) or buy-and-hold's raw return. With a basket of 2 good + 2 losing arms, the bandit's only real job is "avoid the losers," and if you already know which strategy is best, static selection wins.

**The condition for it to matter:** a bandit earns its keep only with **≥3 individually-positive strategies whose leadership genuinely rotates** by regime. We don't have that yet (only the shield and pooled-funding are validated-positive, on different instruments). OFI was the hoped-for third arm — and it didn't graduate (sub-cost, §2.3).

**Status:** validated **infrastructure** (`src/portfolio/bandit_allocator.rs`, 6 unit tests), ready to drive a live allocation worker the day the strategy roster justifies it. Not wired to live capital.

---

## 3. Where each thing stands

| Strategy / component | Real edge? | Clears fees? | Live? |
|---|---|---|---|
| Funding fade (BTC+ETH) | ✅ yes | ✅ yes (taker) | ✅ wired; needs operator flag to place real orders |
| Drawdown-Shield (MA gate + vol-target) | ✅ yes (drawdown reducer, not alpha) | ✅ robust at daily rebalance | engine gate exists; backtest-faithful; bot-only |
| Regime throttle on the shield | ❌ no (redundant) | — | not shipped |
| OFI — standalone directional fade | ✅ yes (as a feature) | ❌ no (sub-cost as a taker) | not tradeable on its own |
| OFI — divergence filter on funding | ❌ no (t=2.75 was a sampling artifact) | ❌ does not beat the unfiltered fade | **REJECTED 2026-08-08**, removed from the product |
| Bandit allocator | ⚠️ as-designed | — | infrastructure only |

---

## 4. Open questions / honest next steps

1. **Re-audit the funding fade itself (`--fpool`, t≈3.36) under an execution-faithful protocol.** It is the one remaining claimed edge, and it was validated by the same family of harness that produced the withdrawn OFI result (§2.3b). Until that is done, treat the fade as unconfirmed. Same for the `--fstack` persistence filter, which still ships defaulted ON.
2. **A genuine third positive sleeve** is the gate for the bandit going live. The OFI-filtered fade was the leading candidate and is now rejected; the cash-and-carry funding-yield (market-neutral) is what remains.
3. **Open-interest / liquidation data** is being collected live (multi-month wait, no free historical source) — still the outstanding hope for the 2025 failure mode, now that the OFI divergence filter has been withdrawn.
4. **Maker-side execution** would also change the standalone-OFI verdict — a 3bp edge matters a lot if you earn the spread instead of paying it. Untested.

---

## 5. Reproduce it yourself (tooling added/extended this round)

All in the research harness `src/bin/ml_test.rs` (run from `AgonTrade_Bot/`):

| Command | What it does |
|---|---|
| `ml_test BTCUSDT --timeframe 1h --horizon 12 --ic --permtest` | Information-coefficient screen with permutation test. Now includes the `ofi`/`ofi_z`/`ofi_cum` and funding columns. The "does this predict at all?" gate. |
| `ml_test --osweep --timeframe 1h` | **NEW.** OFI cost-aware holding × conviction sweep (both `ofi_cum` and mean-zero `ofi_z` forms) + combine-gain-vs-funding test. The "can you actually trade it net of fees?" gate. |
| `ml_test --ofilter --timeframe 1h` | OFI-as-a-filter on the funding fade. **Kept only to keep the §2.3b rejection reproducible — its fold-boundary sampling is exactly the defect that manufactured the false positive. Do not use it to validate anything.** |
| `ml_test --ddwf` | Drawdown-Shield walk-forward vs buy&hold across the universe. Now also reports the **regime-throttle** A/B comparison. |
| `ml_test --bandit --timeframe 1h` | **NEW.** Reconstructs a multi-strategy basket on one instrument and walk-forwards each allocation policy (equal-weight / softmax / Thompson) vs the single best arm and buy&hold. |
| `ml_test --fsweep` / `--fpool` / `--fequity` | The original funding-fade vetting (holding sweep / pooled significance / equity curve). |

Code added this round:
- `src/portfolio/bandit_allocator.rs` — pure allocation policies (softmax-Sharpe, Thompson-Gaussian, decay, water-filling floor), 6 unit tests.
- `src/research/ic.rs` — OFI loader + causal aligner (`load_taker_flow_csv`, `align_taker_flow`) with ms/µs timestamp normalization.
- `src/strategy_library.rs` — `funding_fade_majors` catalog preset (+ frontend `apply_strategy_template` support for the `funding_fade` bot type).

---

_Discipline note: of the four things investigated this round, one was already a real edge (funding), one was redundant (throttle), one was real-but-sub-cost (OFI), and one was sound-but-premature (bandit). Three "no/not-yet" verdicts out of four is the system working — each avoided ship would have cost money or added risk in production for no gain._

---

## 6. Follow-up research (2026-06-28)

### 6.1 New data sources — basis (redundant), macro (no lead-lag)
- **Spot–perp basis** (`ml_test --ic` now screens `basis`/`basis_z`/`basis_mom`): survives on BTC but *weaker* than funding/OFI, noise on SOL where funding is also noise — a redundant, noisier funding proxy (basis *is* what funding is derived from). Not new alpha.
- **Cross-market macro** (`--ic --timeframe 1d`; FRED S&P/Nasdaq/VIX/DXY/10Y/2Y in `past_data/macro/`): **no significant next-day predictive edge** (all p>0.05). A suggestive contrarian-to-equities tilt, but the stock–crypto link is *contemporaneous* (both risk assets), not a tradeable lead-lag. Underpowered at daily frequency.

### 6.2 Regime conditioning of the funding fade (`--fregime`) — suggestive, not deployable
Does the fade's edge depend on the BTC-dominance / ETH-BTC regime? Bucketing fade trades into terciles of ETH/BTC momentum and a BTC-vs-alt-basket dominance proxy: the fade does **better when ETH/BTC is falling** (risk-off / BTC dominance rising — 2d `low` bucket +0.39%/trade) and worse when rising, **monotone at both horizons** — intuitive (crowded positions unwind in risk-off). But **no bucket clears |t|≥2 or the sign-stability bar** (best t≈1.5), the tercile split is underpowered, and it's **dominated by the OFI divergence filter** (t=2.75) we already have. Not worth a regime gate.

### 6.3 The honest multi-sleeve book (`--book`) — diversification is real; equal-weight wins
Allocate one pool across the three validated strategies — **fade + carry + shield** (BTC+ETH daily):

| | fade | carry | shield | **equal-weight book** |
|---|---|---|---|---|
| Sharpe | 0.24* | 13.85† | 0.85 | **0.96** |
| maxDD | 53% | 1%† | 32% | **22%** |

- **The sleeves are genuinely uncorrelated** (all pairwise \|corr\| ≤ 0.10), and the **equal-weight book is smoother** (Sharpe ~1, DD 22%) than any directional sleeve alone — the "diversify + risk layer" thesis delivering a real, sellable product.
- **The bandit allocator still does NOT beat equal-weight**, even with three *real* uncorrelated sleeves (softmax tilts into carry for lower DD but doesn't robustly beat equal-weight OOS; Thompson over-explores). **Verdict: ship equal-weight allocation; the bandit stays shelved.**
- \*The daily fade proxy here is weak (Sharpe 0.24) vs the real hourly+OFI-filter fade (~1) — so the real book is if anything *better* than shown. †Carry's Sharpe/DD are **inflated** (gross of basis mark-to-market risk) — any Sharpe-chaser over-weights it, so **cap carry's weight**.
- **Honest pitch:** an equal-weight, carry-capped fade+carry+shield book = smoother, uncorrelated crypto exposure (Sharpe ~1, DD ~22% vs BTC-hold's ~75%) — **not a market-beater** (BTC-hold +34% CAGR vs book +14%), but the most sellable *honest* product.

### 6.4 New tooling
`ml_test --osweep --ofilter --bandit --fregime --book` (+ basis/macro columns in `--ic`); `src/bin/l2_collector.rs` (order-book collector); `live_collector` heartbeat. Data: `past_data/macro/`.

---

## 7. Newer strategy sleeves — profitability audit (2026-07-16)

Scope: the strategy types added since the funding-fade work that had **never been held to the house bar** — market making, grid, the options VRP short-vol book, Donchian breakout, and the Polymarket prediction-arb. Same standard as everything above: net of fees, walk-forward, vs buy&hold, deflated/probabilistic Sharpe, willing to return a "no". Each verdict is now backed by a **committed, offline-reproducible** binary (the old options bins fetched Deribit live and could not be reproduced).

| # | Strategy | Verdict | Status |
|---|---|---|---|
| 1 | **Market making** (bar-driven maker) | ❌ **FAIL** — loses *before fees*. Adverse selection > spread captured. | Backtest committed; strategy stays paper/experimental |
| 2 | **Grid** (spot mean-reversion) | ⚠️ **WEAK** — tight grids FAIL (breached to death); wide ±40% beats a down-market buy&hold but **fails the overfitting haircut**. | Backtest committed; a drawdown tool, not a return edge |
| 3 | **Options VRP** (put-skew iron condor) | ⚠️ **UNRATIFIED** — looks like +18%/yr NET but rests on **~15 independent trades** with no vol-crash in-window; classic short-vol tail risk. | Made offline-reproducible; **do not size on it** |
| 4 | **Donchian** (Turtle breakout) | ⚠️ **MIXED** — beats buy&hold on return (via drawdown avoidance) but **deflated Sharpe < 0**. | Verdict committed; drawdown tool, not haircut-proof alpha |
| 5 | **Polymarket prediction-arb** | detector sound; **live path had money-losing bugs — fixed**. Profitability is live-capture-bound, not backtestable offline. | Live path hardened (fail-closed); still triple-gated OFF |

**One-sentence summary:** none of these five is a validated, fee-clearing return edge — market making is a hard *no* (negative before fees), grid and Donchian are *drawdown tools* whose apparent outperformance dies under the multiple-testing haircut, options VRP is *promising but unprovable* on the available sample, and Polymarket's detector is fine but its live executor had real bugs that are now closed. The funding fade remains the only ratified return edge.

### 7.1 Market making — loses before it even pays a fee ❌

**Test.** `market_making_backtest` drives the real `desired_quotes` / `apply_fill` functions over every 5-minute bar in `past_data/` (10 majors, ~4.5y, 4.5M+ quote fills), marking inventory to market each bar and flattening at the end. The fill model is *bracketed* so the truth is bounded, not cherry-picked: **THROUGH** (a quote fills only when price trades strictly past it — the adverse-selection floor) and **TOUCH** (fills on a mere touch — the optimistic ceiling). Net of a 1 bp maker fee + a 5 bp taker to flatten. Per-fill economics in bps of traded notional, so horizon/book-size can't distort the number.

**Result (both fill models, essentially identical):**

| half-spread | raw bps (pre-fee) | fee bps | **net bps/fill** | pooled ann Sharpe |
|---|---|---|---|---|
| 2 bp | −1.39 | 1.00 | **−2.39** | −16.6 |
| 20 bp | −0.85 | 1.00 | **−1.85** | −6.3 |
| 80 bp | −0.23 | 1.00 | **−1.23** | −0.7 |

**Verdict: ❌ FAIL, decisively.** The `raw` column is **negative at every spread before a cent of fees** — the maker's spread capture is smaller than the adverse selection it eats. **Root cause:** a 5-minute bar's realized range (tens of bps) dwarfs any spread you'd quote, so a bar-driven maker with no queue model is *pure adverse selection* — it gets filled precisely when price is running through it. Widening the quote shrinks the bleed toward zero (and trades far less) but never turns positive. Deflated Sharpe −8.3, PSR 0. This is the textbook "you need queue priority / rebates / a real spread edge to make money as a maker," now measured on our own data.

**Correctness fix shipped alongside:** the engine surfaced `realized_quote_pnl` **gross of fees** in the decision journal — misleadingly positive for a strategy whose thin capture fees erase. Added `MarketMakingState::fees_quote_paid` + `net_realized_quote_pnl()`; the journal now reports the **net** figure.

### 7.2 Grid — a drawdown tool that fails the haircut ⚠️

**Test.** `grid_backtest` runs the real `bootstrap` / `on_fill` / `check_stops` as **sequential static grids** on daily bars (faithful to the engine, which halts on a stop breach): a grid harvests while in range, gets stopped out on a breach (leftover inventory liquidated at the breach, taker-charged), then a fresh grid re-centres — exactly how an operator runs it. Net of fees, vs buy&hold, deflated across the width sweep.

**Result:** tight grids are a **FAIL** — ±10% breaches 69–188 times per symbol and bag-holds losses, ending well below buy&hold. The **wide ±40%** grid returns +22% mean vs buy&hold's −32% and beats b&h **9/10** — but pooled Sharpe is only **0.17** and **deflated Sharpe = −0.46 (PSR 0)**: it does **not** clear the multiple-testing haircut. The wide grid is a slow accumulator that dodged the full alt drawdown (same lesson as the Drawdown-Shield), not a robust edge. **Verdict: ⚠️ WEAK** — don't ship it as a return strategy; its only real property is drawdown reduction, and it's not haircut-proof even at that.

### 7.3 Options VRP short-vol — promising, unprovable on the sample ⚠️

**Test.** `options_offline_verdict` makes the strategy **reproducible offline** for the first time: it joins local `past_data/macro/DVOL_{BTC,ETH}.csv` (daily Deribit vol index) with local daily closes (from 5m klines) by calendar day, then runs the exact live headline config from `options_final_backtest` (put-skew iron condor, 30Δp/20Δc/10Δ wings, z-gated, 30 DTE, 50% TP / 200% stop, net of modelled bid/ask + fees). Three methodology fixes over the live bins: **(a)** non-overlapping 30-day entries (the live bins ladder weekly → ~4× overlap → autocorrelated "independent" trades), **(b)** an honest **t-statistic** on the independent OOS trades (not just "≥3/5 folds positive"), **(c)** consistent annualization from the entry cadence.

**Result (2.45y aligned):** BTC +0.79%/trade (t=+1.47, n=9), ETH +2.23%/trade (t=+5.82, n=6), pooled ~**+18%/yr NET**, 89–100% win rate. **Verdict: ⚠️ UNRATIFIED.** The headline looks strong, but: (1) only **15 independent OOS trades** — you cannot ratify a *monthly* strategy on ~2 dozen trades, and ETH's t=5.82 sits on **6** z-gate-selected trades; (2) 89–100% win rates are the **short-vol signature** (win small often, lose big rarely) and the aligned window contains **no vol-crash**, so the rare large loss simply isn't in-sample; (3) the collected premium leans on a *modelled* (not historical) skew. Honest call: **promising, do not size on it** until there are far more independent trades spanning at least one vol blow-off. This is a stricter — and more truthful — verdict than the live bins' "PASS on 3/5 folds".

### 7.4 Donchian breakout — beats buy&hold, fails the haircut ⚠️

**Test.** `donchian_backtest` promotes the old `#[ignore]`d in-module self-check to a committed verdict: the real `decide` state machine over daily majors, net of a 10 bp taker round-trip, three configs (classic 20/10, +trade-dependency+55-failsafe, +2N ATR stop), then the **deflated Sharpe across all 30 config×symbol trials** — the haircut the old self-check never applied.

**Result:** all three configs beat buy&hold on mean return (best: +76% vs −9%, beats b&h 7/10) because trend-following sidesteps the brutal alt drawdowns (SOL/DOGE/ADA/AVAX buy&hold −30% to −89% while Donchian stays positive). **But** win rates are 30–40% (few big winners — the +76% rides on XRP +246%/SOL +218%/AVAX +186%, textbook small-sample dispersion) and **deflated Sharpe = −0.87 (PSR 0)**: it does **not** clear the overfitting haircut. **Verdict: ⚠️ MIXED** — a real drawdown/tail benefit (consistent with the Drawdown-Shield finding), **not** a haircut-proof return edge.

### 7.5 Polymarket prediction-arb — detector fine, live executor had real bugs (now fixed)

Profitability here is **not backtestable offline** (no historical order-book snapshots on disk; the edge is whether a sub-$1 window can actually be *captured* against faster co-located bots — a live-only question, already surfaced by `examples/polymarket_probe.rs`). The detection math is sound and fee-honest (9 unit tests). But the **live execution path** (gated triple-OFF, and self-documented "NOT END-TO-END VERIFIED") had three money-losing bugs, now fixed:

- **Phantom-fill settlement (critical).** Legs were placed FOK and any HTTP 2xx was treated as filled — but a *killed* FOK also returns 2xx (`success:false` / `status:"unmatched"`). The on-chain merge/settle then ran against a set we didn't hold. Fixed: `submit_clob_order` now returns a `ClobFill { matched }` computed **fail-closed** (`fok_matched`, +unit test) — an ambiguous/missing status counts as *unfilled*, and the irreversible on-chain step runs **only** after every leg is confirmed matched.
- **Sell-before-mint.** The overpriced path placed sell orders and only then surfaced the `splitPosition` calldata — but you must mint the set on-chain **before** you can sell it. Reordered: split first, then sell.
- **Naked partial fills.** A partial now **aborts loudly** naming the stranded leg for manual unwind (no automated unwind on an unverified signing path — that could deepen the loss), instead of silently proceeding. Neg-risk baskets (no `NegRiskAdapter` merge wired) guard the same way and are held to resolution explicitly.

**Verdict:** the paper detector is safe to keep scanning; the live path is *safer* now but still must not touch funds until the signing/CTF encodings are diffed against `py-clob-client` and a tiny live order is verified.

### 7.6 New tooling
`src/bin/market_making_backtest.rs`, `src/bin/grid_backtest.rs`, `src/bin/donchian_backtest.rs`, `src/bin/options_offline_verdict.rs` (all offline, reproducible from `past_data/`). Arbitrage repo: `exchanges/polymarket_exec.rs` fail-closed fill detection + reordered execution.

_Discipline note: five sleeves audited, zero new ratified return edges — one hard "no" (market making), two "drawdown-tools-not-alpha" (grid, Donchian), one "promising-but-unprovable" (options VRP), and one "detector-fine-but-fix-the-executor" (Polymarket). Consistent with everything above: the edge lives in the risk/portfolio layer and in orthogonal non-price signals, not in more entry strategies._

---

## 8. Options structures + FUTURES long/short (2026-07-23)

Full write-up: `docs/OPTIONS_AND_FUTURES_RESULTS_2026-07-23.md`. Two gaps in §7 were closed: options
was tested on only *one* structure, and **every** backtest in the entire program had been long-only.

> **UPDATE 2026-07-23 — crash-inclusive re-test (`docs/OPTIONS_CRASH_INCLUSIVE_RETEST_2026-07-23.md`).**
> Extended DVOL back to 2021-03 (now includes LUNA + FTX). Adding the crashes **halved the edge**
> (strangle +25.5→+12.6%/yr, condor +19.9→+7.4%/yr) and **collapsed the headline t=25.52 to t=0.70**
> — confirming it was a small-sample artifact. The ATM/OTM "sign flip" mostly **dissolved** (−48→−8.7%/yr):
> it was the crash-free *window*, not a gamma truth — the ATM straddle just stops out 4× as often
> (29% vs 8%) because its fat premium makes the 200% stop a −25% event. **Stress test:** a naked seller
> loses **−25% to −48% in a single −40% month**, erasing 3–4 years of premium; only defined-risk
> condors survive (capped at ~−9%, but then barely out-earn zero). Tail stats: skew −0.8 to −3.0, fat
> tails, "1 loss = 4–7 wins". **Still UNRATIFIED — now for a measured reason.** The one thing that got
> *stronger* is the entry rule: sell only rich IV, ideally after a vol spike. Numbers below are the
> original 2.45y run; the tables above supersede them.

### 8.1 Options — six-structure sweep ⚠️ still UNRATIFIED, and now visibly fragile

Generalized the offline verdict bin to a leg-list engine and swept six structures (offline, local
DVOL, non-overlapping 30-day trades, per-leg costs), pooled BTC+ETH:

| structure | n | ann NET |
|---|---:|---:|
| short strangle 25Δ | 15 | **+25.5%/yr** |
| put-skew condor | 14 | **+19.9%/yr** |
| symmetric condor 20Δ / short put 30Δ | 15 / 15 | +6.3% / +5.9% |
| LONG straddle ATM (control) | 12 | −43.8% |
| **short straddle ATM** | 12 | **−48.1%** |

- ✅ **The entry rule is validated:** high-IV entries beat low-IV on both underlyings and across the
  winning structures (BTC strangle +1.62 vs +0.35 %/trade; short put +1.97 vs −0.60). *Sell vol only
  when vol is rich* — exactly what the live z-gate does.
- ✅ **The long-vol control loses** (−43.8%/yr), the mirror image you'd expect if a real premium is
  being collected.
- ❌ **But short ATM straddle loses −48%/yr while short 25Δ strangle makes +25%/yr.** A robust VRP
  should not flip sign between two adjacent short-vol structures (likely: ATM gamma triggers the
  200% stop on ordinary moves). **Structure-fragile = fragile finding.**
- Best cell (ETH strangle) shows t=+25.52 on **6 trades** — deflated Sharpe PSR 0.936 < 0.95, so the
  haircut correctly refuses it. Still no vol-crash in the 2.45y window ⇒ the left tail is unmeasured.

**Verdict: mechanism real and theory-consistent; strategy unratified and structure-fragile. Do not size on it.**

### 8.2 Futures long/short — the short side profits in a bear, but ranges eat it 🔑

New `src/backtest_futures.rs` charges **real historical funding** per bar on the signed notional
(long pays a positive rate, short is credited). Donchian re-run with `allow_short`, grid re-run as a
symmetric two-sided perp grid.

**Donchian, classic 20/10, annualized mean return in-regime:**

| regime | SPOT long-only | **FUT long+short** | buy&hold | bars |
|---|---:|---:|---:|---:|
| **downtrend** | −44.2 | **+31.4** ✅ | −194.0 | 4,664 |
| **range** | −44.6 | **−91.3** ❌ | +14.2 | 6,187 |
| uptrend | +164.9 | +102.0 | +281.9 | 4,049 |

**This qualifies the program's central thesis.** For the first time, a strategy *profits* in a bear
(+31.4%/yr) rather than merely losing less — the "defense only" conclusion was partly an artifact of
never testing shorts. But the short side doubles the whipsaw in **ranges** (−91.3%/yr), and there are
more range bars than downtrend bars, so overall long/short is **worse** (−57.9% vs +21.0% mean; every
L/S variant underperforms its long-only twin). Funding is not the culprit — shorts were *credited*
funding most of the sample and still lost; crypto downside breaks V-reverse and squeeze shorts.

**Grid (spot → futures two-sided):** ±10% −70.8% → **−16.5%**; ±20% −41.2% → **+5.1%**; but ±40%
+22.4% → **−8.1%**, and futures Sharpes are ≈0 at every width. The wide spot grid's "beats b&h 9/10"
was **directional** (bag-holding through a bearish sample), not a grid edge — making the grid genuinely
market-neutral reveals ~zero edge. A useful false-positive catch.

**Market making** needed no re-test: it already carries signed inventory (two-sided by construction).
Verdict unchanged — negative in every regime, before fees.

**Net:** no verdict from §7 is overturned. The one real update is that **the short side is where the
unrealized upside lives**, gated behind a reliable regime classifier — which §2.2 (regime throttle =
timing drag) and §2.4 (bandit ≤ equal-weight) both say this program has not yet built. Treat a
regime-gated short sleeve as a **hypothesis**, not a result.
