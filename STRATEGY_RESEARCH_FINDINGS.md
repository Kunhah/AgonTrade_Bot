# Strategy Research Findings

_Last updated: 2026-06-27. Scope: the strategy/regime/allocation work done in response to the "how to fix the indicators" and "better regime filter" advice. Everything here is reproducible with the `ml_test` modes listed at the bottom._

---

## 0. TL;DR — what we tested and what's true

| # | Thing we tested | Verdict | Status |
|---|---|---|---|
| 1 | **Funding fade** (fade crowded BTC/ETH funding) | ✅ **Real, validated edge** (t=3.36, net Sharpe ~1.15) | **LIVE-WIRED** + now a catalog preset. Live orders need an operator flag |
| 2 | **Regime throttle** on the Drawdown-Shield (vol-blowoff + trend-slope cut) | ❌ **Timing drag** — doesn't beat the plain shield | Tested, **not shipped**. Harness kept as tooling |
| 3 | **Order-Flow Imbalance (OFI)** as a directional signal | ⚠️ **Real + orthogonal, but SUB-COST** — can't pay fees as a standalone trade | Vetted **feature**, not a tradeable sleeve |
| 3b | **OFI as a _divergence filter_ on the funding fade** | ✅ **Real** (t=2.75 pooled, 6/6 folds, per-coin corroborated) **— and it rescues the funding fade's 2025 loss (−74% → −9%)** | **WIRED** into the live funding-fade bot (opt-in, paper-first) |
| 4 | **Bandit allocator** (let P&L allocate capital, don't classify the regime) | ⚠️ **Works as designed, but premature** — can't beat equal-weight robustly yet | Validated **infrastructure**, not live |

**One-sentence summary:** the only deployable, fee-clearing edge is the **funding fade** (already live) — and the most promising new lead is **using OFI to filter it** (trade the fade only when live order flow is *diverging* from the crowd, not confirming it).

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

**Status:** vetted **feature**, not tradeable on its own. But see §2.3b — used as a *filter* on funding, it earns its keep.

---

### 2.3b OFI as a divergence filter on the funding fade — the best new lead ✅

**The honest use of a real-but-sub-cost signal.** OFI can't be traded directly (§2.3), but it carries information that's *independent* of funding. So the question: does the live order flow improve the funding fade? We split each validated funding-fade trade by the contemporaneous order flow:
- **AGREE** — funding positioning and live flow are crowded the *same* way.
- **DISAGREE** — live flow is going the *opposite* way to the crowded funding side.

**The result was the opposite of the naive hypothesis — and it's the divergence that matters:**

| hold | variant | net/trade | t-stat | net Sharpe | folds positive |
|---|---|---|---|---|---|
| 2d | baseline (funding alone) | +0.19% | +1.06 | 0.42 | 5/6 |
| 2d | **disagree (flow diverges)** | **+0.63%** | **+2.75** | **1.09** | **6/6 ✅ real** |
| 2d | agree (flow confirms) | −0.15% | −0.54 | −0.21 | 2/6 |

It passes the project's real-edge bar (|t|≥2 **and** ≥75% sign-stable), it's the only one of 12 cells that does, and it's **corroborated on each coin alone** (BTC: t=1.92, 6/6; ETH: t=2.03, 5/6 — pooling tightens it, exactly like the original funding edge). The pattern is coherent: `disagree` strengthens monotonically with holding horizon (12h→1d→2d: t = 0.30 → 1.75 → 2.75), while `agree` goes negative.

**Why it makes sense (and why it might fix the funding fade's worst failure).** The funding fade bets crowded positioning reverts. The live order flow tells you *whether the reversal has started yet*:
- **Flow still confirms the crowd** (agree) → the crowd is *still actively piling in* → the move has momentum → fading it gets run over. **This is exactly the 2025 failure mode** (fading funding into a trend).
- **Flow diverges from the crowd** (disagree) → the unwind/squeeze is already underway → the fade works.

So OFI is the live-flow signal that funding positioning alone can't see: "is the squeeze starting?"

**The decisive test — does it rescue 2025?** The funding fade's one bad year was 2025 (it lost fading into a trend that never reverted). Per-year net returns (sum, 1× notional, pooled BTC+ETH) at the **validated 1-day hold**:

| variant | 2023 | 2024 | **2025** | 2026 |
|---|---|---|---|---|
| baseline (funding alone) | +38% | +97% | **−74%** | −8% |
| **disagree (divergence filter)** | +29% | +99% | **−9%** | −11% |
| agree (confirmation) | +8% | −2% | **−65%** | +3% |

**Yes — decisively.** The divergence filter cuts the 2025 loss from **−74% to −9%** while keeping the bull years almost untouched (2024: +97% → +99%). And it confirms the mechanism: the **`agree` trades are where the 2025 loss lives** (−65%) — the filter works by discarding exactly the "fade into momentum" trades that caused the failure. At the 2-day hold, `disagree` beats baseline in *every* year, 2025 included (+35% vs +19%).

**Honest caveats:** the 2025 rescue is in-sample to the hypothesis (one 2022–2026 epoch) — but it's corroborated by 6/6 fold sign-stability, by BTC and ETH *independently*, by a monotone horizon dose-response, and by the mechanism (the `agree` side concentrating the losses) being exactly what was predicted *before* looking at the per-year split. The filter keeps ~44% of trades; the cadence-honest net Sharpe still beats baseline. Not yet wired to a bot.

**Status: WIRED (opt-in, paper-first).** It's now an optional **"Order-flow divergence filter"** on the live `funding_fade` bot — config `ofi_divergence_filter` (default off), a checkbox in the create-bot form, with live `ofi_z` computed from Binance perp klines via the *same* aligner as the research (byte-identical to `--ofilter`). When on, the bot opens a fade only if `sign(ofi_z) ≠ sign(funding_z)`, and fail-closes (no entry) if live flow is unavailable. Inherits the funding-fade live gate (`FUNDING_FADE_LIVE_ENABLED`), so a filtered bot paper-trades until an operator enables real orders. Not yet validated live. It **fixes the funding fade's worst failure mode for free** (on-disk/live taker volume, no OI/liquidation data needed).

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
| OFI — divergence filter on funding | ✅ yes (t=2.75, 6/6 folds) | ✅ improves funding's net (Sharpe 0.42→1.09) | research-validated; **best next to wire** |
| Bandit allocator | ⚠️ as-designed | — | infrastructure only |

---

## 4. Open questions / honest next steps

1. **Validate the wired OFI divergence filter live (paper-first).** The filter is now wired into the `funding_fade` bot (opt-in checkbox; §2.3b). Remaining: run a filtered funding-fade bot in paper mode and confirm the live `ofi_z` and entry decisions track the research, then consider enabling it on the live gate. The decisive forward test is whether it keeps avoiding "fade into a trend" losses on *new* data.
2. **A genuine third positive sleeve** is the gate for the bandit going live. Candidates: the cash-and-carry funding-yield (market-neutral, already validated), or the OFI-filtered funding fade as a distinctly-better sleeve.
3. **Open-interest / liquidation data** is being collected live (multi-month wait, no free historical source) — was the hoped-for fix for the 2025 failure mode; the OFI divergence filter may get there first and for free.
4. **Maker-side execution** would also change the standalone-OFI verdict — a 3bp edge matters a lot if you earn the spread instead of paying it. Untested.

---

## 5. Reproduce it yourself (tooling added/extended this round)

All in the research harness `src/bin/ml_test.rs` (run from `EpochalQuant_Bot/`):

| Command | What it does |
|---|---|
| `ml_test BTCUSDT --timeframe 1h --horizon 12 --ic --permtest` | Information-coefficient screen with permutation test. Now includes the `ofi`/`ofi_z`/`ofi_cum` and funding columns. The "does this predict at all?" gate. |
| `ml_test --osweep --timeframe 1h` | **NEW.** OFI cost-aware holding × conviction sweep (both `ofi_cum` and mean-zero `ofi_z` forms) + combine-gain-vs-funding test. The "can you actually trade it net of fees?" gate. |
| `ml_test --ofilter --timeframe 1h` | **NEW.** OFI-as-a-filter on the funding fade: splits the validated fade by whether live order flow agrees/disagrees with the crowd, with per-fold sign-stability. The "does this orthogonal signal improve a real edge?" test. |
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
