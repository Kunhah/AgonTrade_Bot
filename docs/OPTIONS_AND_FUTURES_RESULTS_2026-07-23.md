# Options Structure Sweep + Futures Long/Short Results

**Date:** 2026-07-23
**Extends:** `STRATEGY_PROFITABILITY_AUDIT_2026-07-16.md` (pooled verdicts) and
`STRATEGY_REGIME_BREAKDOWN_2026-07-16.md` (per-regime results).
**Two questions answered:**
1. **Options** — the earlier audit tested *one* structure (a put-skew iron condor). Does the
   result hold across the real structure families, and is short-vol actually the right side?
2. **Futures long/short** — every prior backtest was **long-only** (spot grid, long-only
   Donchian). The whole research program concluded "these are defensive, they can only *lose
   less* in a bear." **Does adding the short side turn that into an actual profit?**

**Status:** uncommitted, not deployed. Fully reproducible offline from `past_data/`.

---

## 0. TL;DR — the two headline findings

**① Options: the "edge" flips sign between adjacent structures — that's a fragility red flag, not a green light.**
Short OTM vol looks good (25Δ strangle **+25.5%/yr**, put-skew condor **+19.9%/yr**), but a short
**ATM** straddle *loses* **−48%/yr** and a long ATM straddle loses **−44%/yr**. A robust variance-risk
premium should not reverse sign between a 25Δ strangle and an ATM straddle. Combined with 4–6
independent trades per cell and no vol-crash in the window, the verdict stays **UNRATIFIED**.

**② Futures shorts DO convert "lose less" into real profit in a downtrend — but you pay for it in ranges, and ranges dominate.**
Long/short Donchian in a **downtrend earns +31.4%/yr** (vs long-only's −44.2%, vs buy&hold's −194%).
That is the first time in this entire research program that a strategy *profits* in a bear rather
than merely bleeding less. **But** in **ranges** it loses **−91.3%/yr** (vs long-only −44.6%), and
there are more range bars (6,187) than downtrend bars (4,664) — so overall the short side makes
Donchian **worse**: −57.9% vs +21.0% mean return.

> **The refined thesis:** the short side is not useless — it's *regime-specific*. It's a genuine
> bear-market profit engine bolted to a range-market disaster. Extracting it requires a reliable
> regime classifier, which this program has repeatedly failed to build (the regime throttle was
> net timing drag; the bandit couldn't beat equal-weight). So the honest conclusion stands with a
> footnote: **defense is still the deliverable, but the short side is where the unrealized upside
> actually lives.**

---

## 1. Options — six-structure sweep

### 1.1 Method

`src/bin/options_offline_verdict.rs` was generalized from one hard-coded condor to an arbitrary
**leg-list** structure engine, so the real families can be compared on identical machinery:

- **Data:** local `past_data/macro/DVOL_{BTC,ETH}.csv` (daily Deribit vol index) joined by UTC day
  to local daily closes. ~2.45y aligned. 100% offline/reproducible.
- **Trades:** 30 DTE, **non-overlapping** entries (step = DTE), so the t-stat is honest.
- **Execution:** modelled per-leg bid/ask (wider on low-delta wings), limit-at-mid capturing ~70%,
  round-trip taker fee on **every** leg, day-by-day mark-to-market with 50% take-profit / 200% stop,
  else settled at expiry intrinsic. Skew model: wings up to +5 vol pts, puts +3 pts over calls.
- **Gating:** short-vol structures only enter when implied vol is **rich** (z ≥ τ, τ tuned in-sample
  per fold); the long-vol structure enters when vol is **cheap** (z ≤ −τ). This is an internal
  consistency check — if the variance risk premium is real, these two should give opposite signs.
- **Haircut:** deflated / probabilistic Sharpe across all 12 (structure × underlying) cells.

### 1.2 Results — pooled BTC + ETH

| Structure | n OOS trades | mean %/trade | annualized NET |
|---|---:|---:|---:|
| **short strangle 25Δ** | 15 | **+1.887** | **+25.5%/yr** |
| **put-skew condor** (30Δp/20Δc, 10Δ wings) | 14 | **+1.540** | **+19.9%/yr** |
| symmetric condor 20Δ | 15 | +0.411 | +6.3%/yr |
| short put 30Δ | 15 | +0.495 | +5.9%/yr |
| LONG straddle ATM | 12 | −3.773 | −43.8%/yr |
| **short straddle ATM** | 12 | **−3.950** | **−48.1%/yr** |

Best single cell: **ETH short strangle, t = +25.52** on **n = 6** trades, 100% win rate.
Deflated Sharpe across 12 cells = 5.297, **PSR = 0.936** (below the 0.95 bar).
**VERDICT: WEAK / UNRATIFIED.**

### 1.3 What it means

**a) The winner is OTM short vol.** Selling 25-delta strangles and put-skewed condors — collecting
premium on options that are *out of the money* — produced +20 to +25%/yr net in this window, with
80–100% win rates. That is the classic variance-risk-premium profile.

**b) Entry IV is the real signal, and it's consistent.** Across the winning structures, entries made
when implied vol was **rich** beat entries when it was cheap, on both underlyings:

| structure (BTC) | high-IV entries | low-IV entries |
|---|---|---|
| short strangle 25Δ | **+1.62%/trade** (100% win) | +0.35%/trade (75% win) |
| short put 30Δ | **+1.97%/trade** (100% win) | −0.60%/trade (80% win) |

This validates the z-score gate the live system already uses: *only sell vol when vol is expensive.*
It is the most theory-consistent finding in the sweep.

**c) The long-vol control behaves as predicted.** The long ATM straddle — the opposite bet, gated on
*cheap* vol — loses −43.8%/yr. If the premium were an artifact you'd expect noise, not a clean
mirror. That's genuine evidence a premium is being collected.

**d) …but the ATM short ALSO loses, and that's the problem.** A short ATM straddle loses −48.1%/yr
while a short 25Δ strangle *makes* +25.5%/yr. Both are "short vol." A robust premium should not
reverse sign between two adjacent short-vol structures. The most likely mechanism: ATM options carry
the most gamma, so the 200%-of-premium stop is hit by ordinary moves, converting a theoretically
positive-expectancy trade into a stop-loss machine. Either way, **the result is highly sensitive to
structure choice, which is the signature of a fragile finding.**

**e) The sample cannot ratify any of it.** 4–6 independent trades per cell. ETH's t = 25.52 sits on
**six** trades with a 100% win rate — that is the multiple-comparison trap in its purest form, and
the deflated Sharpe correctly refuses to bless it (PSR 0.936 < 0.95). And the binding problem is
unchanged from the earlier audit: **there is no volatility crash in the 2.45-year window**, so the
short-vol left tail — the only thing that actually matters for a strategy that wins 90% of the time —
is entirely unmeasured.

**Options verdict: the mechanism (sell rich OTM vol) is real and theory-consistent, but the
strategy is unratified and structure-fragile. Do not size on it.**

---

## 2. Futures long/short — does the short side rescue anything?

### 2.1 Method

Prior backtests were long-only. To test futures honestly:

- **Price series:** spot 5m klines resampled to daily. *(Only BTC/ETH/SOL have true `perp_5m` on
  disk, but 18 symbols have funding history — spot–perp basis is small relative to the moves tested,
  so spot is used as the perp proxy. This makes the test slightly optimistic on basis and honest on
  the dominant perp-specific cost.)*
- **Funding:** real historical rates from `past_data/{SYM}/funding/` (~4,650 events/symbol, 3/day,
  2022→2026), charged per bar on the signed notional. **A long pays a positive rate; a short is
  credited it.** New shared helper `src/backtest_futures.rs` (+2 unit tests).
- **Shorts:** Donchian via its existing `allow_short` config; grid via a new symmetric two-sided
  futures simulator (crossing a level downward buys, upward sells → it can go net short above the
  centre, capped at ±10 levels, sized unlevered so returns compare to the spot grid).

### 2.2 Donchian — spot long-only vs futures long/short

| Config | mean return | beats B&H | pooled Sharpe |
|---|---:|:---:|---:|
| SPOT classic 20/10 | +21.0% | 5/10 | 0.23 |
| SPOT +trade-dep +55 | **+75.8%** | 7/10 | **0.35** |
| SPOT +2N ATR stop | +44.0% | 6/10 | 0.31 |
| FUT L/S 20/10 | **−57.9%** | 1/10 | −0.08 |
| FUT L/S +trade-dep | +28.2% | 4/10 | 0.17 |
| FUT L/S +2N ATR stop | −45.0% | 2/10 | −0.00 |

**Every futures long/short variant is worse than its long-only counterpart.** Deflated Sharpe across
all 60 trials = −1.045 (PSR 0) — the overall verdict is unchanged (**MIXED**, fails the haircut).

### 2.3 …but the regime split shows exactly where the short side works

Classic 20/10, annualized mean return conditional on regime, pooled across 10 majors:

| Regime | SPOT long-only | **FUT long+short** | buy & hold | bars |
|---|---:|---:|---:|---:|
| **downtrend** | −44.2 | **+31.4** ✅ | −194.0 | 4,664 |
| **range** | −44.6 | **−91.3** ❌ | +14.2 | 6,187 |
| uptrend | +164.9 | +102.0 | +281.9 | 4,049 |
| calm vol | +20.3 | +13.7 | +31.7 | 7,600 |
| turbulent vol | +3.0 | −23.3 | +16.3 | 7,600 |

**This is the most important table in the document.**

- **In a downtrend the short side flips the sign: −44.2%/yr → +31.4%/yr.** For the first time in this
  research program, a strategy *makes money* in a bear market instead of merely losing less than
  holding. The "defense only" conclusion was partly an artifact of never testing shorts.
- **In a range it is a catastrophe: −44.6% → −91.3%.** Trend-following's whipsaw problem doubles when
  you can be whipsawed in both directions — every false breakdown now costs you a short too.
- **Ranges outnumber downtrends** (6,187 vs 4,664 bars), so the range damage swamps the bear profit
  and the net result is worse. That's the whole arithmetic of why FUT L/S loses overall.
- Funding is *not* the culprit — shorts were **credited** funding for most of this sample (funding is
  persistently positive when longs are crowded), so the short side was subsidized and still lost on
  net. This is pure price behaviour: **crypto downside breaks V-reverse violently, so shorting
  breakdowns gets squeezed.**

### 2.4 Grid — spot long-only vs futures two-sided

| Half-width | SPOT grid | **FUTURES grid** | buy & hold |
|---|---:|---:|---:|
| ±10% | −70.81% | **−16.53%** | −32.31% |
| ±20% | −41.20% | **+5.09%** (beats B&H 7/10) | −32.31% |
| ±40% | **+22.43%** | −8.08% | −32.31% |

Futures grid pooled Sharpes: **−0.09, +0.03, −0.04** — statistically nothing.

**Reading it:** the two-sided futures grid **massively improves the tight grids** (±10%: −70.8% →
−16.5%; ±20%: −41.2% → **+5.1%**) because it no longer bag-holds when price leaves the range — it
shorts the upside instead of sitting out. But at ±40% the futures version is *worse* (+22.4% →
−8.1%), and that's the revealing part: **the wide spot grid's apparent win was directional, not a
grid edge.** It was "hold a bag through a bear market" in a bearish sample. Strip out the directional
accident by making the grid genuinely market-neutral, and the edge goes to approximately zero
(Sharpe ≈ 0 at every width). **The futures grid is the honest version of the strategy, and the honest
version has no edge.**

### 2.5 Market making — already two-sided

No re-test was needed: the bar-driven maker already quotes both sides and carries **signed**
inventory (it can be net short), so it was always effectively a futures-style strategy. Its earlier
verdict stands unchanged — negative in every year, trend, and vol bucket, with a raw edge that is
negative *before fees*.

---

## 3. What this changes

1. **The "defense only" thesis needs a footnote, not a rewrite.** Long/short Donchian genuinely
   *profits* in downtrends (+31.4%/yr). The program's conclusion that these strategies "can only lose
   less" was partly a consequence of only ever testing the long side. The upside exists — it's just
   attached to a range-market liability that's larger.
2. **The prize is a regime gate, and that's the known-hard problem.** A Donchian that goes long/short
   in confirmed trends and sits **flat in ranges** would capture +31%/yr bear profit while avoiding
   the −91%/yr range bleed. But this program has already measured that regime *throttles* cost more
   than they save (net timing drag) and that the bandit allocator can't beat equal-weight. Any
   regime-gated short sleeve must be validated out-of-sample against those failures before it's
   believed — it is a hypothesis, not a result.
3. **The grid's headline number was directional, and the futures test proved it.** This is a good
   example of the machinery catching a false positive: the ±40% spot grid "beating buy&hold 9/10" was
   the sample's bear market, not the strategy.
4. **Options: the entry rule is validated, the strategy is not.** "Sell vol only when vol is rich" is
   consistently right across structures and underlyings. Everything else about the trade — which
   structure, how big the tail is — remains unmeasured.

---

## 4. Reproduction

```bash
cd EpochalQuant_Bot

# Options: 6-structure sweep, offline, non-overlapping trades + deflated Sharpe
cargo run --release --bin options_offline_verdict --target-dir target-local

# Donchian: SPOT long-only vs FUTURES long/short (funding-aware) + regime split for both
cargo run --release --bin donchian_backtest --target-dir target-local

# Grid: sequential static spot grid, then the FUTURES two-sided grid
cargo run --release --bin grid_backtest --target-dir target-local
```

**Files added/changed this round**
- `src/backtest_futures.rs` — **new**: funding-rate loader + per-bar funding series + signed funding
  cost, with 2 unit tests.
- `src/bin/options_offline_verdict.rs` — generalized to a leg-list structure engine; 6 structures;
  long-vol control; deflated Sharpe across all cells.
- `src/bin/donchian_backtest.rs` — futures long/short configs, per-bar funding, dual regime breakdown.
- `src/bin/grid_backtest.rs` — `simulate_futures()` two-sided perp grid with funding.

**Data caveats:** spot used as the perp price proxy (only BTC/ETH/SOL have true `perp_5m`); funding is
real for the 18 symbols that have it, zero otherwise. `past_data/` is gitignored and machine-local.

_Note: the two companion docs are dated 2026-07-16 in their filenames; this session ran on 2026-07-23._
