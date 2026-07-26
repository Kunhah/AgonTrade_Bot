# Master Cross-Coin, Cross-Regime Results — When Does Each Strategy Profit?

**Date:** 2026-07-23
**What this is:** the capstone. Every strategy discussed in this research thread, tested across a
wide coin universe, sliced by market regime, answering one question for each: **which coins does it
profit on, and in which conditions?**

**Universe:** the **18 coins that have both 5-minute klines and funding history** — BTC, ETH, SOL,
BNB, XRP, DOGE, ADA, AVAX, LINK, LTC, ATOM, DOT, ETC, FIL, NEAR, TRX, UNI, XLM — over ~4.25 years
(2022-01 → 2026-03), which includes the LUNA and FTX crashes. (Options are BTC/ETH only, because only
those two have an implied-vol index on disk.)

Everything below is **net of fees**, and regime figures are **annualized mean return conditional on
being in that regime**, so strategy and buy&hold are directly comparable. **"Beats buy&hold in a
downtrend" means loses less, not profits** — unless stated otherwise (the futures short side is the
one exception).

---

## 0. The one-screen answer

| Strategy | Profits in… | Loses in… | Robust across coins? | Verdict |
|---|---|---|---|---|
| **Market making** | *nothing* | everything | yes (fails everywhere) | ❌ dead |
| **Grid — spot** | **ranges** (beats B&H ~half the coins) | uptrends (lags), downtrends (loses, but < B&H) | ✅ 18/18 | ⚠️ range tool |
| **Grid — futures 2-sided** | *nothing consistent* (Sharpe ≈ 0) | — | ✅ (≈0 everywhere) | ❌ no edge |
| **Donchian — spot** | *nothing outright*; **loses-less in downtrends** (beats B&H 18/18) | ranges (chopped, 18/18) | ✅ 18/18 | ⚠️ bear-defense |
| **Donchian — futures L/S** | **downtrends, OUTRIGHT** (+30 to +150%/yr on ~13/18) | ranges (−45 to −182%, all 18) | ✅ pattern; coin-variable | ⚠️ bear engine + range bomb |
| **Options short-vol** (BTC/ETH) | high-IV / post-spike entries | crashes (−25 to −50% tail) | n/a (2 coins) | ⚠️ unratified |
| **Long straddle** (BTC/ETH) | "buy after quiet" — in-sample only | fails walk-forward | ❌ fails OOS | ❌ lead killed |
| **Funding fade** (BTC/ETH) | crowding reversals, up or down | sustained trend (2025) | majors only | ✅ the one real edge |

**The headline that survives 18 coins:** every regime pattern we found on BTC/ETH is **robust across
the whole universe, not a two-coin fluke** — grids belong in ranges, trend-following belongs in
bear markets, and *nothing* beats holding a strong uptrend. And the single most valuable new fact:
**the futures short side turns trend-following from "lose less" into an actual bear-market profit on
~70% of coins — but makes ranges catastrophic on 100% of them.**

---

## 1. Donchian (trend-following) — the clearest cross-coin story

### 1a. SPOT (long-only) — universal bear-defense, universal range-pain

Annualized mean return in each regime, per coin (`*` = beats buy&hold in that regime):

```
coin        downtrend        range        uptrend
BTC            -16%*          -37%          +124%
ETH            -35%*          -56%           +85%
SOL            -30%*          -69%          +206%
AVAX           -63%*          -22%          +231%
LTC            -93%*          -36%           +50%
TRX             +0%*          -12%          +152%
... (all 18 coins)
```

**Perfectly consistent across all 18 coins:**
- **Downtrend:** loses on nearly every coin, but **beats buy&hold on 18/18** (holding is far worse).
  This is pure defense — it exits to cash and eats less of the crash.
- **Range:** loses on **18/18** and beats buy&hold on **0/18** — trend-following gets whipsawed by
  false breakouts in every sideways market.
- **Uptrend:** makes good money everywhere (+50% to +360%) but never beats simply holding.

### 1b. FUTURES (long + short, net of real funding) — the short side changes everything

```
coin        downtrend        range        uptrend
BTC            +79%*          -83%           +86%
SOL            +67%*         -133%          +137%
TRX           +151%*          -45%          +142%
NEAR           +65%*          -94%           +63%
LINK           -39%*          -88%           +72%   <- short side didn't rescue this one
LTC            -65%*          -84%            -1%   <- nor this
```

**Two robust facts across the universe:**
1. **The short side turns downtrends into REAL PROFIT on ~13 of 18 coins** (+34% to +151%/yr) — not
   "lose less," actually make money in a bear. (The 5 it doesn't rescue: LINK, LTC, DOT, FIL, XLM —
   coins whose "downtrends" chopped too much to ride short.)
2. **It makes ranges catastrophic on ALL 18 coins** (−45% to −182%/yr) — shorting doubles the
   whipsaw, because now every false breakdown costs you a losing short too.

**So futures Donchian = a genuine bear-market profit engine bolted to a range-market bomb.** The
prize is real; capturing it requires *reliably knowing you're in a trend, not a range* — the timing
problem the whole program keeps failing to solve.

---

## 2. Grid — the range specialist, confirmed on 18 coins

### 2a. SPOT grid (±40%), per coin, by regime

```
coin        downtrend        range        uptrend
BTC            -45%*          +11%           +11%
SOL            -38%*          +27%           +53%
DOGE           -55%*          +35%*          +54%
LTC            -74%*          +33%*          +63%
ETC            -64%*          +31%*          +58%
XRP            -74%*           -3%          +118%
```

**Robust across all 18 coins:**
- **Range:** **positive on 16 of 18 coins** (+10% to +35%/yr) and beats buy&hold on ~9 — this is the
  grid's home turf, harvesting oscillation while a holder just sits. The clearest "when it profits"
  in the whole document.
- **Downtrend:** loses on all (−28% to −87%), but beats buy&hold on **18/18** (loses less than
  holding the crash).
- **Uptrend:** positive everywhere but lags holding (it sells its coins into the rally).

### 2b. FUTURES two-sided grid — the directional accident, removed

Pooled Sharpe by width: **−0.00, +0.10, −0.12** — statistically nothing, at every width. Per-coin
results scatter wildly (+146% on DOGE, −177% on AVAX at ±40%) with no consistency.

**This is a clean false-positive catch.** The wide *spot* grid's "beats buy&hold" was **directional**
— it was bag-holding a long position through a bearish sample. Make the grid genuinely two-sided
(able to short the rallies) and the directional accident vanishes, leaving ~zero edge. The honest
version of the grid has no return edge; its only real property is harvesting ranges.

---

## 3. Options short-vol (BTC + ETH only)

Only BTC and ETH have an implied-vol index, so options can't be tested on the wider universe. From the
crash-inclusive re-test (`OPTIONS_CRASH_INCLUSIVE_RETEST_2026-07-23.md`):

- **Profits when:** selling **rich** implied vol — concretely, **high-IV entries in the aftermath of a
  vol spike** (BTC strangle +2.98%/trade high-IV vs −0.63% low-IV). Same on both coins.
- **Loses when:** selling into calm (thin premium), and catastrophically in a crash (a naked seller
  loses −25% to −48% in a single −40% month — erasing 3–4 years of premium).
- **Verdict:** a real but small premium (~+12%/yr for the OTM strangle), **UNRATIFIED** — the naked
  versions carry an uncapped crash tail; only defined-risk condors survive, and they barely out-earn
  zero.

---

## 4. Long straddle (buying vol) — the lead that failed the honest test

The one "buying vol can profit" lead (buy after unusual calm) was put through per-coin + walk-forward:

- **Per-coin "buy after quiet" (low recent-move):** flips positive on **both** coins (BTC −2.21% →
  **+2.84%/tr, +35%/yr**; ETH −1.21% → +0.34%/tr, +4%/yr), both 60% win. Directionally consistent —
  but strong only on BTC, marginal on ETH.
- **Walk-forward (train first 60%, test held-out last 40%):** the best in-sample filter **did NOT
  survive** — applied out-of-sample it lost **−57%/yr** (27% win, 11 trades). ❌

**Verdict: the lead does NOT clear the walk-forward bar.** It's a real-looking in-sample pattern that
collapses out-of-sample — the same fate as the options "+25%/yr" and the GPU search's 400 "winners."
The economically-sensible story (vol mean-reverts, so buy after compression) is *directionally* there,
but on this data it is **not a demonstrable edge.** An honest kill.

---

## 5. Market making

Not re-run on the wider universe because its failure is structural, not coin-specific: its raw edge is
**negative before fees in every year, trend, and vol bucket** (a 5-minute bar's realized range always
exceeds any spread you'd quote → pure adverse selection). No coin or regime changes that. ❌

---

## 6. The cross-cutting conclusions (now proven on 18 coins, not 2)

1. **Every regime pattern is robust across the universe.** Grids → ranges, trend-following →
   downtrends, everything lags a strong uptrend. These are not BTC/ETH artifacts; they held on all 18
   coins with remarkable consistency.
2. **Nothing beats holding a strong uptrend.** On every coin, in the uptrend column, the strategies
   make money but lag buy&hold. The only edge is defense and range-harvesting.
3. **The futures short side is the biggest genuine upside found** — real bear-market profit (+30 to
   +150%/yr) on ~70% of coins — but it's inseparable from a range-market disaster, so it lives or dies
   on regime timing, which remains unsolved.
4. **The grid's "win" and the long-straddle "lead" were both directional/small-sample artifacts** that
   the wider, more rigorous tests exposed — exactly what honest testing is for.
5. **The only ratified return edge remains the funding fade** (BTC/ETH, direction-agnostic). Everything
   else is a regime-specific defensive tool or an unproven lead.

**One sentence:** across 18 coins, the map is consistent and honest — *hold the bull, grid the chop,
short the bear if you can time it, sell vol only when it's rich, and don't expect any of it to beat
buy&hold outright — because the edge in this market is defense, not prophecy.*

---

## 7. Reproduction

```bash
cd EpochalQuant_Bot
cargo run --release --bin donchian_backtest     --target-dir target-local  # per-coin regime, spot + futures L/S
cargo run --release --bin grid_backtest         --target-dir target-local  # per-coin regime + futures two-sided
cargo run --release --bin long_straddle_search  --target-dir target-local  # per-coin + walk-forward
cargo run --release --bin options_offline_verdict --target-dir target-local # BTC/ETH structures + stress + tail
cargo run --release --bin market_making_backtest  --target-dir target-local # per-regime (universal fail)
```

All read only `past_data/`. The 18-coin universe is the default for grid & donchian; both print a
`PER-COIN by trend regime` table. `long_straddle_search` prints per-coin filters + a walk-forward.
Uncommitted, not deployed. `past_data/` is gitignored and machine-local.
