# Newer-Strategy Profitability Audit

**Date:** 2026-07-16
**Author:** Engine/research review
**Scope:** Market making, grid, options VRP short-vol, Donchian breakout, and Polymarket prediction-arbitrage — the strategy sleeves added since the funding-fade work that had **never been held to the platform's own profitability bar**.
**Status:** Uncommitted, not deployed. All results below are reproducible offline from `past_data/`.

---

## 0. TL;DR

We audited five newer strategies for **profitability**, not just correctness, and held each to the same standard the funding fade cleared: **net of fees, walk-forward / out-of-sample, versus buy-and-hold, with a deflated (multiple-testing-corrected) Sharpe, and a willingness to return a "no."**

| # | Strategy | Verdict | One-line reason |
|---|----------|---------|-----------------|
| 1 | **Market making** (bar-driven maker) | ❌ **FAIL** | Loses money *before fees* — adverse selection exceeds the spread it captures. |
| 2 | **Grid** (spot mean-reversion) | ⚠️ **WEAK** | Tight grids get stopped out to death; a wide grid beats a down-market buy&hold but **fails the overfitting haircut**. |
| 3 | **Options VRP** (put-skew iron condor) | ⚠️ **UNRATIFIED** | Looks like +18%/yr net, but rests on **~15 independent trades** with no volatility crash in-sample; classic short-vol tail risk. |
| 4 | **Donchian** (Turtle breakout) | ⚠️ **MIXED** | Beats buy&hold on return (by dodging drawdowns) but **deflated Sharpe < 0**. |
| 5 | **Polymarket prediction-arb** | detector fine; **live executor had money-losing bugs, now fixed** | Profitability is live-capture-bound (not backtestable offline); three real live-path bugs closed. |

**Headline conclusion:** *None of the five is a validated, fee-clearing return edge.* Market making is a hard no. Grid and Donchian are **drawdown tools**, not alpha — their apparent outperformance evaporates under the multiple-testing haircut. Options VRP is **promising but unprovable** on the available sample. Polymarket's detector is sound, but its live executor had bugs that would have lost real money; those are fixed. The **funding fade remains the only ratified return edge** on the platform.

This is the research philosophy working as intended: five sleeves audited, zero new ratified edges, and every "no" is a production loss avoided.

---

## 1. Why this audit, and how we judged

### 1.1 The gap we were closing

Before this audit, the profitability evidence across the strategy catalog was lopsided:

- **`signal` (indicator engine)** and **`funding_fade`** had the full quant treatment — walk-forward kernels, deflated Sharpe, committed research, saved results.
- **`market_making`** and **`grid`** had **zero** profitability evidence — only unit tests of their order/fill/stop *logic*. Tellingly, one market-making unit test (`sim_trending_market_runs_the_maker_over_honestly`) deliberately does *not* assert a profit, with a code comment that "a maker loses in a trend."
- **`donchian`** had an `#[ignore]`d in-module backtest that *prints* returns but never asserts a verdict, isn't run in CI, and — unlike the signal pipeline — applies **no overfitting haircut** to its 3-config × 10-symbol sweep.
- **`options` VRP** had *eleven* backtest binaries, but every one of them **fetches DVOL and perp closes live from Deribit at runtime**, so results shift with the current date and cannot be reproduced or run offline. They also judge purely on "≥3/5 folds have positive mean" (no significance test) and use overlapping trades that inflate the apparent sample size.
- **`polymarket`** prediction-arb had a sound, fee-aware *detector* (9 unit tests) but no backtest, and a live execution path that was explicitly self-documented as "NOT END-TO-END VERIFIED."

### 1.2 The bar every strategy had to clear

The same standard the funding fade cleared:

1. **Net of fees.** Maker fees on every fill, taker fees to flatten, modelled bid/ask on options. Gross numbers are not allowed to be the verdict.
2. **Out-of-sample / walk-forward.** Parameters (where any are tuned) are chosen in-sample and scored on held-out data.
3. **Versus buy-and-hold.** For long-biased strategies (grid, Donchian) this is the honest benchmark. For a delta-neutral maker it is context, not the bar.
4. **Deflated / probabilistic Sharpe** (Bailey & López de Prado). When you try N configurations, the best one looks good by luck alone; the deflated Sharpe subtracts the expected best-of-N-noise benchmark. A positive raw Sharpe that doesn't clear the haircut is not an edge.
5. **Reproducibility.** Every verdict is backed by an offline binary that reads only `past_data/` — no live network, no moving target.
6. **Willingness to say no.** A negative verdict is the deliverable, not a failure.

### 1.3 The data

- **Klines:** `past_data/{SYMBOL}/5m/*.csv` — 37 symbols, ~4.5 years of 5-minute bars (≈447k bars for BTC alone), Binance format. Timestamps are normalized ms/µs/ns → ms by the loader.
- **Options IV:** `past_data/macro/DVOL_{BTC,ETH}.csv` — the Deribit 30-day volatility index, daily, **2023-10-21 → 2026-07-16** (1000 observations each). This is the implied-vol series the VRP strategy keys off.
- **Overlap window for options** (DVOL ∩ local klines): 2023-10 → 2026-03, ≈2.45 years, ≈880 aligned daily points.

---

## 2. Market Making — ❌ FAIL (loses before it even pays a fee)

### 2.1 What the strategy is

A **bar-driven maker**: on each closed kline it takes the just-closed price as the reference mid, places `levels` bid limits below and `levels` ask limits above (innermost `half_spread_bps` from mid), skews the mid against inventory to pull the book back toward flat, caps absolute inventory, and re-quotes (cancel-replace) only when the mid drifts past `refresh_bps`. It is explicitly *not* a low-latency HFT maker and models **no queue position** — the honest framing in the module itself is "provide two-sided liquidity around the last close, managing inventory."

The economic promise of any maker is: capture the bid-ask spread on round trips, faster than adverse selection (getting filled precisely when the price is moving against you) eats it.

### 2.2 How we tested it

`src/bin/market_making_backtest.rs` drives the **real** pure decision functions (`desired_quotes`, `apply_fill`) over every 5-minute bar in `past_data/` for 10 majors (~4.5M+ quote fills across the run), marking inventory to market each bar and flattening leftover inventory at the end.

Three deliberate design choices make the result honest rather than flattering:

- **Bracketed fill model.** We report *both* extremes so the truth is bounded, not cherry-picked:
  - **THROUGH (conservative / adverse-selection floor):** a resting quote fills only when price trades *strictly past* it (`low < bid` / `high > ask`). This is the honest floor — you only get filled when the market runs through you, i.e. when the fill is against you.
  - **TOUCH (optimistic ceiling):** a quote fills when the bar merely reaches it. Assumes perfect queue position.
  A bar-driven maker with no queue model lives between these two.
- **Pessimistic intrabar ordering.** On an up bar we assume the low is reached before the high (bids fill before asks) and vice-versa, so the sim never books a free same-bar round trip it couldn't have gotten.
- **Per-fill economics in basis points of traded notional.** We report `raw` (spread captured *minus* adverse selection, before fees), `fee`, and `net = raw − fee` per fill. Normalizing per unit of traded notional means the horizon and book size can't distort the verdict — a problem with any "% return over 4 years of millions of trades" framing.

Fees: **1 bp maker** on every fill (Binance-ish), **5 bp taker** to flatten terminal inventory. A spread grid of {2, 5, 10, 20, 40, 80} bps is swept and the winner is deflated.

### 2.3 Results

```
Per-fill economics in bps of traded notional: raw = spread captured MINUS
adverse selection (pre-fee); net = raw - fee. net<0 => every trade loses.

──────────── Fill model: THROUGH (conservative) ────────────
 spr_bps   raw_bps   fee_bps   net_bps   pool_shrp     trades
       2    -1.388     1.000    -2.388      -16.61    7273738
       5    -1.179     1.000    -2.179      -14.26    6112758
      10    -1.053     1.000    -2.053      -11.29    4492857
      20    -0.846     1.000    -1.846       -6.34    2591621
      40    -0.608     1.000    -1.608       -2.66    1132853
      80    -0.228     1.000    -1.228       -0.72     390326

  Best spread = 80bps: net = -1.228 bps/fill, pooled ann Sharpe = -0.72
  Deflated Sharpe: deflated=-8.348 PSR=0.000 (n_trials=6, n_obs=4466710)
  VERDICT [THROUGH]: FAIL — negative net-of-fee edge (adverse selection + fees > spread captured)
```

The TOUCH (optimistic) model is essentially identical (net −1.226 bps at 80 bps, deflated −8.349) — the fill-model choice barely matters, which itself is diagnostic.

### 2.4 Why it fails — the explanation

**The `raw` column is negative at every spread, before a single basis point of fees.** That is the whole story: the maker's spread capture is *smaller than the adverse selection it eats*, independent of the fee schedule.

The mechanism: a 5-minute bar of crypto has a realized high-low range of **tens to hundreds of basis points**. Any spread you'd quote (2–80 bps) is *inside* that range. So on almost every bar where your quote fills, the price has moved through it — you buy right before it keeps falling, or sell right before it keeps rising. You are the liquidity that informed/fast flow runs over. Widening the quote (80 bps) shrinks the bleed toward zero and trades far less (390k fills vs 7.3M), but it never turns positive, because the adverse-selection asymmetry is structural, not a fee problem.

That THROUGH ≈ TOUCH confirms it: whether we assume you get the good fills (touch) or only the bad ones (through), the answer is the same negative number, because at bar granularity almost all fills are adverse either way.

This is the textbook result — **to make money as a passive maker you need queue priority, maker rebates, or a genuine spread edge (a venue where the quoted spread exceeds short-horizon realized vol).** None of those exist for a bar-driven maker on 5-minute crypto. Deflated Sharpe −8.3, PSR 0: not remotely an edge.

### 2.5 Correctness fix shipped alongside

The live engine surfaced `MarketMakingState.realized_quote_pnl` **gross of fees** in the bot decision journal ("realized P&L {…}"). For a strategy whose thin spread capture is erased by fees, that reads misleadingly positive. Fix:

- Added `MarketMakingState.fees_quote_paid` (accumulates `execution_fee_cost + network_cost` per fill) and a `net_realized_quote_pnl()` helper.
- The three decision-journal messages now report **net** realized P&L "(after {fees} fees)".

Files: `src/trading/market_making.rs`, `src/trading/engine.rs`. All 15 market-making unit tests still pass.

---

## 3. Grid — ⚠️ WEAK (a drawdown tool that fails the haircut)

### 3.1 What the strategy is

A single-sided **spot grid**: place buy limits at every grid line at/below the current price; when a buy fills, place a sell one line up; when that sell fills, realize `(sell − buy) × qty` and re-buy the lower line. If price breaches a `stop_lower`/`stop_upper` bound, cancel all and halt. It is capital-safe (it only ever sells base it actually holds).

A grid is a **long-biased mean-reversion accumulator**: it buys dips and trims rallies. Its promise is harvesting oscillation; its risk is directional — in a downtrend it bag-holds inventory bought all the way down, and in an uptrend it sells out early and misses the rest of the move. So **buy-and-hold is the right benchmark**, unlike the delta-neutral maker.

### 3.2 How we tested it

`src/bin/grid_backtest.rs` runs the **real** `bootstrap` / `on_fill` / `check_stops` functions as **sequential static grids** on daily bars, faithful to how the live engine actually works (a static grid that `CancelAll`-halts on a breach):

1. A static grid (center = current price, half-width ±W, 21 lines) harvests while price stays in range.
2. On a stop breach, leftover inventory is **liquidated at the breach price** (taker-charged) — this is the honest cost of getting run over.
3. A fresh grid re-centers around the new price. This models an operator resetting a grid that ran out of range, and covers the full ~4.5-year history.

Net of a 1 bp maker fee + 5 bp breach/terminal taker; equity = cash + inventory marked to market each bar; benchmark = buy-and-hold; widths {±10%, ±20%, ±40%} swept and deflated.

### 3.3 Results

```
──────────── Grid half-width ±10% ────────────
  MEAN grid=-70.81%  buyhold=-32.31%  beat_b&h=1/10  pooled_ann_sharpe=-0.92
   (BTC -53.6% / ETH -74.5% / SOL -84.7% ... breaches 69–188 per symbol)

──────────── Grid half-width ±20% ────────────
  MEAN grid=-41.20%  buyhold=-32.31%  beat_b&h=6/10  pooled_ann_sharpe=-0.43

──────────── Grid half-width ±40% ────────────
  symbol   grid_ret%  buyhold%   trades  breaches
  BTCUSDT      6.94     43.09       454        7
  SOLUSDT     41.11    -53.54      1459       16
  DOGEUSDT    34.56    -46.70      1212       14
  LINKUSDT    59.78    -57.71      1211       11
  ...
  MEAN grid=22.43%  buyhold=-32.31%  beat_b&h=9/10  pooled_ann_sharpe=0.17

Best width = ±40%: mean grid +22.43% vs buy&hold -32.31%, pooled ann Sharpe 0.17
Deflated Sharpe: deflated=-0.457 PSR=0.000 (n_trials=3, n_obs=15490)
VERDICT: WEAK — positive absolute return but does not beat buy&hold / clear the haircut
```

### 3.4 Why it's weak — the explanation

Two regimes, two lessons:

- **Tight grids (±10%, ±20%) are a decisive FAIL.** They get breached 69–188 times per symbol. Every breach means the grid bought inventory on the way down and then liquidated it at the low — a realized loss — before re-centering lower and doing it again. Death by a thousand breaches: −71% mean at ±10%, far worse than buy-and-hold.
- **The wide ±40% grid *looks* like a winner** — +22% mean while buy-and-hold lost −32%, beating buy&hold 9/10. But two things kill the celebration:
  1. **Pooled Sharpe is only 0.17**, and **deflated Sharpe is −0.46 (PSR 0)** — with only 3 width trials, the best one does not clear the multiple-testing haircut.
  2. The ±40% grid barely trades (454–1459 fills vs the tight grid's thousands) and rarely breaches. It is essentially **buy-and-hold-a-bag with occasional trims** — a slow accumulator that happened to avoid the *full* alt-coin drawdown over a window where buy-and-hold was deeply negative. Its "outperformance" is drawdown avoidance, the same effect as the Drawdown-Shield, not a harvested-spread edge.

**Verdict: WEAK.** Wide grids survive better than tight ones (fewer adverse breaches), but there is no robust, haircut-clearing return edge. The only genuine property is drawdown reduction, and even that isn't haircut-proof here.

---

## 4. Options VRP Short-Vol — ⚠️ UNRATIFIED (promising, unprovable on the sample)

### 4.1 What the strategy is

Harvest the **variance risk premium (VRP)** — the tendency of implied vol to exceed subsequently-realized vol (options are "insurance" and carry a markup). The live headline config is a **put-skewed iron condor**: sell a 30-delta put and a 20-delta call (the body), buy 10-delta wings for protection, entered only when the IV−RV spread is rich relative to its own history (a z-score gate), 30 days to expiry, closed at 50% take-profit or 200% stop, priced with a skew model and limit-at-mid execution, all net of modelled bid/ask and fees.

### 4.2 The methodology problems we fixed

The 11 existing `options_*_backtest` binaries share three issues:

1. **Non-reproducible.** They fetch DVOL + perp closes live from Deribit each run, so results move with the calendar and can't run offline/in CI.
2. **Overlapping trades.** Weekly-laddered 30-DTE entries overlap ~4 deep. The walk-forward folds treat these autocorrelated trades as independent, inflating the apparent sample and understating variance.
3. **No significance test.** The verdict is "≥3/5 OOS folds have positive mean" — no t-statistic, no magnitude gate, and inconsistent annualization across bins.

`src/bin/options_offline_verdict.rs` fixes all three:

- **Local data.** Joins `past_data/macro/DVOL_{BTC,ETH}.csv` with local daily closes (resampled from 5m klines) by UTC calendar day — 100% reproducible.
- **Non-overlapping trades.** Entries step by the full DTE (30 days), so every trade is statistically independent and the t-stat is honest.
- **Real significance.** Reports the OOS t-statistic on the independent trade returns, plus consistent annualization from the entry cadence (365 / 30 trades per year).

The strategy math (strike selection by delta, Black-Scholes pricing, skew model, day-by-day MtM with TP/stop, settlement payoff, cost model) is ported **verbatim** from `options_final_backtest` so the only differences are data source and methodology.

### 4.3 Results

```
===== BTC  (2.45y aligned local data, 27 non-overlapping candidate trades) =====
  fold  tau*  n    mean%    win%
  1     0.50  2    1.362    100
  2     0.50  1    1.618    100
  3     0.50  2    1.199    100
  4     0.50  2    1.390    100
  5     1.25  2   -1.227     50
  → OOS: n=9 mean=+0.785%/trade t=+1.47 win=89% | ann NET≈+9.6%/yr | folds 4/5

===== ETH  (2.45y aligned local data, 27 non-overlapping candidate trades) =====
  → OOS: n=6 mean=+2.231%/trade t=+5.82 win=100% | ann NET≈+27.1%/yr | folds 3/5

================ COMMITTED VERDICT ================
  Pooled OOS trades = 15 (across 2 underlyings, ~2.4y)
  Mean annualized NET ≈ +18.3%/yr; best per-underlying t-stat = +5.82
  WEAK / UNRATIFIED — positive but NOT statistically significant on the
  independent-trade sample (too few non-overlapping trades in ~2.4y).
```

### 4.4 Why it's unratified — the explanation

On the surface this is the best-looking result in the audit: **+18%/yr net, 89–100% win rates, ETH t=5.82.** It is still *not ratifiable*, for three reasons that compound:

1. **Sample size is the binding constraint.** There are only **15 independent out-of-sample trades**. You cannot ratify a *monthly* strategy on two dozen trades. ETH's headline t=5.82 sits on **6 z-gate-selected trades** — one bad expiry would collapse it. The "folds 4/5 pass" that the old bins would celebrate is on the *same* thin data.

2. **The win-rate profile is the short-vol trap.** Selling premium wins small, often — 89–100% win rates are exactly what you expect from a strategy that collects a little each month and occasionally loses a lot. The danger is entirely in the tail, and **the aligned 2.45-year window contains no volatility crash** (no 2022-style event). So the rare, large loss that defines short-vol risk simply *isn't in the sample*. The 200% stop caps but does not eliminate a gap-through.

3. **The premium leans on a modelled skew.** The collected credit depends on `WING_MAX`/`PUT_RR` skew add-ons — assumed, not historical. `options_spread_check.rs` exists precisely because the "~4%/yr gross edge" can shrink or vanish under real order-book spreads.

**Verdict: UNRATIFIED — promising, do not size on it** until there are far more independent trades spanning at least one volatility blow-off. This is a stricter and more honest verdict than the live bins' "PASS on 3/5 folds," and it's now reproducible by anyone with the repo.

> Note on wiring: options is **not** a user-selectable bot type. It is an operator-gated REST feature (`/api/options/*`) plus an opt-in autonomous manager (`OPTIONS_AUTO_MANAGE`, off by default, allowlisted). Nothing here changes that gating.

---

## 5. Donchian Breakout (Turtle) — ⚠️ MIXED (beats buy&hold, fails the haircut)

### 5.1 What the strategy is

The classic Turtle channel breakout: go long on a break above the highest high of the prior `entry_period` bars, exit on a break below the lowest low of a shorter `exit_period` channel (optionally an ATR protective stop). It faithfully implements the Turtle System-1 **trade-dependency filter** (skip a breakout after a winning one, tracked via phantom trades, with a longer failsafe channel that always trades) — a long-only, spot-safe trend follower.

### 5.2 How we tested it

`src/bin/donchian_backtest.rs` promotes the old `#[ignore]`d self-check to a committed verdict. It drives the **real** `decide` state machine over daily majors, marks to market net of a 10 bp taker round-trip, runs three configs (classic 20/10, +trade-dependency+55-failsafe, +2N ATR stop) across 10 symbols, compares to buy-and-hold, and — the key addition — passes the winner through the **deflated Sharpe across all 30 (config × symbol) trials**, the overfitting haircut the self-check never applied.

### 5.3 Results

```
──────────── classic 20/10 ────────────
  AVERAGE strat=+21.0%  buy&hold=-2.1%  beat_b&h=5/10  pooled_ann_sharpe=0.23

──────────── +trade-dep +55 failsafe ────────────
  SOLUSDT  218.2% / XRPUSDT 246.0% / AVAXUSDT 185.6% / ADAUSDT 119.0% ...
  AVERAGE strat=+75.8%  buy&hold=-9.4%  beat_b&h=7/10  pooled_ann_sharpe=0.35

──────────── +2N ATR stop ────────────
  AVERAGE strat=+44.0%  buy&hold=-7.0%  beat_b&h=6/10  pooled_ann_sharpe=0.31

================ COMMITTED VERDICT ================
  Best config: +trade-dep +55 failsafe — pooled ann Sharpe 0.35,
  mean strat +75.8% vs buy&hold -9.4%, beat 7/10
  Deflated Sharpe across 30 trials: deflated=-0.869 PSR=0.000 (n_obs=14940)
  MIXED — beats buy&hold on return but does NOT clear the overfitting haircut
```

### 5.4 Why it's mixed — the explanation

**The good half is real:** all three configs beat buy-and-hold on mean return, consistently. Trend-following earns this by **sidestepping the brutal alt-coin drawdowns** — SOL/DOGE/ADA/AVAX buy-and-hold returns of −30% to −89% over the window, while Donchian stays positive by exiting on the down-break. That is a genuine, repeatable drawdown/tail benefit, identical in spirit to the Drawdown-Shield finding.

**The bad half kills the return claim:**

1. **Win rates are 30–40%** — the trend-follower profile (many small losing whipsaws, a few large winners). The best config's +76% is carried by a handful of outliers: XRP +246%, SOL +218%, AVAX +186%. That is textbook **small-sample dispersion**.
2. **Deflated Sharpe is −0.87 (PSR 0)** across the 30 trials. The best config, selected from that sweep, does not clear the best-of-N-noise benchmark. The raw Sharpe of ~0.35 is not distinguishable from luck given how many config×symbol combinations were tried.

**Verdict: MIXED** — a real drawdown/tail-avoidance benefit, **not** a haircut-proof return edge. Consistent with the whole doc's thesis: the value is in the risk layer, not the entry.

---

## 6. Polymarket Prediction-Arbitrage — detector fine, live executor bugs fixed

### 6.1 Why there's no offline profitability number

Polymarket arb profitability is **not backtestable from local data** — there are no historical order-book snapshots on disk, and more fundamentally the edge is not "does YES+NO sum below \$1" (necessary but not sufficient) but "**can you actually capture that window** before faster co-located bots do." That is a live-only, execution-latency question. The repo already surfaces it honestly with `examples/polymarket_probe.rs`, a live read-only diagnostic that measures how often sub-\$1 windows appear and warns that a 10–30s REST poll usually loses the fill race.

The **detection math** itself is sound and fee-honest: it computes `net_edge_bps = gross_edge_bps − fee_bps`, gates on a minimum edge, caps size at the thinnest leg's top-of-book depth (never assumes book-walking), and subtracts a gas cushion. 9 unit tests, including a fee-honesty test that a marginal edge netting to zero does *not* fire.

### 6.2 The live-path bugs — and the fixes

The **live execution path** (`exchanges/polymarket_exec.rs`) is triple-gated OFF and self-documented as "NOT END-TO-END VERIFIED," but it contained three bugs that would lose real money if it were ever switched on. All three are now fixed.

**Bug 1 — Phantom-fill settlement (critical).**
Legs were placed fill-or-kill (FOK) and **any HTTP 2xx response was treated as a fill**. But a *killed* FOK on Polymarket also returns HTTP 200, with `success:false` / `status:"unmatched"`. So a killed leg looked filled, and the code proceeded to the on-chain `mergePositions` — settling a full set it **didn't actually hold**.
*Fix:* `submit_clob_order` now returns `ClobFill { order_id, matched }`, where `matched` is computed **fail-closed** by `fok_matched`: it is `true` *only* on an explicit venue `status:"matched"` signal; an ambiguous, missing, or `success:false` response counts as **unfilled**. The irreversible on-chain step runs **only after every leg is confirmed matched**. (New unit test `fok_matched_is_fail_closed` locks this in.)

**Bug 2 — Sell-before-mint.**
For an overpriced set (bid sum > \$1), the code placed the sell orders first and only then surfaced the `splitPosition` calldata — but you must `splitPosition` \$1 → set to **mint** the shares *before* you can sell them. As written, the sells would fail or sell shares you don't hold.
*Fix:* the split transaction is now sent **first**, then the FOK-sells execute against the minted set.

**Bug 3 — Naked partial fills / unwired neg-risk.**
A partial fill (one leg fills, the next is killed) left a naked directional position with no handling. Neg-risk baskets returned after the CLOB legs with **no** on-chain merge (the `NegRiskAdapter` isn't wired), silently holding a lopsided basket.
*Fix:* a partial fill now **aborts loudly**, naming the stranded leg for manual unwind. We deliberately do **not** attempt an automated unwind — on a signing path that isn't verified end-to-end, a mispriced unwind could deepen the loss; failing closed and escalating to the operator is strictly safer. Neg-risk baskets guard the same way and are documented as held-to-resolution.

Files: `EpochalQuant_Arbitrage/exchanges/polymarket_exec.rs`, `exchanges/polymarket.rs`. All 188 Arbitrage lib tests + the new fill-detection test pass.

### 6.3 Verdict

The **paper detector is safe** to keep scanning (it's read-only and fee-honest). The **live path is meaningfully safer** now, but it must still not touch real funds until (a) the EIP-712 signing and CTF encodings are diffed byte-for-byte against `py-clob-client`, and (b) a tiny live order confirms end-to-end acceptance. Profitability remains an open, live-only question — detected ≠ capturable.

---

## 7. Cross-cutting themes

1. **Costs and adverse selection are undefeated.** The market maker loses *before* fees; the grid and Donchian "edges" are drawdown effects that don't survive the haircut. Every one of these confirms the platform's standing thesis: **entry strategies rarely clear costs; the edge lives in the risk/portfolio layer and in orthogonal, non-price information.**
2. **The multiple-testing haircut earns its keep.** Grid (±40%, beats b&h 9/10) and Donchian (+76% vs −9%) both look like winners until the deflated Sharpe subtracts the best-of-N-noise benchmark and turns them negative. Raw outperformance is not an edge.
3. **Sample size is a hard ceiling on options.** A monthly short-vol strategy cannot be ratified on ~2 dozen independent trades in a window with no vol crash, no matter how pretty the win rate.
4. **"Not backtestable" ≠ "ignore correctness."** Polymarket's profitability is live-only, but its live *executor* still had money-losing bugs worth fixing before it ever runs.

---

## 8. Reproducing everything

All binaries read only `past_data/` and print a committed verdict. Build times are dominated by the library compile (~6.5 min release in this workspace).

```bash
cd EpochalQuant_Bot

# 1. Market making (FAIL)
cargo run --release --bin market_making_backtest --target-dir target-local
#   optional: [SYMBOL ...] [--maker-fee-bps F] [--timeframe TF]

# 2. Grid (WEAK)
cargo run --release --bin grid_backtest --target-dir target-local
#   optional: [SYMBOL ...] [--maker-fee-bps F]

# 3. Options VRP (UNRATIFIED) — offline, reproducible
cargo run --release --bin options_offline_verdict --target-dir target-local

# 4. Donchian (MIXED)
cargo run --release --bin donchian_backtest --target-dir target-local

# tests touched by the correctness fixes
cargo test --lib market_making          # 15 pass (net-fee surfacing)

cd ../EpochalQuant_Arbitrage
cargo test --lib                          # 188 + 1 (fok_matched_is_fail_closed) pass
```

### Files added / changed

**EpochalQuant_Bot**
- `src/bin/market_making_backtest.rs` — new (honest maker backtest, bracketed fill model)
- `src/bin/grid_backtest.rs` — new (sequential static-grid backtest)
- `src/bin/donchian_backtest.rs` — new (committed Turtle verdict + deflated Sharpe)
- `src/bin/options_offline_verdict.rs` — new (offline-reproducible VRP verdict, non-overlapping trades)
- `src/trading/market_making.rs` — `fees_quote_paid` field + `net_realized_quote_pnl()`
- `src/trading/engine.rs` — accumulate fees on each MM fill; surface **net** P&L in the decision journal
- `STRATEGY_RESEARCH_FINDINGS.md` — §7 committed verdicts
- `docs/STRATEGY_PROFITABILITY_AUDIT_2026-07-16.md` — this report

**EpochalQuant_Arbitrage**
- `exchanges/polymarket_exec.rs` — `ClobFill` + fail-closed `fok_matched`; `submit_clob_order` returns fill status; `execute()` rewritten (confirmed fills before on-chain steps, split-before-sell, loud aborts) + unit test
- `exchanges/polymarket.rs` — `place_order` uses confirmed fill status

**Status:** uncommitted, not deployed.
