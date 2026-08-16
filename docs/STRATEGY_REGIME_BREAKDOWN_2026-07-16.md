# Strategy Profitability by Market Regime

**Date:** 2026-07-16
**Companion to:** `STRATEGY_PROFITABILITY_AUDIT_2026-07-16.md` (the pooled verdicts)
**Question:** The pooled verdicts say none of these is a validated *average* edge. But strategies are regime-dependent — a grid wants a range, a trend-follower wants a trend, a short-vol book wants rich implied vol. **Are there specific market conditions in which any of them beat buy-and-hold?**
**Status:** Uncommitted, not deployed. Reproducible offline from `past_data/`.

---

## 0. TL;DR — yes, and the conditions are exactly what theory predicts

| Strategy | Where it BEATS buy&hold | Where it loses | Deployable read |
|----------|-------------------------|----------------|-----------------|
| **Market making** | **Nowhere** — negative in every year, trend, and vol bucket | Everywhere | Dead in all conditions; no regime rescues it |
| **Grid** | **Ranges** (+18.7 vs +14.2 %/yr) **and downtrends** (−52.9 vs −194 %/yr) | Strong uptrends (sells too early) | A **range + bear** tool: harvest chop, dodge the full crash |
| **Donchian** | **Downtrends / bear years** (−44 vs −194 %/yr; 2022, 2026) | Ranges (whipsaw), underperforms bull | A **bear-market capital preserver**, long-only |
| **Options VRP** | **High-IV entries** (BTC +1.44 vs +0.27 %/trade; ETH +2.40 vs +1.37) | Low-IV entries earn far less | Only sell vol when it's **rich** — the z-gate is right, sample is thin |

**The clean story:** grid and Donchian are two different ways to **win by not losing** — both beat buy-and-hold in falling markets by sidestepping the drawdown (grid trims into the fall, Donchian exits entirely), and both give up the upside in strong bull runs. Grid *additionally* wins in sideways chop (its native habitat); Donchian *loses* there (whipsaw). Options' edge lives entirely in the high-implied-vol entries, exactly as short-vol theory says. Market making has no friendly regime at all.

**Important caveat before you deploy on this:** "beats buy-and-hold in downtrends" is **not** the same as "makes money." In a downtrend both grid (−53%/yr) and Donchian (−44%/yr) still *lose* — they just lose far less than holding (−194%/yr). These are **relative-outperformance / drawdown** results, and none of them cleared the multiple-testing haircut in the pooled test. This section tells you *when* each is least-bad or best-relative, not that any is a printing press.

The tables below are **annualized mean return conditional on being in the regime**, pooled across 10 majors — an arithmetic mean of per-bar returns × periods/year, so strategy and buy-and-hold are measured identically and are directly comparable. (They are *not* compounded totals; regime bars are non-contiguous and pooled across symbols, so compounding would be meaningless.)

---

## 1. Market making — negative in every regime

Delta-neutral, so the frame isn't "beat buy&hold" but "is it **ever net-positive per fill**?" Fixed 20 bps spread, THROUGH (conservative) fills, per-fill economics in bps of traded notional. `raw` = spread captured minus adverse selection, before fees.

```
── by year ──               ── by trend ──              ── by vol ──
year   raw   fee   net      trend      raw   fee  net    vol        raw   fee  net
2022  -0.67  1.0  -1.67     downtrend -1.22  1.0 -2.22    calm      -0.98  1.0 -1.98
2023  -0.92  1.0  -1.92     range     -0.78  1.0 -1.78    turbulent -0.79  1.0 -1.79
2024  -0.95  1.0  -1.95     uptrend   -0.72  1.0 -1.72
2025  -0.86  1.0  -1.86
2026  -0.74  1.0  -1.74
```

**Reading it:** `raw` is **negative in every single bucket** — before a cent of fees. Even in the maker's theoretically-friendliest conditions (a **range**, or **calm** vol), the bar-driven maker still captures less spread than the adverse selection it eats (range −0.78, calm −0.98). It's *least bad* in uptrends/ranges and *worst* in downtrends (getting run over on the way down), but there is **no regime where it turns positive.** The FAIL verdict holds unconditionally. If you wanted to salvage market making, no market condition does it — you'd need a structural change (queue priority, maker rebates, quoting inside a spread wider than short-horizon realized vol), none of which a bar-driven maker has.

---

## 2. Grid — wins in ranges and downtrends, loses the bull

Sequential static grids, ±40% width (the best from the sweep), daily bars, net of fees. Annualized mean return conditional on regime, vs buy-and-hold.

```
── by year ──                       ── by trend ──                    ── by vol ──
year   grid%/yr  b&h%/yr  beats?    trend      grid%/yr b&h%/yr beat  vol        grid  b&h  beat
2022    -16.7     -93.9    YES      downtrend   -52.9   -194.0  YES   calm        6.9  31.7  no
2023     18.5     105.7    no       range        18.7     14.2  YES   turbulent   7.0  16.3  no
2024     24.3      91.8    no       uptrend      52.0    281.9  no
2025      1.4      -9.3    YES
2026    -20.8     -103.5   YES
```

**Reading it — this is the textbook grid signature:**

- **Range (sideways): grid WINS, +18.7 vs +14.2 %/yr.** This is a grid's native habitat — it harvests oscillation buy-low/sell-high while a holder just sits. Modest but real edge, and the *only* place grid beats buy&hold while both are *positive*.
- **Downtrend: grid WINS big, −52.9 vs −194 %/yr.** A grid stops trimming as price falls out of its range and gets stopped out, so it eats far less of the crash than a holder riding it all the way down. (Still a loss — just a much smaller one.)
- **Uptrend: grid LOSES, +52.0 vs +281.9 %/yr.** The fatal weakness — a grid sells its inventory into the rally and then sits in cash while price runs away. It capped its own upside.
- **By year:** grid beats buy&hold in the down/choppy years (2022, 2025, 2026) and loses the two bull years (2023–24) — the same pattern.
- **By vol:** buy&hold wins both, because the vol split is dominated by the 2023–24 bull (calm-and-rising).

**Deployable read:** a grid is a **range-and-bear instrument.** Run it on an asset you expect to chop or grind sideways/down; turn it off in a confirmed strong uptrend, where it will systematically underperform simply holding.

---

## 3. Donchian — a bear-market capital preserver

Classic Turtle 20/10 (long-only), daily bars, net of a 10 bps taker round-trip. Annualized mean return conditional on regime, vs buy-and-hold.

```
── by year ──                       ── by trend ──                    ── by vol ──
year   donch%/yr b&h%/yr  beats?    trend      donch%/yr b&h%/yr beat vol        donch  b&h  beat
2022    -27.5     -68.9    YES      downtrend   -44.2   -194.0  YES   calm       20.3  31.7  no
2023     55.0     105.7    no       range       -44.6     14.2  no    turbulent   3.0  16.3  no
2024     47.4      91.8    no       uptrend     164.9    281.9  no
2025    -14.1      -9.3    no
2026    -55.4     -103.5   YES
```

**Reading it:**

- **Downtrend: Donchian WINS decisively, −44 vs −194 %/yr.** Because it's long-only, it exits on the down-break and sits in cash through the crash, avoiding the bulk of the loss. This is the entire value proposition. (Again: less-bad, not positive.)
- **Bear years (2022, 2026): WINS** for the same reason — it steps aside.
- **Range: LOSES, −44.6 vs +14.2 %/yr.** The trend-follower's kryptonite — sideways chop generates repeated false breakouts, and each whipsaw pays the fee and takes a small loss. Buy&hold at least earns the range's drift; Donchian bleeds.
- **Uptrend: makes good money (+165 %/yr) but still LOSES to buy&hold (+282).** A long-only trend follower is, at best, a laggy version of "just hold" in a clean uptrend — it enters late and exits on pullbacks.
- **Vol:** loses both, less-bad in calm.

**Deployable read:** Donchian is a **drawdown/bear tool**, not a return engine — deploy it to *cut the left tail* in a market you fear is topping, not to beat a bull. Note the contrast with grid: **both win in downtrends, but grid also wins the range while Donchian loses it.** If you had to pick one for a sideways market, it's the grid.

---

## 4. Options VRP — the edge is in the high-IV entries

Short-vol iron condor, OOS trades bucketed by the conditions **at entry**. Only 9 (BTC) + 6 (ETH) independent OOS trades, so these are directional signals, not significant sub-samples — read them as "consistent with theory," not "proven."

```
BTC OOS (n=9)                         ETH OOS (n=6)
by entry IV:                          by entry IV:
  high-IV  n=4  +1.435%/trade w100%     high-IV  n=5  +2.403%/trade w100%
  low-IV   n=5  +0.265%/trade w80%      low-IV   n=1  +1.371%/trade w100%
by realized vol (post-entry):         by realized vol (post-entry):
  calm      n=8  +0.709%  w88%          calm      n=3  +1.836%  w100%
  turbulent n=1  +1.398%  w100%         turbulent n=3  +2.626%  w100%
by underlying trend:                  by underlying trend:
  range    n=5  +0.487%  w80%           downtrend n=2  +2.201%
  uptrend  n=4  +1.158%  w100%          range     n=3  +2.409%
                                        uptrend   n=1  +1.754%
```

**Reading it:**

- **High-IV entries clearly out-earn low-IV entries** on *both* underlyings (BTC +1.44% vs +0.27%; ETH +2.40% vs +1.37%). This is exactly what selling the variance risk premium should do — the premium you collect is richest when implied vol is elevated, and that's where the money is. **It validates the strategy's z-score gate** (which only sells when the IV−RV spread is rich): the entries the gate favors are the ones that pay.
- **The realized-vol split is inconclusive and not trustworthy here** — "turbulent" looks *better*, but the aligned window has **no genuine volatility crash**, so "turbulent" is mild churn, not a gap-through. In a real vol spike a short condor takes its large loss; that scenario simply isn't in this sample. Do not read "turbulent is fine" as reassurance — it's the missing left tail, again.
- Trend of the underlying doesn't cleanly separate (delta-hedged-ish condor is roughly direction-neutral).

**Deployable read:** *if* you ever run this (and the pooled verdict says don't, until there are far more trades across a vol crash), the regime that matters is **enter only when implied vol is rich** — which the existing gate already does. The regime analysis reinforces that the *logic* is sound; the blocker remains sample size and untested tail risk, not the entry rule.

---

## 5. The unifying picture

Plotting "beats buy-and-hold?" across the trend regimes makes the structure obvious:

| Trend regime | Market making | Grid | Donchian | (buy&hold %/yr) |
|--------------|:---:|:---:|:---:|---:|
| **Downtrend** | ✗ | ✅ | ✅ | −194 |
| **Range** | ✗ | ✅ | ✗ | +14 |
| **Uptrend** | ✗ | ✗ | ✗ | +282 |

- **Nobody beats a strong uptrend** except holding it — every one of these strategies either caps upside (grid), lags (Donchian), or bleeds (maker). In a bull market, buy-and-hold wins, full stop.
- **Falling markets are where the value is.** Grid and Donchian both beat buy&hold in downtrends by *not taking the full drawdown* — which is the same lesson the Drawdown-Shield taught, arrived at from two different mechanics.
- **Sideways markets split them:** grid harvests the chop (wins), Donchian gets whipsawed (loses). Grid is the sideways specialist.
- **Market making is regime-invariant garbage** at bar cadence — it loses everywhere because 5-minute realized range always exceeds a quotable spread.

**How to actually use this:**
- These are **conditional / drawdown edges, not return edges** — none cleared the pooled multiple-testing haircut, and "beats buy&hold in a downtrend" means "loses less," not "profits." Frame any product honestly as *risk reduction in the right regime*, not alpha.
- If you were to build a regime-switched sleeve: **grid in ranges, Donchian (or cash) in confirmed downtrends, buy-and-hold in confirmed uptrends, options short-vol only at rich IV, market making never.** But that requires a *reliable* regime classifier — and the earlier finding stands that a regime *throttle* on the Drawdown-Shield was net timing drag. Regime-switching is itself an unproven overlay; it would have to earn its keep out-of-sample against the brutally hard equal-weight baseline.

---

## 6. Method & reproduction

Each backtest now prints a regime breakdown after its verdict. Regimes are tagged per bar by a shared helper (`src/backtest_regime.rs`):
- **Year:** UTC calendar year of the bar.
- **Trend:** trailing-return label over a 60-bar (daily) / 30-day (5m) window — `uptrend` if it rose >15%, `downtrend` if it fell >15%, else `range`.
- **Vol:** trailing realized-vol split at the series median → `calm` / `turbulent`.
- Buckets accumulate the **arithmetic mean** of per-bar returns (annualized), never a compounded product, so non-contiguous / cross-symbol pooling stays meaningful.

```bash
cd EpochalQuant_Bot
cargo run --release --bin donchian_backtest       --target-dir target-local   # daily, fast
cargo run --release --bin options_offline_verdict --target-dir target-local   # daily, fast
cargo run --release --bin grid_backtest           --target-dir target-local   # ~minutes (5m load)
cargo run --release --bin market_making_backtest  --target-dir target-local   # ~minutes (5m sim)
```

Files added/changed for this section: `src/backtest_regime.rs` (new shared helper), and the regime-breakdown blocks + `print_group` in each of the four `src/bin/*_backtest.rs` / `options_offline_verdict.rs`.

**Status:** uncommitted, not deployed.
