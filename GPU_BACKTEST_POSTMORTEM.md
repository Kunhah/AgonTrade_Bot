# The GPU Backtest Postmortem — How 3.5 Million Backtests Found Nothing

_Compiled 2026-07-15 from the raw run logs in `saved_results/`. Every number below is
transcribed from a file on disk; sources are cited per section._

---

## The one-paragraph version

I built a CUDA backtester and threw 3.5 million strategy configurations at 4.25 years of
crypto data on a GTX 1060. At 5-minute bars the results were noise — re-running the same
search with a different random seed produced a completely different set of "winners." At
1-hour bars the noise quieted enough to find apparent winners, and Monte Carlo agreed they
were real: DOGE +63.2% with an 11.3% drawdown, Sharpe 1.10, 67% probability of profit.
Then I locked away 20% of the data that the search had never been allowed to touch, and
tested the winners on it. **Zero of 400 winners passed. On any symbol.** The DOGE strategy
that made +63% in the search lost 42–49% on data it hadn't seen. The deflated Sharpe ratio —
which corrects for how many configurations you tried — came back at approximately zero
everywhere. The best-of-20,000 configuration was statistically indistinguishable from luck.

That is the whole story: **the search was measuring its own thoroughness, not the market.**

---

## Act 1 — 5-minute bars: the randomness that started it

**Source:** `saved_results/mtf_2026-05-30/5m_s0/`, `5m_s1/`, `5m_s2/`

I ran the identical sweep three times over 11 symbols, changing only the RNG seed that
picks which configurations to sample. If there were a real edge, the same symbols and
roughly the same parameters should survive each time. Here is what actually survived:

| RNG seed | Symbols with any surviving config |
|---|---|
| `5m_s0` | SOL, DOGE, DOT, LTC |
| `5m_s1` | SOL, DOGE, DOT, AVAX |

LTC survives on seed 0 and vanishes on seed 1. AVAX does the opposite. BTC, ETH, BNB, ADA,
XRP, and LINK produce **zero survivors on every seed**.

And the survivors that do repeat don't agree with themselves. SOL, the most "reliable"
symbol in both runs:

| | seed 0 | seed 1 |
|---|---|---|
| strategy mode | `trend_follow` | `adaptive` |
| EMA long / short | 155 / 17 | 93 / 32 |
| holdout return | +3.93% | +0.83% |
| holdout alpha | +13.95% | +10.85% |

Same data. Same method. Same symbol. Two unrelated strategies, both declared winners.

**This is what "really random" looked like.** The search wasn't finding an edge — it was
finding whatever happened to fit the noise in the sample it drew. That's why I moved to
1-hour bars: fewer bars, less microstructure noise, a fairer test.

> A note that matters for the video: 5-minute is the *storage* format. `past_data/` holds
> Binance 5m candles and everything coarser is resampled up from them. So "switching to 1h"
> wasn't new data — it was the same data, viewed less noisily.

---

## Act 2 — 1-hour bars: 500,000 configs per symbol on the GPU

**Source:** `saved_results/gpu_sweep_500k/sweep.log` (2026-05-27)

The hardware run, verbatim from the log:

```
trials=500000 segments=6 top=100

----- BTCUSDT -----
Loaded 37222 klines for BTCUSDT
Sampled 500000 configs across 6 walk-forward segments → 3000000 GPU threads
Launching kernel: grid=11719 blocks × 256 threads
Kernel finished in 656864 ms (761 configs/sec)
```

500,000 configurations × 6 walk-forward segments = **3 million GPU threads per symbol**,
~11 minutes each, 7 symbols. Configs were ranked by `min(IS_robustness, OOS_robustness)` —
a config scoring 90 in-sample and 30 out-of-sample gets scored 30, so you can't win by
overfitting one half.

**The best configuration out of 500,000 on BTC:**

| rank | score | IS mean | OOS mean | mode | worst DD |
|---|---|---|---|---|---|
| 1 | 60.11 | **+0.10%** | **+0.07%** | mean_reversion | 0.04% |

Out of half a million tries, the champion made **a tenth of a percent**. That is the sound
of no edge — the search space had been exhausted and there was nothing in it.

Meanwhile DOGE looked spectacular, and this is the trap:

| rank | score | IS mean | OOS mean | mode | worst DD |
|---|---|---|---|---|---|
| 1 | 72.66 | +20.41% | +42.19% | trend_follow | **75.74%** |
| 2 | 71.19 | +19.49% | +33.76% | adaptive | **70.93%** |

+42% out-of-sample — with a **76% drawdown**. The ranking metric didn't include drawdown at
all, so configs won by riding an 80% collapse and recovering. That was bug #1.

**The existing catalog, scored honestly** (`saved_results/robustness_baseline/results.csv`):
all 12 shipped strategies came back **FRAGILE**, every one, scores 20.0–44.5. The strategies
the product was already advertising did not survive their own robustness test.

---

## Act 3 — Monte Carlo on the winners: the false dawn

**Source:** `saved_results/honest_search_2026-05-29/SUMMARY.md`

I rebuilt the search honestly:
- **7 RNG-seed rounds × 100,000 trials × 7 symbols** = 700,000 configs per symbol
- **9 segments: 6 train / 3 holdout** — the last ~17 months reserved from ranking entirely
- Gates on the holdout: drawdown ≤ 25%, **positive alpha vs buy-and-hold**, positive return
- Survivors re-validated on a *continuous* full-history backtest + Monte Carlo, gated at
  **MC profit-probability ≥ 50%**

This is where it looked like it worked. The honest catalog:

| symbol | mode | continuous return | max DD | Sharpe | MC 1y | holdout |
|---|---|---|---|---|---|---|
| DOGE | trend_follow | **+63.2%** | 11.3% | 1.10 | 67% | 2/3 pos, +28% alpha |
| DOGE | adaptive | +59.8% | 13.8% | 1.03 | 68% | 2/3 pos, +26% alpha |
| DOGE | mean_reversion | +54.4% | 12.9% | 0.98 | 69% | 2/3 pos, +32% alpha |
| SOL | adaptive | +30.7% | 6.0% | 1.12 | 59% | 2/3 pos, +11% alpha |

Sharpe above 1. Drawdown in the teens. Monte Carlo saying two-thirds odds of profit.
Positive alpha on 17 months of held-out data. **Every box ticked.**

And it was already honest about the failures — **BTC, ETH, and BNB were pulled outright:**
"no qualifying config across 700k configs/symbol." BTC and ETH simply never beat
buy-and-hold; `pass_alpha = 0` every round.

Two more results from this act worth keeping:

**Cross-engine parity check.** The kernel that selected the winners was validated against
the production engine: **final-balance gap = 0.00%**. The winners were not a GPU artifact —
the bug hunt came back clean. Whatever was wrong, it wasn't the code.

**Why losers lose** (same engine, same window, trade-level):

| config | return | win rate | max DD | Sharpe |
|---|---|---|---|---|
| SOL loser | −48% | 33% | **72%** | −0.01 |
| SOL winner | +8% | 29% | **5%** | 0.71 |
| DOGE loser | −48% | 26% | **81%** | 0.12 |
| DOGE winner | +46% | 27% | **13%** | 1.40 |

The counter-intuitive finding: **win rate is ~27% for winners and losers alike.** Win rate
is not the differentiator — drawdown control is. Losers pyramid into losing positions with
no stop-loss until a bad regime becomes an 81% hole.

---

## Act 4 — Walk-forward: the kill

**Source:** `saved_results/STRATEGY_REGISTRY.md` (2026-06-04)

The honest search still had one hole, and it's the subtle one that makes this story worth
telling. The holdout was reserved from *ranking* — but I ran the search **seven times** and
kept what survived. Selecting across rounds by holdout performance makes the holdout part
of the target. It had leaked. It just leaked slowly.

So: a **locked holdout** — 20% of the data, sealed before the search began, touched exactly
once, at the end. Plus a **deflated Sharpe ratio** (López de Prado — corrects Sharpe for the
number of configurations tried), a bootstrap test, and a 95% significance gate.
**8 symbols × 20,000 trials = 160,000 configs.**

Verbatim from the registry:

> **DEFINITIVELY CLOSED 2026-06-04:** re-ran via `cpu_param_search` with the new statistical
> gates (locked 20% holdout never searched + deflated Sharpe + bootstrap + 95% gate) across
> 8 symbols × 20k trials = 160k configs.
> **RESULT: 0/400 winners pass on ANY symbol.** Deflated Sharpe ≤ ~0 everywhere
> (best = BTC +0.10, worst = ADA −0.96) → best-of-20k config is indistinguishable from luck.
> **Locked-holdout returns −42% to −49% on DOGE/LINK/XRP.** This is the rigorous proof, not
> an assumption. **DO NOT re-run directional indicator sweeps.**

**DOGE: +63.2% in the search → −42% to −49% on data the search never saw.**

Deflated Sharpe ≈ 0 is the technical heart of it. It says: given that you tried 20,000
configurations, a Sharpe of 1.10 is *exactly what you'd expect from the best of 20,000 coin
flips*. The number wasn't wrong. It just didn't mean anything.

**Corroboration from three independent angles:**

*Shorting, 10 rounds* (`shorting_majors_2026-06-03/CONSISTENCY_RESULT.txt`) — the cleanest
single artifact in the whole archive:

```
========== ETHUSDT (10 rounds) ==========
  configs clearing gate in >=1 round (any +alpha): 5   [luck-inflated]
  BEST holdout alpha across all rounds:            +1.70%
  configs with MEANINGFUL alpha (>3.0%):           0
  configs recurring in >=2 rounds:                 0
  configs BOTH meaningful AND recurring:           0  <-- the only real-edge signal
```

Five configs "cleared the gate" on ETH. Zero cleared it twice. Zero cleared it meaningfully.
The gate was measuring luck, and the recurrence test proves it.

*Multi-timeframe* (`mtf_2026-05-30/ROBUSTNESS_GRID.txt`) — BTC, ETH, BNB and XRP show
**zero survivors at 15m, 1h, and 4h**. Not a timeframe problem. A no-edge problem.

*Rolling 5-fold walk-forward on regime filters* (`regime_majors_2026-06-03/`) — ETH's
headline **+128%** decomposed into one lucky in-sample fold; honest rolling WF gave
**avg testRet −5.4%**, profitable in 2/5 folds. The verdict on record:

> ETH: 3/5 beat, only 2/5 profitable, avg testRet −5.4%. **FAILS rigor. The +128% was one
> lucky in-sample fold.**

---

## Act 5 — What actually survived

The program didn't end at zero. Five independent lines of attack all converged on the same
answer, and it isn't the answer anyone wants.

**TIER 0 — DISPROVEN** (from `STRATEGY_REGISTRY.md`):
- Directional indicator timing (EMA/MACD/RSI/Bollinger/Ichimoku), long-only and long+short
- Funding carry as a yield product (~0-to-negative net, below T-bills)
- Leverage ("multiplies edge, doesn't create it" — financing 4–11% exceeds any edge found)
- Cross-sectional momentum (marginally above chance: 15 survivors vs 13.5 expected)
- Month-scale direction regimes (flip ~70%/month — not tradeable)
- Time-of-day (one real signal at 13h UTC, worth ~3bps — below costs)

**What survived:**
- **The Drawdown Shield** — hold above a slow MA, cash below, size by volatility target.
  Cuts drawdown on **18/18 coins, 86/90 folds**; median max DD **67% → 39%**. It does *not*
  improve Sharpe. It makes holding survivable. That's the honest claim.
- **The funding fade** — fade crowded BTC/ETH perp funding. t = 3.36, net Sharpe ~1.15.
  Small, majors-only, needs pooling. The only fee-clearing directional edge in the archive.

The through-line, from the 2026-07-15 research report:

> **The only thing that survived honest testing is risk management, not signal.**

And the re-tuning experiment (`retune_walkforward.rs`) — the "just constantly re-tune the
bot to the market" hypothesis, tested directly, 48 monthly steps:

| | re-tuned | buy & hold |
|---|---|---|
| BTC | +31.8% | **+49.2%** (BTC rose → re-tuning lags) |
| ETH | **+18.1%** | −42.1% (ETH fell → re-tuning wins) |
| SOL | **+63.9%** | −36.3% |
| DOGE | **+57.4%** | −36.7% |

Positive months: **17–23 out of 48 — below 50% on every asset.** Re-tuning works, but only
as crash avoidance. It wins when the asset *falls* and lags when it *rises*. Defensive, not
offensive. Same answer, fifth time.

---

## The numbers, for the thumbnail

| | |
|---|---|
| Configs tested, 1h GPU sweep | **3,500,000** (500k × 7 symbols) |
| GPU threads launched | **21,000,000** (3M × 7) |
| Throughput | **761 configs/sec** on a GTX 1060 |
| Best BTC config out of 500,000 | **+0.10% in-sample / +0.07% OOS** |
| Configs in the final honest search | **700,000 per symbol** |
| Winners passing the locked holdout | **0 of 400** |
| Deflated Sharpe, best symbol | **+0.10** (BTC) — indistinguishable from luck |
| DOGE, search → locked holdout | **+63.2% → −42%** |
| Shipped catalog scored honestly | **12 of 12 FRAGILE** |
| Symbols with zero survivors at any timeframe | **BTC, ETH, BNB, XRP** |
| Independent confirmations of "no directional alpha" | **5** |

---

## The three lessons (the actual video)

**1. A holdout you look at more than once is not a holdout.** The honest search reserved 17
months from ranking and *still* leaked, because running 7 rounds and keeping the survivors
selects on the holdout. Only a locked holdout — sealed before the search, opened once —
told the truth. The gap between those two protocols is the gap between +63% and −42%.

**2. Deflated Sharpe is the whole ballgame when you search at scale.** A Sharpe of 1.10 is
impressive from one strategy and meaningless as the best of 20,000. The GPU didn't help me
find an edge — it helped me manufacture 3.5 million chances to fool myself. **The faster
your search, the more rigorously you must discount what it finds.** That is the actual
lesson of GPU backtesting, and it's the opposite of the pitch.

**3. The negative result is the product.** Every honest test pointed the same direction:
no directional alpha, but real, reproducible risk management. Drawdown reduction on 18/18
coins survived everything the search couldn't. The thing that works is boring, and it was
found by the same machinery that disproved everything exciting.

---

## Reproducing / where everything lives

⚠️ **`saved_results/` and `past_data/` are gitignored** (`.gitignore` lines 26 and 23).
245 MB / 425 files of research output, and 2.2 GB of market data, exist **on this machine's
disk only** — not in git, not in any database, no backup. `git clean -xfd` destroys all of
it. This document lives outside that directory deliberately.

| What | Where |
|---|---|
| 5m randomness (3 RNG seeds) | `saved_results/mtf_2026-05-30/5m_s{0,1,2}/` |
| Multi-timeframe grid + verdict | `saved_results/mtf_2026-05-30/ROBUSTNESS_GRID.txt` |
| The 500k GPU sweep + log | `saved_results/gpu_sweep_500k/sweep.log` |
| Honest search (700k/symbol) | `saved_results/honest_search_2026-05-29/SUMMARY.md` |
| Catalog scored FRAGILE | `saved_results/robustness_baseline/results.csv` |
| Shorting: 0 recurring survivors | `saved_results/shorting_majors_2026-06-03/CONSISTENCY_RESULT.txt` |
| Rolling 5-fold WF, fold tables | `saved_results/regime_majors_2026-06-03/ROLLING_WALKFORWARD.txt` |
| **The final verdict + Tier 0/1** | `saved_results/STRATEGY_REGISTRY.md` |
| Drawdown Shield validation | `saved_results/RESEARCH_2026-07-15_momentum_significance_drawdown_shield.md` |
| Tracked findings (in git) | `STRATEGY_RESEARCH_FINDINGS.md` |

**Code:** CUDA kernels in `kernels/walk_forward_backtest.cu` and `kernels/monte_carlo.cu`;
drivers in `src/bin/{gpu,cpu}_param_search.rs`; the Rust reference port in
`src/walk_forward_kernel.rs`; statistics in `src/validation_stats.rs` (deflated Sharpe,
bootstrap). GPU is opt-in — `cargo build --release --features gpu --bin gpu_param_search`.

One caveat worth stating on camera: `ml_test` writes **only to stdout**. Every finding from
it — the permutation tests, the 86/90 folds — survives only as prose hand-transcribed into
these markdown files. The raw numbers are gone unless re-run.
