# Can Buying Volatility (Long Straddle) Ever Profit? — Filter Search

**Date:** 2026-07-23
**Question:** the long ATM straddle (buying insurance) loses −40% to −62%/yr held indiscriminately.
But is there *any* entry condition — cheap implied vol, a calm/coiled market, low/high volume — under
which owning volatility pays? This is the mirror of "sell insurance only when it's expensive," asked
from the buyer's side.
**Answer:** **Yes — a real, economically-sensible pocket exists (buy vol after unusual calm), but it's
a LEAD, not a proven edge.** Details below.

**Method:** ATM straddle, 30 DTE, non-overlapping entries, BTC+ETH pooled, **~4.25y including the LUNA
+ FTX vol spikes**, net of modelled bid/ask + per-leg fees. Two exits: hold-to-expiry and a +100%
take-profit. Every trade's entry features recorded; trades bucketed into terciles by each feature.
Bin: `src/bin/long_straddle_search.rs`.

---

## 1. The headline result

**Baseline (all 90 trades, hold-to-expiry): −1.71%/trade, 39% win ≈ −21%/yr.** As expected — buying
vol indiscriminately loses, because implied vol sits above realized vol on average (the premium
belongs to the seller).

**But three related filters flip it positive, all pointing the same way:**

| Filter (buy vol when…) | mean/trade | win rate | annualized | vs baseline |
|---|---:|---:|---:|---|
| **recent 20-day move is LOW** (quiet market) | **+2.35%** | **63%** | **+29%/yr** | 🟢 +50pts |
| realized vol is LOW (calm) | +1.17% | 57% | +14%/yr | 🟢 +35pts |
| vol is COMPRESSED (RV below its 90-day avg) | +0.88% | 53% | +11%/yr | 🟢 +32pts |
| *baseline (no filter)* | −1.71% | 39% | −21%/yr | — |
| implied-vol is LOW / "cheap" | −1.68% | 43% | −20%/yr | ⚪ no help |
| VRP most negative (IV cheapest vs RV) | −3.32% | 33% | −40%/yr | 🔴 worse |
| volume (either end) | ~0% | ~45% | ~±3%/yr | ⚪ no signal |

**Combined "coiled-spring" filter** (cheap IV **and** calm RV **and** compressed): +0.30%/trade, 57%
win ≈ +4%/yr on hold-to-expiry — but **−2%/yr with the take-profit exit.**

---

## 2. What it means

### The real signal is volatility mean-reversion, NOT cheap implied vol

Notice *which* filters worked and which didn't:
- ✅ **Realized-vol filters worked** — buy after the market has been unusually quiet (low recent move,
  low RV, compression). All three are the same underlying signal: *the market has been calm, and
  calm tends to be followed by a move.* This is the well-known **volatility-clustering / mean-reversion**
  effect: quiet periods precede expansions.
- ❌ **Implied-vol filters did NOT work.** Buying when *implied* vol is "cheap" (low IV percentile, or
  the most-negative IV−RV spread) actually kept losing. Cheap insurance is usually cheap *for a good
  reason* — the market correctly expects calm — so cheapness alone isn't a buy signal.

So the edge, such as it is, comes from **realized-vol being unusually low and about to revert up**,
not from insurance being mispriced.

### This mirrors the SELLERS' finding — the same coin, both sides

The sell-side sweep found short vol profits most in **turbulent** regimes (selling *after* a spike,
when vol reverts down). This buy-side sweep finds long vol profits most in **calm/compressed**
regimes (buying *after* unusual quiet, when vol reverts up). **Both are the same mechanism —
volatility mean-reverts** — seen from opposite ends:

| Vol regime at entry | Vol tends to… | Winning side |
|---|---|---|
| unusually HIGH / post-spike | fall | **SELL** vol (short straddle/strangle) |
| unusually LOW / compressed | rise | **BUY** vol (long straddle) |

That internal consistency is the strongest point in favour of the finding being real rather than noise.

---

## 3. Why it's a LEAD, not a green light

Every reason to be skeptical, stated honestly:

1. **Small samples.** 90 trades total; ~30 per tercile; ~21 in the coiled-spring filter. The strongest
   cell (+29%/yr) rests on **30 trades**. That is nowhere near enough to ratify a monthly strategy.
2. **Multiple testing.** 7 features × 2 tails × 2 exits = 28 buckets tried. With that many cuts, ~1 is
   expected to look positive by luck. *Mitigant:* here we got **three** positive buckets that are the
   *same economic signal* pointing the same way — more convincing than one lone winner, but still not
   proof.
3. **Exit-rule fragility.** The combined coiled-spring filter is +4%/yr held to expiry but **−2%/yr**
   with a +100% take-profit. A real edge shouldn't flip sign on a reasonable exit change.
4. **Not split per coin.** The numbers are pooled BTC+ETH. A real signal must hold on **each coin
   independently** (the way the funding fade was corroborated) — not yet checked.
5. **No out-of-sample / walk-forward test.** These are in-sample tercile splits. The threshold that
   defines "low" was chosen with hindsight over the whole sample. A locked-holdout test is required
   before believing any of it — the same discipline that turned the options "+25%/yr" into a
   halved, unratified result.
6. **The structural prior is against the buyer.** Over any long horizon IV ≥ RV, so the buyer starts
   in a hole; the filter has to overcome that every time, forever.

---

## 4. Honest verdict

**The long straddle is not a uniform loser — buying volatility after an unusually calm/compressed
period shows a positive, economically-coherent pocket (~+11 to +29%/yr in-sample), consistent across
three related signals and mirroring the sellers' regime pattern.** That makes it the most interesting
lead in the options work.

**But it is a hypothesis, not an edge**, on the same grounds everything else in this program gets held
to: ~30-trade samples, multiple-testing exposure, exit-rule fragility, no per-coin or out-of-sample
confirmation. To promote it from lead to result would require:
1. Confirm the "post-compression long vol" pocket **on BTC and ETH independently.**
2. A **locked-holdout / walk-forward** test with the threshold fixed in advance.
3. Robustness to the exit rule and to the compression definition.
4. Ideally a third coin or a longer history.

And even if it survives all that, it runs straight into the program's recurring wall: **trading it
requires reliably knowing you're in a low-vol/compression regime in advance** — and detecting regimes
in real time is the unsolved problem that has beaten every timing overlay we've tried. A "buy vol when
compressed" rule is worth validating precisely because it's *measurable and mechanical* (realized-vol
compression is a hard number, not a judgment call), which gives it a better shot than most timing
ideas — but it has not earned belief yet.

---

## 5. Reproduction

```bash
cd EpochalQuant_Bot
cargo run --release --bin long_straddle_search --target-dir target-local
```

Prints the baseline, per-feature tercile splits (both exits), the coiled-spring combined filter, and
the multiple-testing warning. Data: local DVOL + daily closes + daily volume, BTC & ETH, from
`past_data/`. Uncommitted, not deployed.
