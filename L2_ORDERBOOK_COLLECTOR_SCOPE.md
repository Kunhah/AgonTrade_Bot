# L2 Order-Book Collector — Scope

_Status: SCOPE / design doc (nothing built yet). Goal: collect the order-book + trade data needed to test **maker-side** strategies — the one path that could turn our real-but-sub-cost signals (OFI, basis momentum) into an actual market-beating edge, by **earning** the spread instead of paying it._

---

## 0. Why this, why now

Every signal we've found is **real but sub-cost as a taker**: OFI clears the IC/permtest gate but its ~0.03%/trade edge is smaller than even the 4bps maker fee, let alone the 10bps taker. The honest conclusion from `--osweep` was: *"you'd need to be a maker capturing the spread, not a fee-paying taker."* We can't test that — or any depth/microprice/queue signal — because we only have OHLCV klines. **We have no order-book or trade-print history.**

Two things make this worth doing **now**:
1. **It's testable in weeks, not months.** Microstructure is high-frequency: a single day of BTC perp data is millions of events. Two to four weeks of ticks is far more statistically powerful than the daily macro test that just failed for lack of samples. (Contrast the OI/liquidation collector, which needs *months* because those events are sparse.)
2. **The infrastructure already exists.** [`src/bin/live_collector.rs`](src/bin/live_collector.rs) already runs a tokio supervisor that polls OI and streams liquidations to append-only CSVs under a shared `past_data` volume, with WS reconnect/ping handling. The L2 collector is the same shape with different streams.

**Honest framing up front:** even if research finds a maker edge, *capturing* it live is capacity-constrained and latency-sensitive (queue position, colocation). This scope covers **collection + research**; a positive result would justify a separate, larger infra effort for live execution. We are buying the *option* to know whether the edge exists.

---

## 1. What we capture (and what we deliberately don't)

Three Binance USDT-perp WS streams (fapi, `wss://fstream.binance.com/ws`), matching the venue our funding/OFI work already uses. Tiered so we can start small.

| Stream | What it gives | Needed for | Tier |
|---|---|---|---|
| `<sym>@aggTrade` | Every trade: price, qty, **taker side** | True order flow (not kline-aggregated OFI), and the **fill model** (when would my limit have filled?) | **1** |
| `<sym>@bookTicker` → sampled @100ms | Best bid/ask + their sizes | Spread, **microprice**, top-of-book imbalance, the quote we'd post against | **1** |
| `<sym>@depth20@100ms` | Top-20 levels each side | Depth imbalance, book slope, where size sits | **2** |

**Deliberately excluded** (for now): full diff-stream book reconstruction (`@depth@100ms` + REST snapshot + sequence-number maintenance). It's the gold standard but 5× the volume and the complexity (gap recovery, resync) isn't justified until Tier-1/2 shows a signal. `depth20` snapshots are a clean, self-contained approximation.

**Sampling decision:** `aggTrade` is captured **in full** (you cannot downsample flow without destroying it, and it's what fills depend on). `bookTicker` and `depth20` are **snapshotted every 100ms** rather than on every update — this cuts volume by ~10-50× while preserving spread/microprice/imbalance at a resolution far finer than any signal we'd act on.

---

## 2. Data volume (the make-or-break number)

Back-of-envelope for **BTCUSDT perp** (the heaviest symbol), per day, CSV, gzip-compressed:

| Stream | Rows/day | Raw | Gzipped |
|---|---|---|---|
| `aggTrade` (full) | ~1–2 M | ~80 MB | ~15–25 MB |
| `bookTicker` @100ms | ~864 k | ~45 MB | ~8 MB |
| `depth20` @100ms | ~864 k | ~780 MB | ~120–180 MB |

- **Tier 1 (aggTrade + bookTicker), 3 symbols (BTC/ETH/SOL):** ≈ **75–100 MB/day gzipped → ~2–3 GB/month.** Trivial.
- **Tier 2 (+ depth20), 3 symbols:** ≈ **400–550 MB/day gzipped → ~12–16 GB/month.** Real but fine on any VPS with a modest disk.

**Recommendation: start Tier 1, BTC only**, for ~1 week to validate the pipeline and the fill model, then widen to 3 symbols and add Tier 2 if Tier 1 shows promise. Roll + gzip files daily; set a retention window (e.g. keep 90 days hot, archive or drop older) so disk is bounded.

---

## 3. Storage format & layout

Append-only, daily-rolled, gzipped CSV — consistent with the existing collector and trivially read back into the research harness (mirrors how `align_funding`/`align_taker_flow` already load CSVs).

```
past_data/{SYMBOL}/orderbook/{SYMBOL}-bookticker-YYYY-MM-DD.csv.gz   # ts_ms,bid,bid_qty,ask,ask_qty
past_data/{SYMBOL}/orderbook/{SYMBOL}-depth20-YYYY-MM-DD.csv.gz      # ts_ms,b0p,b0q,...,b19q,a0p,...,a19q
past_data/{SYMBOL}/trades/{SYMBOL}-aggtrade-YYYY-MM-DD.csv.gz        # ts_ms,price,qty,is_buyer_maker
```

(`is_buyer_maker = true` ⇒ the aggressor was a **seller** hitting the bid — the standard taker-side convention; this is the same information the kline `taker_buy_volume` aggregates, but trade-by-trade.)

Daily files (not one giant file) so rotation, gzip, retention, and partial-day reads are clean, and a crash never corrupts more than the current day.

---

## 4. Collector design

Extend the existing supervisor rather than build a parallel one. New binary `src/bin/l2_collector.rs` (keeps the heavy L2 streams isolated from the lightweight OI/liq collector so one can be scaled/restarted independently), same patterns as `live_collector.rs`:

- One tokio task per stream-type, each: `connect_async` → subscribe → on message append a row → reply to pings → on disconnect, reconnect with exponential backoff. A daily timer rotates+gzips yesterday's files.
- `bookTicker`/`depth20`: keep the latest message in memory, flush a snapshot row on a 100ms interval tick (sampling) rather than per-message.
- `aggTrade`: write every message.
- Backpressure: if disk writes lag the stream, drop snapshot rows (never aggTrades) and log the gap — a sampled book tolerates gaps; flow must not.
- **Gap log:** record every disconnect window to `{SYMBOL}/orderbook/_gaps.csv` so the backtest can exclude periods with missing data (no silently-stitched books).

Deploy: add an `l2-collector` service to the existing collector `docker-compose` stanza, same shared `past_data` volume, `restart: always`. Runs continuously in prod (like the OI/liq collector). **Note:** this sandbox throttles `fstream.binance.com` WS (same issue that blocks the liquidation collector here), so this validates and deploys but accumulates data **in prod**, not locally.

Rough effort: ~1–1.5 days to build + test the collector; it reuses ~70% of `live_collector.rs`.

---

## 5. The fill model & validation methodology (the honest crux)

**This is where maker research dies.** A naive maker backtest assumes your limit order fills whenever price touches it and you keep the full spread — which is fantasy (queue position, adverse selection, latency). We pre-register the conservative methodology **before** collecting, so we can't tune it to a happy answer:

1. **Queue model.** A limit posted at the best bid joins the **back** of the queue: you must wait for `bid_qty` (size ahead at post time) to execute before you fill. You fill only when cumulative aggressive sell volume at-or-below your price exceeds your queue position, OR price trades strictly through you. No mid-queue optimism.
2. **Adverse selection (the killer).** When you DO fill a buy, it's usually because sellers are hitting the bid — i.e. you bought right as price is dropping. Measure realized PnL = (spread captured) − (mark move over the next N seconds after fill) − fees. Maker rebate/fee on Binance perps is a real input (often a small fee, not a rebate, for retail tiers — use the actual schedule).
3. **Latency.** Assume your quote reacts to a signal with a realistic delay (e.g. 50–250ms); a signal you can only act on after the move is worthless. Sweep the delay; report sensitivity.
4. **The actual test.** Does **signal-conditioned quoting** beat naive symmetric quoting? I.e. when OFI/basis_mom/imbalance says the crowd is about to get run over, skew/widen quotes to avoid adverse selection (or only quote the favorable side). The edge to prove: **conditioned maker PnL > 0 net of adverse selection + fees + latency**, and > unconditioned maker PnL.
5. **Same gate as everything else.** Walk-forward folds, permutation/sign-stability, honest annualization by actual fill cadence. A result only counts if it survives the same discipline funding and OFI did.

Pre-registering this means: if the conditioned maker edge is real it'll show; if it's an artifact of optimistic fills, the conservative model kills it — which is the point.

---

## 6. Phased plan

| Phase | Work | Gate to proceed |
|---|---|---|
| **0. Decide** | Confirm Tier-1 scope + symbols + disk budget (this doc) | You approve |
| **1. Build** | `l2_collector.rs` (Tier 1: aggTrade + bookTicker), compose service, gap log (~1–1.5d) | Writes valid rows in prod, files rotate/gzip, gaps logged |
| **2. Collect** | Deploy, accumulate **2–4 weeks** BTC (then BTC/ETH/SOL) | ≥2 weeks clean data (gaps excluded) |
| **3. Research** | Loaders + `align_book`/`align_trades`; IC screen of microprice/imbalance/true-OFI; **maker fill backtest** with the §5 model | Conditioned maker PnL > 0 net, survives WF + permutation |
| **4. Decide** | If positive: scope live maker execution (separate, larger infra effort). If not: honest write-up, stop. | — |

---

## 7. Risks & honest caveats

- **Maker backtests are the most overfit-prone thing in trading.** The §5 conservative model is the antidote, but treat any positive result with extra skepticism and out-of-sample insistence.
- **Even a real research edge needs infra to capture.** Maker PnL depends on queue priority → colocation / low-latency order placement. A 200ms-latency retail bot may not capture what a 1ms colocated quoter does. We'll measure the latency-sensitivity in §5.3 so we know how much infra the edge demands *before* committing to build it.
- **Capacity-constrained.** Spread capture doesn't scale to large size; it's a small-capital, high-turnover edge. Sellable as a SaaS only if it's robust and the per-user size is bounded.
- **Adverse selection may simply eat it.** The most likely honest outcome is "the spread you capture ≈ the adverse selection you suffer, net ≈ 0 after fees" — the efficient-market default. That's a fine answer to get cheaply; it's why we collect before we build execution.
- **Data gaps / venue limits.** WS disconnects, rate limits, and the sandbox's `fstream` throttle mean real collection happens in prod and must be gap-aware.

---

## 8. Decision gate (what would justify going live)

Proceed to a live maker-execution build **only if** Phase 3 shows: conditioned maker PnL **positive net of fees + modeled adverse selection**, **stable across walk-forward folds**, and **still positive at a realistic (≥100ms) latency assumption**. Anything less (positive only with optimistic fills, or only at sub-10ms latency we can't achieve) → honest write-up, and the realistic ceiling stays funding + OFI-filter + risk management.

---

### Immediate next step
Build Phase 1: the Tier-1 `l2_collector` (aggTrade + bookTicker@100ms for BTC), wire the compose service, deploy to start the clock. ~1–1.5 days. Say the word and I'll build it.
