# Timeframe Aggregation — Design Document

**Status:** Proposed, not implemented
**Author:** initial draft generated from a capacity-test discussion
**Last touched:** 2026-05-16

---

## Problem statement

The trading engine currently opens **one WebSocket subscription per unique
`(broker, symbol, timeframe)` triple** ([engine.rs:317-394](../src/trading/engine.rs#L317),
[binance_spot.rs:623-727](../src/brokers/binance_spot.rs#L623)). For a
single user trading BTCUSDT with bots on 1m, 5m, 15m, 1h, and 4h, the
engine opens **five** separate WS connections to
`stream.binance.com:9443/ws/btcusdt@kline_*`.

These higher-timeframe streams carry information that is **already
present** in the 1m stream — a 5m bar is just the open of the first
1m bar, the high/low across five 1m bars, the close of the last 1m
bar, and the sum of volumes. So we are paying:

- 5× the WS connection count (against a Binance per-IP limit of ~1024)
- 5× the reconnect-storm cost when a subscription drops
- 5× the bandwidth
- 5× the per-stream housekeeping (heartbeat, ping/pong, parse cost)

…for data we could derive locally from a single base stream.

## Goal

**Open one WS subscription per `(broker, symbol)` at the finest
timeframe any active bot on that symbol needs.** Derive all higher
timeframes by aggregating base klines locally. Stream higher-
timeframe synthesized klines into the existing signal dispatcher
exactly as if Binance had sent them.

### Non-goals

- Changing the strategy / signal dispatch interface. Downstream code
  must not need to know whether a kline came directly from a stream
  or was synthesized.
- Persisting aggregated state across process restarts (REST backfill
  on startup is the recovery path).
- Supporting arbitrary timeframes. Only Binance-supported intervals
  (`1m`, `3m`, `5m`, `15m`, `30m`, `1h`, `2h`, `4h`, `6h`, `8h`,
  `12h`, `1d`, `3d`, `1w`, `1M`).

## Why now (and the risks)

**Why:** see "Problem statement." Headroom isn't tight today
(we observed 50 streams running cleanly under load) but the savings
compound at scale — 70%+ fewer WS at production volumes.

**Risks** (read carefully — this touches the live trading data path):

1. **Boundary off-by-one.** A 5m bar must close at exactly `:05`,
   `:10`, `:15`... If the aggregator misaligns by one base bar,
   every 5m signal fires 60 seconds late or 60 seconds early. Latent
   bugs here would only show under specific timing conditions.

2. **Gap handling.** WS disconnects → missing base klines → an
   in-progress derived bar becomes invalid. Mishandled, this either
   emits a *wrong* derived bar (bad: silently bad data → bad trades)
   or a *missing* one (less bad: bot skips one tick).

3. **OHLCV semantics divergence.** A Binance 5m kline reflects every
   trade tick within the window. Our synthesized 5m reflects only
   the closes of five 1m bars (open of bar 1, max of highs, min of
   lows, close of bar 5, sum of volumes). For *closed* bars these
   should be identical because Binance also derives them from the
   underlying ticks the same way. Worth verifying empirically.

4. **Resubscription churn.** When the set of active timeframes for a
   symbol changes (e.g., the only 1m bot is deleted, and now the
   finest active timeframe is 5m), the engine must re-subscribe to
   `kline_5m` and discard the `kline_1m` subscription. Done wrong,
   you get either two simultaneous subscriptions or a brief window
   with none.

5. **Backfill load.** On reconnect, REST-backfilling the missing
   base bars per symbol means N REST calls. Binance's REST API has
   a weight limit (1200/min); a mass reconnect could hit it.

The aggregator must be **provably correct** — math and tests, not
"looks fine in dev." This is the bar before we deploy.

---

## Current architecture (what we're changing)

```
                              ┌───────────────────────┐
   add_bot_internal(bot) ────►│  WS Manager           │
   for each new                │                       │
   (broker, symbol, timeframe) │  open ws for          │
                              │  btcusdt@kline_1m     │
                              │  btcusdt@kline_5m     │
                              │  btcusdt@kline_15m    │
                              │  btcusdt@kline_1h     │
                              │  btcusdt@kline_4h     │
                              └────────┬──────────────┘
                                       │ 5× streams
                                       ▼
                              ┌───────────────────────┐
                              │ broadcast::channel    │
                              │ (1000)                │
                              └────────┬──────────────┘
                                       ▼
                              ┌───────────────────────┐
                              │ websocket_signal_loop │
                              │ → for each bot whose  │
                              │   (broker,symbol,tf)  │
                              │   matches → run       │
                              │   strategy.analyze()  │
                              └───────────────────────┘
```

Key code references:
- [`trading::engine::add_bot_internal`](../src/trading/engine.rs) —
  spawns WS for each new `BrokerInstanceKey`.
- `BrokerInstanceKey { broker_type, symbol, timeframe }` — current
  uniqueness key.
- [`brokers::binance_spot::start_kline_websocket`](../src/brokers/binance_spot.rs) —
  the actual WS connection task.
- [`brokers::websocket_manager`](../src/brokers/websocket_manager.rs) —
  shared WS bookkeeping.
- [`trading::engine::websocket_signal_loop`](../src/trading/engine.rs) —
  fan-out from broadcast channel to bots.

---

## Proposed architecture

```
                              ┌──────────────────────────┐
   add_bot_internal(bot) ────►│  SymbolSubscription      │
                              │  Manager                 │
                              │                          │
                              │  For each symbol, track  │
                              │  which timeframes have   │
                              │  live bots:              │
                              │    BTCUSDT → {1m,5m,15m, │
                              │               1h,4h}     │
                              │                          │
                              │  Subscribe to ONE WS at  │
                              │  the smallest needed:    │
                              │    btcusdt@kline_1m      │
                              └────────┬─────────────────┘
                                       │ 1× stream per (broker, symbol)
                                       ▼
                              ┌──────────────────────────┐
                              │ TimeframeAggregator      │
                              │ (one per (broker,symbol))│
                              │                          │
                              │ For each base kline:     │
                              │  - emit to 1m bots       │
                              │  - update 5m, 15m, 1h,   │
                              │    4h buffers            │
                              │  - if buffer aligned     │
                              │    & full → emit         │
                              │    synthesized kline     │
                              └────────┬─────────────────┘
                                       ▼
                              ┌──────────────────────────┐
                              │ broadcast::channel(1000) │
                              │ (unchanged)              │
                              └────────┬─────────────────┘
                                       ▼
                              ┌──────────────────────────┐
                              │ websocket_signal_loop    │
                              │ (unchanged downstream)   │
                              └──────────────────────────┘
```

The dispatcher and strategy layers don't change. Only the WS layer
plus a new aggregator module.

---

## Algorithm

### Timeframe parsing

```rust
fn timeframe_seconds(tf: &str) -> Option<u64> {
    let (n_str, unit) = tf.split_at(tf.len() - 1);
    let n: u64 = n_str.parse().ok()?;
    let unit_s = match unit {
        "m" => 60,
        "h" => 3600,
        "d" => 86_400,
        "w" => 604_800,
        "M" => 2_592_000,   // 30d — Binance convention
        _   => return None,
    };
    Some(n * unit_s)
}
```

### Aggregator state (per `(broker, symbol)`)

```rust
struct SymbolAggregator {
    broker: BrokerType,
    symbol: String,
    base_tf: String,            // current finest timeframe
    base_seconds: u64,
    derived: HashMap<String, DerivedBuffer>,
}

struct DerivedBuffer {
    timeframe: String,
    seconds: u64,
    multiplier: u64,            // seconds / base_seconds
    window_open: Option<u64>,   // open timestamp of current window (UTC seconds)
    open_price: f64,
    high: f64,
    low: f64,
    close: f64,
    volume: f64,
    base_count: u64,            // how many base bars accumulated so far
}
```

### Core loop

When a *closed* base kline arrives (`k.x == true`):

```rust
fn on_base_kline_closed(&mut self, kline: BaseKline) {
    // 1. Emit unmodified to base-timeframe bots
    self.dispatch(self.base_tf.clone(), kline.clone());

    // 2. Fold into each derived buffer
    for buf in self.derived.values_mut() {
        let window_open = align_floor(kline.open_ts, buf.seconds);

        match buf.window_open {
            // Same window — append
            Some(open) if open == window_open => {
                buf.high   = buf.high.max(kline.high);
                buf.low    = buf.low.min(kline.low);
                buf.close  = kline.close;
                buf.volume += kline.volume;
                buf.base_count += 1;
            }
            // New window (cold start or boundary crossed) — reset
            _ => {
                buf.window_open = Some(window_open);
                buf.open_price  = kline.open;
                buf.high        = kline.high;
                buf.low         = kline.low;
                buf.close       = kline.close;
                buf.volume      = kline.volume;
                buf.base_count  = 1;
            }
        }

        // 3. Emit if this base kline is the last in the derived window.
        //    The last base bar's open_ts = window_open + (mult - 1) * base_seconds.
        let last_base_open = buf.window_open.unwrap()
                           + (buf.multiplier - 1) * self.base_seconds;
        if kline.open_ts == last_base_open && buf.base_count == buf.multiplier {
            let synth = SynthesizedKline {
                open_ts: buf.window_open.unwrap(),
                close_ts: buf.window_open.unwrap() + buf.seconds - 1,
                open: buf.open_price,
                high: buf.high,
                low: buf.low,
                close: buf.close,
                volume: buf.volume,
            };
            self.dispatch(buf.timeframe.clone(), synth);
            buf.window_open = None;   // reset; next base bar opens a new window
        } else if buf.base_count > buf.multiplier {
            // Sanity: should never happen — alignment bug.
            tracing::error!(
                symbol = %self.symbol, tf = %buf.timeframe,
                "aggregator: base_count exceeded multiplier — gap detected, resetting"
            );
            buf.window_open = None;
        }
    }
}

fn align_floor(ts: u64, period: u64) -> u64 {
    (ts / period) * period
}
```

### Cold-start behavior

When the first base kline arrives mid-window for a derived timeframe
(e.g., we subscribe at `12:03:00` and the 5m window is `12:00–12:05`):

- `align_floor(12:03:00, 300) == 12:00:00`
- `buf.window_open` was `None`, so we reset and start filling with
  `12:03:00`, `12:04:00`, `12:05:00`...
- At `12:04:00`'s arrival, `base_count = 2`, `last_base_open =
  12:00:00 + 4*60 = 12:04:00` matches. But `base_count (2) <
  multiplier (5)`. **The window is incomplete** → we don't emit.
- The check on the next bar (`12:05:00`) sees `window_open` for that
  bar is `12:05:00` (a *new* window) → resets the buffer. The
  partial 12:00–12:05 window is silently discarded. ✓

This means the first derived bar after subscription is **always
skipped**. Acceptable — strategies that need historical context
should be seeded via REST (the existing `seed_calculator_from_historical_klines`
path).

### Gap handling

When the WS disconnects and reconnects:

1. **Detect:** the reconnect loop in `start_kline_websocket` already
   logs the disconnect. Pass that signal to the aggregator.
2. **Invalidate in-progress windows:** every derived buffer with
   `window_open.is_some()` gets reset (`window_open = None`). The
   partial window is silently discarded.
3. **REST-backfill the base timeframe** for the missing range so the
   strategy's indicator buffers don't have holes. Existing helpers
   in `binance_spot.rs` already do this for seed.
4. **Resume from the next aligned bar.** Same as cold start.

This loses at most one derived bar per disconnect per timeframe.
For an exchange like Binance with multi-9s WS uptime, that's
acceptable. If it becomes a problem, the fix is to REST-fetch the
specific *derived* timeframe to fill the gap exactly — but that
defeats half the optimization, so we'd want to be sure it's needed.

### Subscription lifecycle changes

`SymbolSubscriptionManager` per `(broker, symbol)`:

```rust
struct SymbolSubscription {
    broker: BrokerType,
    symbol: String,
    active_timeframes: BTreeSet<u64>,   // seconds, sorted
    current_base: Option<u64>,          // seconds of current WS base
    ws_task: Option<JoinHandle<()>>,
    aggregator: SymbolAggregator,
}

impl SymbolSubscription {
    fn add_bot(&mut self, tf_seconds: u64) {
        self.active_timeframes.insert(tf_seconds);
        let new_base = *self.active_timeframes.iter().next().unwrap();
        if Some(new_base) != self.current_base {
            self.resubscribe(new_base);
        }
        self.aggregator.ensure_derived(tf_seconds);
    }

    fn remove_bot(&mut self, tf_seconds: u64) {
        // Track per-tf refcount; only remove from active_timeframes
        // when the last bot on that tf goes away.
        // Then recompute current base and resubscribe if it changed.
    }

    fn resubscribe(&mut self, new_base_seconds: u64) {
        // Abort old ws_task, spawn new one at new_base_seconds.
        // Reset aggregator's base_tf and clear derived buffers.
    }
}
```

The refcount handles the case where 100 bots share `BTCUSDT 5m` —
removing one bot doesn't drop the subscription.

---

## Edge cases checklist

| Case | Behavior |
| --- | --- |
| First bot on a symbol subscribes mid-window | First derived bar discarded ✓ |
| All 1m bots removed, 5m bots remain | Resubscribe to `kline_5m`, drop aggregator's 5m buffer (now base) |
| Last bot on symbol removed | Cancel WS, drop the SymbolSubscription entirely |
| WS disconnect | Reset in-progress derived buffers, REST-backfill base, resume |
| Multiple bots same (broker, symbol, tf) | One subscription, dispatched to all |
| Bot on `1m`, second bot added on `3m` (not a multiple of 1m) | `3m / 1m = 3` ✓ — works. But `5m + 3m` is awkward — see "open question 2" |
| Process restart | WS reconnects fresh; aggregators start cold; REST-seeds replenish indicator buffers |

---

## Migration plan

1. **Implement behind a feature flag** (env var
   `TIMEFRAME_AGGREGATION_ENABLED=false` default false).
2. **Unit-test the aggregator alone** — synthetic kline sequences
   covering: cold start, normal operation, gap, window completion,
   off-by-one boundaries.
3. **Integration-test against the engine** — spin up a backend with
   the flag on, create 2 bots (1m + 5m on same symbol), verify the
   5m bot fires every 5 base bars with the right OHLCV.
4. **Empirical correctness test** — run the aggregator on real
   Binance data for an hour, compare synthesized 5m to actual
   5m. Tolerance: open/close exact; high/low exact; volume exact.
5. **Canary deploy** — enable in staging / one user only.
6. **Full rollout** — flip the default to `true`.
7. **Cleanup** — after a stability window (~30 days), remove the
   flag and the legacy per-tf subscription code path.

---

## Open questions

1. **Should the multiplier be allowed to be non-integer?** Currently
   the design assumes derived-seconds is a multiple of base-seconds.
   If a user runs `1m + 3m + 5m`, the base would be `1m` and both
   3m (×3) and 5m (×5) work. But `5m + 3m` (no 1m) is a problem:
   `5m / 3m` isn't an integer, so we'd need to fall back to `1m`
   as the base. **Proposed rule:** the base is `gcd(all active
   timeframes)` — if not present in the active set, drop down to
   the next supported finest interval that divides all of them.

2. **Should we synthesize from incomplete `1s` data on exchanges
   that offer it?** Binance has `kline_1s` streams. Subscribing
   to 1s gives the most accurate aggregation but 60× the message
   volume. Probably **no** for now — 1m is granular enough and
   1s would blow up bandwidth / parse cost.

3. **What about exchanges where the WS doesn't send `k.x = true`
   for closed bars on all timeframes?** Each broker module
   ([binance_spot.rs](../src/brokers/binance_spot.rs),
   [kucoin.rs](../src/brokers/kucoin.rs), etc.) needs to be
   audited for kline-close semantics. The aggregator assumes
   "closed base bar" → "one derivation pass." If a broker streams
   open bars only, we'd need to wait one bar before considering
   the previous one closed.

4. **Per-broker enablement?** A user might trust this on Binance
   but want the legacy path on KuCoin until we've validated it
   there. The feature flag should be per-broker, not global.

---

## Testing strategy

| Layer | What | Tool |
| --- | --- | --- |
| Unit | `align_floor`, `timeframe_seconds`, window completion | `cargo test` |
| Unit | Aggregator with synthetic kline sequences | `cargo test` (fixture files) |
| Integration | 1m base + 5m derived, verify OHLCV matches Binance's REST `kline_5m` for the same range | New test in `tests/timeframe_aggregation_test.rs` |
| Property | For random `(base, derived)` pairs with `derived % base == 0`, aggregator output is consistent with summing N base bars | `proptest` or similar |
| End-to-end | Two bots on same symbol, different tfs, both fire at the correct moments | New integration test that runs the engine for ~30 min against live Binance |

Acceptance criteria: **zero divergence** between synthesized closed
bars and Binance's official closed bars over a 24-hour live test
on BTCUSDT (5m derived from 1m).

---

## Estimated implementation effort

| Phase | Effort |
| --- | --- |
| Aggregator module + unit tests | 3-4 hrs |
| Subscription manager refactor | 2-3 hrs |
| Gap-recovery + REST-backfill wiring | 2 hrs |
| Integration tests (24h live) | 1 day calendar, ~1 hr active |
| Backend rebuild + canary deploy | 1 hr |
| **Total active work** | **8-10 hrs** |

Cleanest split: do the aggregator + unit tests first as a
self-contained PR. Wire it in as a second PR behind the flag. That
way the aggregator's correctness is reviewable in isolation before
it goes near live trading data.

---

## What to read next

- [`brokers/binance_spot.rs:623-727`](../src/brokers/binance_spot.rs#L623) —
  current WS open path, the place where `SymbolSubscription` would
  intercept.
- [`trading/engine.rs:297-495`](../src/trading/engine.rs#L297) —
  `add_bot_internal`, where the `(broker, symbol, timeframe)` →
  subscription mapping happens today.
- [`trading/engine.rs:647-674`](../src/trading/engine.rs#L647) —
  `websocket_signal_loop`, the consumer side that does not need to
  change.
- [`brokers/websocket_manager.rs`](../src/brokers/websocket_manager.rs) —
  shared WS bookkeeping; may already have hooks we can repurpose.

When you're ready to implement, start with the aggregator module
in isolation — it's the part most likely to have subtle bugs, and
it's the easiest to test without the rest of the engine. Get that
right first and the integration is mostly wiring.
