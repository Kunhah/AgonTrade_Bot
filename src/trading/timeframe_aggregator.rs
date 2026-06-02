//! Aggregates closed base klines into higher-timeframe synthesized klines.
//!
//! Pure module — no I/O, no async, no broker coupling. Designed to be
//! wrapped by a subscription manager that owns the WS connection and
//! dispatches outputs to the engine's broadcast channel.
//!
//! Why this exists
//! ---------------
//! Binance lets you subscribe to `kline_1m`, `kline_5m`, `kline_15m`, ...
//! as separate streams, but the higher-timeframe data is fully derivable
//! from the 1m stream — a 5m bar is just the open of the first 1m, the
//! max of five highs, the min of five lows, the close of the fifth 1m,
//! and the sum of volumes. Maintaining one WS per `(symbol, timeframe)`
//! pays 5×–10× the connection / bandwidth / reconnect cost for data we
//! could synthesize locally.
//!
//! See `docs/TIMEFRAME_AGGREGATION.md` for the full design including
//! risks, alignment math, and rollout plan.

use std::collections::HashMap;

use anyhow::{anyhow, Result};
use rust_decimal::Decimal;

use crate::brokers::traits::Kline;

/// State for one derived timeframe within a single `(broker, symbol)`.
///
/// `window_open_ms == None` means "no in-progress window" — either we
/// haven't received an aligned base kline yet (cold start), or the
/// previous window just emitted and we're awaiting the next aligned
/// base bar to open a fresh window.
#[derive(Debug, Clone)]
struct DerivedBuffer {
    /// How many base bars compose one derived bar (e.g. 5 for 5m derived from 1m).
    multiplier: u64,
    /// Derived bar duration in milliseconds.
    derived_ms: i64,
    /// Open-time (ms) of the currently-accumulating derived bar.
    window_open_ms: Option<i64>,
    /// Count of base bars accumulated for the current window. Always
    /// in `0..=multiplier`. Reset to 0 every time `window_open_ms`
    /// goes to `None`.
    base_count: u64,
    /// In-progress OHLCV — only meaningful when `window_open_ms.is_some()`.
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
    volume: Decimal,
}

/// Per-`(broker, symbol)` aggregator. Feed it closed base klines via
/// [`Self::on_base_kline`]; it returns synthesized klines for every
/// derived window that completes.
#[derive(Debug, Clone)]
pub struct TimeframeAggregator {
    /// Duration of the base timeframe in seconds (e.g. 60 for "1m").
    base_seconds: u64,
    /// Derived timeframes keyed by their duration in seconds.
    derived: HashMap<u64, DerivedBuffer>,
}

impl TimeframeAggregator {
    /// New aggregator with the given base timeframe (seconds).
    pub fn new(base_seconds: u64) -> Self {
        Self {
            base_seconds,
            derived: HashMap::new(),
        }
    }

    pub fn base_seconds(&self) -> u64 {
        self.base_seconds
    }

    /// Currently-registered derived timeframes (seconds). Sorted.
    pub fn registered_derived(&self) -> Vec<u64> {
        let mut out: Vec<u64> = self.derived.keys().copied().collect();
        out.sort_unstable();
        out
    }

    /// Register a derived timeframe (seconds). Must be a strict
    /// multiple of `base_seconds` and not equal to it. Idempotent —
    /// re-registering an existing derived TF is a no-op (state is
    /// preserved).
    pub fn register_derived(&mut self, derived_seconds: u64) -> Result<()> {
        if derived_seconds == self.base_seconds {
            // Base isn't "derived" — silently accept; caller treats
            // base klines directly.
            return Ok(());
        }
        if derived_seconds == 0 || derived_seconds < self.base_seconds {
            return Err(anyhow!(
                "derived timeframe {}s is shorter than base {}s",
                derived_seconds,
                self.base_seconds
            ));
        }
        if derived_seconds % self.base_seconds != 0 {
            return Err(anyhow!(
                "derived timeframe {}s is not a multiple of base {}s",
                derived_seconds,
                self.base_seconds
            ));
        }
        let multiplier = derived_seconds / self.base_seconds;
        self.derived
            .entry(derived_seconds)
            .or_insert_with(|| DerivedBuffer {
                multiplier,
                derived_ms: (derived_seconds as i64) * 1000,
                window_open_ms: None,
                base_count: 0,
                open: Decimal::ZERO,
                high: Decimal::ZERO,
                low: Decimal::ZERO,
                close: Decimal::ZERO,
                volume: Decimal::ZERO,
            });
        Ok(())
    }

    /// Forget a derived timeframe (e.g. last bot on it went away).
    /// Any in-progress window for it is discarded.
    pub fn unregister_derived(&mut self, derived_seconds: u64) {
        self.derived.remove(&derived_seconds);
    }

    /// Reset every in-progress derived window. Call after a WS gap
    /// when missing base bars can't be backfilled — the safest
    /// option is to drop the partial window and resume on the next
    /// aligned base bar.
    pub fn reset(&mut self) {
        for buf in self.derived.values_mut() {
            buf.window_open_ms = None;
            buf.base_count = 0;
        }
    }

    /// Feed a closed base kline. Returns `(derived_seconds, kline)`
    /// pairs for every derived window that just completed in this
    /// step. The returned klines have `open_time` aligned to the
    /// derived boundary and `close_time = open_time + derived_ms - 1`.
    ///
    /// The base kline itself is NOT returned — the caller is
    /// responsible for dispatching base-timeframe signals directly.
    pub fn on_base_kline(&mut self, base: &Kline) -> Vec<(u64, Kline)> {
        let base_ms = (self.base_seconds as i64) * 1000;

        // Sanity check the input matches our declared base period.
        // close_time is inclusive of the last millisecond of the bar,
        // so a 1m bar with open_time=t has close_time=t+59_999.
        let actual_duration = base.close_time - base.open_time + 1;
        if actual_duration != base_ms {
            tracing::warn!(
                expected_ms = base_ms,
                actual_ms = actual_duration,
                open_time = base.open_time,
                close_time = base.close_time,
                "timeframe_aggregator: base kline duration mismatch — dropping"
            );
            return Vec::new();
        }

        let mut emitted = Vec::new();

        for (&derived_seconds, buf) in self.derived.iter_mut() {
            let window_open = align_floor_ms(base.open_time, buf.derived_ms);

            // Where in the current window does this base bar belong?
            let expected_open_in_window =
                window_open + (buf.base_count as i64) * base_ms;
            let is_continuation =
                buf.window_open_ms == Some(window_open) && base.open_time == expected_open_in_window;
            let is_first_of_window =
                buf.window_open_ms != Some(window_open) && base.open_time == window_open;

            if is_continuation {
                // Append to in-progress window.
                if base.high > buf.high {
                    buf.high = base.high;
                }
                if base.low < buf.low {
                    buf.low = base.low;
                }
                buf.close = base.close;
                buf.volume += base.volume;
                buf.base_count += 1;
            } else if is_first_of_window {
                // First base bar of a fresh window — either cold start
                // landed perfectly aligned, or we just emitted the
                // previous window.
                buf.window_open_ms = Some(window_open);
                buf.base_count = 1;
                buf.open = base.open;
                buf.high = base.high;
                buf.low = base.low;
                buf.close = base.close;
                buf.volume = base.volume;
            } else {
                // Mid-window arrival on a fresh buffer (cold start
                // partway through a window) OR a gap mid-window.
                // Either way, the safe move is to discard the partial
                // window and wait for the next aligned base bar.
                if buf.window_open_ms.is_some() {
                    tracing::warn!(
                        symbol_aggregator = true,
                        derived_seconds,
                        previous_window_open_ms = buf.window_open_ms.unwrap(),
                        base_open_ms = base.open_time,
                        base_count = buf.base_count,
                        "timeframe_aggregator: gap or misalignment detected, dropping partial window"
                    );
                }
                buf.window_open_ms = None;
                buf.base_count = 0;
                continue;
            }

            // Window complete?
            if buf.base_count == buf.multiplier {
                let open_ms = buf
                    .window_open_ms
                    .expect("window_open_ms set when base_count > 0");
                let synth = Kline {
                    open_time: open_ms,
                    close_time: open_ms + buf.derived_ms - 1,
                    open: buf.open,
                    high: buf.high,
                    low: buf.low,
                    close: buf.close,
                    volume: buf.volume,
                };
                emitted.push((derived_seconds, synth));

                // Reset — next aligned base bar opens the next window.
                buf.window_open_ms = None;
                buf.base_count = 0;
            }
        }

        emitted
    }
}

/// Floor `ts_ms` to the nearest multiple of `period_ms`. Used to find
/// the open-time of the derived bar that contains `ts_ms`.
fn align_floor_ms(ts_ms: i64, period_ms: i64) -> i64 {
    debug_assert!(period_ms > 0);
    // For non-negative ts (the normal case from exchange timestamps),
    // this is straightforward integer division.
    (ts_ms / period_ms) * period_ms
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a synthetic 1m base kline. `t_min` is minute-of-day in
    /// milliseconds from epoch 0 (we use small numbers for clarity).
    /// All OHLC = `price`, volume = `vol`.
    fn k1m(t_ms: i64, open: u32, high: u32, low: u32, close: u32, vol: u32) -> Kline {
        let base_ms = 60_000;
        Kline {
            open_time: t_ms,
            close_time: t_ms + base_ms - 1,
            open: Decimal::from(open),
            high: Decimal::from(high),
            low: Decimal::from(low),
            close: Decimal::from(close),
            volume: Decimal::from(vol),
        }
    }

    fn d(n: u32) -> Decimal {
        Decimal::from(n)
    }

    // ----- register / unregister -----

    #[test]
    fn register_rejects_non_multiple() {
        let mut a = TimeframeAggregator::new(60);
        assert!(a.register_derived(90).is_err());
    }

    #[test]
    fn register_rejects_shorter_than_base() {
        let mut a = TimeframeAggregator::new(60);
        assert!(a.register_derived(30).is_err());
    }

    #[test]
    fn register_base_equals_derived_is_noop() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(60).unwrap();
        assert!(a.registered_derived().is_empty());
    }

    #[test]
    fn register_unregister_idempotent() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();
        a.register_derived(300).unwrap();
        assert_eq!(a.registered_derived(), vec![300]);
        a.unregister_derived(300);
        assert!(a.registered_derived().is_empty());
        a.unregister_derived(300); // noop
    }

    // ----- normal aggregation: 5m from 1m, aligned cold start -----

    #[test]
    fn aggregates_5m_from_aligned_1m_sequence() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();

        // 5 aligned 1m bars starting at t=0 (minute 0)
        // Window [0, 300_000) should emit at the 5th bar.
        let bars = [
            k1m(0,       100, 110, 99,  105, 1),
            k1m(60_000,  105, 115, 100, 108, 2),
            k1m(120_000, 108, 112, 102, 110, 3),
            k1m(180_000, 110, 120, 109, 118, 4),
            k1m(240_000, 118, 125, 115, 122, 5),
        ];

        let mut emitted_total = Vec::new();
        for bar in &bars {
            emitted_total.extend(a.on_base_kline(bar));
        }

        assert_eq!(emitted_total.len(), 1, "exactly one 5m bar should emit");
        let (tf, synth) = &emitted_total[0];
        assert_eq!(*tf, 300);
        assert_eq!(synth.open_time, 0);
        assert_eq!(synth.close_time, 300_000 - 1);
        assert_eq!(synth.open, d(100), "open = first 1m open");
        assert_eq!(synth.close, d(122), "close = last 1m close");
        assert_eq!(synth.high, d(125), "high = max across 5");
        assert_eq!(synth.low, d(99), "low = min across 5");
        assert_eq!(synth.volume, d(1 + 2 + 3 + 4 + 5), "volume = sum");
    }

    // ----- cold-start mid-window -----

    #[test]
    fn discards_partial_first_window() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();

        // Start mid-window at t=120_000 (3rd minute of a 5m window)
        let mid = k1m(120_000, 100, 110, 99, 105, 1);
        let out = a.on_base_kline(&mid);
        assert!(out.is_empty(), "mid-window cold start should not emit");

        // Continue the same partial window
        let next = k1m(180_000, 105, 115, 100, 108, 2);
        let out = a.on_base_kline(&next);
        assert!(out.is_empty(), "still partial");

        let next = k1m(240_000, 108, 112, 102, 110, 3);
        let out = a.on_base_kline(&next);
        assert!(out.is_empty(), "still partial — should NOT emit on the boundary bar");

        // Next bar opens the new window (300_000) cleanly
        let aligned = k1m(300_000, 110, 120, 109, 118, 4);
        let out = a.on_base_kline(&aligned);
        assert!(out.is_empty(), "first bar of fresh window — accumulating only");

        // ... feed the next 4 aligned bars to complete the second window
        for i in 1..5 {
            let bar = k1m(300_000 + i * 60_000, 100, 110, 99, 105, 1);
            let out = a.on_base_kline(&bar);
            if i < 4 {
                assert!(out.is_empty(), "still mid-window i={}", i);
            } else {
                assert_eq!(out.len(), 1, "5m should emit at i=4 (5th bar of window)");
                assert_eq!(out[0].0, 300);
                assert_eq!(out[0].1.open_time, 300_000);
                assert_eq!(out[0].1.close_time, 600_000 - 1);
            }
        }
    }

    // ----- gap detection -----

    #[test]
    fn gap_in_middle_of_window_drops_partial() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();

        // 3 aligned bars, then skip a bar (gap), then a bar 2 bars later.
        a.on_base_kline(&k1m(0,       100, 110, 99,  105, 1));
        a.on_base_kline(&k1m(60_000,  105, 115, 100, 108, 1));
        a.on_base_kline(&k1m(120_000, 108, 112, 102, 110, 1));
        // skipped: 180_000 (would have been the 4th bar)
        let out = a.on_base_kline(&k1m(240_000, 110, 120, 109, 118, 1));
        assert!(out.is_empty(), "gap should drop the partial window");

        // Next aligned-to-new-window bar (300_000) opens a fresh window
        let out = a.on_base_kline(&k1m(300_000, 110, 120, 109, 118, 1));
        assert!(out.is_empty(), "fresh window opening, no emit yet");
    }

    // ----- multiple derived timeframes simultaneously -----

    #[test]
    fn aggregates_5m_and_15m_simultaneously() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();  // 5m
        a.register_derived(900).unwrap();  // 15m

        let mut all_emitted = Vec::new();
        for i in 0..15 {
            let bar = k1m(i * 60_000, 100, 100, 100, 100, 1);
            all_emitted.extend(a.on_base_kline(&bar));
        }

        // 15 1m bars → 3 × 5m emissions + 1 × 15m emission = 4 total
        assert_eq!(all_emitted.len(), 4);
        let five_min: Vec<_> = all_emitted.iter().filter(|(tf, _)| *tf == 300).collect();
        let fifteen_min: Vec<_> = all_emitted.iter().filter(|(tf, _)| *tf == 900).collect();
        assert_eq!(five_min.len(), 3, "three 5m bars over 15 1m bars");
        assert_eq!(fifteen_min.len(), 1, "one 15m bar over 15 1m bars");

        // 5m bars at t=0, 300_000, 600_000
        assert_eq!(five_min[0].1.open_time, 0);
        // 15m bar at t=0 spanning to 900_000
        assert_eq!(fifteen_min[0].1.open_time, 0);
        assert_eq!(fifteen_min[0].1.close_time, 900_000 - 1);
    }

    // ----- reset for gap recovery -----

    #[test]
    fn reset_clears_in_progress_windows() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();

        a.on_base_kline(&k1m(0,      100, 100, 100, 100, 1));
        a.on_base_kline(&k1m(60_000, 100, 100, 100, 100, 1));
        a.reset();

        // Continuing where we left off should now be treated as mid-window
        // cold start and discarded.
        let out = a.on_base_kline(&k1m(120_000, 100, 100, 100, 100, 1));
        assert!(out.is_empty());
    }

    // ----- duration mismatch -----

    #[test]
    fn rejects_kline_with_wrong_duration() {
        let mut a = TimeframeAggregator::new(60);
        a.register_derived(300).unwrap();

        // 90s-duration kline fed into 60s base — should be dropped.
        let weird = Kline {
            open_time: 0,
            close_time: 89_999,
            open: d(100),
            high: d(100),
            low: d(100),
            close: d(100),
            volume: d(1),
        };
        let out = a.on_base_kline(&weird);
        assert!(out.is_empty());
    }

    // ----- alignment edge case: derived = base * 4 (4h from 1h) -----

    #[test]
    fn aggregates_4h_from_1h() {
        let mut a = TimeframeAggregator::new(3600);
        a.register_derived(14_400).unwrap(); // 4h

        let h = 3_600_000_i64;
        // 4 aligned 1h bars from t=0
        let mut emitted = Vec::new();
        for i in 0..4 {
            let bar = Kline {
                open_time: i * h,
                close_time: i * h + h - 1,
                open: d(100 + i as u32),
                high: d(110 + i as u32),
                low: d(90 + i as u32),
                close: d(105 + i as u32),
                volume: d(1),
            };
            emitted.extend(a.on_base_kline(&bar));
        }
        assert_eq!(emitted.len(), 1);
        let (tf, synth) = &emitted[0];
        assert_eq!(*tf, 14_400);
        assert_eq!(synth.open_time, 0);
        assert_eq!(synth.close_time, 4 * h - 1);
        assert_eq!(synth.open, d(100), "first 1h open");
        assert_eq!(synth.close, d(108), "last 1h close (i=3 → 105+3)");
        assert_eq!(synth.high, d(113), "max high (i=3 → 110+3)");
        assert_eq!(synth.low, d(90), "min low (i=0 → 90)");
        assert_eq!(synth.volume, d(4));
    }

    // ----- alignment math standalone -----

    #[test]
    fn align_floor_ms_matches_expected() {
        assert_eq!(align_floor_ms(0, 300_000), 0);
        assert_eq!(align_floor_ms(120_000, 300_000), 0);
        assert_eq!(align_floor_ms(300_000, 300_000), 300_000);
        assert_eq!(align_floor_ms(450_000, 300_000), 300_000);
        assert_eq!(align_floor_ms(600_000, 300_000), 600_000);
    }
}
