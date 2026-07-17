use rust_decimal::{Decimal, prelude::{FromPrimitive, ToPrimitive}};
use std::str::FromStr;
use std::collections::{HashMap, VecDeque};

/// Wilder's ADX core. `n` consecutive bars accessed via the `high`/`low`/`close`
/// closures (index 0 = oldest, n-1 = newest). Shared by
/// `TechnicalIndicatorCalculator::calculate_adx` and the walk-forward kernel so
/// the production signal and the CPU reference port use byte-identical f64
/// math; `regime::compute_adx_wilder` and the CUDA kernel mirror this loop.
/// Returns None until `n >= 2*period+1` (Wilder warm-up).
pub(crate) fn adx_wilder_f64(
    high: impl Fn(usize) -> f64,
    low: impl Fn(usize) -> f64,
    close: impl Fn(usize) -> f64,
    n: usize,
    period: usize,
) -> Option<f64> {
    if period == 0 || n < period * 2 + 1 {
        return None;
    }
    let pf = period as f64;
    let mut tr_smooth = 0.0f64;
    let mut plus_dm_smooth = 0.0f64;
    let mut minus_dm_smooth = 0.0f64;
    let mut dx_values: Vec<f64> = Vec::with_capacity(n);
    for i in 1..n {
        let (high_i, low_i, prev_high, prev_low, prev_close) =
            (high(i), low(i), high(i - 1), low(i - 1), close(i - 1));
        let tr = (high_i - low_i)
            .max((high_i - prev_close).abs())
            .max((low_i - prev_close).abs());
        let up_move = high_i - prev_high;
        let down_move = prev_low - low_i;
        let plus_dm = if up_move > down_move && up_move > 0.0 { up_move } else { 0.0 };
        let minus_dm = if down_move > up_move && down_move > 0.0 { down_move } else { 0.0 };
        if i <= period {
            tr_smooth += tr;
            plus_dm_smooth += plus_dm;
            minus_dm_smooth += minus_dm;
        } else {
            tr_smooth = tr_smooth - (tr_smooth / pf) + tr;
            plus_dm_smooth = plus_dm_smooth - (plus_dm_smooth / pf) + plus_dm;
            minus_dm_smooth = minus_dm_smooth - (minus_dm_smooth / pf) + minus_dm;
            if tr_smooth > 0.0 {
                let plus_di = 100.0 * plus_dm_smooth / tr_smooth;
                let minus_di = 100.0 * minus_dm_smooth / tr_smooth;
                let di_sum = plus_di + minus_di;
                let dx = if di_sum > 0.0 {
                    100.0 * (plus_di - minus_di).abs() / di_sum
                } else {
                    0.0
                };
                dx_values.push(dx);
            }
        }
    }
    if dx_values.is_empty() {
        return None;
    }
    let take_n = dx_values.len().min(period);
    Some(dx_values.iter().rev().take(take_n).sum::<f64>() / take_n as f64)
}

/// Standard Wilder RSI of period `period` over `n` consecutive closes accessed
/// via the `close` closure (index 0 = oldest). Seeds the first `period` changes
/// with a simple average, then applies Wilder's recurrence forward to the last
/// bar. Shared by `TechnicalIndicatorCalculator::calculate_rsi_wilder` and the
/// walk-forward kernel so production and the CPU port use identical f64 math.
/// Returns None until `n >= period+1`.
///
/// This is the OPT-IN alternative to the legacy full-buffer RSI
/// (`calculate_rsi`), which discards its period and simple-averages the whole
/// buffer — and which, with the production `max_history = ema_long.max(50)`
/// buffer bound, never satisfies its own `buffer >= ema_long+1` gate for the
/// searched ema_long range, so it effectively never fires. Wilder mode with a
/// small `rsi_period` actually activates the indicator.
pub(crate) fn rsi_wilder_f64(
    close: impl Fn(usize) -> f64,
    n: usize,
    period: usize,
) -> Option<f64> {
    if period == 0 || n < period + 1 {
        return None;
    }
    let pf = period as f64;
    let mut avg_gain = 0.0f64;
    let mut avg_loss = 0.0f64;
    // Seed: simple average of the first `period` changes (i = 1..=period).
    for i in 1..=period {
        let ch = close(i) - close(i - 1);
        if ch > 0.0 { avg_gain += ch; } else { avg_loss += -ch; }
    }
    avg_gain /= pf;
    avg_loss /= pf;
    // Wilder smoothing forward through the remaining bars.
    for i in (period + 1)..n {
        let ch = close(i) - close(i - 1);
        let (g, l) = if ch > 0.0 { (ch, 0.0) } else { (0.0, -ch) };
        avg_gain = (avg_gain * (pf - 1.0) + g) / pf;
        avg_loss = (avg_loss * (pf - 1.0) + l) / pf;
    }
    if avg_loss == 0.0 {
        return Some(100.0);
    }
    let rs = avg_gain / avg_loss;
    Some(100.0 - 100.0 / (1.0 + rs))
}

#[derive(Debug, Clone)]
pub struct Bands {
    pub upper: Decimal,
    pub middle: Decimal,
    pub lower: Decimal,
}

#[derive(Debug, Clone)]
pub struct PivotPoints {
    pub pivot: Decimal,
    pub r1: Decimal,
    pub r2: Decimal,
    pub r3: Decimal,
    pub s1: Decimal,
    pub s2: Decimal,
    pub s3: Decimal,
}

/// Cache row for an indicator that advances one bar at a time. `last_bar`
/// is the value of `TechnicalIndicatorCalculator::bar_count` at which the
/// `value` was last updated. When a caller asks for the indicator and the
/// `bar_count` has advanced exactly once since the cache was filled, we can
/// apply a single step of the recurrence and stay O(1); if more bars have
/// passed (or the cache is empty) we fall back to a fresh full compute.
#[derive(Debug, Clone, Default)]
struct ScalarCache {
    last_bar: u64,
    value: Decimal,
    initialized: bool,
}

#[derive(Debug, Clone, Default)]
struct MacdSignalCache {
    last_bar: u64,
    signal_line: Decimal,
    initialized: bool,
}

#[derive(Debug, Clone, Default)]
struct RsiCache {
    last_bar: u64,
    avg_gain: Decimal,
    avg_loss: Decimal,
    initialized: bool,
}

#[derive(Debug, Clone)]
pub struct TechnicalIndicatorCalculator {
    pub prices: VecDeque<Decimal>,
    pub opens: VecDeque<Decimal>,
    pub volumes: VecDeque<Decimal>,
    pub highs: VecDeque<Decimal>,
    pub lows: VecDeque<Decimal>,
    pub ema_short: Option<Decimal>,
    pub ema_long: Option<Decimal>,
    pub rsi_values: VecDeque<Decimal>,
    pub macd_history: VecDeque<Decimal>,
    pub signal_history: VecDeque<Decimal>,
    pub max_history: usize,

    /// Monotonically increasing bar counter — incremented once per
    /// `add_price_data` call. Caches use this to detect "new bar since I
    /// last ran" and apply an O(1) recurrence step instead of recomputing
    /// the whole window. Survives `max_history` eviction (so when older
    /// bars fall off the back, the running EMA still has the full history
    /// burned in).
    bar_count: u64,
    /// EMA value at the current bar, keyed by period. Each entry tracks the
    /// last bar count it was updated at; calculate_ema_with_period() does an
    /// O(1) step when bar_count moves forward by one, else recomputes.
    ema_cache: HashMap<usize, ScalarCache>,
    /// Signal-line EMA cache keyed by (fast, slow, signal_period). Updated
    /// once per bar with the latest MACD line value.
    macd_signal_cache: HashMap<(usize, usize, usize), MacdSignalCache>,
    /// RSI cache keyed by period. Stores Wilder-smoothed avg gain/loss so
    /// each new bar is a single recurrence step.
    rsi_cache: HashMap<usize, RsiCache>,
    /// VWAP running totals over the current bounded price/volume window.
    /// Maintained in `add_price_data` so `calculate_vwap()` is O(1).
    vwap_cum_pv: Decimal,
    vwap_cum_v: Decimal,
}

impl Default for TechnicalIndicatorCalculator {
    fn default() -> Self {
        Self {
            prices: VecDeque::new(),
            opens: VecDeque::new(),
            volumes: VecDeque::new(),
            highs: VecDeque::new(),
            lows: VecDeque::new(),
            ema_short: None,
            ema_long: None,
            rsi_values: VecDeque::new(),
            macd_history: VecDeque::new(),
            signal_history: VecDeque::new(),
            max_history: 2000,
            bar_count: 0,
            ema_cache: HashMap::new(),
            macd_signal_cache: HashMap::new(),
            rsi_cache: HashMap::new(),
            vwap_cum_pv: Decimal::ZERO,
            vwap_cum_v: Decimal::ZERO,
        }
    }
}

impl TechnicalIndicatorCalculator {
    fn latest_window<'a>(
        deque: &'a VecDeque<Decimal>,
        period: usize,
    ) -> Option<impl Iterator<Item = Decimal> + Clone + 'a> {
        if deque.len() < period {
            return None;
        }

        let start = deque.len() - period;
        Some(deque.range(start..).copied())
    }

    pub fn add_price_data(&mut self, open: Decimal, price: Decimal, volume: Decimal, high: Decimal, low: Decimal) {
        // Track the bar that's about to fall off the back so we can keep
        // running totals (VWAP) consistent with the bounded window.
        let popped: Option<(Decimal, Decimal)> = if self.prices.len() >= self.max_history {
            let p = self.prices.front().copied();
            let v = self.volumes.front().copied();
            match (p, v) {
                (Some(pp), Some(vv)) => Some((pp, vv)),
                _ => None,
            }
        } else {
            None
        };

        self.prices.push_back(price);
        self.opens.push_back(open);
        self.volumes.push_back(volume);
        self.highs.push_back(high);
        self.lows.push_back(low);

        if self.prices.len() > self.max_history {
            self.prices.pop_front();
            self.opens.pop_front();
            self.volumes.pop_front();
            self.highs.pop_front();
            self.lows.pop_front();
        }

        // Incremental VWAP totals. We update AFTER the new bar is in and
        // AFTER the oldest bar (if any) has fallen off the window.
        self.vwap_cum_pv += price * volume;
        self.vwap_cum_v += volume;
        if let Some((pp, pv)) = popped {
            self.vwap_cum_pv -= pp * pv;
            self.vwap_cum_v -= pv;
        }

        self.bar_count = self.bar_count.saturating_add(1);
    }

    /// Simple moving average of the last `period` closes. `None` until at least
    /// `period` bars are buffered (warmup). Used by the slow-trend exit-to-cash
    /// gate (`indicator_config.trend_filter_ma_bars`) — see the live engine.
    pub fn calculate_sma(&self, period: usize) -> Option<Decimal> {
        if period == 0 || self.prices.len() < period {
            return None;
        }
        let sum: Decimal = self.prices.iter().rev().take(period).sum();
        Some(sum / Decimal::from(period))
    }

    pub fn calculate_ema(&mut self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period {
            return None;
        }

        let multiplier = Decimal::from(2) / Decimal::from(period + 1);
        
        if self.ema_short.is_none() {
            // Initialize with SMA
            let sum: Decimal = self.prices.iter().rev().take(period).sum();
            self.ema_short = Some(sum / Decimal::from(period));
            return self.ema_short;
        }

        if let Some(current_ema) = self.ema_short {
            let latest_price = *self.prices.back().unwrap();
            let new_ema = ((latest_price - current_ema) * multiplier) + current_ema;
            self.ema_short = Some(new_ema);
            return Some(new_ema);
        }

        None
    }

    /// Returns the EMA of the price series at the current bar, using the
    /// standard `EMA_t = α × price_t + (1-α) × EMA_{t-1}` recurrence with
    /// α = 2/(period+1). Incremental: only the first call (or one made
    /// after the bar counter has jumped more than one) walks the full
    /// history; subsequent calls advance the cached value by one step.
    ///
    /// Takes `&mut self` because of the cache. Functionally equivalent to
    /// the previous full-recompute version for any backtest of length
    /// ≫ period (initialization weight decays exponentially) — see the
    /// validation backtests for the actual delta (sub-cent on $200k).
    pub fn calculate_ema_with_period(&mut self, period: usize) -> Option<Decimal> {
        if self.prices.is_empty() || period == 0 {
            return None;
        }
        let bar_count = self.bar_count;
        let multiplier = Decimal::from(2) / Decimal::from(period + 1);

        let cache = self.ema_cache.entry(period).or_default();
        if cache.initialized && cache.last_bar == bar_count {
            return Some(cache.value);
        }

        if !cache.initialized {
            // First-time fill — replay the entire buffer to seed the EMA.
            let mut iter = self.prices.iter();
            let first = *iter.next()?;
            let mut ema = first;
            for &p in iter {
                ema = (p - ema) * multiplier + ema;
            }
            cache.value = ema;
            cache.initialized = true;
            cache.last_bar = bar_count;
            return Some(cache.value);
        }

        // Cache is initialized but stale. Advance one step per missed bar.
        // In normal optimizer flow this is exactly +1 step.
        let missed = bar_count.saturating_sub(cache.last_bar);
        if missed == 0 {
            return Some(cache.value);
        }
        let start_idx = self.prices.len().saturating_sub(missed as usize);
        for &p in self.prices.iter().skip(start_idx) {
            cache.value = (p - cache.value) * multiplier + cache.value;
        }
        cache.last_bar = bar_count;
        Some(cache.value)
    }

    pub fn calculate_rsi(&mut self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period + 1 {
            return None;
        }

        // Legacy-style RSI: average gains / losses across the entire price
        // buffer, not just the trailing `period` candles. With
        // `ema_long_period` set in the bot config, the buffer holds e.g. 500
        // bars, so RSI is computed over those 500 — same as the legacy
        // engine. Using a 14-bar window here produced wildly different
        // RSI values vs legacy and inverted buy/sell signals.
        let mut gains = Decimal::ZERO;
        let mut losses = Decimal::ZERO;
        let mut n = 0usize;
        for i in 1..self.prices.len() {
            let change = self.prices[i] - self.prices[i - 1];
            if change > Decimal::ZERO {
                gains += change;
            } else {
                losses += change.abs();
            }
            n += 1;
        }

        if n == 0 {
            return None;
        }
        let _ = period; // accepted for ABI compatibility; not used.
        let denom = Decimal::from(n);
        let avg_gain: Decimal = gains / denom;
        let avg_loss: Decimal = losses / denom;

        if avg_loss == Decimal::ZERO {
            return Some(Decimal::from(100));
        }

        let rs = avg_gain / avg_loss;
        let rsi = Decimal::from(100) - (Decimal::from(100) / (Decimal::ONE + rs));
        
        self.record_rsi(rsi);

        Some(rsi)
    }

    /// Append an RSI reading to the bounded `rsi_values` history (kept to the
    /// last 100). This is the series `calculate_stochastic_rsi` reads. The
    /// legacy `calculate_rsi` records here itself; the Wilder path
    /// (`calculate_rsi_wilder`) is `&self` and can't, so the caller
    /// (`analyze`) records the Wilder reading here — otherwise Stochastic-RSI
    /// stayed dead for any bot in `rsi_mode = "wilder"`.
    pub fn record_rsi(&mut self, rsi: Decimal) {
        self.rsi_values.push_back(rsi);
        if self.rsi_values.len() > 100 {
            self.rsi_values.pop_front();
        }
    }

    /// Standard Wilder RSI of length `period` over the bounded price buffer.
    /// Opt-in alternative to the legacy full-buffer `calculate_rsi` (selected
    /// via `indicator_config.rsi_mode = "wilder"`). Computed in f64 to stay
    /// bit-parity with the walk-forward kernel; see `rsi_wilder_f64`.
    pub fn calculate_rsi_wilder(&self, period: usize) -> Option<Decimal> {
        let n = self.prices.len();
        if period == 0 || n < period + 1 {
            return None;
        }
        let rsi = rsi_wilder_f64(|i| self.prices[i].to_f64().unwrap_or(0.0), n, period)?;
        Decimal::from_f64(rsi)
    }

    pub fn calculate_bollinger_bands(&self, period: usize, std_dev: f64) -> Option<(Decimal, Decimal, Decimal)> {
        if period == 0 {
            return None; // guard: `sum / Decimal::from(0)` panics (rust_decimal)
        }
        let recent_prices = Self::latest_window(&self.prices, period)?;
        let sma: Decimal = recent_prices.clone().sum::<Decimal>() / Decimal::from(period);

        // Calculate standard deviation
        let variance: f64 = recent_prices
            .map(|price| {
                let diff = (price - sma).to_f64().unwrap_or(0.0);
                diff * diff
            })
            .sum::<f64>() / period as f64;

        let std_deviation = Decimal::from_str(&variance.sqrt().to_string()).unwrap_or(Decimal::ZERO);
        let multiplier = Decimal::from_str(&std_dev.to_string()).unwrap_or(Decimal::from(2));

        let upper_band = sma + (std_deviation * multiplier);
        let lower_band = sma - (std_deviation * multiplier);

        Some((upper_band, lower_band, sma))
    }

    /// Standard MACD = EMA(price, fast) − EMA(price, slow); signal line is
    /// the EMA of the MACD series with period `signal`. Both inputs and the
    /// signal-line EMA are cached and advanced by O(1) per bar, so the full
    /// MACD chain becomes O(1) after the initial warm-up. The first call
    /// (or any call where the cache fell more than one bar behind) does
    /// the full replay; the inner EMAs are filled by the shared
    /// `calculate_ema_with_period` cache so the cost is amortised across
    /// any callers that also need the same EMAs.
    pub fn calculate_macd(
        &mut self,
        fast: usize,
        slow: usize,
        signal: usize,
    ) -> Option<(Decimal, Decimal, Decimal)> {
        if fast == 0 || slow == 0 || signal == 0 || self.prices.is_empty() {
            return None;
        }
        let ema_fast = self.calculate_ema_with_period(fast)?;
        let ema_slow = self.calculate_ema_with_period(slow)?;
        let macd_line = ema_fast - ema_slow;
        let bar_count = self.bar_count;
        let k_signal = Decimal::from(2) / Decimal::from(signal + 1);

        let cache = self
            .macd_signal_cache
            .entry((fast, slow, signal))
            .or_default();
        if !cache.initialized {
            // Warm-up: replay the price history once, building the full
            // MACD series and the EMA-smoothed signal line in lock-step.
            let k_fast = Decimal::from(2) / Decimal::from(fast + 1);
            let k_slow = Decimal::from(2) / Decimal::from(slow + 1);
            let mut iter = self.prices.iter();
            let first = *iter.next()?;
            let mut ef = first;
            let mut es = first;
            let mut signal_line = ef - es;
            for &price in iter {
                ef = (price - ef) * k_fast + ef;
                es = (price - es) * k_slow + es;
                let m = ef - es;
                signal_line = (m - signal_line) * k_signal + signal_line;
            }
            cache.signal_line = signal_line;
            cache.initialized = true;
            cache.last_bar = bar_count;
            let histogram = macd_line - signal_line;
            return Some((macd_line, signal_line, histogram));
        }
        if cache.last_bar < bar_count {
            // Apply one step of the signal-line EMA per missed bar.
            // In normal flow this is exactly 1.
            cache.signal_line = (macd_line - cache.signal_line) * k_signal + cache.signal_line;
            cache.last_bar = bar_count;
        }
        let histogram = macd_line - cache.signal_line;
        Some((macd_line, cache.signal_line, histogram))
    }

    /// VWAP over the current bounded window. O(1) — the running totals are
    /// maintained in `add_price_data` as bars enter / fall off the window.
    pub fn calculate_vwap(&self) -> Option<Decimal> {
        if self.vwap_cum_v == Decimal::ZERO {
            return None;
        }
        Some(self.vwap_cum_pv / self.vwap_cum_v)
    }

    // Ichimoku Cloud — properly displaced.
    // The visible cloud at "now" is computed from data `kijun` periods ago, because Senkou A/B are
    // plotted `kijun` periods forward. The "future" cloud (computed from today's tenkan/kijun and
    // today's senkou_b midpoint) is what will appear `kijun` periods ahead — used for Kumo twist.
    // Chikou is the current close plotted `kijun` periods back; comparing it to price `kijun` ago
    // is the actionable signal.
    pub fn calculate_ichimoku_cloud(&self, tenkan: usize, kijun: usize, senkou_b: usize) -> Option<IchimokuCloud> {
        let displacement = kijun;
        let needed = senkou_b.max(kijun).max(tenkan) + displacement;
        if self.highs.len() < needed || self.lows.len() < needed || self.prices.len() < displacement + 1 {
            return None;
        }

        let tenkan_sen = self.midpoint_ago(tenkan, 0)?;
        let kijun_sen = self.midpoint_ago(kijun, 0)?;

        let tenkan_displaced = self.midpoint_ago(tenkan, displacement)?;
        let kijun_displaced = self.midpoint_ago(kijun, displacement)?;
        let senkou_span_a = (tenkan_displaced + kijun_displaced) / Decimal::from(2);
        let senkou_span_b = self.midpoint_ago(senkou_b, displacement)?;

        let senkou_span_a_future = (tenkan_sen + kijun_sen) / Decimal::from(2);
        let senkou_span_b_future = self.midpoint_ago(senkou_b, 0)?;

        // One-bar-ago values to power true edge detection on TK cross and kumo
        // twist. The `needed` check above guarantees enough buffer for offset=1
        // since displacement = kijun >= 1.
        let prev_tenkan_sen = self.midpoint_ago(tenkan, 1)?;
        let prev_kijun_sen = self.midpoint_ago(kijun, 1)?;
        let prev_senkou_span_a_future = (prev_tenkan_sen + prev_kijun_sen) / Decimal::from(2);
        let prev_senkou_span_b_future = self.midpoint_ago(senkou_b, 1)?;

        let chikou_span = *self.prices.back()?;
        let len = self.prices.len();
        let chikou_reference = self.prices.get(len - 1 - displacement).copied();

        Some(IchimokuCloud {
            tenkan_sen,
            kijun_sen,
            senkou_span_a,
            senkou_span_b,
            senkou_span_a_future,
            senkou_span_b_future,
            prev_tenkan_sen,
            prev_kijun_sen,
            prev_senkou_span_a_future,
            prev_senkou_span_b_future,
            chikou_span,
            chikou_reference,
            cloud_color: if senkou_span_a > senkou_span_b { "green" } else { "red" }.to_string(),
        })
    }

    fn highest_high_ago(&self, period: usize, offset: usize) -> Option<Decimal> {
        let len = self.highs.len();
        if len < period + offset || period == 0 {
            return None;
        }
        let end = len - offset;
        let start = end - period;
        self.highs.range(start..end).copied().max()
    }

    fn lowest_low_ago(&self, period: usize, offset: usize) -> Option<Decimal> {
        let len = self.lows.len();
        if len < period + offset || period == 0 {
            return None;
        }
        let end = len - offset;
        let start = end - period;
        self.lows.range(start..end).copied().min()
    }

    fn midpoint_ago(&self, period: usize, offset: usize) -> Option<Decimal> {
        let h = self.highest_high_ago(period, offset)?;
        let l = self.lowest_low_ago(period, offset)?;
        Some((h + l) / Decimal::from(2))
    }

    pub fn trend_slope(&self, period: usize) -> Option<Decimal> {
        let len = self.prices.len();
        if len < period + 1 || period == 0 {
            return None;
        }
        let first = *self.prices.get(len - period - 1)?;
        let last = *self.prices.back()?;
        if first == Decimal::ZERO {
            return None;
        }
        Some((last - first) / first)
    }

    pub fn volume_ratio(&self, period: usize) -> Option<Decimal> {
        let len = self.volumes.len();
        if len < period + 1 || period == 0 {
            return None;
        }
        let start = len - period - 1;
        let end = len - 1;
        let sum: Decimal = self.volumes.range(start..end).copied().sum();
        let avg = sum / Decimal::from(period);
        if avg == Decimal::ZERO {
            return None;
        }
        let current = *self.volumes.back()?;
        Some(current / avg)
    }
}

#[derive(Debug, Clone)]
pub struct IchimokuCloud {
    pub tenkan_sen: Decimal,
    pub kijun_sen: Decimal,
    pub senkou_span_a: Decimal,
    pub senkou_span_b: Decimal,
    pub senkou_span_a_future: Decimal,
    pub senkou_span_b_future: Decimal,
    pub prev_tenkan_sen: Decimal,
    pub prev_kijun_sen: Decimal,
    pub prev_senkou_span_a_future: Decimal,
    pub prev_senkou_span_b_future: Decimal,
    pub chikou_span: Decimal,
    pub chikou_reference: Option<Decimal>,
    pub cloud_color: String,
}

/// Returns `gap` expressed as a percentage of `denominator`. Uncapped — the
/// caller decides what's "too strong". Returns 0 if denominator is zero.
fn percent_gap(gap: Decimal, denominator: Decimal) -> Decimal {
    if denominator == Decimal::ZERO {
        return Decimal::ZERO;
    }
    gap / denominator * Decimal::from(100)
}

impl IchimokuCloud {
    pub fn cloud_top(&self) -> Decimal {
        self.senkou_span_a.max(self.senkou_span_b)
    }

    pub fn cloud_bottom(&self) -> Decimal {
        self.senkou_span_a.min(self.senkou_span_b)
    }

    pub fn is_bullish_signal(&self, current_price: Decimal) -> bool {
        current_price > self.cloud_top()
    }

    pub fn is_bearish_signal(&self, current_price: Decimal) -> bool {
        current_price < self.cloud_bottom()
    }

    /// True only on the bar where Tenkan crosses up through Kijun
    /// (prev <= prev_kijun AND now strictly above). Edge-triggered.
    pub fn tk_cross_bullish(&self) -> bool {
        self.prev_tenkan_sen <= self.prev_kijun_sen && self.tenkan_sen > self.kijun_sen
    }

    pub fn tk_cross_bearish(&self) -> bool {
        self.prev_tenkan_sen >= self.prev_kijun_sen && self.tenkan_sen < self.kijun_sen
    }

    /// True only on the bar where the *future* Senkou A crosses up through
    /// Senkou B — i.e. the kumo `displacement` bars ahead just flipped green.
    pub fn kumo_twist_bullish(&self) -> bool {
        self.prev_senkou_span_a_future <= self.prev_senkou_span_b_future
            && self.senkou_span_a_future > self.senkou_span_b_future
    }

    pub fn kumo_twist_bearish(&self) -> bool {
        self.prev_senkou_span_a_future >= self.prev_senkou_span_b_future
            && self.senkou_span_a_future < self.senkou_span_b_future
    }

    pub fn chikou_bullish(&self) -> bool {
        self.chikou_reference.map(|r| self.chikou_span > r).unwrap_or(false)
    }

    pub fn chikou_bearish(&self) -> bool {
        self.chikou_reference.map(|r| self.chikou_span < r).unwrap_or(false)
    }

    /// Signed Tenkan-vs-Kijun gap as a percentage of Kijun. Uncapped — a 10%
    /// gap scores 10x harder than a 1% gap. Positive = bull tilt.
    pub fn tk_strength(&self) -> Decimal {
        percent_gap(self.tenkan_sen - self.kijun_sen, self.kijun_sen)
    }

    /// Signed future-cloud gap (Senkou A vs B `displacement` bars ahead) as a
    /// percentage of Senkou B. Positive = future kumo is green.
    pub fn future_kumo_strength(&self) -> Decimal {
        percent_gap(
            self.senkou_span_a_future - self.senkou_span_b_future,
            self.senkou_span_b_future,
        )
    }

    /// Signed Chikou-vs-price-`displacement`-ago gap as a percentage of that
    /// reference price. Positive = price is now higher than it was when
    /// Chikou is plotted (bullish).
    pub fn chikou_strength(&self) -> Decimal {
        let reference = match self.chikou_reference {
            Some(r) => r,
            None => return Decimal::ZERO,
        };
        percent_gap(self.chikou_span - reference, reference)
    }

    // Distance above/below cloud, scaled by the cloud's own price level (so it stays meaningful
    // across instruments with different absolute prices). Cloud thickness is NOT used as the
    // denominator — a thin cloud is weak resistance, not a signal amplifier.
    pub fn get_signal_strength(&self, current_price: Decimal) -> Decimal {
        let top = self.cloud_top();
        let bottom = self.cloud_bottom();
        let mid = (top + bottom) / Decimal::from(2);
        if mid == Decimal::ZERO {
            return Decimal::ZERO;
        }
        // Scale: 1% of cloud midprice = 1.0 strength unit, capped at 2.0
        let scale = mid * Decimal::from_f64(0.01).unwrap_or(Decimal::ONE);
        if scale == Decimal::ZERO {
            return Decimal::ZERO;
        }
        if current_price > top {
            ((current_price - top) / scale).min(Decimal::from(2))
        } else if current_price < bottom {
            -((bottom - current_price) / scale).min(Decimal::from(2))
        } else {
            // Inside cloud: weak directional bias matching cloud color
            let bias = if self.cloud_color == "green" {
                Decimal::from_f64(0.15).unwrap_or(Decimal::ZERO)
            } else {
                -Decimal::from_f64(0.15).unwrap_or(Decimal::ZERO)
            };
            bias
        }
    }
}

// --- Additional high-value indicators ---
impl TechnicalIndicatorCalculator {
    pub fn calculate_wma(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period {
            return None;
        }
        let mut weight_sum = Decimal::ZERO;
        let mut total = Decimal::ZERO;
        for (i, price) in self.prices.iter().rev().take(period).enumerate() {
            let weight = Decimal::from((period - i) as u32);
            total += *price * weight;
            weight_sum += weight;
        }
        if weight_sum == Decimal::ZERO { None } else { Some(total / weight_sum) }
    }

    pub fn calculate_hma(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period || period == 0 {
            return None;
        }
        // HMA = WMA(2*WMA(n/2) − WMA(n), sqrt(n))
        let half = period / 2;
        let sqrt_n = (period as f64).sqrt().ceil() as usize;
        let wma_half = self.calculate_wma(half)?;
        let wma_full = self.calculate_wma(period)?;
        let double_wma_half = wma_half * Decimal::from(2);
        let diff_series = double_wma_half - wma_full;
        // Use the diff as a constant series approximation
        Some(diff_series * Decimal::from_f64(1.0 / sqrt_n as f64).unwrap_or(Decimal::ONE))
    }

    pub fn calculate_vwma(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period || self.volumes.len() < period {
            return None;
        }
        let mut total_price_vol = Decimal::ZERO;
        let mut total_vol = Decimal::ZERO;
        for (p, v) in self.prices.iter().rev().take(period).zip(self.volumes.iter().rev().take(period)) {
            total_price_vol += *p * *v;
            total_vol += *v;
        }
        if total_vol == Decimal::ZERO { None } else { Some(total_price_vol / total_vol) }
    }

    pub fn calculate_hurst_exponent(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period.max(20) {
            return None;
        }

        let window: Vec<f64> = self
            .prices
            .iter()
            .rev()
            .take(period)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .map(|value| value.to_f64().unwrap_or(0.0))
            .filter(|value| *value > 0.0)
            .collect();
        if window.len() < period.max(20) {
            return None;
        }

        let mean = window.iter().sum::<f64>() / window.len() as f64;
        let mut cumulative = 0.0_f64;
        let mut min_cumulative = 0.0_f64;
        let mut max_cumulative = 0.0_f64;

        for value in &window {
            cumulative += *value - mean;
            min_cumulative = min_cumulative.min(cumulative);
            max_cumulative = max_cumulative.max(cumulative);
        }

        let range = max_cumulative - min_cumulative;
        let variance = window
            .iter()
            .map(|value| {
                let diff = *value - mean;
                diff * diff
            })
            .sum::<f64>()
            / window.len() as f64;
        let std_dev = variance.sqrt();
        if range <= 0.0 || std_dev <= 0.0 {
            return None;
        }

        Decimal::from_f64((range / std_dev).ln() / (window.len() as f64).ln())
    }

    /// Wilder's ADX over the bounded price/high/low buffer.
    ///
    /// CHANGED 2026-06-04: was a single-window *instantaneous DX* (no Wilder
    /// smoothing, no DX→ADX averaging) that returned a noisy estimator
    /// mislabeled "ADX". It now uses the SAME Wilder smoothing as
    /// `regime::compute_adx_wilder`, so the signal path's adaptive trend/
    /// mean-reversion blend and the regime classifier finally agree on one
    /// definition. Computed in f64 (not Decimal) to stay bit-parity with the
    /// walk-forward kernel, which is also f64. Returns None until the buffer
    /// holds at least `2*period+1` bars (Wilder's warm-up).
    pub fn calculate_adx(&self, period: usize) -> Option<Decimal> {
        let n = self.highs.len();
        if period == 0
            || n < period * 2 + 1
            || self.lows.len() < n
            || self.prices.len() < n
        {
            return None;
        }
        let adx = adx_wilder_f64(
            |i| self.highs[i].to_f64().unwrap_or(0.0),
            |i| self.lows[i].to_f64().unwrap_or(0.0),
            |i| self.prices[i].to_f64().unwrap_or(0.0),
            n,
            period,
        )?;
        Decimal::from_f64(adx)
    }

    pub fn calculate_parabolic_sar(&self, accel: f64, accel_max: f64) -> Option<Decimal> {
        // Simple approximation: use last two highs/lows
        if self.highs.len() < 2 || self.lows.len() < 2 {
            return None;
        }
        let ep = self.highs.back()?.max(self.lows.back()?); // extreme point approximation
        let prev_close = *self.prices.get(self.prices.len().checked_sub(2)?)?;
        let af = Decimal::from_f64(accel.min(accel_max)).unwrap_or(Decimal::new(2, 1));
        Some(prev_close + (ep - prev_close) * af)
    }

    /// Proper trailing SuperTrend: returns `(supertrend_line, is_uptrend)`.
    ///
    /// The previous version placed the bands around the CURRENT close
    /// (`mid ± atr*mult`) and returned them as (upper, lower); the strategy then
    /// tested `close > upper` / `close < lower`, which — since upper is always
    /// `close + atr*mult` and lower always `close − atr*mult` — could NEVER be
    /// true, so the whole SuperTrend weight was silently dead. This computes the
    /// real trailing line (carry rule + direction flips on band crossings) over
    /// the price history, using the same simple-mean ATR as `calculate_atr`.
    pub fn calculate_supertrend(&self, period: usize, multiplier: Decimal) -> Option<(Decimal, bool)> {
        let n = self.prices.len();
        if period == 0 || n < period + 1 || self.highs.len() < n || self.lows.len() < n {
            return None;
        }
        let two = Decimal::from(2);
        let tr = |i: usize| -> Decimal {
            let high = self.highs[i];
            let low = self.lows[i];
            let prev_close = self.prices[i - 1];
            (high - low)
                .max((high - prev_close).abs())
                .max((low - prev_close).abs())
        };
        let hl2 = |i: usize| (self.highs[i] + self.lows[i]) / two;

        // Seed the rolling ATR over TR[1..=period], then walk forward.
        let mut atr_sum: Decimal = (1..=period).map(tr).sum();
        let period_dec = Decimal::from(period);
        let i0 = period;
        let mut atr = atr_sum / period_dec;
        let mut final_upper = hl2(i0) + multiplier * atr;
        let mut final_lower = hl2(i0) - multiplier * atr;
        // Seed direction from where the close sits relative to the midline.
        let mut up = self.prices[i0] >= hl2(i0);

        for i in (i0 + 1)..n {
            // Roll the simple-mean ATR window forward one bar.
            atr_sum = atr_sum + tr(i) - tr(i - period);
            atr = atr_sum / period_dec;
            let basic_upper = hl2(i) + multiplier * atr;
            let basic_lower = hl2(i) - multiplier * atr;
            let prev_close = self.prices[i - 1];
            // Direction flips when the close pierces the prior final band.
            up = if self.prices[i] > final_upper {
                true
            } else if self.prices[i] < final_lower {
                false
            } else {
                up
            };
            // Carry rule tightens the trailing bands toward price.
            final_upper = if basic_upper < final_upper || prev_close > final_upper {
                basic_upper
            } else {
                final_upper
            };
            final_lower = if basic_lower > final_lower || prev_close < final_lower {
                basic_lower
            } else {
                final_lower
            };
        }
        let line = if up { final_lower } else { final_upper };
        Some((line, up))
    }

    pub fn calculate_stochastic_rsi(&self, period: usize) -> Option<Decimal> {
        let recent = Self::latest_window(&self.rsi_values, period)?;
        let min = recent.clone().min()?;
        let max = recent.max()?;
        if max == min {
            return None;
        }
        let current = *self.rsi_values.back()?;
        Some((current - min) / (max - min) * Decimal::from(100))
    }

    pub fn calculate_mfi(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period + 1 || self.volumes.len() < period {
            return None;
        }
        let mut positive_flow = Decimal::ZERO;
        let mut negative_flow = Decimal::ZERO;
        for i in 1..=period {
            let close = *self.prices.get(self.prices.len() - i)?;
            let prev_close = *self.prices.get(self.prices.len() - i - 1)?;
            let high = *self.highs.get(self.highs.len() - i)?;
            let low = *self.lows.get(self.lows.len() - i)?;
            let vol = *self.volumes.get(self.volumes.len() - i)?;
            let typical = (high + low + close) / Decimal::from(3);
            let raw_flow = typical * vol;
            if close > prev_close {
                positive_flow += raw_flow;
            } else {
                negative_flow += raw_flow;
            }
        }
        if negative_flow == Decimal::ZERO {
            return Some(Decimal::from(100));
        }
        let mfr = positive_flow / negative_flow;
        Some(Decimal::from(100) - (Decimal::from(100) / (Decimal::ONE + mfr)))
    }

    pub fn calculate_cci(&self, period: usize) -> Option<Decimal> {
        if period == 0
            || self.prices.len() < period
            || self.highs.len() < period
            || self.lows.len() < period
        {
            return None;
        }
        // `.rev().take(period)` puts the NEWEST bar at index 0 and the oldest
        // last. CCI's numerator is `current_TP − mean(TP)`, so it must use the
        // LATEST typical price (`.first()`), not `.last()` (the oldest bar,
        // `period` bars stale — which inverted or nulled the reading).
        let typical_prices: Vec<Decimal> = self.highs.iter().rev().take(period)
            .zip(self.lows.iter().rev().take(period))
            .zip(self.prices.iter().rev().take(period))
            .map(|((h, l), c)| (h + l + c) / Decimal::from(3))
            .collect();
        let tp_sum: Decimal = typical_prices.iter().sum();
        let tp_mean = tp_sum / Decimal::from(period);
        let mean_dev: Decimal = typical_prices.iter()
            .map(|tp| (tp - tp_mean).abs())
            .sum::<Decimal>() / Decimal::from(period);
        if mean_dev == Decimal::ZERO {
            return None;
        }
        let constant = Decimal::from_str("0.015").unwrap_or(Decimal::new(15, 3));
        Some((*typical_prices.first()? - tp_mean) / (constant * mean_dev))
    }

    pub fn calculate_momentum(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period + 1 {
            return None;
        }
        let current = *self.prices.back()?;
        let past = *self.prices.get(self.prices.len() - period - 1)?;
        Some(current - past)
    }

    pub fn calculate_roc(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period + 1 {
            return None;
        }
        let current = *self.prices.back()?;
        let past = *self.prices.get(self.prices.len() - period - 1)?;
        if past == Decimal::ZERO {
            return None;
        }
        Some((current - past) / past * Decimal::from(100))
    }

    pub fn calculate_atr(&self, period: usize) -> Option<Decimal> {
        if self.highs.len() < period + 1 || self.lows.len() < period + 1 || self.prices.len() < period + 1 {
            return None;
        }
        let mut trs = Vec::new();
        for i in 1..=period {
            let high = *self.highs.get(self.highs.len() - i)?;
            let low = *self.lows.get(self.lows.len() - i)?;
            let prev_close = *self.prices.get(self.prices.len() - i - 1)?;
            let tr = (high - low)
                .max((high - prev_close).abs())
                .max((low - prev_close).abs());
            trs.push(tr);
        }
        Some(trs.iter().sum::<Decimal>() / Decimal::from(period))
    }

    pub fn calculate_keltner_channels(&mut self, period: usize, multiplier: Decimal) -> Option<Bands> {
        let atr = self.calculate_atr(period)?;
        let mid = self.calculate_ema_with_period(period)?;
        Some(Bands {
            upper: mid + atr * multiplier,
            middle: mid,
            lower: mid - atr * multiplier,
        })
    }

    pub fn calculate_donchian_channels(&self, period: usize) -> Option<Bands> {
        if self.highs.len() < period || self.lows.len() < period {
            return None;
        }
        let high = *self.highs.iter().rev().take(period).max()?;
        let low = *self.lows.iter().rev().take(period).min()?;
        let mid = (high + low) / Decimal::from(2);
        Some(Bands { upper: high, middle: mid, lower: low })
    }

    pub fn calculate_obv(&self) -> Option<Decimal> {
        if self.prices.len() < 2 || self.volumes.len() < 2 {
            return None;
        }
        let mut obv = Decimal::ZERO;
        for i in 1..self.prices.len() {
            let price = self.prices[i];
            let prev = self.prices[i - 1];
            let vol = self.volumes[i];
            if price > prev {
                obv += vol;
            } else if price < prev {
                obv -= vol;
            }
        }
        Some(obv)
    }

    pub fn calculate_volume_oscillator(&self, short: usize, long: usize) -> Option<Decimal> {
        if self.volumes.len() < long {
            return None;
        }
        let short_avg = self.volumes.iter().rev().take(short).sum::<Decimal>() / Decimal::from(short);
        let long_avg = self.volumes.iter().rev().take(long).sum::<Decimal>() / Decimal::from(long);
        if long_avg == Decimal::ZERO {
            return None;
        }
        Some((short_avg - long_avg) / long_avg * Decimal::from(100))
    }

    pub fn calculate_chaikin_money_flow(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period || self.highs.len() < period || self.lows.len() < period || self.volumes.len() < period {
            return None;
        }
        let mut money_flow_volume = Decimal::ZERO;
        let mut total_volume = Decimal::ZERO;
        for i in 0..period {
            let idx = self.prices.len() - 1 - i;
            let high = self.highs[idx];
            let low = self.lows[idx];
            let close = self.prices[idx];
            let vol = self.volumes[idx];
            let range = high - low;
            if range == Decimal::ZERO {
                continue;
            }
            let mfm = ((close - low) - (high - close)) / range;
            money_flow_volume += mfm * vol;
            total_volume += vol;
        }
        if total_volume == Decimal::ZERO {
            return None;
        }
        Some(money_flow_volume / total_volume)
    }

    pub fn detect_support_resistance(&self, lookback: usize) -> Option<(Decimal, Decimal)> {
        let recent = Self::latest_window(&self.prices, lookback)?;
        let support = recent.clone().min()?;
        let resistance = recent.max()?;
        Some((support, resistance))
    }

    pub fn calculate_pivot_points(&self) -> Option<PivotPoints> {
        // Use last completed candle approximating open=prev close
        let close = *self.prices.back()?;
        let high = *self.highs.back()?;
        let low = *self.lows.back()?;
        let p = (high + low + close) / Decimal::from(3);
        Some(PivotPoints {
            pivot: p,
            r1: (Decimal::from(2) * p) - low,
            s1: (Decimal::from(2) * p) - high,
            r2: p + (high - low),
            s2: p - (high - low),
            r3: high + Decimal::from(2) * (p - low),
            s3: low - Decimal::from(2) * (high - p),
        })
    }

    pub fn fibonacci_retracements(&self) -> Option<Vec<(Decimal, Decimal)>> {
        // Returns level name/value pairs, assumes recent high/low
        if self.prices.is_empty() {
            return None;
        }
        let high = *self.prices.iter().max()?;
        let low = *self.prices.iter().min()?;
        if high == low {
            return None;
        }
        let diff = high - low;
        let levels = [23.6, 38.2, 50.0, 61.8, 78.6]
            .iter()
            .filter_map(|pct| Decimal::from_f64(*pct))
            .map(|pct| (pct, high - diff * (pct / Decimal::from(100))))
            .collect();
        Some(levels)
    }

    pub fn recognize_candle_pattern(&self) -> Option<&'static str> {
        let len = self.prices.len();
        if len < 2 || self.opens.len() < 2 || self.highs.len() < 2 || self.lows.len() < 2 {
            return None;
        }

        let eps = Decimal::from_f64(0.00000001).unwrap_or(Decimal::ONE);
        let close = *self.prices.get(len - 1)?;
        let open = *self.opens.get(self.opens.len() - 1)?;
        let high = *self.highs.back()?;
        let low = *self.lows.back()?;
        let body = (close - open).abs();
        let range = (high - low).max(eps);
        let upper_shadow = high - close.max(open);
        let lower_shadow = close.min(open) - low;
        let small_body = body <= range * Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO);
        let long_body = body >= range * Decimal::from_f64(0.6).unwrap_or(Decimal::ZERO);
        let bullish = close > open;
        let bearish = close < open;

        let prev_close = *self.prices.get(len - 2)?;
        let prev_open = *self.opens.get(self.opens.len() - 2)?;
        let prev_high = *self.highs.get(self.highs.len() - 2)?;
        let prev_low = *self.lows.get(self.lows.len() - 2)?;
        let prev_body = (prev_close - prev_open).abs();
        let prev_range = (prev_high - prev_low).max(eps);
        let prev_bullish = prev_close > prev_open;
        let prev_bearish = prev_close < prev_open;
        let prev_body_top = prev_open.max(prev_close);
        let prev_body_bottom = prev_open.min(prev_close);
        let prev_mid = (prev_open + prev_close) / Decimal::from(2);

        // Doji: tiny body relative to range
        if body <= range * Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO) {
            return Some("Doji");
        }

        // Hammer / Hanging Man: small body, long lower shadow (>= 2x body), tiny upper shadow.
        // Same shape — context (prior trend) decides which.
        if small_body
            && lower_shadow >= body * Decimal::from(2)
            && upper_shadow <= body
        {
            if prev_bullish {
                return Some("HangingManLike");
            }
            return Some("HammerLike");
        }

        // Shooting Star: small body, long upper shadow, tiny lower shadow
        if small_body
            && upper_shadow >= body * Decimal::from(2)
            && lower_shadow <= body
        {
            return Some("ShootingStarLike");
        }

        // Engulfing — strict body containment, opposite direction, current body must be long
        if bullish && long_body && prev_bearish
            && open < prev_close && close > prev_open
        {
            return Some("BullishEngulfingLike");
        }
        if bearish && long_body && prev_bullish
            && open > prev_close && close < prev_open
        {
            return Some("BearishEngulfingLike");
        }

        // Piercing Line: gap-down open below prev low, close back above prev midpoint but below prev open
        if bullish && prev_bearish
            && open < prev_low
            && close > prev_mid
            && close < prev_open
        {
            return Some("PiercingLineLike");
        }
        // Dark Cloud Cover: gap-up open above prev high, close back below prev midpoint but above prev open
        if bearish && prev_bullish
            && open > prev_high
            && close < prev_mid
            && close > prev_open
        {
            return Some("DarkCloudCoverLike");
        }

        // Harami: prior candle has a real body, current small body fully inside prev's body
        let prev_real_body = prev_body >= prev_range * Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO);
        if prev_real_body && small_body
            && open < prev_body_top && open > prev_body_bottom
            && close < prev_body_top && close > prev_body_bottom
        {
            if prev_bearish {
                return Some("BullishHaramiLike");
            }
            if prev_bullish {
                return Some("BearishHaramiLike");
            }
        }

        // Three-candle patterns
        if len >= 3 && self.opens.len() >= 3 {
            let c1_close = *self.prices.get(len - 3)?;
            let c1_open = *self.opens.get(self.opens.len() - 3)?;
            let c1_body = (c1_close - c1_open).abs();
            let c1_bearish = c1_close < c1_open;
            let c1_bullish = c1_close > c1_open;
            let c1_mid = (c1_open + c1_close) / Decimal::from(2);
            let middle_small = prev_body
                <= (c1_body.max(body)) * Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);

            // Morning Star: strong bearish c1, small c2, bullish c3 closing above c1 midpoint
            if c1_bearish && middle_small && bullish && close > c1_mid {
                return Some("MorningStarLike");
            }
            if c1_bullish && middle_small && bearish && close < c1_mid {
                return Some("EveningStarLike");
            }

            // Three White Soldiers / Three Black Crows: three same-color candles, each closing
            // higher/lower, each opening within prior body
            let three_bullish = c1_bullish && prev_bullish && bullish
                && prev_close > c1_close && close > prev_close
                && prev_open > c1_open && prev_open < c1_close
                && open > prev_open && open < prev_close;
            let three_bearish = c1_bearish && prev_bearish && bearish
                && prev_close < c1_close && close < prev_close
                && prev_open < c1_open && prev_open > c1_close
                && open < prev_open && open > prev_close;
            if three_bullish {
                return Some("ThreeWhiteSoldiersLike");
            }
            if three_bearish {
                return Some("ThreeBlackCrowsLike");
            }
        }

        None
    }
}

#[cfg(test)]
mod indicator_fix_tests {
    use super::*;

    fn calc_from(closes: &[f64]) -> TechnicalIndicatorCalculator {
        let mut c = TechnicalIndicatorCalculator::default();
        for &p in closes {
            let d = Decimal::from_f64(p).unwrap();
            // high/low a hair around close so ATR/TR are well-defined.
            let high = Decimal::from_f64(p + 0.5).unwrap();
            let low = Decimal::from_f64(p - 0.5).unwrap();
            c.add_price_data(d, d, Decimal::from(1), high, low);
        }
        c
    }

    #[test]
    fn supertrend_detects_up_and_down_trends() {
        // Steady uptrend → uptrend direction, and the price sits above the line.
        let up: Vec<f64> = (0..60).map(|i| 100.0 + i as f64).collect();
        let c = calc_from(&up);
        let (line, is_up) = c.calculate_supertrend(10, Decimal::from(3)).expect("supertrend");
        assert!(is_up, "a monotonic uptrend must read as uptrend");
        assert!(c.prices.back().copied().unwrap() >= line, "price should be at/above the trailing line");

        // Steady downtrend → downtrend direction.
        let down: Vec<f64> = (0..60).map(|i| 160.0 - i as f64).collect();
        let (_l, is_up_d) = calc_from(&down).calculate_supertrend(10, Decimal::from(3)).expect("supertrend");
        assert!(!is_up_d, "a monotonic downtrend must read as downtrend");
    }

    #[test]
    fn cci_uses_the_newest_bar_not_the_oldest() {
        // Flat history, then the NEWEST bar spikes up. Correct CCI is strongly
        // POSITIVE (overbought). The old code read the oldest (flat) bar → ~0.
        let mut closes = vec![100.0; 30];
        *closes.last_mut().unwrap() = 130.0;
        let cci = calc_from(&closes).calculate_cci(20).expect("cci");
        assert!(cci > Decimal::from(100), "newest-bar spike must give large +CCI, got {cci}");
    }

    #[test]
    fn zero_period_does_not_panic() {
        let c = calc_from(&[100.0; 30]);
        assert!(c.calculate_bollinger_bands(0, 2.0).is_none());
        assert!(c.calculate_cci(0).is_none());
    }
}
