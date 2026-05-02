use rust_decimal::{Decimal, prelude::{FromPrimitive, ToPrimitive}};
use std::str::FromStr;
use std::collections::VecDeque;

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
        self.prices.push_back(price);
        self.opens.push_back(open);
        self.volumes.push_back(volume);
        self.highs.push_back(high);
        self.lows.push_back(low);

        // Maintain maximum history
        if self.prices.len() > self.max_history {
            self.prices.pop_front();
            self.opens.pop_front();
            self.volumes.pop_front();
            self.highs.pop_front();
            self.lows.pop_front();
        }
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

    pub fn calculate_ema_with_period(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period {
            return None;
        }

        let multiplier = Decimal::from(2) / Decimal::from(period + 1);
        
        // Calculate initial SMA
        let sum: Decimal = self.prices.iter().rev().take(period).sum();
        let mut ema = sum / Decimal::from(period);

        // Apply EMA formula to remaining prices
        for &price in self.prices.iter().rev().take(self.prices.len() - period) {
            ema = ((price - ema) * multiplier) + ema;
        }

        Some(ema)
    }

    pub fn calculate_rsi(&mut self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period + 1 {
            return None;
        }

        let mut gains = Vec::new();
        let mut losses = Vec::new();

        for i in 1..=period.min(self.prices.len() - 1) {
            let change = self.prices[self.prices.len() - i] - self.prices[self.prices.len() - i - 1];
            if change > Decimal::ZERO {
                gains.push(change);
                losses.push(Decimal::ZERO);
            } else {
                gains.push(Decimal::ZERO);
                losses.push(change.abs());
            }
        }

        if gains.is_empty() || losses.is_empty() {
            return None;
        }

        let avg_gain: Decimal = gains.iter().sum::<Decimal>() / Decimal::from(gains.len());
        let avg_loss: Decimal = losses.iter().sum::<Decimal>() / Decimal::from(losses.len());

        if avg_loss == Decimal::ZERO {
            return Some(Decimal::from(100));
        }

        let rs = avg_gain / avg_loss;
        let rsi = Decimal::from(100) - (Decimal::from(100) / (Decimal::ONE + rs));
        
        self.rsi_values.push_back(rsi);
        if self.rsi_values.len() > 100 {
            self.rsi_values.pop_front();
        }

        Some(rsi)
    }

    pub fn calculate_bollinger_bands(&self, period: usize, std_dev: f64) -> Option<(Decimal, Decimal, Decimal)> {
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

    pub fn calculate_macd(&mut self, fast: usize, slow: usize, signal: usize) -> Option<(Decimal, Decimal, Decimal)> {
        let ema_fast = self.calculate_ema_with_period(fast)?;
        let ema_slow = self.calculate_ema_with_period(slow)?;
        
        let macd_line = ema_fast - ema_slow;
        self.macd_history.push_back(macd_line);

        if self.macd_history.len() > self.max_history {
            self.macd_history.pop_front();
        }

        // Calculate signal line (EMA of MACD)
        if self.macd_history.len() >= signal {
            let signal_sum: Decimal = self.macd_history.iter().rev().take(signal).sum();
            let signal_line = signal_sum / Decimal::from(signal);
            self.signal_history.push_back(signal_line);

            if self.signal_history.len() > 100 {
                self.signal_history.pop_front();
            }

            let histogram = macd_line - signal_line;
            return Some((macd_line, signal_line, histogram));
        }

        Some((macd_line, Decimal::ZERO, macd_line))
    }

    pub fn calculate_vwap(&self) -> Option<Decimal> {
        if self.prices.is_empty() || self.volumes.is_empty() {
            return None;
        }

        let total_volume: Decimal = self.volumes.iter().sum();
        if total_volume == Decimal::ZERO {
            return None;
        }

        let volume_weighted_sum: Decimal = self.prices.iter()
            .zip(self.volumes.iter())
            .map(|(price, volume)| price * volume)
            .sum();

        Some(volume_weighted_sum / total_volume)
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
    pub chikou_span: Decimal,
    pub chikou_reference: Option<Decimal>,
    pub cloud_color: String,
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

    pub fn tk_cross_bullish(&self) -> bool {
        self.tenkan_sen > self.kijun_sen
    }

    pub fn tk_cross_bearish(&self) -> bool {
        self.tenkan_sen < self.kijun_sen
    }

    pub fn kumo_twist_bullish(&self) -> bool {
        self.senkou_span_a_future > self.senkou_span_b_future
    }

    pub fn kumo_twist_bearish(&self) -> bool {
        self.senkou_span_a_future < self.senkou_span_b_future
    }

    pub fn chikou_bullish(&self) -> bool {
        self.chikou_reference.map(|r| self.chikou_span > r).unwrap_or(false)
    }

    pub fn chikou_bearish(&self) -> bool {
        self.chikou_reference.map(|r| self.chikou_span < r).unwrap_or(false)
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
    pub fn calculate_sma(&self, period: usize) -> Option<Decimal> {
        if self.prices.len() < period {
            return None;
        }
        let sum: Decimal = self.prices.iter().rev().take(period).sum();
        Some(sum / Decimal::from(period))
    }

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

    pub fn calculate_adx(&self, period: usize) -> Option<Decimal> {
        if self.highs.len() < period + 1 || self.lows.len() < period + 1 || self.prices.len() < period + 1 {
            return None;
        }
        let mut tr_list = Vec::new();
        let mut plus_dm_list = Vec::new();
        let mut minus_dm_list = Vec::new();

        for i in 1..=period {
            let h1 = self.highs.get(self.highs.len() - i)?;
            let l1 = self.lows.get(self.lows.len() - i)?;
            let h0 = self.highs.get(self.highs.len() - i - 1)?;
            let l0 = self.lows.get(self.lows.len() - i - 1)?;
            let c0 = self.prices.get(self.prices.len() - i - 1)?;

            let tr = (*h1 - *l1)
                .max((*h1 - *c0).abs())
                .max((*l1 - *c0).abs());
            tr_list.push(tr);

            let up_move = *h1 - *h0;
            let down_move = *l0 - *l1;
            plus_dm_list.push(if up_move > down_move && up_move > Decimal::ZERO { up_move } else { Decimal::ZERO });
            minus_dm_list.push(if down_move > up_move && down_move > Decimal::ZERO { down_move } else { Decimal::ZERO });
        }

        let atr = tr_list.iter().sum::<Decimal>() / Decimal::from(period);
        if atr == Decimal::ZERO {
            return None;
        }
        let plus_di = (plus_dm_list.iter().sum::<Decimal>() / atr) * Decimal::from(100);
        let minus_di = (minus_dm_list.iter().sum::<Decimal>() / atr) * Decimal::from(100);
        let di_diff = (plus_di - minus_di).abs();
        let di_sum = plus_di + minus_di;
        if di_sum == Decimal::ZERO {
            return None;
        }
        Some((di_diff / di_sum) * Decimal::from(100))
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

    pub fn calculate_supertrend(&self, period: usize, multiplier: Decimal) -> Option<(Decimal, Decimal)> {
        // Returns (upper_band, lower_band)
        let atr = self.calculate_atr(period)?;
        let mid = *self.prices.back()?;
        let upper = mid + atr * multiplier;
        let lower = mid - atr * multiplier;
        Some((upper, lower))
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
        if self.prices.len() < period || self.highs.len() < period || self.lows.len() < period {
            return None;
        }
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
        Some((typical_prices.last()? - tp_mean) / (constant * mean_dev))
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

    pub fn calculate_keltner_channels(&self, period: usize, multiplier: Decimal) -> Option<Bands> {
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
