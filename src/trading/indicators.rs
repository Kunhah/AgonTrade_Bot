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

    pub fn add_price_data(&mut self, price: Decimal, volume: Decimal, high: Decimal, low: Decimal) {
        self.prices.push_back(price);
        self.volumes.push_back(volume);
        self.highs.push_back(high);
        self.lows.push_back(low);

        // Maintain maximum history
        if self.prices.len() > self.max_history {
            self.prices.pop_front();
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

    // Fixed Ichimoku Cloud calculations
    pub fn calculate_ichimoku_cloud(&self, tenkan: usize, kijun: usize, senkou_b: usize) -> Option<IchimokuCloud> {
        if self.prices.len() < senkou_b.max(kijun).max(tenkan) {
            return None;
        }

        // Tenkan-sen (Conversion Line) = (Highest High + Lowest Low) / 2 over tenkan periods
        let tenkan_sen = self.calculate_midpoint(tenkan)?;

        // Kijun-sen (Base Line) = (Highest High + Lowest Low) / 2 over kijun periods
        let kijun_sen = self.calculate_midpoint(kijun)?;

        // Senkou Span A (Leading Span A) = (Tenkan-sen + Kijun-sen) / 2, plotted 26 periods ahead
        let senkou_span_a = (tenkan_sen + kijun_sen) / Decimal::from(2);

        // Senkou Span B (Leading Span B) = (Highest High + Lowest Low) / 2 over senkou_b periods, plotted 26 periods ahead
        let senkou_span_b = self.calculate_midpoint(senkou_b)?;

        // Chikou Span (Lagging Span) = Current closing price plotted 26 periods behind
        let chikou_span = *self.prices.back()?;

        Some(IchimokuCloud {
            tenkan_sen,
            kijun_sen,
            senkou_span_a,
            senkou_span_b,
            chikou_span,
            cloud_color: if senkou_span_a > senkou_span_b { "green" } else { "red" }.to_string(),
        })
    }

    fn calculate_midpoint(&self, period: usize) -> Option<Decimal> {
        let highest_high = Self::latest_window(&self.highs, period)?.max()?;
        let lowest_low = Self::latest_window(&self.lows, period)?.min()?;

        Some((highest_high + lowest_low) / Decimal::from(2))
    }
}

#[derive(Debug, Clone)]
pub struct IchimokuCloud {
    pub tenkan_sen: Decimal,
    pub kijun_sen: Decimal,
    pub senkou_span_a: Decimal,
    pub senkou_span_b: Decimal,
    pub chikou_span: Decimal,
    pub cloud_color: String,
}

impl IchimokuCloud {
    pub fn is_bullish_signal(&self, current_price: Decimal) -> bool {
        // Price above cloud and cloud is green
        current_price > self.senkou_span_a.max(self.senkou_span_b) && self.cloud_color == "green"
    }

    pub fn is_bearish_signal(&self, current_price: Decimal) -> bool {
        // Price below cloud and cloud is red  
        current_price < self.senkou_span_a.min(self.senkou_span_b) && self.cloud_color == "red"
    }

    pub fn get_signal_strength(&self, current_price: Decimal) -> Decimal {
        let cloud_top = self.senkou_span_a.max(self.senkou_span_b);
        let cloud_bottom = self.senkou_span_a.min(self.senkou_span_b);
        let cloud_thickness = cloud_top - cloud_bottom;

        if cloud_thickness == Decimal::ZERO {
            return Decimal::ZERO;
        }

        if current_price > cloud_top {
            // Bullish - strength based on distance above cloud
            let distance = current_price - cloud_top;
            (distance / cloud_thickness).min(Decimal::from(2))
        } else if current_price < cloud_bottom {
            // Bearish - negative strength based on distance below cloud
            let distance = cloud_bottom - current_price;
            -(distance / cloud_thickness).min(Decimal::from(2))
        } else {
            // Inside cloud - neutral with slight bias
            let position_in_cloud = (current_price - cloud_bottom) / cloud_thickness;
            if self.cloud_color == "green" {
                position_in_cloud * Decimal::new(5, 1)
            } else {
                (position_in_cloud - Decimal::ONE) * Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO)
            }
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
        if self.prices.len() < 2 || self.highs.len() < 2 || self.lows.len() < 2 {
            return None;
        }

        let len = self.prices.len();
        let close = *self.prices.get(len - 1)?;
        let open = *self.prices.get(len - 2)?;
        let high = *self.highs.back()?;
        let low = *self.lows.back()?;
        let body = (close - open).abs();
        let range = (high - low).max(Decimal::from_f64(0.00000001).unwrap_or(Decimal::ONE));
        let upper_shadow = high - close.max(open);
        let lower_shadow = close.min(open) - low;
        let small_body = body <= range * Decimal::from_f64(0.2).unwrap_or(Decimal::ZERO);
        let long_body = body >= range * Decimal::from_f64(0.55).unwrap_or(Decimal::ZERO);

        let prev_close = *self.prices.get(len - 2)?;
        let prev_open = if len >= 3 {
            *self.prices.get(len - 3)?
        } else {
            prev_close
        };
        let prev_high = *self.highs.get(self.highs.len() - 2)?;
        let prev_low = *self.lows.get(self.lows.len() - 2)?;
        let prev_body = (prev_close - prev_open).abs();
        let prev_range =
            (prev_high - prev_low).max(Decimal::from_f64(0.00000001).unwrap_or(Decimal::ONE));
        let prev_small_body = prev_body <= prev_range * Decimal::from_f64(0.25).unwrap_or(Decimal::ZERO);
        let bullish = close > open;
        let bearish = close < open;
        let prev_bullish = prev_close > prev_open;
        let prev_bearish = prev_close < prev_open;

        if small_body && upper_shadow <= range * Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO)
            && lower_shadow <= range * Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO)
        {
            return Some("Doji");
        }

        if small_body && lower_shadow >= body * Decimal::from(2) && upper_shadow <= body.max(range * Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO)) {
            return Some("HammerLike");
        }

        if small_body && upper_shadow >= body * Decimal::from(2) && lower_shadow <= body.max(range * Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO)) {
            return Some("ShootingStarLike");
        }

        if bullish && small_body && lower_shadow >= body * Decimal::from(2) && prev_bullish {
            return Some("HangingManLike");
        }

        if bullish && long_body && prev_bearish && open <= prev_close && close >= prev_open {
            return Some("BullishEngulfingLike");
        }

        if bearish && long_body && prev_bullish && open >= prev_close && close <= prev_open {
            return Some("BearishEngulfingLike");
        }

        if bullish && prev_bearish && close > (prev_open + prev_close) / Decimal::from(2) && open < prev_close {
            return Some("PiercingLineLike");
        }

        if bearish && prev_bullish && close < (prev_open + prev_close) / Decimal::from(2) && open > prev_close {
            return Some("DarkCloudCoverLike");
        }

        if prev_small_body && bullish && close > prev_high {
            return Some("BullishHaramiLike");
        }

        if prev_small_body && bearish && close < prev_low {
            return Some("BearishHaramiLike");
        }

        if len >= 4 {
            let first_close = *self.prices.get(len - 3)?;
            let first_open = *self.prices.get(len - 4)?;
            let second_close = prev_close;
            let second_open = prev_open;
            let first_body = (first_close - first_open).abs();
            let second_body = (second_close - second_open).abs();
            let first_bearish = first_close < first_open;
            let first_bullish = first_close > first_open;
            let second_small = second_body
                <= (first_body.max(body)) * Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);

            if first_bearish && second_small && bullish && close > (first_open + first_close) / Decimal::from(2) {
                return Some("MorningStarLike");
            }

            if first_bullish && second_small && bearish && close < (first_open + first_close) / Decimal::from(2) {
                return Some("EveningStarLike");
            }

            if len >= 5 {
                let c1_open = *self.prices.get(len - 5)?;
                let c1_close = *self.prices.get(len - 4)?;
                let c2_open = *self.prices.get(len - 4)?;
                let c2_close = *self.prices.get(len - 3)?;
                let c3_open = *self.prices.get(len - 3)?;
                let c3_close = *self.prices.get(len - 2)?;
                let three_bullish = c1_close > c1_open
                    && c2_close > c2_open
                    && c3_close > c3_open
                    && c2_close > c1_close
                    && c3_close > c2_close
                    && close > prev_close;
                let three_bearish = c1_close < c1_open
                    && c2_close < c2_open
                    && c3_close < c3_open
                    && c2_close < c1_close
                    && c3_close < c2_close
                    && close < prev_close;
                if three_bullish && bullish {
                    return Some("ThreeWhiteSoldiersLike");
                }
                if three_bearish && bearish {
                    return Some("ThreeBlackCrowsLike");
                }
            }
        }

        None
    }
}
