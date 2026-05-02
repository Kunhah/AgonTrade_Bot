use rust_decimal::{Decimal, prelude::FromPrimitive};
use crate::trading::indicators::{TechnicalIndicatorCalculator, IchimokuCloud, Bands, PivotPoints};
use crate::trading::ml::MlModel;
use crate::models::TradingBot;

#[derive(Debug, Clone)]
pub struct IndicatorParams {
    pub bollinger_stddev: f64,
    pub macd_fast: usize,
    pub macd_slow: usize,
    pub macd_signal: usize,
    pub rsi_period: usize,
    pub rsi_overbought: Decimal,
    pub rsi_oversold: Decimal,
    pub stoch_rsi_period: usize,
    pub stoch_overbought: Decimal,
    pub stoch_oversold: Decimal,
    pub mfi_period: usize,
    pub mfi_overbought: Decimal,
    pub mfi_oversold: Decimal,
    pub cci_period: usize,
    pub cci_overbought: Decimal,
    pub cci_oversold: Decimal,
    pub momentum_period: usize,
    pub roc_period: usize,
    pub adx_period: usize,
    pub adx_trend_threshold: Decimal,
    pub supertrend_period: usize,
    pub supertrend_multiplier: Decimal,
    pub atr_period: usize,
    pub keltner_multiplier: Decimal,
    pub donchian_period: usize,
    pub volume_osc_short: usize,
    pub volume_osc_long: usize,
    pub cmf_period: usize,
    pub support_resistance_lookback: usize,
}

impl Default for IndicatorParams {
    fn default() -> Self {
        Self {
            bollinger_stddev: 2.0,
            macd_fast: 12,
            macd_slow: 26,
            macd_signal: 9,
            rsi_period: 14,
            rsi_overbought: Decimal::from(70),
            rsi_oversold: Decimal::from(30),
            stoch_rsi_period: 14,
            stoch_overbought: Decimal::from(80),
            stoch_oversold: Decimal::from(20),
            mfi_period: 14,
            mfi_overbought: Decimal::from(80),
            mfi_oversold: Decimal::from(20),
            cci_period: 20,
            cci_overbought: Decimal::from(100),
            cci_oversold: Decimal::from(-100),
            momentum_period: 10,
            roc_period: 10,
            adx_period: 14,
            adx_trend_threshold: Decimal::from(20),
            supertrend_period: 10,
            supertrend_multiplier: Decimal::from_f64(2.0).unwrap_or(Decimal::from(2)),
            atr_period: 14,
            keltner_multiplier: Decimal::from_f64(1.5).unwrap_or(Decimal::from(1)),
            donchian_period: 20,
            volume_osc_short: 5,
            volume_osc_long: 14,
            cmf_period: 20,
            support_resistance_lookback: 50,
        }
    }
}

#[derive(Debug, Clone)]
pub struct TradingSignal {
    pub buy_strength: Decimal,
    pub sell_strength: Decimal,
    pub recommendation: String,
    pub confidence: Decimal,
    pub reasons: Vec<String>,
}

impl TradingSignal {
    pub fn new() -> Self {
        Self {
            buy_strength: Decimal::ZERO,
            sell_strength: Decimal::ZERO,
            recommendation: "HOLD".to_string(),
            confidence: Decimal::ZERO,
            reasons: Vec::new(),
        }
    }

    pub fn add_buy_signal(&mut self, strength: Decimal, reason: &str) {
        self.buy_strength += strength;
        self.reasons.push(format!("BUY: {}", reason));
    }

    pub fn add_sell_signal(&mut self, strength: Decimal, reason: &str) {
        self.sell_strength += strength;
        self.reasons.push(format!("SELL: {}", reason));
    }

    pub fn finalize(&mut self, sensitivity_buy: Decimal, sensitivity_sell: Decimal) {
        self.buy_strength *= sensitivity_buy;
        self.sell_strength *= sensitivity_sell;

        if self.buy_strength > self.sell_strength {
            let difference = self.buy_strength - self.sell_strength;
            if difference > Decimal::new(15, 1) {
                self.recommendation = "STRONG_BUY".to_string();
                self.confidence = difference.min(Decimal::from(10));
            } else if difference > Decimal::new(5, 1) {
                self.recommendation = "BUY".to_string();
                self.confidence = difference;
            } else {
                self.recommendation = "WEAK_BUY".to_string();
                self.confidence = difference;
            }
        } else if self.sell_strength > self.buy_strength {
            let difference = self.sell_strength - self.buy_strength;
            if difference > Decimal::new(15, 1) {
                self.recommendation = "STRONG_SELL".to_string();
                self.confidence = difference.min(Decimal::from(10));
            } else if difference > Decimal::new(5, 1) {
                self.recommendation = "SELL".to_string();
                self.confidence = difference;
            } else {
                self.recommendation = "WEAK_SELL".to_string();
                self.confidence = difference;
            }
        } else {
            self.recommendation = "HOLD".to_string();
            self.confidence = Decimal::ZERO;
        }
    }
}

pub struct EnhancedTradingStrategy {
    pub calculator: TechnicalIndicatorCalculator,
    pub params: IndicatorParams,
    last_obv: Option<Decimal>,
    last_cmf: Option<Decimal>,
    ml_model: Option<MlModel>,
}

impl EnhancedTradingStrategy {
    pub fn new() -> Self {
        Self {
            calculator: TechnicalIndicatorCalculator::default(),
            params: IndicatorParams::default(),
            last_obv: None,
            last_cmf: None,
            ml_model: None,
        }
    }

    pub fn with_params(params: IndicatorParams) -> Self {
        Self {
            calculator: TechnicalIndicatorCalculator::default(),
            params,
            last_obv: None,
            last_cmf: None,
            ml_model: None,
        }
    }

    pub fn set_ml_model(&mut self, model: MlModel) {
        self.ml_model = Some(model);
    }

    pub fn analyze(&mut self,
                   bot: &TradingBot,
                   open: Decimal,
                   current_price: Decimal,
                   volume: Decimal,
                   high: Decimal,
                   low: Decimal) -> TradingSignal {

        // Add new price data
        self.calculator.add_price_data(open, current_price, volume, high, low);
        let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();

        let mut signal = TradingSignal::new();

        // EMA Strategy
        if indicator_cfg.ema_weight > Decimal::ZERO {
            if let Some(ema_signal) = self.calculate_ema_strategy(bot, current_price) {
                signal.buy_strength += ema_signal.0 * bot.ema_exponent * indicator_cfg.ema_weight;
                signal.sell_strength += ema_signal.1 * bot.ema_exponent * indicator_cfg.ema_weight;
                if ema_signal.0 > Decimal::ZERO {
                    signal.reasons.push("EMA crossover bullish".to_string());
                }
                if ema_signal.1 > Decimal::ZERO {
                    signal.reasons.push("EMA crossover bearish".to_string());
                }
            }
        }

        // Bollinger Bands Strategy
        if indicator_cfg.bollinger_weight > Decimal::ZERO {
            if let Some(bb_signal) = self.calculate_bollinger_strategy(bot, current_price) {
                signal.buy_strength += bb_signal.0 * bot.bollinger_exponent * indicator_cfg.bollinger_weight;
                signal.sell_strength += bb_signal.1 * bot.bollinger_exponent * indicator_cfg.bollinger_weight;
                if bb_signal.0 > Decimal::ZERO {
                    signal.reasons.push("Bollinger Bands oversold".to_string());
                }
                if bb_signal.1 > Decimal::ZERO {
                    signal.reasons.push("Bollinger Bands overbought".to_string());
                }
            }
        }

        // MACD Strategy
        if indicator_cfg.macd_weight > Decimal::ZERO {
            if let Some(macd_signal) = self.calculate_macd_strategy(bot) {
                signal.buy_strength += macd_signal.0 * bot.macd_exponent * indicator_cfg.macd_weight;
                signal.sell_strength += macd_signal.1 * bot.macd_exponent * indicator_cfg.macd_weight;
                if macd_signal.0 > Decimal::ZERO {
                    signal.reasons.push("MACD bullish crossover".to_string());
                }
                if macd_signal.1 > Decimal::ZERO {
                    signal.reasons.push("MACD bearish crossover".to_string());
                }
            }
        }

        // RSI Strategy
        if indicator_cfg.rsi_weight > Decimal::ZERO {
            if let Some(rsi_signal) = self.calculate_rsi_strategy(bot) {
                signal.buy_strength += rsi_signal.0 * bot.rsi_exponent * indicator_cfg.rsi_weight;
                signal.sell_strength += rsi_signal.1 * bot.rsi_exponent * indicator_cfg.rsi_weight;
                if rsi_signal.0 > Decimal::ZERO {
                    signal.reasons.push("RSI oversold".to_string());
                }
                if rsi_signal.1 > Decimal::ZERO {
                    signal.reasons.push("RSI overbought".to_string());
                }
            }
        }

        // VWAP Strategy
        if indicator_cfg.vwma_weight > Decimal::ZERO || indicator_cfg.vwap_weight > Decimal::ZERO {
            let weight = if indicator_cfg.vwap_weight > Decimal::ZERO { indicator_cfg.vwap_weight } else { indicator_cfg.vwma_weight };
            if let Some(vwap_signal) = self.calculate_vwap_strategy(bot, current_price) {
                signal.buy_strength += vwap_signal.0 * bot.vwap_exponent * weight;
                signal.sell_strength += vwap_signal.1 * bot.vwap_exponent * weight;
                if vwap_signal.0 > Decimal::ZERO {
                    signal.reasons.push("Price above VWAP".to_string());
                }
                if vwap_signal.1 > Decimal::ZERO {
                    signal.reasons.push("Price below VWAP".to_string());
                }
            }
        }

        // Enhanced Ichimoku Cloud Strategy (Fixed)
        if indicator_cfg.ichimoku_weight > Decimal::ZERO {
            if let Some(ichimoku_signal) = self.calculate_ichimoku_strategy(bot, current_price) {
                signal.buy_strength += ichimoku_signal.0 * bot.ichimoku_exponent * indicator_cfg.ichimoku_weight;
                signal.sell_strength += ichimoku_signal.1 * bot.ichimoku_exponent * indicator_cfg.ichimoku_weight;
                if ichimoku_signal.0 > Decimal::ZERO {
                    signal.reasons.push("Ichimoku bullish signal".to_string());
                }
                if ichimoku_signal.1 > Decimal::ZERO {
                    signal.reasons.push("Ichimoku bearish signal".to_string());
                }
            }
        }

        // Mean Reversion Strategy (New)
        if let Some(mr_signal) = self.calculate_mean_reversion_strategy(current_price) {
            signal.buy_strength += mr_signal.0;
            signal.sell_strength += mr_signal.1;
            if mr_signal.0 > Decimal::ZERO {
                signal.reasons.push("Mean reversion buy opportunity".to_string());
            }
            if mr_signal.1 > Decimal::ZERO {
                signal.reasons.push("Mean reversion sell opportunity".to_string());
            }
        }

        // Momentum Strategy (New)
        if indicator_cfg.momentum_weight > Decimal::ZERO {
            if let Some(momentum_signal) = self.calculate_momentum_strategy(current_price) {
                signal.buy_strength += momentum_signal.0 * indicator_cfg.momentum_weight;
                signal.sell_strength += momentum_signal.1 * indicator_cfg.momentum_weight;
                if momentum_signal.0 > Decimal::ZERO {
                    signal.reasons.push("Positive momentum".to_string());
                }
                if momentum_signal.1 > Decimal::ZERO {
                    signal.reasons.push("Negative momentum".to_string());
                }
            }
        }

        // Stochastic RSI
        if indicator_cfg.stoch_rsi_weight > Decimal::ZERO {
            if let Some(stoch_signal) = self.calculate_stoch_rsi_strategy() {
                signal.buy_strength += stoch_signal.0 * indicator_cfg.stoch_rsi_weight;
                signal.sell_strength += stoch_signal.1 * indicator_cfg.stoch_rsi_weight;
            }
        }

        // MFI
        if indicator_cfg.mfi_weight > Decimal::ZERO {
            if let Some(mfi_signal) = self.calculate_mfi_strategy() {
                signal.buy_strength += mfi_signal.0 * indicator_cfg.mfi_weight;
                signal.sell_strength += mfi_signal.1 * indicator_cfg.mfi_weight;
            }
        }

        // CCI
        if indicator_cfg.cci_weight > Decimal::ZERO {
            if let Some(cci_signal) = self.calculate_cci_strategy() {
                signal.buy_strength += cci_signal.0 * indicator_cfg.cci_weight;
                signal.sell_strength += cci_signal.1 * indicator_cfg.cci_weight;
            }
        }

        // ADX trend filter
        if indicator_cfg.adx_weight > Decimal::ZERO {
            if let Some(adx_signal) = self.calculate_adx_strategy() {
                signal.buy_strength += adx_signal.0 * indicator_cfg.adx_weight;
                signal.sell_strength += adx_signal.1 * indicator_cfg.adx_weight;
            }
        }

        // Supertrend
        if indicator_cfg.supertrend_weight > Decimal::ZERO {
            if let Some(st_signal) = self.calculate_supertrend_strategy(current_price) {
                signal.buy_strength += st_signal.0 * indicator_cfg.supertrend_weight;
                signal.sell_strength += st_signal.1 * indicator_cfg.supertrend_weight;
            }
        }

        // Breakout/volatility: Donchian + Keltner
        if indicator_cfg.donchian_weight > Decimal::ZERO {
            if let Some(dc_signal) = self.calculate_donchian_strategy(current_price) {
                signal.buy_strength += dc_signal.0 * indicator_cfg.donchian_weight;
                signal.sell_strength += dc_signal.1 * indicator_cfg.donchian_weight;
            }
        }
        if indicator_cfg.keltner_weight > Decimal::ZERO {
            if let Some(kc_signal) = self.calculate_keltner_strategy(current_price) {
                signal.buy_strength += kc_signal.0 * indicator_cfg.keltner_weight;
                signal.sell_strength += kc_signal.1 * indicator_cfg.keltner_weight;
            }
        }

        // Volume-based
        if indicator_cfg.volume_osc_weight > Decimal::ZERO {
            if let Some(vo_signal) = self.calculate_volume_osc_strategy() {
                signal.buy_strength += vo_signal.0 * indicator_cfg.volume_osc_weight;
                signal.sell_strength += vo_signal.1 * indicator_cfg.volume_osc_weight;
            }
        }
        if indicator_cfg.obv_weight > Decimal::ZERO {
            if let Some(obv_signal) = self.calculate_obv_strategy() {
                signal.buy_strength += obv_signal.0 * indicator_cfg.obv_weight;
                signal.sell_strength += obv_signal.1 * indicator_cfg.obv_weight;
            }
        }
        if indicator_cfg.cmf_weight > Decimal::ZERO {
            if let Some(cmf_signal) = self.calculate_cmf_strategy() {
                signal.buy_strength += cmf_signal.0 * indicator_cfg.cmf_weight;
                signal.sell_strength += cmf_signal.1 * indicator_cfg.cmf_weight;
            }
        }

        // Market structure
        if indicator_cfg.support_resistance_weight > Decimal::ZERO {
            if let Some(sr_signal) = self.calculate_support_resistance_strategy(current_price) {
                signal.buy_strength += sr_signal.0 * indicator_cfg.support_resistance_weight;
                signal.sell_strength += sr_signal.1 * indicator_cfg.support_resistance_weight;
            }
        }
        if indicator_cfg.pivot_points_weight > Decimal::ZERO {
            if let Some(pivot_signal) = self.calculate_pivot_strategy(current_price) {
                signal.buy_strength += pivot_signal.0 * indicator_cfg.pivot_points_weight;
                signal.sell_strength += pivot_signal.1 * indicator_cfg.pivot_points_weight;
            }
        }

        // Candle patterns
        if indicator_cfg.candles_weight > Decimal::ZERO {
            if let Some(pattern_signal) = self.calculate_candle_pattern_strategy(current_price) {
                signal.buy_strength += pattern_signal.0 * indicator_cfg.candles_weight;
                signal.sell_strength += pattern_signal.1 * indicator_cfg.candles_weight;
            }
        }

        if let Some(ml_config) = indicator_cfg.ml_config.as_ref() {
            if ml_config.enabled {
                if let Some(model) = &self.ml_model {
                    if let Some(prediction) =
                        model.predict_return(&self.calculator, current_price, bot, &indicator_cfg)
                    {
                        let threshold = model.prediction_threshold();
                        let strength_f = (prediction.abs() * 100.0).min(10.0);
                        if prediction.abs() >= threshold && strength_f > 0.0 {
                            let strength = Decimal::from_f64(strength_f)
                                .unwrap_or(Decimal::ZERO)
                                * ml_config.signal_weight.unwrap_or(Decimal::ONE)
                                * indicator_cfg.ml_weight;
                            if prediction > 0.0 {
                                signal.add_buy_signal(
                                    strength,
                                    &format!("ML predicted +{:.2}% move", prediction * 100.0),
                                );
                            } else {
                                signal.add_sell_signal(
                                    strength,
                                    &format!("ML predicted {:.2}% move", prediction * 100.0),
                                );
                            }
                        }
                    }
                }
            }
        }

        // Finalize signal with bot sensitivity
        signal.finalize(bot.sensitivity_buy, bot.sensitivity_sell);
        
        signal
    }

    // EMA Strategy
    fn calculate_ema_strategy(&mut self, bot: &TradingBot, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let ema_short = self.calculator.calculate_ema_with_period(bot.ema_short_period as usize)?;
        let ema_long = self.calculator.calculate_ema_with_period(bot.ema_long_period as usize)?;

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        // Golden Cross / Death Cross
        if ema_short > ema_long && ema_long != Decimal::ZERO {
            let strength = ((ema_short - ema_long) / ema_long) * Decimal::from(100);
            buy_signal += strength.min(Decimal::from(3));
        } else if ema_long > ema_short && ema_short != Decimal::ZERO {
            let strength = ((ema_long - ema_short) / ema_short) * Decimal::from(100);
            sell_signal += strength.min(Decimal::from(3));
        }

        // Price relative to EMAs
        if current_price > ema_short && current_price > ema_long {
            buy_signal += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        } else if current_price < ema_short && current_price < ema_long {
            sell_signal += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }

        Some((buy_signal, sell_signal))
    }

    // Bollinger Bands Strategy
    fn calculate_bollinger_strategy(&self, bot: &TradingBot, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let (upper_band, lower_band, middle_band) = self.calculator.calculate_bollinger_bands(
            bot.bollinger_period as usize, 
            self.params.bollinger_stddev
        )?;

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        let band_width = upper_band - lower_band;
        if band_width > Decimal::ZERO {
            // Buy when price touches or goes below lower band
            if current_price <= lower_band {
                let distance = (lower_band - current_price) / band_width;
                buy_signal += Decimal::from(2) + distance;
            }
            
            // Sell when price touches or goes above upper band
            if current_price >= upper_band {
                let distance = (current_price - upper_band) / band_width;
                sell_signal += Decimal::from(2) + distance;
            }

            // Additional signals based on position within bands
            let position = (current_price - lower_band) / band_width;
            if position < Decimal::new(2, 1) {
                buy_signal += Decimal::ONE;
            } else if position > Decimal::new(8, 1) {
                sell_signal += Decimal::ONE;
            }
        }

        Some((buy_signal, sell_signal))
    }

    // MACD Strategy
    fn calculate_macd_strategy(&mut self, bot: &TradingBot) -> Option<(Decimal, Decimal)> {
        let (macd_line, signal_line, histogram) = self.calculator.calculate_macd(
            self.params.macd_fast,
            self.params.macd_slow,
            self.params.macd_signal,
        )?;

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        // MACD line above signal line is bullish
        if macd_line > signal_line && signal_line.abs() > Decimal::ZERO {
            let strength = ((macd_line - signal_line) / signal_line.abs()).min(Decimal::from(2));
            buy_signal += strength;
        } else if signal_line > macd_line && macd_line.abs() > Decimal::ZERO {
            let strength = ((signal_line - macd_line) / macd_line.abs()).min(Decimal::from(2));
            sell_signal += strength;
        }

        // Histogram growing is additional confirmation
        if histogram > Decimal::ZERO {
            buy_signal += histogram.min(Decimal::ONE);
        } else if histogram < Decimal::ZERO {
            sell_signal += histogram.abs().min(Decimal::ONE);
        }

        Some((buy_signal, sell_signal))
    }

    // RSI Strategy
    fn calculate_rsi_strategy(&mut self, bot: &TradingBot) -> Option<(Decimal, Decimal)> {
        let rsi = self.calculator.calculate_rsi(self.params.rsi_period)?;

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        // Traditional RSI levels
        if rsi < self.params.rsi_oversold {
            buy_signal += (self.params.rsi_oversold - rsi) / Decimal::from(10);
        } else if rsi > self.params.rsi_overbought {
            sell_signal += (rsi - self.params.rsi_overbought) / Decimal::from(10);
        }

        // Dynamic RSI levels for more sensitive trading
        if rsi < Decimal::from(40) {
            buy_signal += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        } else if rsi > Decimal::from(60) {
            sell_signal += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }

        Some((buy_signal, sell_signal))
    }

    // VWAP Strategy
    fn calculate_vwap_strategy(&self, _bot: &TradingBot, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let vwap = self.calculator.calculate_vwap()?;
        if vwap == Decimal::ZERO {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        let price_deviation = ((current_price - vwap) / vwap * Decimal::from(100)).abs();

        // Price above VWAP is generally bullish
        if current_price > vwap {
            let strength = price_deviation.min(Decimal::from(5)) / Decimal::from(5);
            buy_signal += strength;
        } else if current_price < vwap {
            let strength = price_deviation.min(Decimal::from(5)) / Decimal::from(5);
            sell_signal += strength;
        }

        Some((buy_signal, sell_signal))
    }

    // Ichimoku strategy — combines four independent Ichimoku signals:
    //   1. Price vs displaced cloud (primary trend filter)
    //   2. TK cross (tenkan vs kijun, momentum)
    //   3. Chikou confirmation (current close vs price `kijun` periods ago)
    //   4. Future Kumo color (leading-edge twist)
    fn calculate_ichimoku_strategy(&self, bot: &TradingBot, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let ichimoku = self.calculator.calculate_ichimoku_cloud(
            bot.tenkan_period as usize,
            bot.kijun_period as usize,
            bot.senkou_span_b_period as usize,
        )?;

        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;

        // 1. Price vs cloud — primary
        let cloud_strength = ichimoku.get_signal_strength(current_price);
        if cloud_strength > Decimal::ZERO {
            buy += cloud_strength;
        } else if cloud_strength < Decimal::ZERO {
            sell += cloud_strength.abs();
        }

        // 2. TK cross
        let tk_weight = Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO);
        if ichimoku.tk_cross_bullish() {
            buy += tk_weight;
        } else if ichimoku.tk_cross_bearish() {
            sell += tk_weight;
        }

        // 3. Chikou confirmation
        let chikou_weight = Decimal::from_f64(0.2).unwrap_or(Decimal::ZERO);
        if ichimoku.chikou_bullish() {
            buy += chikou_weight;
        } else if ichimoku.chikou_bearish() {
            sell += chikou_weight;
        }

        // 4. Future Kumo (leading)
        let kumo_weight = Decimal::from_f64(0.2).unwrap_or(Decimal::ZERO);
        if ichimoku.kumo_twist_bullish() {
            buy += kumo_weight;
        } else if ichimoku.kumo_twist_bearish() {
            sell += kumo_weight;
        }

        Some((buy, sell))
    }

    // Mean Reversion Strategy
    fn calculate_mean_reversion_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        if self.calculator.prices.len() < self.params.roc_period {
            return None;
        }

        let lookback = self.params.roc_period;
        let start = self.calculator.prices.len() - lookback;
        let mean_price = self.calculator.prices.range(start..).copied().sum::<Decimal>()
            / Decimal::from(lookback);
        if mean_price == Decimal::ZERO {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }
        
        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        let deviation = (current_price - mean_price) / mean_price * Decimal::from(100);

        // If price deviates significantly from mean, expect reversion
        if deviation < Decimal::from(-2) {
            buy_signal += deviation.abs() / Decimal::from(2);
        } else if deviation > Decimal::from(2) {
            sell_signal += deviation / Decimal::from(2);
        }

        Some((buy_signal, sell_signal))
    }

    // Momentum Strategy
    fn calculate_momentum_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        if self.calculator.prices.len() <= self.params.momentum_period {
            return None;
        }

        let past = *self.calculator.prices.get(self.calculator.prices.len() - 1 - self.params.momentum_period)?;
        if past == Decimal::ZERO {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }
        let momentum = current_price - past;

        let mut buy_signal = Decimal::ZERO;
        let mut sell_signal = Decimal::ZERO;

        if momentum > Decimal::ZERO {
            buy_signal += (momentum / past).min(Decimal::from(2));
        } else if momentum < Decimal::ZERO {
            sell_signal += ((-momentum) / past).min(Decimal::from(2));
        }

        Some((buy_signal, sell_signal))
    }

    fn calculate_stoch_rsi_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let stoch = self.calculator.calculate_stochastic_rsi(self.params.stoch_rsi_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if stoch < self.params.stoch_oversold {
            buy += (self.params.stoch_oversold - stoch) / Decimal::from(10);
        } else if stoch > self.params.stoch_overbought {
            sell += (stoch - self.params.stoch_overbought) / Decimal::from(10);
        }
        Some((buy, sell))
    }

    fn calculate_mfi_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let mfi = self.calculator.calculate_mfi(self.params.mfi_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if mfi < self.params.mfi_oversold {
            buy += (self.params.mfi_oversold - mfi) / Decimal::from(10);
        } else if mfi > self.params.mfi_overbought {
            sell += (mfi - self.params.mfi_overbought) / Decimal::from(10);
        }
        Some((buy, sell))
    }

    fn calculate_cci_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let cci = self.calculator.calculate_cci(self.params.cci_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if cci > self.params.cci_overbought {
            sell += (cci - self.params.cci_overbought) / Decimal::from(100);
        } else if cci < self.params.cci_oversold {
            buy += (self.params.cci_oversold - cci) / Decimal::from(100);
        }
        Some((buy, sell))
    }

    fn calculate_adx_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let adx = self.calculator.calculate_adx(self.params.adx_period)?;
        if adx < self.params.adx_trend_threshold {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }
        let macd_hist = self.calculator.macd_history.back().copied().unwrap_or(Decimal::ZERO);
        if macd_hist > Decimal::ZERO {
            Some((Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO), Decimal::ZERO))
        } else if macd_hist < Decimal::ZERO {
            Some((Decimal::ZERO, Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO)))
        } else {
            Some((Decimal::ZERO, Decimal::ZERO))
        }
    }

    fn calculate_supertrend_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let (upper, lower) = self.calculator.calculate_supertrend(
            self.params.supertrend_period,
            self.params.supertrend_multiplier,
        )?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if current_price > upper {
            buy += Decimal::ONE;
        } else if current_price < lower {
            sell += Decimal::ONE;
        }
        Some((buy, sell))
    }

    fn calculate_donchian_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let Bands { upper, lower, .. } = self.calculator.calculate_donchian_channels(self.params.donchian_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if current_price >= upper {
            buy += Decimal::from_f64(1.2).unwrap_or(Decimal::ONE);
        }
        if current_price <= lower {
            sell += Decimal::from_f64(1.2).unwrap_or(Decimal::ONE);
        }
        Some((buy, sell))
    }

    fn calculate_keltner_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let Bands { upper, lower, .. } = self.calculator.calculate_keltner_channels(
            self.params.atr_period,
            self.params.keltner_multiplier,
        )?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if current_price > upper {
            buy += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }
        if current_price < lower {
            sell += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }
        Some((buy, sell))
    }

    fn calculate_volume_osc_strategy(&self) -> Option<(Decimal, Decimal)> {
        let osc = self.calculator.calculate_volume_oscillator(self.params.volume_osc_short, self.params.volume_osc_long)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if osc > Decimal::ZERO {
            buy += (osc / Decimal::from(100)).min(Decimal::from(1));
        } else if osc < Decimal::ZERO {
            sell += ((-osc) / Decimal::from(100)).min(Decimal::from(1));
        }
        Some((buy, sell))
    }

    fn calculate_obv_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let obv = self.calculator.calculate_obv()?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if let Some(prev) = self.last_obv {
            if obv > prev {
                buy += Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO);
            } else if obv < prev {
                sell += Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO);
            }
        }
        self.last_obv = Some(obv);
        Some((buy, sell))
    }

    fn calculate_cmf_strategy(&mut self) -> Option<(Decimal, Decimal)> {
        let cmf = self.calculator.calculate_chaikin_money_flow(self.params.cmf_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if cmf > Decimal::ZERO {
            buy += cmf.min(Decimal::from_f64(1.0).unwrap_or(Decimal::ONE));
        } else if cmf < Decimal::ZERO {
            sell += (-cmf).min(Decimal::from_f64(1.0).unwrap_or(Decimal::ONE));
        }
        self.last_cmf = Some(cmf);
        Some((buy, sell))
    }

    fn calculate_support_resistance_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let (support, resistance) = self.calculator.detect_support_resistance(self.params.support_resistance_lookback)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        let band = (resistance - support).max(Decimal::ONE);
        if current_price <= support + band * Decimal::new(5, 2) {
            buy += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }
        if current_price >= resistance - band * Decimal::new(5, 2) {
            sell += Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO);
        }
        Some((buy, sell))
    }

    fn calculate_pivot_strategy(&self, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let PivotPoints { pivot, r1, r2, s1, s2, .. } = self.calculator.calculate_pivot_points()?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if current_price < s1 {
            buy += Decimal::from_f64(0.4).unwrap_or(Decimal::ZERO);
        }
        if current_price < s2 {
            buy += Decimal::from_f64(0.4).unwrap_or(Decimal::ZERO);
        }
        if current_price > r1 {
            sell += Decimal::from_f64(0.4).unwrap_or(Decimal::ZERO);
        }
        if current_price > r2 {
            sell += Decimal::from_f64(0.4).unwrap_or(Decimal::ZERO);
        }
        let diff = (current_price - pivot).abs();
        if diff < Decimal::from_f64(0.002).unwrap_or(Decimal::ZERO) * pivot {
            buy += Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO);
            sell += Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO);
        }
        Some((buy, sell))
    }

    fn calculate_candle_pattern_strategy(&self, _current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let pattern = self.calculator.recognize_candle_pattern()?;
        let base = Decimal::from_f64(0.6).unwrap_or(Decimal::ZERO);

        let (raw_buy, raw_sell, neutral) = match pattern {
            "HammerLike" | "MorningStarLike" | "BullishEngulfingLike" | "PiercingLineLike"
            | "BullishHaramiLike" | "ThreeWhiteSoldiersLike" => (base, Decimal::ZERO, false),
            "ShootingStarLike" | "EveningStarLike" | "BearishEngulfingLike"
            | "DarkCloudCoverLike" | "BearishHaramiLike" | "ThreeBlackCrowsLike"
            | "HangingManLike" => (Decimal::ZERO, base, false),
            "Doji" => (
                Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO),
                Decimal::from_f64(0.1).unwrap_or(Decimal::ZERO),
                true,
            ),
            _ => return None,
        };

        if neutral {
            return Some((raw_buy, raw_sell));
        }

        let bullish_pattern = raw_buy > Decimal::ZERO;
        let context = self.pattern_context_multiplier(bullish_pattern);
        Some((raw_buy * context, raw_sell * context))
    }

    // Reversal patterns are most credible when they fire against the prevailing short-term trend
    // (counter-trend reversal at exhaustion) and on above-average volume. This multiplier scales
    // the raw pattern weight from ~0.3x (no context support) up to ~1.6x (strong support).
    fn pattern_context_multiplier(&self, bullish_pattern: bool) -> Decimal {
        let trend = self.calculator.trend_slope(20).unwrap_or(Decimal::ZERO);
        let vol = self.calculator.volume_ratio(20).unwrap_or(Decimal::ONE);

        // Trend factor: bullish reversal favored after a downtrend (negative trend), and vice versa.
        let trend_aligned = if bullish_pattern { -trend } else { trend };
        let trend_factor = (Decimal::ONE + trend_aligned.max(Decimal::ZERO).min(Decimal::ONE))
            .min(Decimal::from(2));

        // Volume factor: 0.5x for thin volume, up to 1.5x for elevated volume, clamped.
        let vol_factor = vol
            .max(Decimal::from_f64(0.5).unwrap_or(Decimal::ONE))
            .min(Decimal::from_f64(1.5).unwrap_or(Decimal::ONE));

        (trend_factor * vol_factor)
            .min(Decimal::from_f64(1.6).unwrap_or(Decimal::ONE))
            .max(Decimal::from_f64(0.3).unwrap_or(Decimal::ZERO))
    }
    pub fn should_execute_trade(&self, signal: &TradingSignal, bot: &TradingBot) -> bool {
        match signal.recommendation.as_str() {
            "STRONG_BUY" | "BUY" => signal.confidence > bot.threshold,
            "STRONG_SELL" | "SELL" => signal.confidence > bot.threshold,
            _ => false,
        }
    }
}
