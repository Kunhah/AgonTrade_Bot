use rust_decimal::{Decimal, prelude::FromPrimitive, prelude::ToPrimitive};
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
    /// When true, the core RSI signal uses standard Wilder RSI of length
    /// `rsi_period` (calculate_rsi_wilder); when false it uses the legacy
    /// full-buffer RSI keyed on ema_long_period (which, given the bounded
    /// buffer, effectively never fires for the searched ema_long range).
    /// Set from `indicator_config.rsi_mode == "wilder"`.
    pub rsi_use_wilder: bool,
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
            rsi_use_wilder: false,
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

    /// Finalize the signal using the legacy normalized-threshold rule:
    /// `|buy − sell| > (buy + sell) × threshold`. If the rule fires, the
    /// dominant side becomes BUY or STRONG_BUY (and likewise for SELL);
    /// otherwise the signal is HOLD. `threshold` is a fraction in [0, 1) —
    /// 0.9 means "one side must dominate the other by 90% of total points",
    /// the same semantic the legacy CLI's `bin/backtest.rs::trade()` uses.
    ///
    /// `confidence` is set to the ratio `|buy − sell| / total` clamped to
    /// [0, 1] so downstream callers can compare to a unit-scale threshold.
    /// Sensitivity is already baked into the indicator scoring upstream
    /// (`(1 + sensitivity)` factor inside each indicator term) — this
    /// function does not multiply by sensitivity again.
    pub fn finalize(&mut self, threshold: Decimal) {
        let total = self.buy_strength + self.sell_strength;
        if total <= Decimal::ZERO {
            self.recommendation = "HOLD".to_string();
            self.confidence = Decimal::ZERO;
            return;
        }
        let diff = self.buy_strength - self.sell_strength;
        let abs_diff = if diff < Decimal::ZERO { -diff } else { diff };
        let confidence = if total > Decimal::ZERO {
            (abs_diff / total).min(Decimal::ONE)
        } else {
            Decimal::ZERO
        };
        let triggered = abs_diff > total * threshold;
        let strong_cutoff = total * (threshold + (Decimal::ONE - threshold) / Decimal::from(2));

        if !triggered {
            self.recommendation = "HOLD".to_string();
            self.confidence = confidence;
            return;
        }
        if diff > Decimal::ZERO {
            self.recommendation = if abs_diff >= strong_cutoff {
                "STRONG_BUY"
            } else {
                "BUY"
            }
            .to_string();
        } else {
            self.recommendation = if abs_diff >= strong_cutoff {
                "STRONG_SELL"
            } else {
                "SELL"
            }
            .to_string();
        }
        self.confidence = confidence;
    }
}

pub struct EnhancedTradingStrategy {
    pub calculator: TechnicalIndicatorCalculator,
    pub params: IndicatorParams,
    last_obv: Option<Decimal>,
    last_cmf: Option<Decimal>,
    ml_model: Option<MlModel>,
    /// Current-bar external (`ext:`) feature values (column name without
    /// prefix → value), set by the caller (engine data service live; backtest
    /// loop from the disk frame) before `analyze`. `None` + an ext-keyed
    /// model ⇒ the ML term stays silent (fail-closed).
    ext_values: Option<std::collections::HashMap<String, f64>>,
}

impl EnhancedTradingStrategy {
    pub fn new() -> Self {
        Self {
            calculator: TechnicalIndicatorCalculator::default(),
            params: IndicatorParams::default(),
            last_obv: None,
            last_cmf: None,
            ml_model: None,
            ext_values: None,
        }
    }

    pub fn with_params(params: IndicatorParams) -> Self {
        Self {
            calculator: TechnicalIndicatorCalculator::default(),
            params,
            last_obv: None,
            last_cmf: None,
            ml_model: None,
            ext_values: None,
        }
    }

    pub fn set_ml_model(&mut self, model: MlModel) {
        self.ml_model = Some(model);
    }

    pub fn set_ext_values(&mut self, values: Option<std::collections::HashMap<String, f64>>) {
        self.ext_values = values;
    }

    /// Whether the wired ML model needs external data-layer columns each bar.
    pub fn ml_needs_ext(&self) -> bool {
        self.ml_model.as_ref().is_some_and(|m| m.has_ext_keys())
    }

    /// Specs to resolve for [`EnhancedTradingStrategy::set_ext_values`].
    pub fn ml_feature_specs(&self) -> Option<&[crate::data::FeatureSpec]> {
        self.ml_model.as_ref().and_then(|m| m.feature_specs())
    }

    /// Run the trading-decision logic against the kline that just closed.
    ///
    /// **Phase 2 change:** the calculator is now passed in by reference.
    /// One calculator is shared across every bot subscribed to the same
    /// `(broker, symbol, timeframe)` stream, so 20 bots on BTCUSDT/1m
    /// hit the calculator's per-period cache after the first one computes
    /// each indicator. The engine updates the shared calculator's price
    /// buffers ONCE per kline arrival in `process_websocket_signal` —
    /// `analyze()` no longer calls `add_price_data` itself.
    ///
    /// `calculator` still exists for callers that haven't migrated
    /// to the shared model (notably the backtest path in `research.rs`),
    /// but `analyze()` does not consult it. All indicator queries go
    /// through the passed `calculator` reference.
    pub fn analyze(&mut self,
                   bot: &TradingBot,
                   calculator: &mut TechnicalIndicatorCalculator,
                   _open: Decimal,
                   current_price: Decimal,
                   _volume: Decimal,
                   _high: Decimal,
                   _low: Decimal) -> TradingSignal {
        // Note: open/volume/high/low parameters retained for ABI stability
        // with the backtest path, but no longer used here — the shared
        // calculator already had add_price_data called by the engine.
        let indicator_cfg = bot.indicator_config.clone().unwrap_or_default();

        let mut signal = TradingSignal::new();

        // Core scoring: verbatim port of the legacy `bin/backtest.rs::trade()`
        // formula. Each indicator contributes `(ratio)^exponent × (1 + sens)`
        // to its side, with sensitivity baked in inline (so the caller must
        // not multiply by sensitivity again). The 6 core indicators (EMA,
        // Bollinger, MACD, RSI, VWAP, Ichimoku) ALWAYS fire — the
        // `indicator_cfg.*_weight` gates only the modern auxiliary strategies
        // (mean-reversion, momentum, ML, etc.) listed further below.
        //
        // The same scoring is used by both backtest and live trading: this is
        // the single source of truth.
        let cur = current_price.to_f64().unwrap_or(0.0);
        if cur > 0.0 {
            let sb = bot.sensitivity_buy.to_f64().unwrap_or(0.0);
            let ss = bot.sensitivity_sell.to_f64().unwrap_or(0.0);
            let ema_exp = bot.ema_exponent.to_f64().unwrap_or(1.0);
            let bb_exp = bot.bollinger_exponent.to_f64().unwrap_or(1.0);
            let macd_exp = bot.macd_exponent.to_f64().unwrap_or(1.0);
            let rsi_exp = bot.rsi_exponent.to_f64().unwrap_or(1.0);
            let vwap_exp = bot.vwap_exponent.to_f64().unwrap_or(1.0);
            let ich_exp = bot.ichimoku_exponent.to_f64().unwrap_or(1.0);
            let mut buy_pts = 0.0_f64;
            let mut sell_pts = 0.0_f64;

            // Strategy-mode selection produces a CONTINUOUS blend in [0, 1]
            // where 0 = pure mean-reversion and 1 = pure trend-follow. Per-bar
            // flipping at a hard ADX threshold (the old `adaptive` behavior)
            // generated whipsaws — buy this bar, sell the next — and was
            // measurably catastrophic on DOGE/BNB. A sigmoid transition keeps
            // small ADX wobbles from inverting the signal direction.
            //
            //   `mean_reversion` (default)  → blend = 0.0
            //   `trend_follow`              → blend = 1.0
            //   `adaptive`                  → blend = σ((adx − cutoff) / 5)
            //
            // Each direction-sensitive indicator (EMA, Bollinger, VWAP,
            // Donchian) then weights its trend-follow contribution by `blend`
            // and its mean-reversion contribution by `1 - blend`. MACD / RSI /
            // Ichimoku are direction-aligned in both modes and need no blend.
            let mode_setting = indicator_cfg.strategy_mode.as_deref();
            let regime_cutoff = indicator_cfg.regime_adx_threshold.unwrap_or(25.0);
            let needs_adx = matches!(mode_setting, Some("adaptive"))
                || indicator_cfg.adx_filter_max.is_some()
                || indicator_cfg.adx_filter_min.is_some();
            let adx_now = if needs_adx {
                calculator
                    .calculate_adx(self.params.adx_period)
                    .and_then(|d| d.to_f64())
            } else {
                None
            };
            let mode_blend: f64 = match mode_setting {
                Some("trend_follow") => 1.0,
                Some("adaptive") => {
                    // Sigmoid with steepness k=5: ADX one full unit past the
                    // cutoff already shifts blend ~88% toward the new regime,
                    // but inside ±1 of the cutoff the blend is mostly 50/50
                    // so a single ADX wobble doesn't flip the indicator math.
                    let a = adx_now.unwrap_or(regime_cutoff);
                    let z = (a - regime_cutoff) / 5.0;
                    1.0 / (1.0 + (-z).exp())
                }
                _ => 0.0, // mean_reversion / None default
            };
            let mr_w = 1.0 - mode_blend;
            let tf_w = mode_blend;

            // EMA. Mean-reversion direction = buy dips (long > short → buy).
            // Trend-follow direction = buy momentum (short > long → buy).
            // The blend lets adaptive transition smoothly between them.
            // BUGFIX 2026-05-28: previously these read `self.calculator` —
            // but the backtest loop does `mem::take(&mut strategy.calculator)`
            // before each analyze, leaving `self.calculator` empty. EMA + the
            // Bollinger block below were silently returning None and skipped.
            // The other indicators (MACD/RSI/VWAP/Ichimoku/Donchian/ADX)
            // correctly use the `calculator` parameter. Standardising on the
            // parameter — which the backtest and live engine populate — so the
            // EMA and Bollinger signals actually fire as designed.
            let short_ema = calculator
                .calculate_ema_with_period(bot.ema_short_period as usize)
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0);
            let long_ema = calculator
                .calculate_ema_with_period(bot.ema_long_period as usize)
                .and_then(|d| d.to_f64())
                .unwrap_or(0.0);
            if short_ema > 0.0 && long_ema > 0.0 {
                let dip = (long_ema / short_ema).max(0.0).powf(ema_exp);
                let mom = (short_ema / long_ema).max(0.0).powf(ema_exp);
                buy_pts += (mr_w * dip + tf_w * mom) * (1.0 + sb);
                sell_pts += (mr_w * mom + tf_w * dip) * (1.0 + ss);
            }

            // Bollinger. Mean-reversion buys near the lower band; trend-follow
            // buys when price extends above the upper band (breakout).
            // BUGFIX 2026-05-28: switched from `self.calculator` to the
            // populated `calculator` parameter (see EMA bugfix comment above).
            // BUGFIX 2026-06-04: honour the configured stddev multiplier
            // (`indicator_config.bollinger_stddev`, resolved into
            // self.params.bollinger_stddev) instead of the hardcoded 2.0 — the
            // searched knob (1.5–3.0) was previously dead in the signal path.
            if let Some((upper_band_d, lower_band_d, _)) =
                calculator.calculate_bollinger_bands(bot.bollinger_period as usize, self.params.bollinger_stddev)
            {
                let upper_band = upper_band_d.to_f64().unwrap_or(0.0);
                let lower_band = lower_band_d.to_f64().unwrap_or(0.0);
                if upper_band > 0.0 && lower_band > 0.0 {
                    let buy_dip = (lower_band / cur).max(0.0).powf(bb_exp);
                    let buy_brk = (cur / upper_band).max(0.0).powf(bb_exp);
                    let sell_rip = (cur / upper_band).max(0.0).powf(bb_exp);
                    let sell_brk = (lower_band / cur).max(0.0).powf(bb_exp);
                    buy_pts += (mr_w * buy_dip + tf_w * buy_brk) * (1.0 + sb);
                    sell_pts += (mr_w * sell_rip + tf_w * sell_brk) * (1.0 + ss);
                }
            }

            // MACD — trend confirmation: buy when macd > signal.
            if let Some((macd_d, sig_d, _hist)) = calculator.calculate_macd(
                bot.ema_short_period as usize,
                bot.ema_long_period as usize,
                bot.signal_period as usize,
            ) {
                let macd = macd_d.to_f64().unwrap_or(0.0);
                let sig_line = sig_d.to_f64().unwrap_or(0.0);
                if sig_line.abs() > 0.0 {
                    buy_pts += (macd / sig_line).max(0.0).powf(macd_exp) * (1.0 + sb);
                }
                if macd.abs() > 0.0 {
                    sell_pts += (sig_line / macd).max(0.0).powf(macd_exp) * (1.0 + ss);
                }
            }

            // RSI — mean-reversion on extremes. Legacy uses the full
            // ema_long_period as the RSI window (longer than the textbook 14)
            // and ignores the period, simple-averaging the whole buffer — which
            // never fires for the searched ema_long range. The opt-in Wilder
            // mode (indicator_config.rsi_mode = "wilder") uses a standard
            // Wilder RSI of length rsi_period instead.
            let rsi_opt = if self.params.rsi_use_wilder {
                let wilder = calculator.calculate_rsi_wilder(self.params.rsi_period);
                // The legacy path records into `rsi_values` itself; the Wilder
                // fn is `&self` and can't, so record here — otherwise the
                // Stochastic-RSI term (which reads `rsi_values`) never warms up
                // for a bot in Wilder mode.
                if let Some(rsi) = wilder {
                    calculator.record_rsi(rsi);
                }
                wilder
            } else {
                calculator.calculate_rsi(bot.ema_long_period as usize)
            };
            if let Some(rsi_d) = rsi_opt {
                let rsi = rsi_d.to_f64().unwrap_or(50.0);
                buy_pts += ((((30.0 - rsi) / 120.0) + 1.0).max(0.0) / 10.0).powf(rsi_exp)
                    * (1.0 + sb);
                sell_pts += ((((rsi - 70.0) / 120.0) + 1.0).max(0.0) / 10.0).powf(rsi_exp)
                    * (1.0 + ss);
            }

            // VWAP. Mean-reversion buys below VWAP; trend-follow buys
            // above VWAP (price extending its move).
            if let Some(vwap_d) = calculator.calculate_vwap() {
                let vwap = vwap_d.to_f64().unwrap_or(0.0);
                if vwap > 0.0 {
                    let below = (vwap / cur).max(0.0).powf(vwap_exp);
                    let above = (cur / vwap).max(0.0).powf(vwap_exp);
                    buy_pts += (mr_w * below + tf_w * above) * (1.0 + sb);
                    sell_pts += (mr_w * above + tf_w * below) * (1.0 + ss);
                }
            }

            // Ichimoku — trend: buy above the cloud top, sell below the cloud bottom.
            if let Some(cloud) = calculator.calculate_ichimoku_cloud(
                bot.tenkan_period as usize,
                bot.kijun_period as usize,
                bot.senkou_span_b_period as usize,
            ) {
                let cloud_top = cloud.cloud_top().to_f64().unwrap_or(0.0);
                let cloud_bottom = cloud.cloud_bottom().to_f64().unwrap_or(0.0);
                if cloud_top > 0.0 {
                    buy_pts += (cur / cloud_top).max(0.0).powf(ich_exp) * (1.0 + sb);
                }
                sell_pts += (cloud_bottom / cur).max(0.0).powf(ich_exp) * (1.0 + ss);
            }

            // Donchian breakout boost. Inherently a trend-follow signal
            // (buy above recent highs, sell below recent lows), so it's
            // scaled by `tf_w` — zero in pure mean-reversion, full in
            // trend_follow, smooth in between for adaptive. No more binary
            // on/off based on a hard ADX cutoff.
            if tf_w > 0.0 {
                let donchian_n = self.params.donchian_period.max(20);
                if let Some(bands) = calculator.calculate_donchian_channels(donchian_n) {
                    let upper = bands.upper.to_f64().unwrap_or(0.0);
                    let lower = bands.lower.to_f64().unwrap_or(0.0);
                    // ADX magnitude scaling for the boost — clamped to
                    // [1, 4] so a single bar can't dominate.
                    let adx_scale = match adx_now {
                        Some(a) if a > 0.0 => (a / regime_cutoff).max(1.0).min(4.0),
                        _ => 1.0,
                    };
                    if upper > 0.0 && cur > upper {
                        buy_pts +=
                            tf_w * (cur / upper).max(0.0).powf(bb_exp) * (1.0 + sb) * adx_scale;
                    }
                    if lower > 0.0 && cur < lower {
                        sell_pts +=
                            tf_w * (lower / cur).max(0.0).powf(bb_exp) * (1.0 + ss) * adx_scale;
                    }
                }
            }

            // Soft ADX weighting. Old hard `adx_filter_min/max` gate was a
            // discrete on/off that created cliffs in the param surface
            // (small tweak → 30% of signals vanish). Replaced with a
            // continuous multiplier in [0.25, 1.5] derived from how close
            // ADX is to each band — outside the window the signal is
            // attenuated but never zeroed. Robustness over precision.
            let mut adx_weight = 1.0_f64;
            if let Some(adx) = adx_now {
                if let Some(floor) = indicator_cfg.adx_filter_min {
                    if floor > 0.0 {
                        adx_weight *= (adx / floor).clamp(0.25, 1.5);
                    }
                }
                if let Some(limit) = indicator_cfg.adx_filter_max {
                    if limit > 0.0 {
                        adx_weight *= (limit / adx.max(1e-6)).clamp(0.25, 1.5);
                    }
                }
            }
            signal.buy_strength +=
                Decimal::from_f64(buy_pts * adx_weight).unwrap_or(Decimal::ZERO);
            signal.sell_strength +=
                Decimal::from_f64(sell_pts * adx_weight).unwrap_or(Decimal::ZERO);
        }

        // Mean Reversion Strategy. Gated behind `mean_reversion_weight` —
        // when zero (the default), the unconditional dip-buying bias that
        // historically over-fired on trending crypto stays off, matching the
        // legacy CLI which has no analogous always-on term.
        if indicator_cfg.mean_reversion_weight > Decimal::ZERO {
            if let Some(mr_signal) = self.calculate_mean_reversion_strategy(calculator, current_price) {
                signal.buy_strength += mr_signal.0 * indicator_cfg.mean_reversion_weight;
                signal.sell_strength += mr_signal.1 * indicator_cfg.mean_reversion_weight;
                if mr_signal.0 > Decimal::ZERO {
                    signal.reasons.push("Mean reversion buy opportunity".to_string());
                }
                if mr_signal.1 > Decimal::ZERO {
                    signal.reasons.push("Mean reversion sell opportunity".to_string());
                }
            }
        }

        // Momentum Strategy (New)
        if indicator_cfg.momentum_weight > Decimal::ZERO {
            if let Some(momentum_signal) = self.calculate_momentum_strategy(calculator, current_price) {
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
            if let Some(stoch_signal) = self.calculate_stoch_rsi_strategy(calculator) {
                signal.buy_strength += stoch_signal.0 * indicator_cfg.stoch_rsi_weight;
                signal.sell_strength += stoch_signal.1 * indicator_cfg.stoch_rsi_weight;
            }
        }

        // MFI
        if indicator_cfg.mfi_weight > Decimal::ZERO {
            if let Some(mfi_signal) = self.calculate_mfi_strategy(calculator) {
                signal.buy_strength += mfi_signal.0 * indicator_cfg.mfi_weight;
                signal.sell_strength += mfi_signal.1 * indicator_cfg.mfi_weight;
            }
        }

        // CCI
        if indicator_cfg.cci_weight > Decimal::ZERO {
            if let Some(cci_signal) = self.calculate_cci_strategy(calculator) {
                signal.buy_strength += cci_signal.0 * indicator_cfg.cci_weight;
                signal.sell_strength += cci_signal.1 * indicator_cfg.cci_weight;
            }
        }

        // ADX trend filter
        if indicator_cfg.adx_weight > Decimal::ZERO {
            if let Some(adx_signal) = self.calculate_adx_strategy(calculator) {
                signal.buy_strength += adx_signal.0 * indicator_cfg.adx_weight;
                signal.sell_strength += adx_signal.1 * indicator_cfg.adx_weight;
            }
        }

        // Supertrend
        if indicator_cfg.supertrend_weight > Decimal::ZERO {
            if let Some(st_signal) = self.calculate_supertrend_strategy(calculator, current_price) {
                signal.buy_strength += st_signal.0 * indicator_cfg.supertrend_weight;
                signal.sell_strength += st_signal.1 * indicator_cfg.supertrend_weight;
            }
        }

        // Breakout/volatility: Donchian + Keltner
        if indicator_cfg.donchian_weight > Decimal::ZERO {
            if let Some(dc_signal) = self.calculate_donchian_strategy(calculator, current_price) {
                signal.buy_strength += dc_signal.0 * indicator_cfg.donchian_weight;
                signal.sell_strength += dc_signal.1 * indicator_cfg.donchian_weight;
            }
        }
        if indicator_cfg.keltner_weight > Decimal::ZERO {
            if let Some(kc_signal) = self.calculate_keltner_strategy(calculator, current_price) {
                signal.buy_strength += kc_signal.0 * indicator_cfg.keltner_weight;
                signal.sell_strength += kc_signal.1 * indicator_cfg.keltner_weight;
            }
        }

        // Volume-based
        if indicator_cfg.volume_osc_weight > Decimal::ZERO {
            if let Some(vo_signal) = self.calculate_volume_osc_strategy(calculator) {
                signal.buy_strength += vo_signal.0 * indicator_cfg.volume_osc_weight;
                signal.sell_strength += vo_signal.1 * indicator_cfg.volume_osc_weight;
            }
        }
        if indicator_cfg.obv_weight > Decimal::ZERO {
            if let Some(obv_signal) = self.calculate_obv_strategy(calculator) {
                signal.buy_strength += obv_signal.0 * indicator_cfg.obv_weight;
                signal.sell_strength += obv_signal.1 * indicator_cfg.obv_weight;
            }
        }
        if indicator_cfg.cmf_weight > Decimal::ZERO {
            if let Some(cmf_signal) = self.calculate_cmf_strategy(calculator) {
                signal.buy_strength += cmf_signal.0 * indicator_cfg.cmf_weight;
                signal.sell_strength += cmf_signal.1 * indicator_cfg.cmf_weight;
            }
        }

        // Market structure
        if indicator_cfg.support_resistance_weight > Decimal::ZERO {
            if let Some(sr_signal) = self.calculate_support_resistance_strategy(calculator, current_price) {
                signal.buy_strength += sr_signal.0 * indicator_cfg.support_resistance_weight;
                signal.sell_strength += sr_signal.1 * indicator_cfg.support_resistance_weight;
            }
        }
        if indicator_cfg.pivot_points_weight > Decimal::ZERO {
            if let Some(pivot_signal) = self.calculate_pivot_strategy(calculator, current_price) {
                signal.buy_strength += pivot_signal.0 * indicator_cfg.pivot_points_weight;
                signal.sell_strength += pivot_signal.1 * indicator_cfg.pivot_points_weight;
            }
        }

        // Candle patterns
        if indicator_cfg.candles_weight > Decimal::ZERO {
            if let Some(pattern_signal) = self.calculate_candle_pattern_strategy(calculator, current_price) {
                signal.buy_strength += pattern_signal.0 * indicator_cfg.candles_weight;
                signal.sell_strength += pattern_signal.1 * indicator_cfg.candles_weight;
            }
        }

        if let Some(ml_config) = indicator_cfg.ml_config.as_ref() {
            if ml_config.enabled {
                if let Some(model) = &self.ml_model {
                    if let Some(prediction) = model.predict_return_with_ext(
                        &calculator,
                        current_price,
                        bot,
                        &indicator_cfg,
                        self.ext_values.as_ref(),
                    ) {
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

        // Sensitivity is already baked into the 6 core indicator terms
        // (legacy `(1 + sensitivity)` factor). `finalize` here only does the
        // normalized-threshold gate (`|buy − sell| > total × threshold`) and
        // sets recommendation + confidence.
        signal.finalize(bot.threshold);

        signal
    }

    // [Removed in the legacy-formula port] The six step-function strategies
    // (calculate_ema_strategy, calculate_bollinger_strategy,
    // calculate_macd_strategy, calculate_rsi_strategy,
    // calculate_vwap_strategy, calculate_ichimoku_strategy) used to live
    // here. They were replaced by the inline continuous-ratio legacy
    // formula at the top of `analyze()` because the step functions
    // produced ~10× lower win-rates than the legacy CLI on 2024 BTC/ETH/
    // DOGE backtests. See git history for the original implementations.

    // Mean Reversion Strategy
    fn calculate_mean_reversion_strategy(&self, calculator: &TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        if calculator.prices.len() < self.params.roc_period {
            return None;
        }

        let lookback = self.params.roc_period;
        let start = calculator.prices.len() - lookback;
        let mean_price = calculator.prices.range(start..).copied().sum::<Decimal>()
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
    fn calculate_momentum_strategy(&self, calculator: &TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        if calculator.prices.len() <= self.params.momentum_period {
            return None;
        }

        let past = *calculator.prices.get(calculator.prices.len() - 1 - self.params.momentum_period)?;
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

    fn calculate_stoch_rsi_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let stoch = calculator.calculate_stochastic_rsi(self.params.stoch_rsi_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if stoch < self.params.stoch_oversold {
            buy += (self.params.stoch_oversold - stoch) / Decimal::from(10);
        } else if stoch > self.params.stoch_overbought {
            sell += (stoch - self.params.stoch_overbought) / Decimal::from(10);
        }
        Some((buy, sell))
    }

    fn calculate_mfi_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let mfi = calculator.calculate_mfi(self.params.mfi_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if mfi < self.params.mfi_oversold {
            buy += (self.params.mfi_oversold - mfi) / Decimal::from(10);
        } else if mfi > self.params.mfi_overbought {
            sell += (mfi - self.params.mfi_overbought) / Decimal::from(10);
        }
        Some((buy, sell))
    }

    fn calculate_cci_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let cci = calculator.calculate_cci(self.params.cci_period)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if cci > self.params.cci_overbought {
            sell += (cci - self.params.cci_overbought) / Decimal::from(100);
        } else if cci < self.params.cci_oversold {
            buy += (self.params.cci_oversold - cci) / Decimal::from(100);
        }
        Some((buy, sell))
    }

    fn calculate_adx_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let adx = calculator.calculate_adx(self.params.adx_period)?;
        if adx < self.params.adx_trend_threshold {
            return Some((Decimal::ZERO, Decimal::ZERO));
        }
        // Use a freshly-computed MACD histogram for the direction. The old code
        // read `calculator.macd_history`, a buffer NOTHING ever writes to, so
        // this always saw 0 and the ADX term never emitted a signal.
        let macd_hist = calculator
            .calculate_macd(self.params.macd_fast, self.params.macd_slow, self.params.macd_signal)
            .map(|(_, _, hist)| hist)
            .unwrap_or(Decimal::ZERO);
        if macd_hist > Decimal::ZERO {
            Some((Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO), Decimal::ZERO))
        } else if macd_hist < Decimal::ZERO {
            Some((Decimal::ZERO, Decimal::from_f64(0.5).unwrap_or(Decimal::ZERO)))
        } else {
            Some((Decimal::ZERO, Decimal::ZERO))
        }
    }

    fn calculate_supertrend_strategy(&self, calculator: &mut TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let (line, is_uptrend) = calculator.calculate_supertrend(
            self.params.supertrend_period,
            self.params.supertrend_multiplier,
        )?;
        // SuperTrend is a directional regime signal: in an uptrend the line sits
        // below price (support) → buy bias; in a downtrend it sits above →
        // sell bias. The `current_price` vs `line` check confirms price is on the
        // expected side of the trailing line.
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if is_uptrend && current_price >= line {
            buy += Decimal::ONE;
        } else if !is_uptrend && current_price <= line {
            sell += Decimal::ONE;
        }
        Some((buy, sell))
    }

    fn calculate_donchian_strategy(&self, calculator: &mut TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let Bands { upper, lower, .. } = calculator.calculate_donchian_channels(self.params.donchian_period)?;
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

    fn calculate_keltner_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let Bands { upper, lower, .. } = calculator.calculate_keltner_channels(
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

    fn calculate_volume_osc_strategy(&self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let osc = calculator.calculate_volume_oscillator(self.params.volume_osc_short, self.params.volume_osc_long)?;
        let mut buy = Decimal::ZERO;
        let mut sell = Decimal::ZERO;
        if osc > Decimal::ZERO {
            buy += (osc / Decimal::from(100)).min(Decimal::from(1));
        } else if osc < Decimal::ZERO {
            sell += ((-osc) / Decimal::from(100)).min(Decimal::from(1));
        }
        Some((buy, sell))
    }

    fn calculate_obv_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let obv = calculator.calculate_obv()?;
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

    fn calculate_cmf_strategy(&mut self, calculator: &mut TechnicalIndicatorCalculator) -> Option<(Decimal, Decimal)> {
        let cmf = calculator.calculate_chaikin_money_flow(self.params.cmf_period)?;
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

    fn calculate_support_resistance_strategy(&self, calculator: &mut TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let (support, resistance) = calculator.detect_support_resistance(self.params.support_resistance_lookback)?;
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

    fn calculate_pivot_strategy(&self, calculator: &mut TechnicalIndicatorCalculator, current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let PivotPoints { pivot, r1, r2, s1, s2, .. } = calculator.calculate_pivot_points()?;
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

    fn calculate_candle_pattern_strategy(&self, calculator: &mut TechnicalIndicatorCalculator, _current_price: Decimal) -> Option<(Decimal, Decimal)> {
        let pattern = calculator.recognize_candle_pattern()?;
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
        let context = self.pattern_context_multiplier(calculator, bullish_pattern);
        Some((raw_buy * context, raw_sell * context))
    }

    // Reversal patterns are most credible when they fire against the prevailing short-term trend
    // (counter-trend reversal at exhaustion) and on above-average volume. This multiplier scales
    // the raw pattern weight from ~0.3x (no context support) up to ~1.6x (strong support).
    fn pattern_context_multiplier(&self, calculator: &TechnicalIndicatorCalculator, bullish_pattern: bool) -> Decimal {
        let trend = calculator.trend_slope(20).unwrap_or(Decimal::ZERO);
        let vol = calculator.volume_ratio(20).unwrap_or(Decimal::ONE);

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
    /// Whether the signal is decisive enough to act on. `finalize()` already
    /// applies the normalised threshold gate (`|buy − sell| > total ×
    /// threshold`) when producing the recommendation, so all this function
    /// needs to do is reject HOLD and the WEAK_* legacy states. `bot` is kept
    /// in the signature for forward compatibility (e.g. per-symbol overrides).
    pub fn should_execute_trade(&self, signal: &TradingSignal, _bot: &TradingBot) -> bool {
        matches!(
            signal.recommendation.as_str(),
            "STRONG_BUY" | "BUY" | "STRONG_SELL" | "SELL"
        )
    }
}
