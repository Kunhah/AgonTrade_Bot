use std::path::Path;
use std::str::FromStr;

use anyhow::{anyhow, Result};
use rand::seq::SliceRandom;
use rand::rng;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use crate::models::{IndicatorConfig, MlConfig, TradingBot};
use crate::research::{HistoricalDataConfig, load_klines_from_csv};
use crate::trading::indicators::TechnicalIndicatorCalculator;

#[derive(Debug, Clone)]
pub struct MlModel {
    weights: Vec<f64>,
    bias: f64,
    feature_means: Vec<f64>,
    feature_stds: Vec<f64>,
    feature_keys: Vec<String>,
    prediction_threshold: f64,
}

impl MlModel {
    pub fn predict_return(
        &self,
        calculator: &TechnicalIndicatorCalculator,
        current_price: Decimal,
        bot: &TradingBot,
        indicator_cfg: &IndicatorConfig,
    ) -> Option<f64> {
        let mut calc = calculator.clone();
        let features = extract_features(&mut calc, current_price, bot, indicator_cfg, &self.feature_keys)?;
        if features.len() != self.feature_means.len() {
            return None;
        }
        let normalized: Vec<f64> = features
            .iter()
            .enumerate()
            .map(|(idx, value)| (value - self.feature_means[idx]) / self.feature_stds[idx])
            .collect();
        Some(dot(&self.weights, &normalized) + self.bias)
    }

    pub fn prediction_threshold(&self) -> f64 {
        self.prediction_threshold
    }

    pub fn predict_signal(
        &self,
        calculator: &TechnicalIndicatorCalculator,
        current_price: Decimal,
        bot: &TradingBot,
        indicator_cfg: &IndicatorConfig,
    ) -> Option<i32> {
        let prediction = self.predict_return(calculator, current_price, bot, indicator_cfg)?;
        if prediction > self.prediction_threshold {
            Some(1)
        } else if prediction < -self.prediction_threshold {
            Some(-1)
        } else {
            Some(0)
        }
    }

    pub fn to_snapshot(&self) -> MlModelSnapshot {
        MlModelSnapshot {
            weights: self.weights.clone(),
            bias: self.bias,
            feature_means: self.feature_means.clone(),
            feature_stds: self.feature_stds.clone(),
            feature_keys: self.feature_keys.clone(),
            prediction_threshold: self.prediction_threshold,
        }
    }

    pub fn from_snapshot(snapshot: MlModelSnapshot) -> Self {
        Self {
            weights: snapshot.weights,
            bias: snapshot.bias,
            feature_means: snapshot.feature_means,
            feature_stds: snapshot.feature_stds,
            feature_keys: snapshot.feature_keys,
            prediction_threshold: snapshot.prediction_threshold,
        }
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MlCandleInput {
    #[serde(default)]
    open: Decimal,
    close: Decimal,
    high: Decimal,
    low: Decimal,
    volume: Decimal,
}

impl MlCandleInput {
    pub fn close(&self) -> Decimal {
        self.close
    }
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MlModelSnapshot {
    pub weights: Vec<f64>,
    pub bias: f64,
    pub feature_means: Vec<f64>,
    pub feature_stds: Vec<f64>,
    pub feature_keys: Vec<String>,
    pub prediction_threshold: f64,
}

#[derive(Debug, Clone)]
struct MlIndicatorParams {
    bollinger_stddev: f64,
    macd_fast: usize,
    macd_slow: usize,
    macd_signal: usize,
    rsi_period: usize,
    momentum_period: usize,
    roc_period: usize,
    adx_period: usize,
    atr_period: usize,
    volume_osc_short: usize,
    volume_osc_long: usize,
    cmf_period: usize,
}

pub fn train_model_for_bot(
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    ml_config: &MlConfig,
) -> Result<MlModel> {
    if !ml_config.enabled {
        return Err(anyhow!("ML config is disabled"));
    }

    let feature_keys = effective_feature_keys(ml_config);
    validate_feature_keys(&feature_keys)?;

    let timeframe = ml_config
        .data_timeframe
        .as_deref()
        .unwrap_or(&bot.timeframe);
    let data_dir = ml_config
        .data_dir
        .as_deref()
        .unwrap_or("past_data");
    let horizon = ml_config.horizon.unwrap_or(1);
    let min_samples = ml_config.min_samples.unwrap_or(200);
    let epochs = ml_config.epochs.unwrap_or(200);
    let learning_rate = ml_config.learning_rate.unwrap_or(0.01);
    let batch_size = ml_config.batch_size.unwrap_or(64);
    let l2_regularization = ml_config.l2_regularization.unwrap_or(0.0001);
    let validation_split = ml_config.validation_split.unwrap_or(0.2);
    let early_stop_patience = ml_config.early_stop_patience.unwrap_or(12);
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let prediction_threshold = ml_config
        .prediction_threshold
        .and_then(|value| value.to_f64())
        .unwrap_or(0.002);

    let candles = load_candles(data_dir, timeframe, &bot.symbol)?;
    if candles.len() <= horizon {
        return Err(anyhow!("Not enough past data to train ML model"));
    }

    let mut calculator = TechnicalIndicatorCalculator::default();
    let mut features: Vec<Vec<f64>> = Vec::new();
    let mut labels: Vec<f64> = Vec::new();

    for idx in 0..candles.len() - horizon {
        let candle = &candles[idx];
        calculator.add_price_data(candle.open, candle.close, candle.volume, candle.high, candle.low);

        let future = &candles[idx + horizon];
        let label = future_return(candle.close, future.close, label_clip);
        let sample = extract_features(&mut calculator, candle.close, bot, indicator_cfg, &feature_keys);

        if let (Some(label), Some(sample)) = (label, sample) {
            features.push(sample);
            labels.push(label);
        }
    }

    if features.len() < min_samples {
        return Err(anyhow!(
            "Insufficient ML samples (got {}, need {})",
            features.len(),
            min_samples
        ));
    }

    let (normalized, feature_means, feature_stds) = normalize_features(&features);
    let (weights, bias) = train_linear_regression_adam(
        &normalized,
        &labels,
        epochs,
        learning_rate,
        l2_regularization,
        batch_size,
        validation_split,
        early_stop_patience,
    );

    Ok(MlModel {
        weights,
        bias,
        feature_means,
        feature_stds,
        feature_keys,
        prediction_threshold,
    })
}

fn effective_feature_keys(ml_config: &MlConfig) -> Vec<String> {
    if ml_config.feature_keys.is_empty() {
        default_feature_keys()
    } else {
        ml_config.feature_keys.clone()
    }
}

fn default_feature_keys() -> Vec<String> {
    ml_default_feature_keys()
        .into_iter()
        .map(str::to_string)
        .collect()
}

fn validate_feature_keys(feature_keys: &[String]) -> Result<()> {
    let supported = supported_feature_keys();
    let mut unknown = Vec::new();
    for key in feature_keys {
        if !supported.contains(&key.as_str()) {
            unknown.push(key.clone());
        }
    }
    if unknown.is_empty() {
        Ok(())
    } else {
        Err(anyhow!("Unsupported ML feature keys: {}", unknown.join(", ")))
    }
}

fn supported_feature_keys() -> Vec<&'static str> {
    ml_supported_feature_keys()
}

pub fn ml_default_feature_keys() -> Vec<&'static str> {
    vec![
        "ema_short",
        "ema_long",
        "rsi",
        "macd_hist",
        "bollinger_pct",
        "vwap",
    ]
}

pub fn ml_supported_feature_keys() -> Vec<&'static str> {
    vec![
        "price",
        "return",
        "volume",
        "ema_short",
        "ema_long",
        "rsi",
        "macd_line",
        "macd_signal",
        "macd_hist",
        "bollinger_pct",
        "vwap",
        "atr",
        "momentum",
        "roc",
        "obv",
        "cmf",
        "adx",
        "volume_osc",
    ]
}

fn indicator_params(cfg: &IndicatorConfig) -> MlIndicatorParams {
    MlIndicatorParams {
        bollinger_stddev: cfg.bollinger_stddev.unwrap_or(2.0),
        macd_fast: cfg.macd_fast.unwrap_or(12),
        macd_slow: cfg.macd_slow.unwrap_or(26),
        macd_signal: cfg.macd_signal.unwrap_or(9),
        rsi_period: cfg.rsi_period.unwrap_or(14),
        momentum_period: cfg.momentum_period.unwrap_or(10),
        roc_period: cfg.roc_period.unwrap_or(10),
        adx_period: cfg.adx_period.unwrap_or(14),
        atr_period: cfg.atr_period.unwrap_or(14),
        volume_osc_short: cfg.volume_osc_short.unwrap_or(5),
        volume_osc_long: cfg.volume_osc_long.unwrap_or(14),
        cmf_period: cfg.cmf_period.unwrap_or(20),
    }
}

pub fn build_calculator_from_candles(candles: &[MlCandleInput]) -> TechnicalIndicatorCalculator {
    let mut calculator = TechnicalIndicatorCalculator::default();
    for candle in candles {
        calculator.add_price_data(candle.open, candle.close, candle.volume, candle.high, candle.low);
    }
    calculator
}

pub fn load_historical_candles(
    data_dir: &str,
    timeframe: &str,
    symbol: &str,
) -> Result<Vec<MlCandleInput>> {
    load_candles(data_dir, timeframe, symbol)
}

pub fn predict_with_model(
    model: &MlModel,
    calculator: &TechnicalIndicatorCalculator,
    current_candle: &MlCandleInput,
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
) -> Option<f64> {
    let mut calc = calculator.clone();
    calc.add_price_data(
        current_candle.open,
        current_candle.close,
        current_candle.volume,
        current_candle.high,
        current_candle.low,
    );
    model.predict_return(&calc, current_candle.close, bot, indicator_cfg)
}

fn extract_features(
    calculator: &mut TechnicalIndicatorCalculator,
    current_price: Decimal,
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
) -> Option<Vec<f64>> {
    let params = indicator_params(indicator_cfg);
    let macd_values = if feature_keys.iter().any(|key| key.starts_with("macd_")) {
        calculator.calculate_macd(params.macd_fast, params.macd_slow, params.macd_signal)
    } else {
        None
    };
    let mut features = Vec::with_capacity(feature_keys.len());

    for key in feature_keys {
        let value = match key.as_str() {
            "price" => Some(current_price),
            "return" => recent_return(calculator),
            "volume" => calculator.volumes.back().copied(),
            "ema_short" => calculator.calculate_ema_with_period(bot.ema_short_period as usize),
            "ema_long" => calculator.calculate_ema_with_period(bot.ema_long_period as usize),
            "rsi" => calculator.calculate_rsi(params.rsi_period),
            "macd_line" => macd_values.map(|(line, _, _)| line),
            "macd_signal" => macd_values.map(|(_, signal, _)| signal),
            "macd_hist" => macd_values.map(|(_, _, hist)| hist),
            "bollinger_pct" => {
                let (upper, lower, _) =
                    calculator.calculate_bollinger_bands(bot.bollinger_period as usize, params.bollinger_stddev)?;
                let range = upper - lower;
                if range == Decimal::ZERO {
                    None
                } else {
                    Some((current_price - lower) / range * Decimal::from(100))
                }
            }
            "vwap" => calculator.calculate_vwap(),
            "atr" => calculator.calculate_atr(params.atr_period),
            "momentum" => calculator.calculate_momentum(params.momentum_period),
            "roc" => calculator.calculate_roc(params.roc_period),
            "obv" => calculator.calculate_obv(),
            "cmf" => calculator.calculate_chaikin_money_flow(params.cmf_period),
            "adx" => calculator.calculate_adx(params.adx_period),
            "volume_osc" => calculator.calculate_volume_oscillator(
                params.volume_osc_short,
                params.volume_osc_long,
            ),
            _ => None,
        };

        let value = value.and_then(|v| v.to_f64());
        let value = value?;
        if value.is_finite() {
            features.push(value);
        } else {
            return None;
        }
    }

    if features.len() == feature_keys.len() {
        Some(features)
    } else {
        None
    }
}

fn recent_return(calculator: &TechnicalIndicatorCalculator) -> Option<Decimal> {
    if calculator.prices.len() < 2 {
        return None;
    }
    let current = *calculator.prices.back()?;
    let prev = *calculator.prices.get(calculator.prices.len() - 2)?;
    if prev == Decimal::ZERO {
        None
    } else {
        Some((current - prev) / prev * Decimal::from(100))
    }
}

fn future_return(current: Decimal, future: Decimal, label_clip: f64) -> Option<f64> {
    let current = current.to_f64()?;
    let future = future.to_f64()?;
    if current == 0.0 {
        None
    } else {
        let raw = (future - current) / current;
        let clip = label_clip.abs();
        let clipped = if clip > 0.0 {
            raw.max(-clip).min(clip)
        } else {
            raw
        };
        Some(clipped)
    }
}

fn normalize_features(features: &[Vec<f64>]) -> (Vec<Vec<f64>>, Vec<f64>, Vec<f64>) {
    let feature_count = features.first().map(|f| f.len()).unwrap_or(0);
    let mut means = vec![0.0; feature_count];
    let mut stds = vec![0.0; feature_count];

    for sample in features {
        for (idx, value) in sample.iter().enumerate() {
            means[idx] += value;
        }
    }
    let sample_count = features.len() as f64;
    for mean in &mut means {
        *mean /= sample_count;
    }
    for sample in features {
        for (idx, value) in sample.iter().enumerate() {
            let diff = value - means[idx];
            stds[idx] += diff * diff;
        }
    }
    for std in &mut stds {
        *std = (*std / sample_count).sqrt();
        if *std == 0.0 {
            *std = 1.0;
        }
    }

    let normalized = features
        .iter()
        .map(|sample| {
            sample
                .iter()
                .enumerate()
                .map(|(idx, value)| (value - means[idx]) / stds[idx])
                .collect()
        })
        .collect();

    (normalized, means, stds)
}

fn train_linear_regression_adam(
    features: &[Vec<f64>],
    labels: &[f64],
    epochs: usize,
    learning_rate: f64,
    l2_regularization: f64,
    batch_size: usize,
    validation_split: f64,
    early_stop_patience: usize,
) -> (Vec<f64>, f64) {
    let feature_count = features.first().map(|f| f.len()).unwrap_or(0);
    let mut weights = vec![0.0; feature_count];
    let mut bias = 0.0;

    let total_samples = features.len();
    let validation_split = validation_split.clamp(0.0, 0.5);
    let val_len = if total_samples > 20 {
        ((total_samples as f64) * validation_split).round() as usize
    } else {
        0
    };
    let train_len = total_samples.saturating_sub(val_len).max(1);
    let mut train_indices: Vec<usize> = (0..train_len).collect();
    let val_indices: Vec<usize> = if val_len == 0 {
        Vec::new()
    } else {
        (train_len..total_samples).collect()
    };

    let mut m_w = vec![0.0; feature_count];
    let mut v_w = vec![0.0; feature_count];
    let mut m_b = 0.0;
    let mut v_b = 0.0;
    let beta1 = 0.9;
    let beta2 = 0.999;
    let eps = 1e-8;

    let mut best_weights = weights.clone();
    let mut best_bias = bias;
    let mut best_loss = f64::INFINITY;
    let mut epochs_without_improve = 0;

    for epoch in 1..=epochs {
        let mut rng = rng();
        train_indices.shuffle(&mut rng);

        for batch in train_indices.chunks(batch_size.max(1)) {
            let mut grad_w = vec![0.0; feature_count];
            let mut grad_b = 0.0;
            for &idx in batch {
                let sample = &features[idx];
                let label = labels[idx];
                let prediction = dot(&weights, sample) + bias;
                let error = prediction - label;
                for (j, value) in sample.iter().enumerate() {
                    grad_w[j] += error * value;
                }
                grad_b += error;
            }
            let batch_len = batch.len().max(1) as f64;
            for j in 0..feature_count {
                grad_w[j] = (grad_w[j] / batch_len) + l2_regularization * weights[j];
            }
            grad_b /= batch_len;

            let t = epoch as f64;
            for j in 0..feature_count {
                m_w[j] = beta1 * m_w[j] + (1.0 - beta1) * grad_w[j];
                v_w[j] = beta2 * v_w[j] + (1.0 - beta2) * grad_w[j] * grad_w[j];
                let m_hat = m_w[j] / (1.0 - beta1.powf(t));
                let v_hat = v_w[j] / (1.0 - beta2.powf(t));
                weights[j] -= learning_rate * m_hat / (v_hat.sqrt() + eps);
            }
            m_b = beta1 * m_b + (1.0 - beta1) * grad_b;
            v_b = beta2 * v_b + (1.0 - beta2) * grad_b * grad_b;
            let m_hat_b = m_b / (1.0 - beta1.powf(t));
            let v_hat_b = v_b / (1.0 - beta2.powf(t));
            bias -= learning_rate * m_hat_b / (v_hat_b.sqrt() + eps);
        }

        let val_loss = if val_indices.is_empty() {
            mse_loss(features, labels, &weights, bias, l2_regularization)
        } else {
            mse_loss_subset(features, labels, &val_indices, &weights, bias, l2_regularization)
        };

        if val_loss + 1e-9 < best_loss {
            best_loss = val_loss;
            best_weights.clone_from(&weights);
            best_bias = bias;
            epochs_without_improve = 0;
        } else {
            epochs_without_improve += 1;
            if epochs_without_improve >= early_stop_patience {
                break;
            }
        }
    }

    (best_weights, best_bias)
}

fn dot(weights: &[f64], features: &[f64]) -> f64 {
    weights
        .iter()
        .zip(features.iter())
        .map(|(w, x)| w * x)
        .sum()
}

fn mse_loss(
    features: &[Vec<f64>],
    labels: &[f64],
    weights: &[f64],
    bias: f64,
    l2_regularization: f64,
) -> f64 {
    let mut loss = 0.0;
    for (sample, label) in features.iter().zip(labels.iter()) {
        let prediction = dot(weights, sample) + bias;
        let error = prediction - label;
        loss += error * error;
    }
    let data_len = features.len().max(1) as f64;
    let l2 = weights.iter().map(|w| w * w).sum::<f64>() * l2_regularization;
    loss / data_len + l2
}

fn mse_loss_subset(
    features: &[Vec<f64>],
    labels: &[f64],
    indices: &[usize],
    weights: &[f64],
    bias: f64,
    l2_regularization: f64,
) -> f64 {
    let mut loss = 0.0;
    for &idx in indices {
        let sample = &features[idx];
        let label = labels[idx];
        let prediction = dot(weights, sample) + bias;
        let error = prediction - label;
        loss += error * error;
    }
    let data_len = indices.len().max(1) as f64;
    let l2 = weights.iter().map(|w| w * w).sum::<f64>() * l2_regularization;
    loss / data_len + l2
}

fn load_candles(data_dir: &str, timeframe: &str, symbol: &str) -> Result<Vec<MlCandleInput>> {
    let direct_dir = Path::new(data_dir).join(symbol).join(timeframe);
    let base_timeframe = if direct_dir.exists() {
        timeframe.to_string()
    } else if is_supported_multiple_of_five_minutes(timeframe) {
        let fallback_dir = Path::new(data_dir).join(symbol).join("5m");
        if fallback_dir.exists() {
            "5m".to_string()
        } else {
            timeframe.to_string()
        }
    } else {
        timeframe.to_string()
    };

    let klines = load_klines_from_csv(HistoricalDataConfig {
        data_dir,
        timeframe,
        symbol,
        data_timeframe: Some(&base_timeframe),
        csv: None,
    })?;

    let candles: Vec<MlCandleInput> = klines
        .into_iter()
        .map(|kline| MlCandleInput {
            open: kline.open,
            close: kline.close,
            high: kline.high,
            low: kline.low,
            volume: kline.volume,
        })
        .collect();

    if candles.is_empty() {
        Err(anyhow!("Past data was empty for {}", symbol))
    } else {
        Ok(candles)
    }
}

fn is_supported_multiple_of_five_minutes(timeframe: &str) -> bool {
    let trimmed = timeframe.trim();
    if trimmed.is_empty() {
        return false;
    }
    let (count, unit) = trimmed.split_at(trimmed.len().saturating_sub(1));
    let value = count.parse::<i64>().unwrap_or(0);
    match unit {
        "m" => value >= 5 && value % 5 == 0,
        "h" | "d" | "w" => value > 0,
        _ => false,
    }
}
