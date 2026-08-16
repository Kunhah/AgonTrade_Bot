//! # ML model for next-bar return prediction
//!
//! This file implements, from scratch, a small machine-learning model whose
//! single job is: given the technical-indicator values at the current bar,
//! predict the percentage return of the next bar (or `horizon` bars ahead).
//! The prediction is fed into the rule-based strategy as one more buy/sell
//! signal — see [`crate::trading::strategies`] for how it's consumed.
//!
//! ## Big-picture roadmap of this file
//!
//! Reading top-to-bottom, the file goes through every stage of an ML pipeline:
//!
//! 1. **Type definitions** ([`ModelKind`], [`Activation`], [`Layer`], …) —
//!    the building blocks of a neural network represented in plain Rust.
//! 2. **The `MlModel` struct & inference** ([`MlModel::predict_return`],
//!    [`MlModel::forward`]) — how a trained model turns a row of features
//!    into a single number (the predicted return).
//! 3. **The training entry point** ([`train_model_for_bot`]) — loads
//!    historical candles, walks them in time order, and extracts a table of
//!    (features, label) rows.
//! 4. **The training pipeline** ([`train_model_from_dataset`]) — splits the
//!    data chronologically, normalises features, runs walk-forward CV for
//!    diagnostics, fits the final model with Adam, and computes feature
//!    importance.
//! 5. **Walk-forward cross-validation** ([`run_walk_forward_cv`]) —
//!    chronological folds so the model is judged on data from later in time
//!    than what it trained on.
//! 6. **The training inner loop** ([`train_mlp_adam`]) — mini-batch SGD with
//!    backpropagation and the Adam optimiser, with early stopping.
//! 7. **Neural-net plumbing** ([`init_layers`], [`random_layer`],
//!    [`forward_with_cache`], [`accumulate_gradients`], [`AdamState`]) — the
//!    forward pass with cached activations, the backward pass (chain rule),
//!    and the Adam weight update.
//! 8. **Diagnostics** ([`validation_metrics`], [`permutation_importance`]) —
//!    how we measure if the model actually generalises and which features it
//!    leans on.
//! 9. **Feature extraction** ([`extract_features`]) — turns the raw price
//!    history into the 10-ish numerical features the network actually sees.
//!
//! ## Concepts referenced (and where they live in the code)
//!
//! - **Multi-Layer Perceptron (MLP)** — [`MlModel`] / [`Layer`] / [`MlModel::forward`]
//! - **ReLU activation** — [`Activation::Relu`]
//! - **Z-score normalisation** — [`compute_normalisation`] + [`MlModel::normalize`]
//! - **Mean Squared Error loss** — [`mse_on_indices`]
//! - **L2 regularisation** — [`ZeroLikeLayers::add_l2`]
//! - **Backpropagation** — [`accumulate_gradients`]
//! - **Adam optimiser** — [`AdamState::apply`]
//! - **Mini-batch SGD** — the inner loop of [`train_mlp_adam`]
//! - **He initialisation** — [`random_layer`]
//! - **Early stopping** — the patience counter in [`train_mlp_adam`]
//! - **Walk-forward cross-validation** — [`run_walk_forward_cv`]
//! - **Permutation feature importance** — [`permutation_importance`]
//!
//! ## A note for ML beginners reading this file
//!
//! Everything here is hand-rolled in pure Rust — no PyTorch, no TensorFlow,
//! no Candle. That makes it easier to follow line-by-line: every multiply,
//! every gradient, every weight update is explicit. The trade-off is that the
//! model is tiny (a few hundred weights). That's intentional for two reasons:
//! the inputs are low-dimensional (≤18 indicators) and the training set is at
//! most a few thousand bars per (symbol, timeframe). A bigger network would
//! just memorise noise instead of learning anything that generalises.
//!
//! ## What's *not* here
//!
//! - The indicator math itself (EMA, RSI, MACD, …) lives in
//!   [`crate::trading::indicators`] and is treated as a black box.
//! - The CSV loader for historical candles lives in [`crate::research`].
//! - Where the prediction is *consumed* (how it turns into BUY/SELL signals
//!   that the bot acts on) lives in [`crate::trading::strategies`].

use std::collections::HashMap;
use std::path::Path;
use std::str::FromStr;

use anyhow::{Result, anyhow};
use rand::seq::SliceRandom;
use rand::{Rng, RngExt, rng};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};

use crate::models::{IndicatorConfig, MlConfig, TradingBot};
use crate::research::{HistoricalDataConfig, load_klines_from_csv};
use crate::trading::indicators::TechnicalIndicatorCalculator;

// -----------------------------------------------------------------------------
// Types — the building blocks of the network
// -----------------------------------------------------------------------------

/// Which kind of model we're training/using.
///
/// - `Linear` — no hidden layers. The output is just `bias + Σ (weight × input)`.
///   Fast, fully transparent, but can only learn linear relationships between
///   features and the next-bar return.
/// - `Mlp` — a Multi-Layer Perceptron with one or more hidden layers. With
///   ReLU activations between layers, an MLP can learn *non-linear*
///   relationships and feature *interactions* (e.g. "RSI is low AND ADX is
///   high"). This is the default.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ModelKind {
    Linear,
    Mlp,
}

impl Default for ModelKind {
    fn default() -> Self {
        ModelKind::Mlp
    }
}

impl ModelKind {
    pub fn name(self) -> &'static str {
        match self {
            ModelKind::Linear => "linear",
            ModelKind::Mlp => "mlp",
        }
    }

    fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "linear" | "lin" | "linreg" => ModelKind::Linear,
            _ => ModelKind::Mlp,
        }
    }
}

/// Activation function — applied to the output of each neuron *after* the
/// `bias + Σ (weight × input)` step. This is the source of non-linearity in
/// the network: without an activation function, stacking layers would just
/// collapse algebraically into one big linear layer.
///
/// - **`Relu`** ("Rectified Linear Unit"): `max(0, x)`. The de-facto default
///   for modern feed-forward nets. Cheap to compute, doesn't saturate for
///   positive inputs, and its gradient is either 0 or 1 — which keeps
///   training stable for deeper nets.
/// - **`Tanh`**: classical S-shaped activation. Smoother than ReLU but
///   saturates near ±1, which can slow learning.
/// - **`Identity`**: no activation. Used on the *output* layer of a regression
///   model (like this one) so the predicted return can be any real number,
///   not just `≥ 0`.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Activation {
    Relu,
    Tanh,
    Identity,
}

impl Activation {
    /// Apply the activation to the neuron's pre-activation value `x = bias + Σ w·x`.
    fn apply(self, x: f64) -> f64 {
        match self {
            Activation::Relu => {
                // ReLU: keep positives, clamp negatives to zero. This is the
                // single line that makes the whole network non-linear.
                if x > 0.0 { x } else { 0.0 }
            }
            Activation::Tanh => x.tanh(),
            Activation::Identity => x,
        }
    }

    /// The activation's derivative — needed during backprop. We accept the
    /// *output* of the activation (`y`) rather than the input, because for
    /// ReLU and tanh the derivative can be written in terms of the output and
    /// it saves us caching the pre-activation `x`.
    ///
    /// Why we need the derivative: backprop uses the chain rule. To know how
    /// a change in the neuron's pre-activation affects the loss, we multiply
    /// by `dy/dx` — which is exactly this function.
    fn derivative_from_output(self, y: f64) -> f64 {
        match self {
            Activation::Relu => {
                // d(ReLU)/dx = 1 if the neuron "fired" (output > 0), else 0.
                // Neurons that were clamped to 0 by ReLU contribute no gradient.
                if y > 0.0 { 1.0 } else { 0.0 }
            }
            // d(tanh)/dx = 1 - tanh(x)² = 1 - y²  (handy identity).
            Activation::Tanh => 1.0 - y * y,
            // d(identity)/dx = 1 — the output layer passes gradient through unchanged.
            Activation::Identity => 1.0,
        }
    }

    fn parse(raw: &str) -> Self {
        match raw.trim().to_ascii_lowercase().as_str() {
            "tanh" => Activation::Tanh,
            "linear" | "identity" | "id" => Activation::Identity,
            _ => Activation::Relu,
        }
    }
}

/// A single dense ("fully-connected") layer of the network.
///
/// **Layout:** `weights[i][j]` is the connection strength from input neuron
/// `j` into output neuron `i`. So for a layer with 10 inputs and 16 outputs,
/// `weights` is a 16×10 matrix and `biases` has length 16.
///
/// **Why row-major** (one row per output neuron): the forward pass for output
/// neuron `i` is `bias[i] + dot(weights[i], input)`. Having all of neuron
/// `i`'s incoming weights stored contiguously makes that dot product
/// cache-friendly.
///
/// **Serializable:** these layers ARE the trained model. When we save the
/// model to Cassandra, we're literally just dumping these `f64`s as JSON.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Layer {
    pub weights: Vec<Vec<f64>>,
    pub biases: Vec<f64>,
    pub activation: Activation,
}

/// One row of the walk-forward CV report — see [`run_walk_forward_cv`] for
/// what the folds are. Persisted so the UI can render a table showing
/// per-fold val loss / directional accuracy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FoldMetric {
    pub fold: usize,
    pub train_samples: usize,
    pub val_samples: usize,
    pub val_loss: f64,
    pub val_mae: f64,
    pub val_directional_accuracy: f64,
}

/// Aggregated training & validation diagnostics. Persisted in the snapshot so
/// the UI can show whether the model is actually learning.
///
/// **How to read these:**
/// - `final_val_loss` should be *lower* than `final_train_loss` would be on
///   random data — if val loss is much higher, the model is overfitting.
/// - `val_directional_accuracy` > 0.5 means the model predicts direction
///   better than a coin flip on the holdout. For trading, this is the metric
///   that matters most.
/// - `val_r2` > 0 means the model is better than just predicting the mean
///   return. Negative R² is a red flag.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TrainMetrics {
    pub model_type: String,
    pub samples: usize,
    pub train_samples: usize,
    pub val_samples: usize,
    pub feature_count: usize,
    /// Final training loss after the last epoch (MSE, ex-regularisation).
    pub final_train_loss: f64,
    /// Final validation loss on the chronological holdout (MSE).
    pub final_val_loss: f64,
    /// Validation mean absolute error in label units (raw, not %).
    pub val_mae: f64,
    /// Validation R² coefficient. Negative means worse than predicting the
    /// mean — usually a sign of overfit or too little data.
    pub val_r2: f64,
    /// Fraction of validation predictions whose sign matches the realised
    /// next-bar return — the metric the trading signal cares about most.
    pub val_directional_accuracy: f64,
    pub walk_forward_folds: Vec<FoldMetric>,
    pub epochs_run: usize,
    pub trained_at_unix_ms: i64,
}

/// One feature's "importance score" — the rise in validation MSE we get when
/// we destroy that feature by randomly shuffling its column. See
/// [`permutation_importance`] for the algorithm.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeatureImportance {
    pub feature: String,
    pub importance: f64,
}

/// The trained model. Everything needed to turn a row of raw indicator values
/// into a single predicted return is in here:
///
/// - `kind` / `layers` — the network itself (weights + biases + activations).
/// - `feature_means` / `feature_stds` — the per-column statistics frozen at
///   training time, used to z-score new inputs at inference time.
/// - `feature_keys` — the names of the indicator columns the model was
///   trained on, in order, so we know what each input slot represents.
/// - `prediction_threshold` — magnitude below which the consuming strategy
///   ignores the model's opinion (a "I'm not confident enough" gate).
/// - `train_metrics` / `feature_importance` — optional diagnostics carried
///   along so the UI can display them without re-training.
#[derive(Debug, Clone)]
pub struct MlModel {
    kind: ModelKind,
    layers: Vec<Layer>,
    feature_means: Vec<f64>,
    feature_stds: Vec<f64>,
    feature_keys: Vec<String>,
    prediction_threshold: f64,
    train_metrics: Option<TrainMetrics>,
    feature_importance: Option<Vec<FeatureImportance>>,
    /// Data-layer specs behind any `ext:` feature keys — persisted with the
    /// snapshot so live inference reconstructs the exact training columns.
    feature_specs: Option<Vec<crate::data::FeatureSpec>>,
}

impl MlModel {
    /// **Inference entry point.** Given the live indicator calculator + the
    /// current price, returns the model's predicted next-bar return as a
    /// fraction (e.g. `0.0034` = +0.34%).
    ///
    /// Steps:
    /// 1. Recompute the indicator values for the current bar (so train-time
    ///    and inference-time features come from identical code).
    /// 2. Length-check against the saved feature count — bails if the model
    ///    was trained on a different set of features.
    /// 3. Z-score normalise using the *saved* means/stds.
    /// 4. Run the forward pass through every layer and return the output.
    pub fn predict_return(
        &self,
        calculator: &TechnicalIndicatorCalculator,
        current_price: Decimal,
        bot: &TradingBot,
        indicator_cfg: &IndicatorConfig,
    ) -> Option<f64> {
        let mut calc = calculator.clone();
        let features =
            extract_features(&mut calc, current_price, bot, indicator_cfg, &self.feature_keys)?;
        if features.len() != self.feature_means.len() {
            return None;
        }
        let normalized = self.normalize(&features);
        Some(self.forward(&normalized))
    }

    pub fn prediction_threshold(&self) -> f64 {
        self.prediction_threshold
    }

    /// Whether this model consumes external (`ext:`) data-layer columns.
    pub fn has_ext_keys(&self) -> bool {
        self.feature_keys.iter().any(|k| is_ext_key(k))
    }

    /// The specs live inference must resolve to feed the `ext:` columns.
    pub fn feature_specs(&self) -> Option<&[crate::data::FeatureSpec]> {
        self.feature_specs.as_deref()
    }

    /// [`MlModel::predict_return`] for models that (may) use `ext:` columns.
    /// `ext_values` maps ext column names (WITHOUT the prefix, e.g.
    /// "funding_z") to their current-bar values. Fail-closed: an ext-keyed
    /// model with no/incomplete/non-finite ext values returns `None` — the
    /// ML term simply doesn't fire rather than firing on wrong inputs.
    pub fn predict_return_with_ext(
        &self,
        calculator: &TechnicalIndicatorCalculator,
        current_price: Decimal,
        bot: &TradingBot,
        indicator_cfg: &IndicatorConfig,
        ext_values: Option<&HashMap<String, f64>>,
    ) -> Option<f64> {
        if !self.has_ext_keys() {
            return self.predict_return(calculator, current_price, bot, indicator_cfg);
        }
        let indicator_keys: Vec<String> = self
            .feature_keys
            .iter()
            .filter(|k| !is_ext_key(k))
            .cloned()
            .collect();
        let mut calc = calculator.clone();
        let ind =
            extract_features(&mut calc, current_price, bot, indicator_cfg, &indicator_keys)?;
        let ext = ext_values?;
        let mut features = Vec::with_capacity(self.feature_keys.len());
        let mut ind_iter = ind.into_iter();
        for key in &self.feature_keys {
            match key.strip_prefix(EXT_KEY_PREFIX) {
                Some(col) => {
                    let v = *ext.get(col)?;
                    if !v.is_finite() {
                        return None;
                    }
                    features.push(v);
                }
                None => features.push(ind_iter.next()?),
            }
        }
        if features.len() != self.feature_means.len() {
            return None;
        }
        Some(self.forward(&self.normalize(&features)))
    }

    /// Predict directly from a pre-extracted raw feature row (same column order
    /// as `feature_keys`). Bypasses the indicator calculator — useful for batch
    /// evaluation over a dataset built with [`build_dataset_from_candles`].
    /// Returns `None` if the row width doesn't match the trained feature count.
    pub fn predict_from_raw_features(&self, raw: &[f64]) -> Option<f64> {
        if raw.len() != self.feature_means.len() {
            return None;
        }
        Some(self.forward(&self.normalize(raw)))
    }

    /// Convenience wrapper: turns the regression prediction into a discrete
    /// `+1` (buy) / `0` (hold) / `-1` (sell) signal using the threshold.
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

    pub fn train_metrics(&self) -> Option<&TrainMetrics> {
        self.train_metrics.as_ref()
    }

    pub fn feature_importance(&self) -> Option<&[FeatureImportance]> {
        self.feature_importance.as_deref()
    }

    pub fn feature_keys(&self) -> &[String] {
        &self.feature_keys
    }

    pub fn model_kind(&self) -> ModelKind {
        self.kind
    }

    pub fn to_snapshot(&self) -> MlModelSnapshot {
        MlModelSnapshot {
            // Legacy linear-snapshot fields are kept so older readers don't
            // hard-fail; they are populated from the final layer when the
            // model is itself linear, otherwise left empty.
            weights: legacy_weights_for(&self.kind, &self.layers),
            bias: legacy_bias_for(&self.kind, &self.layers),
            feature_means: self.feature_means.clone(),
            feature_stds: self.feature_stds.clone(),
            feature_keys: self.feature_keys.clone(),
            prediction_threshold: self.prediction_threshold,
            kind: Some(self.kind),
            layers: Some(self.layers.clone()),
            train_metrics: self.train_metrics.clone(),
            feature_importance: self.feature_importance.clone(),
            feature_specs: self.feature_specs.clone(),
        }
    }

    /// Rebuild a model from its persisted snapshot. Fails closed when the
    /// snapshot's keys reference `ext:` columns but carry no `feature_specs`
    /// (a pre-data-layer snapshot cannot reconstruct those columns; loading
    /// it would silently mis-feed the network).
    pub fn from_snapshot(snapshot: MlModelSnapshot) -> Result<Self> {
        if snapshot.feature_keys.iter().any(|k| is_ext_key(k))
            && snapshot.feature_specs.as_deref().map_or(true, |s| s.is_empty())
        {
            return Err(anyhow!(
                "model snapshot uses ext: features but has no feature_specs — retrain the model"
            ));
        }
        // Prefer the layered representation when present; otherwise rebuild a
        // single-layer Linear model from the legacy `weights` vector (so we
        // still load models trained before the MLP rewrite).
        let (kind, layers) = match (snapshot.kind, snapshot.layers.clone()) {
            (Some(kind), Some(layers)) if !layers.is_empty() => (kind, layers),
            _ => {
                let layer = Layer {
                    weights: vec![snapshot.weights.clone()],
                    biases: vec![snapshot.bias],
                    activation: Activation::Identity,
                };
                (ModelKind::Linear, vec![layer])
            }
        };
        Ok(Self {
            kind,
            layers,
            feature_means: snapshot.feature_means,
            feature_stds: snapshot.feature_stds,
            feature_keys: snapshot.feature_keys,
            prediction_threshold: snapshot.prediction_threshold,
            train_metrics: snapshot.train_metrics,
            feature_importance: snapshot.feature_importance,
            feature_specs: snapshot.feature_specs,
        })
    }

    /// **Z-score normalisation** for one row of features.
    ///
    /// Why: different indicators live on wildly different scales (RSI is
    /// 0..100, price is ~$60,000, MACD histogram is ~0.001). If we fed those
    /// raw into a network, the big-valued features would dominate every dot
    /// product and the model would never learn to use the small-valued ones.
    ///
    /// Formula per column: `(value - mean) / std`. After this every feature
    /// has roughly mean 0 and std 1 across the training set, so the network
    /// can treat them on equal footing.
    ///
    /// Crucially, `mean` and `std` here are the ones saved at *training*
    /// time — using fresh statistics from new data would cause distribution
    /// drift between train and inference.
    fn normalize(&self, raw: &[f64]) -> Vec<f64> {
        raw.iter()
            .enumerate()
            .map(|(idx, value)| {
                let std = if self.feature_stds[idx] == 0.0 {
                    1.0
                } else {
                    self.feature_stds[idx]
                };
                (value - self.feature_means[idx]) / std
            })
            .collect()
    }

    /// **The forward pass** — the heart of inference.
    ///
    /// Starting from the normalised input vector, we walk through every layer
    /// in order. For each layer:
    ///
    ///   `output[i] = activation( bias[i] + Σⱼ weights[i][j] × input[j] )`
    ///
    /// The output of each layer becomes the input of the next. The final
    /// layer is a single-neuron output with identity activation, so its raw
    /// pre-activation value IS the predicted return.
    ///
    /// In matrix-math terms this is just `y = activation(W·x + b)` chained
    /// `L` times. We do it with explicit loops here so it's easy to follow
    /// what every multiplication is.
    fn forward(&self, normalized: &[f64]) -> f64 {
        let mut activations: Vec<f64> = normalized.to_vec();
        for layer in &self.layers {
            let mut next = Vec::with_capacity(layer.biases.len());
            for (i, bias) in layer.biases.iter().enumerate() {
                // Pre-activation value for output neuron `i`: dot product of
                // its weight row with the previous layer's activations, plus
                // its bias.
                let z: f64 = layer.weights[i]
                    .iter()
                    .zip(activations.iter())
                    .map(|(w, x)| w * x)
                    .sum::<f64>()
                    + bias;
                // Apply the layer's activation function (ReLU for hidden
                // layers, identity for the output layer of a regression model).
                next.push(layer.activation.apply(z));
            }
            activations = next;
        }
        // Output layer has exactly one neuron — that's the scalar prediction.
        activations.first().copied().unwrap_or(0.0)
    }
}

/// A single OHLCV candle, in the form the training/inference code wants.
/// Kept as a separate type from the broker `Kline` so this module doesn't
/// drag in the entire broker abstraction.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlCandleInput {
    #[serde(default)]
    open: Decimal,
    close: Decimal,
    high: Decimal,
    low: Decimal,
    volume: Decimal,
    /// Bar open time in ms. 0 = unknown (legacy callers); external `ext:`
    /// features require a real timestamp to join on and are rejected without one.
    #[serde(default)]
    open_time_ms: i64,
}

impl MlCandleInput {
    pub fn close(&self) -> Decimal {
        self.close
    }
    pub fn open(&self) -> Decimal { self.open }
    pub fn high(&self) -> Decimal { self.high }
    pub fn low(&self) -> Decimal { self.low }
    pub fn volume(&self) -> Decimal { self.volume }
    pub fn open_time_ms(&self) -> i64 { self.open_time_ms }
    pub fn from_ohlcv(open: Decimal, high: Decimal, low: Decimal, close: Decimal, volume: Decimal) -> Self {
        Self { open, high, low, close, volume, open_time_ms: 0 }
    }
    pub fn at_time(mut self, open_time_ms: i64) -> Self {
        self.open_time_ms = open_time_ms;
        self
    }
}

pub fn candle_open(c: &MlCandleInput) -> Decimal { c.open() }
pub fn candle_high(c: &MlCandleInput) -> Decimal { c.high() }
pub fn candle_low(c: &MlCandleInput) -> Decimal { c.low() }
pub fn candle_volume(c: &MlCandleInput) -> Decimal { c.volume() }

/// Persisted model state. The `weights`/`bias` fields are kept so any reader
/// that hasn't been redeployed yet still sees a usable Linear model — when the
/// new fields (`kind`, `layers`) are present they take precedence.
///
/// This is what gets JSON-serialized into Cassandra `trading_bots.ml_model`.
/// At engine boot we read it back, deserialise into [`MlModel`], and wire it
/// into the running strategy.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlModelSnapshot {
    pub weights: Vec<f64>,
    pub bias: f64,
    pub feature_means: Vec<f64>,
    pub feature_stds: Vec<f64>,
    pub feature_keys: Vec<String>,
    pub prediction_threshold: f64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<ModelKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub layers: Option<Vec<Layer>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub train_metrics: Option<TrainMetrics>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_importance: Option<Vec<FeatureImportance>>,
    /// Data-layer specs behind any `ext:` feature keys. Absent on legacy
    /// snapshots; required (fail-closed at load) when keys contain `ext:`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub feature_specs: Option<Vec<crate::data::FeatureSpec>>,
}

/// Indicator window/period parameters used during feature extraction. Sourced
/// from the bot's `IndicatorConfig` with sane defaults — the model needs
/// these to match what the live strategy uses, otherwise the features it was
/// trained on wouldn't match the features it sees in production.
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

// -----------------------------------------------------------------------------
// Public training entry point — orchestrates the whole pipeline
// -----------------------------------------------------------------------------

/// Train an [`MlModel`] for a single bot from its historical candles.
///
/// **What this does, end-to-end:**
///
/// 1. **Load candles** from `past_data/{symbol}/{timeframe}/*.csv` (the same
///    files [`download_past_data.py`] populates from Binance).
/// 2. **Walk the candles in time order**, computing technical-indicator
///    values at each bar (this is exactly what the live strategy does — so
///    train-time and inference-time features come from identical code).
/// 3. For each bar, emit a `(features, label)` pair where `features` is the
///    vector of indicator values at that bar and `label` is the realised
///    percentage return `horizon` bars later.
/// 4. Hand the resulting dataset off to [`train_model_from_dataset`] which
///    does the actual fitting.
///
/// **Key choice:** samples are kept in chronological order — never shuffled.
/// Shuffling would let the validation set "see" bars from earlier in time
/// than the training set, which is leakage and would flatter the metrics.
pub fn train_model_for_bot(
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    ml_config: &MlConfig,
) -> Result<MlModel> {
    if !ml_config.enabled {
        return Err(anyhow!("ML config is disabled"));
    }

    let feature_keys = effective_feature_keys(ml_config);
    validate_feature_keys_with_specs(&feature_keys, ml_config.feature_specs.as_deref())?;

    let timeframe = ml_config
        .data_timeframe
        .as_deref()
        .unwrap_or(&bot.timeframe);
    let data_dir = ml_config.data_dir.as_deref().unwrap_or("past_data");
    // `horizon` = how many bars ahead we're predicting. 1 = next bar.
    let horizon = ml_config.horizon.unwrap_or(1).max(1);
    let min_samples = ml_config.min_samples.unwrap_or(200);
    // `label_clip` caps |label| at this magnitude so a single outlier
    // (flash-crash bar) doesn't dominate the MSE training signal.
    let label_clip = ml_config.label_clip.unwrap_or(0.2);

    let candles = load_candles(data_dir, timeframe, &bot.symbol)?;
    if candles.len() <= horizon {
        return Err(anyhow!("Not enough past data to train ML model"));
    }

    // Build the chronological feature/label tensor for the configured target
    // (direction vs volatility). Samples are ordered oldest → newest so
    // walk-forward CV and the final train/val split can slice contiguous
    // prefixes.
    let target = ml_target_of(ml_config);
    let ext = build_ext_features_for_candles(bot, ml_config, &candles)?;
    let (features, labels, _idx) = build_dataset_for_target_ext(
        &candles, bot, indicator_cfg, &feature_keys, horizon, label_clip, target, Some(&ext),
    );

    if features.len() < min_samples {
        return Err(anyhow!(
            "Insufficient ML samples (got {}, need {})",
            features.len(),
            min_samples
        ));
    }

    train_model_from_dataset(features, labels, feature_keys, ml_config)
}

/// One-call **train + honest validate**: loads the bot's data once, fits the
/// deployable model on all of it, and runs walk-forward validation so the caller
/// gets both the model AND a plain-language verdict on whether it has any edge.
/// This is the function the API uses so a user can't deploy an unvalidated model.
pub fn train_and_validate_for_bot(
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    ml_config: &MlConfig,
    folds: usize,
) -> Result<(MlModel, MlValidationReport)> {
    if !ml_config.enabled {
        return Err(anyhow!("ML config is disabled"));
    }
    let feature_keys = effective_feature_keys(ml_config);
    validate_feature_keys_with_specs(&feature_keys, ml_config.feature_specs.as_deref())?;
    let timeframe = ml_config.data_timeframe.as_deref().unwrap_or(&bot.timeframe);
    let data_dir = ml_config.data_dir.as_deref().unwrap_or("past_data");
    let horizon = ml_config.horizon.unwrap_or(1).max(1);
    let min_samples = ml_config.min_samples.unwrap_or(200);
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let target = ml_target_of(ml_config);

    let candles = load_candles(data_dir, timeframe, &bot.symbol)?;
    if candles.len() <= horizon {
        return Err(anyhow!("Not enough past data to train ML model"));
    }

    let ext = build_ext_features_for_candles(bot, ml_config, &candles)?;
    let (features, labels, _idx) = build_dataset_for_target_ext(
        &candles, bot, indicator_cfg, &feature_keys, horizon, label_clip, target, Some(&ext),
    );
    if features.len() < min_samples {
        return Err(anyhow!(
            "Insufficient ML samples (got {}, need {})",
            features.len(),
            min_samples
        ));
    }
    let model = train_model_from_dataset(features, labels, feature_keys, ml_config)?;
    let report = walk_forward_validate_ml(bot, indicator_cfg, ml_config, &candles, folds)?;
    Ok((model, report))
}

/// Walk a candle slice in time order and extract `(features, labels)` using
/// the same feature pipeline `train_model_for_bot` uses internally. The split
/// point for `(features, labels)` is `candles.len() - horizon` because each
/// label needs a future bar `horizon` steps ahead.
///
/// Used by the train/test ML backtest path so the trainer and the historical
/// replay agree bar-for-bar on what the model "saw".
pub fn build_dataset_from_candles(
    candles: &[MlCandleInput],
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
    horizon: usize,
    label_clip: f64,
) -> (Vec<Vec<f64>>, Vec<f64>) {
    let (features, labels, _idx) =
        build_dataset_from_candles_indexed(candles, bot, indicator_cfg, feature_keys, horizon, label_clip);
    (features, labels)
}

/// What the model is trained to predict. `Direction` = the signed return
/// `horizon` bars ahead (near-unpredictable from price features — validated to be
/// a coin flip). `Volatility` = the forward *realized* volatility over the next
/// `horizon` bars (RMS of the per-bar returns) — the empirically learnable target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MlTarget {
    Direction,
    Volatility,
}

impl MlTarget {
    pub fn parse(s: &str) -> Self {
        match s.trim().to_ascii_lowercase().as_str() {
            "volatility" | "vol" | "realized_vol" => MlTarget::Volatility,
            _ => MlTarget::Direction,
        }
    }
    pub fn name(self) -> &'static str {
        match self {
            MlTarget::Direction => "direction",
            MlTarget::Volatility => "volatility",
        }
    }
}

/// Resolve the training target from the config (defaults to `Direction`).
pub fn ml_target_of(ml_config: &MlConfig) -> MlTarget {
    ml_config
        .target
        .as_deref()
        .map(MlTarget::parse)
        .unwrap_or(MlTarget::Direction)
}

/// The label for sample `idx`, per target. Direction = clipped forward return;
/// Volatility = RMS of the next `horizon` one-bar returns (forward realized vol).
fn label_for_target(
    candles: &[MlCandleInput],
    idx: usize,
    horizon: usize,
    label_clip: f64,
    target: MlTarget,
) -> Option<f64> {
    match target {
        MlTarget::Direction => future_return(candles[idx].close, candles[idx + horizon].close, label_clip),
        MlTarget::Volatility => {
            let mut sumsq = 0.0;
            let mut n = 0usize;
            for j in (idx + 1)..=(idx + horizon) {
                let p0 = candles[j - 1].close.to_f64()?;
                let p1 = candles[j].close.to_f64()?;
                if p0 > 0.0 {
                    let r = p1 / p0 - 1.0;
                    sumsq += r * r;
                    n += 1;
                }
            }
            if n == 0 {
                None
            } else {
                Some((sumsq / n as f64).sqrt())
            }
        }
    }
}

/// Prefix marking a feature key as an external unified-data-layer column
/// (e.g. `ext:funding_z`) rather than a technical indicator.
pub const EXT_KEY_PREFIX: &str = "ext:";

pub fn is_ext_key(key: &str) -> bool {
    key.starts_with(EXT_KEY_PREFIX)
}

/// Split feature keys into (indicator keys, ext column names without prefix),
/// preserving relative order within each group.
fn split_ext_keys(feature_keys: &[String]) -> (Vec<String>, Vec<String>) {
    let mut indicator = Vec::new();
    let mut ext = Vec::new();
    for key in feature_keys {
        match key.strip_prefix(EXT_KEY_PREFIX) {
            Some(col) => ext.push(col.to_string()),
            None => indicator.push(key.clone()),
        }
    }
    (indicator, ext)
}

/// External (`ext:`) feature values keyed by bar open time. Built once per
/// training/validation run from the unified data layer; rows with any
/// non-finite value fail lookup so warmup/missing bars drop exactly like
/// indicator warmup rows.
#[derive(Debug, Clone, Default)]
pub struct ExtFeatures {
    /// Column names WITHOUT the `ext:` prefix, in `feature_keys` order.
    cols: Vec<String>,
    by_time: HashMap<i64, Vec<f64>>,
}

impl ExtFeatures {
    pub fn is_empty(&self) -> bool {
        self.cols.is_empty()
    }

    fn lookup(&self, open_time_ms: i64) -> Option<&Vec<f64>> {
        self.by_time
            .get(&open_time_ms)
            .filter(|row| row.iter().all(|x| x.is_finite()))
    }

    /// The bar's ext values as a name→value map — the shape
    /// `EnhancedTradingStrategy::set_ext_values` consumes (backtest replay).
    /// `None` when the bar is missing or any value is non-finite.
    pub fn values_at(&self, open_time_ms: i64) -> Option<HashMap<String, f64>> {
        self.lookup(open_time_ms).map(|row| {
            self.cols
                .iter()
                .cloned()
                .zip(row.iter().copied())
                .collect()
        })
    }
}

/// Resolve every `ext:` key in the config against the unified data layer,
/// aligned exactly to `candles`' timestamps (strict: a missing series is an
/// error, never a silent hole — this feeds a deployable model).
pub fn build_ext_features_for_candles(
    bot: &TradingBot,
    ml_config: &MlConfig,
    candles: &[MlCandleInput],
) -> Result<ExtFeatures> {
    let feature_keys = effective_feature_keys(ml_config);
    let (_, ext_cols) = split_ext_keys(&feature_keys);
    if ext_cols.is_empty() {
        return Ok(ExtFeatures::default());
    }
    let times: Vec<i64> = candles.iter().map(|c| c.open_time_ms()).collect();
    if times.iter().any(|t| *t <= 0) {
        return Err(anyhow!(
            "candles lack open_time_ms — external features cannot be time-joined"
        ));
    }
    let closes: Vec<f64> = candles
        .iter()
        .map(|c| c.close().to_f64().unwrap_or(0.0))
        .collect();
    build_ext_features_for_times(bot, ml_config, &times, &closes)
}

/// Core ext-feature resolution against an explicit bar grid (the backtest
/// replay has `Kline`s, not `MlCandleInput`s — both funnel here).
pub fn build_ext_features_for_times(
    bot: &TradingBot,
    ml_config: &MlConfig,
    times: &[i64],
    closes: &[f64],
) -> Result<ExtFeatures> {
    let feature_keys = effective_feature_keys(ml_config);
    let (_, ext_cols) = split_ext_keys(&feature_keys);
    if ext_cols.is_empty() {
        return Ok(ExtFeatures::default());
    }
    let specs = ml_config
        .feature_specs
        .as_deref()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| anyhow!("ext: feature keys require ml_config.feature_specs"))?;

    let data_dir = ml_config.data_dir.as_deref().unwrap_or("past_data");
    let timeframe = ml_config.data_timeframe.as_deref().unwrap_or(&bot.timeframe);
    // Mirror `load_candles`' base-dir fallback so flow/basis series read the
    // same raw files the candles came from.
    let direct_dir = Path::new(data_dir).join(&bot.symbol).join(timeframe);
    let base_timeframe_dir = if direct_dir.exists() {
        timeframe.to_string()
    } else {
        "5m".to_string()
    };
    let ctx = crate::data::FrameContext {
        registry: crate::data::DataRegistry::new(data_dir.to_string()),
        symbol: bot.symbol.clone(),
        base_timeframe_dir,
        timeframe: timeframe.to_string(),
    };
    let (columns, _notes) =
        crate::data::attach_columns_disk(&ctx, &times, Some(&closes), specs, true)?;

    let mut col_slices: Vec<&[f64]> = Vec::with_capacity(ext_cols.len());
    for col in &ext_cols {
        let slice = columns
            .iter()
            .find(|(name, _)| name == col)
            .map(|(_, v)| v.as_slice())
            .ok_or_else(|| {
                anyhow!("ext:{col} is not produced by the configured feature_specs")
            })?;
        col_slices.push(slice);
    }
    let mut by_time = HashMap::with_capacity(times.len());
    for (i, &t) in times.iter().enumerate() {
        by_time.insert(t, col_slices.iter().map(|s| s[i]).collect::<Vec<f64>>());
    }
    Ok(ExtFeatures { cols: ext_cols, by_time })
}

/// Target-aware version of [`build_dataset_from_candles_indexed`]. The feature
/// pipeline is identical; only the label changes with `target`.
pub fn build_dataset_for_target(
    candles: &[MlCandleInput],
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
    horizon: usize,
    label_clip: f64,
    target: MlTarget,
) -> (Vec<Vec<f64>>, Vec<f64>, Vec<usize>) {
    build_dataset_for_target_ext(
        candles,
        bot,
        indicator_cfg,
        feature_keys,
        horizon,
        label_clip,
        target,
        None,
    )
}

/// [`build_dataset_for_target`] with external columns. Row assembly preserves
/// the original `feature_keys` order (indicator and `ext:` slots interleave
/// exactly as configured — the model's column order is the config's order).
///
/// Fail-closed: if `feature_keys` contains `ext:` entries and `ext` is `None`
/// (or a bar's timestamp isn't in the table / any ext value is non-finite),
/// that row is dropped — an unjoinable external feature never trains as a
/// silent zero.
#[allow(clippy::too_many_arguments)]
pub fn build_dataset_for_target_ext(
    candles: &[MlCandleInput],
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
    horizon: usize,
    label_clip: f64,
    target: MlTarget,
    ext: Option<&ExtFeatures>,
) -> (Vec<Vec<f64>>, Vec<f64>, Vec<usize>) {
    let horizon = horizon.max(1);
    if candles.len() <= horizon {
        return (Vec::new(), Vec::new(), Vec::new());
    }
    // Slot plan: for each output column, where does its value come from?
    let (indicator_keys, ext_cols) = split_ext_keys(feature_keys);
    enum Slot {
        Ind(usize),
        Ext(usize),
    }
    let mut slots = Vec::with_capacity(feature_keys.len());
    let (mut ind_pos, mut ext_pos) = (0usize, 0usize);
    for key in feature_keys {
        if is_ext_key(key) {
            slots.push(Slot::Ext(ext_pos));
            ext_pos += 1;
        } else {
            slots.push(Slot::Ind(ind_pos));
            ind_pos += 1;
        }
    }

    let mut calculator = TechnicalIndicatorCalculator::default();
    let mut features: Vec<Vec<f64>> = Vec::new();
    let mut labels: Vec<f64> = Vec::new();
    let mut kept_idx: Vec<usize> = Vec::new();
    let no_ext_row: Vec<f64> = Vec::new();
    for idx in 0..candles.len() - horizon {
        let candle = &candles[idx];
        calculator.add_price_data(candle.open, candle.close, candle.volume, candle.high, candle.low);
        let label = label_for_target(candles, idx, horizon, label_clip, target);
        let sample =
            extract_features(&mut calculator, candle.close, bot, indicator_cfg, &indicator_keys);
        let ext_row: Option<&Vec<f64>> = if ext_cols.is_empty() {
            Some(&no_ext_row)
        } else {
            ext.and_then(|e| e.lookup(candle.open_time_ms()))
                .filter(|row| row.len() == ext_cols.len())
        };
        if let (Some(label), Some(ind_sample), Some(ext_row)) = (label, sample, ext_row) {
            let row: Vec<f64> = slots
                .iter()
                .map(|slot| match slot {
                    Slot::Ind(i) => ind_sample[*i],
                    Slot::Ext(i) => ext_row[*i],
                })
                .collect();
            features.push(row);
            labels.push(label);
            kept_idx.push(idx);
        }
    }
    (features, labels, kept_idx)
}

/// Same dataset construction as [`build_dataset_from_candles`], but also returns,
/// for every retained sample, the index of the *candle it was computed at*
/// (the bar whose close is the feature anchor and the start of the forward
/// return window).
///
/// Warmup rows (where indicators aren't ready) and rows with an unusable label
/// are dropped, so the sample count is smaller than the candle count and the
/// mapping back to the source bar isn't otherwise recoverable. Callers that need
/// to join *external* time-series (funding rate, open interest, …) onto the
/// feature rows by timestamp need this index to know which bar each row belongs
/// to. Returned indices are strictly increasing and in `0..candles.len()`.
pub fn build_dataset_from_candles_indexed(
    candles: &[MlCandleInput],
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
    horizon: usize,
    label_clip: f64,
) -> (Vec<Vec<f64>>, Vec<f64>, Vec<usize>) {
    build_dataset_for_target(
        candles,
        bot,
        indicator_cfg,
        feature_keys,
        horizon,
        label_clip,
        MlTarget::Direction,
    )
}

/// Public hook so callers (the API, the backtest path) can compute the same
/// effective feature key list `train_model_for_bot` would have used.
pub fn resolve_feature_keys(ml_config: &MlConfig) -> Result<Vec<String>> {
    let keys = effective_feature_keys(ml_config);
    validate_feature_keys_with_specs(&keys, ml_config.feature_specs.as_deref())?;
    Ok(keys)
}

/// One walk-forward fold's out-of-sample result.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlFoldResult {
    pub fold: usize,
    pub train_samples: usize,
    pub test_samples: usize,
    /// Out-of-sample R² (1 = perfect, 0 = no better than predicting the mean).
    pub oos_r2: f64,
    /// Out-of-sample directional accuracy (fraction of correct sign calls).
    /// Only meaningful for the direction target.
    pub oos_directional_accuracy: f64,
}

/// Honest, plain-language validation of a model: trains on expanding windows and
/// scores each on the next unseen block, then renders a verdict a non-quant can
/// act on. This is the gate that stops users deploying a coin flip.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MlValidationReport {
    pub target: String,
    pub model_kind: String,
    pub n_folds: usize,
    pub folds: Vec<MlFoldResult>,
    pub median_oos_r2: f64,
    /// Median across folds; NaN is serialized as null for the volatility target
    /// (where direction is undefined).
    pub median_directional_accuracy: Option<f64>,
    /// Machine code: `"learnable"` | `"weak"` | `"no_edge"`.
    pub verdict: String,
    /// Human sentence with guidance.
    pub verdict_text: String,
    /// True only when the verdict clears the bar to deploy with confidence.
    pub deployable: bool,
}

fn r2_of(pred: &[f64], actual: &[f64]) -> f64 {
    let n = pred.len().min(actual.len());
    if n < 2 {
        return 0.0;
    }
    let mean = actual[..n].iter().sum::<f64>() / n as f64;
    let mut ss_res = 0.0;
    let mut ss_tot = 0.0;
    for i in 0..n {
        ss_res += (actual[i] - pred[i]) * (actual[i] - pred[i]);
        ss_tot += (actual[i] - mean) * (actual[i] - mean);
    }
    if ss_tot <= 0.0 {
        0.0
    } else {
        1.0 - ss_res / ss_tot
    }
}

fn directional_accuracy_of(pred: &[f64], actual: &[f64]) -> f64 {
    let n = pred.len().min(actual.len());
    if n == 0 {
        return 0.0;
    }
    let hits = (0..n)
        .filter(|&i| (pred[i] >= 0.0) == (actual[i] >= 0.0))
        .count();
    hits as f64 / n as f64
}

fn median(values: &[f64]) -> f64 {
    if values.is_empty() {
        return f64::NAN;
    }
    let mut v: Vec<f64> = values.iter().copied().filter(|x| x.is_finite()).collect();
    if v.is_empty() {
        return f64::NAN;
    }
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    v[v.len() / 2]
}

/// Expanding-window walk-forward validation of a model on a candle series.
/// Trains on `[0, k·block)`, tests on `[k·block, (k+1)·block)` for k = 1..folds.
/// Every test block is unseen future data, so the aggregate is an honest
/// out-of-sample read — and the verdict tells the user whether to trust it.
pub fn walk_forward_validate_ml(
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    ml_config: &MlConfig,
    candles: &[MlCandleInput],
    folds: usize,
) -> Result<MlValidationReport> {
    let feature_keys = effective_feature_keys(ml_config);
    validate_feature_keys_with_specs(&feature_keys, ml_config.feature_specs.as_deref())?;
    let target = ml_target_of(ml_config);
    let horizon = ml_config.horizon.unwrap_or(1).max(1);
    let label_clip = ml_config.label_clip.unwrap_or(0.2);
    let folds = folds.clamp(3, 8);

    let ext = build_ext_features_for_candles(bot, ml_config, candles)?;
    let (features, labels, _idx) = build_dataset_for_target_ext(
        candles, bot, indicator_cfg, &feature_keys, horizon, label_clip, target, Some(&ext),
    );
    let n = features.len();
    let min_samples = ml_config.min_samples.unwrap_or(200);
    if n < min_samples * 2 {
        return Err(anyhow!(
            "Not enough samples ({n}) for walk-forward validation — need at least {}",
            min_samples * 2
        ));
    }

    // Per-fold trainings should skip the inner CV / importance work for speed.
    let mut fold_cfg = ml_config.clone();
    fold_cfg.walk_forward_folds = Some(0);
    fold_cfg.feature_importance = Some(false);

    let block = n / (folds + 1);
    let mut results: Vec<MlFoldResult> = Vec::new();
    for k in 1..=folds {
        let train_end = k * block;
        let test_end = ((k + 1) * block).min(n);
        if train_end < min_samples || test_end - train_end < 20 {
            continue;
        }
        let train_features = features[..train_end].to_vec();
        let train_labels = labels[..train_end].to_vec();
        let model =
            train_model_from_dataset(train_features, train_labels, feature_keys.clone(), &fold_cfg)?;
        let mut preds = Vec::with_capacity(test_end - train_end);
        let mut acts = Vec::with_capacity(test_end - train_end);
        for i in train_end..test_end {
            if let Some(p) = model.predict_from_raw_features(&features[i]) {
                preds.push(p);
                acts.push(labels[i]);
            }
        }
        if preds.len() < 10 {
            continue;
        }
        results.push(MlFoldResult {
            fold: k,
            train_samples: train_end,
            test_samples: preds.len(),
            oos_r2: r2_of(&preds, &acts),
            oos_directional_accuracy: directional_accuracy_of(&preds, &acts),
        });
    }

    if results.is_empty() {
        return Err(anyhow!("Walk-forward produced no usable folds"));
    }

    let median_r2 = median(&results.iter().map(|f| f.oos_r2).collect::<Vec<_>>());
    let median_dir = median(&results.iter().map(|f| f.oos_directional_accuracy).collect::<Vec<_>>());
    let model_kind = if ml_config.model_type.as_deref() == Some("linear") {
        "linear"
    } else {
        "mlp"
    };

    let (verdict, verdict_text, deployable) = render_verdict(target, median_r2, median_dir, &results);

    Ok(MlValidationReport {
        target: target.name().to_string(),
        model_kind: model_kind.to_string(),
        n_folds: results.len(),
        folds: results,
        median_oos_r2: median_r2,
        median_directional_accuracy: if target == MlTarget::Volatility {
            None
        } else {
            Some(median_dir)
        },
        verdict,
        verdict_text,
        deployable,
    })
}

/// Turn the out-of-sample numbers into a verdict a non-quant can act on.
fn render_verdict(
    target: MlTarget,
    median_r2: f64,
    median_dir: f64,
    folds: &[MlFoldResult],
) -> (String, String, bool) {
    match target {
        MlTarget::Volatility => {
            let positive = folds.iter().filter(|f| f.oos_r2 > 0.0).count();
            let consistent = positive * 2 >= folds.len();
            if median_r2 >= 0.10 && consistent {
                (
                    "learnable".into(),
                    format!(
                        "Learnable. The model explains a meaningful share of future volatility \
                         out-of-sample (median R² = {median_r2:.2}, positive in {positive}/{} folds). \
                         Useful for risk sizing and vol-aware products.",
                        folds.len()
                    ),
                    true,
                )
            } else if median_r2 >= 0.02 && consistent {
                (
                    "weak".into(),
                    format!(
                        "Weak but real. The model predicts volatility slightly better than the \
                         average (median R² = {median_r2:.2}). Usable as a soft signal, not a \
                         standalone edge.",
                    ),
                    false,
                )
            } else {
                (
                    "no_edge".into(),
                    format!(
                        "No edge. The model does not predict volatility better than just using \
                         the recent average (median R² = {median_r2:.2}). Don't deploy this."
                    ),
                    false,
                )
            }
        }
        MlTarget::Direction => {
            let above = folds.iter().filter(|f| f.oos_directional_accuracy > 0.50).count();
            let consistent = above * 2 > folds.len();
            if median_dir >= 0.53 && consistent {
                (
                    "weak".into(),
                    format!(
                        "Weak directional signal. Out-of-sample the model is right on direction \
                         {:.0}% of the time (above {}/{} folds) — slightly better than a coin flip, \
                         but small edges are usually eaten by trading fees. Validate net of costs \
                         before trusting it.",
                        median_dir * 100.0,
                        above,
                        folds.len()
                    ),
                    false,
                )
            } else {
                (
                    "no_edge".into(),
                    format!(
                        "No edge. Out-of-sample direction accuracy is {:.0}% — a coin flip. Price \
                         direction is near-unpredictable from indicators; consider the volatility \
                         target instead, which is learnable.",
                        median_dir * 100.0
                    ),
                    false,
                )
            }
        }
    }
}

/// **The actual training pipeline.** Given a ready dataset, does:
///
/// 1. **Train/val split** — last 20% of samples held out as a chronological
///    validation set (no shuffle).
/// 2. **Normalisation** — compute per-column mean/std on the train portion
///    only, then z-score the whole dataset using those values.
/// 3. **Walk-forward CV** (diagnostic only) — chronological folds over the
///    train portion to check generalisation across time.
/// 4. **Final fit** — train one MLP on the full train portion with Adam +
///    backprop + early stopping.
/// 5. **Metrics & feature importance** — score on the holdout and compute
///    permutation importance for each input feature.
///
/// Exposed publicly so the backtest path can reuse the exact same training
/// pipeline as the production endpoint without going back to disk.
pub fn train_model_from_dataset(
    features: Vec<Vec<f64>>,
    labels: Vec<f64>,
    feature_keys: Vec<String>,
    ml_config: &MlConfig,
) -> Result<MlModel> {
    // ----- Read hyperparameters from the bot config (with defaults) -----
    // These are the knobs the user can turn. Defaults are chosen to be safe
    // for a few-thousand-bar dataset of low-dim technical features.

    // Magnitude below which the consuming strategy ignores the prediction.
    let prediction_threshold = ml_config
        .prediction_threshold
        .and_then(|value| value.to_f64())
        .unwrap_or(0.002);
    // Linear or MLP.
    let model_kind = ml_config
        .model_type
        .as_deref()
        .map(ModelKind::parse)
        .unwrap_or_default();
    // ReLU / tanh / identity for hidden layers (output is always identity).
    let activation = ml_config
        .activation
        .as_deref()
        .map(Activation::parse)
        .unwrap_or(Activation::Relu);
    // Hidden-layer widths, e.g. [16, 8] = 16 neurons then 8 neurons.
    let hidden_layers = ml_config
        .hidden_layers
        .clone()
        .unwrap_or_else(default_hidden_layers);
    // How many walk-forward folds to run. 0 = skip CV.
    let walk_forward_folds = ml_config.walk_forward_folds.unwrap_or(0);
    let want_importance = ml_config.feature_importance.unwrap_or(true);

    // Fraction of the dataset held out for the final validation set.
    let validation_split = ml_config.validation_split.unwrap_or(0.2).clamp(0.0, 0.5);
    // Max passes through the training set. Adam usually plateaus way before this.
    let epochs = ml_config.epochs.unwrap_or(200);
    // Step size for the Adam optimiser. Bigger = faster but jumpier.
    let learning_rate = ml_config.learning_rate.unwrap_or(0.005);
    // Mini-batch size — how many samples are averaged per weight update.
    let batch_size = ml_config.batch_size.unwrap_or(64);
    // L2 weight decay strength — penalises large weights, reduces overfit.
    let l2_regularization = ml_config.l2_regularization.unwrap_or(0.0001);
    // Stop training if val loss hasn't improved for this many epochs.
    let early_stop_patience = ml_config.early_stop_patience.unwrap_or(15);

    // Network architecture = list of hidden-layer widths. Empty for Linear.
    let architecture = match model_kind {
        ModelKind::Linear => Vec::new(),
        ModelKind::Mlp => hidden_layers,
    };

    // ----- Chronological train/val split -----
    let total_samples = features.len();
    let val_len = if total_samples > 20 {
        ((total_samples as f64) * validation_split).round() as usize
    } else {
        0
    };
    let train_len = total_samples.saturating_sub(val_len).max(1);

    // Normalise on the *training prefix only* so the validation set never
    // contributes to the mean/std it's being scored against. This is the
    // single most important defence against data leakage.
    let (feature_means, feature_stds) = compute_normalisation(&features[..train_len]);
    let normalised: Vec<Vec<f64>> = features
        .iter()
        .map(|row| {
            row.iter()
                .enumerate()
                .map(|(idx, v)| (v - feature_means[idx]) / feature_stds[idx])
                .collect()
        })
        .collect();

    // Standardise the LABEL the same way (mean/std from the training prefix
    // only). Without this, small-magnitude targets (returns ~1e-3, realized vol
    // ~8e-4) force the output weights to be tiny, and the L2 penalty then drives
    // them to zero — the network collapses to predicting the mean (R²≈0, every
    // permutation importance 0). Training in standardised label space keeps the
    // required weights O(1) so L2 leaves them alone. We fold the inverse
    // transform back into the output layer after fitting (see below), so the
    // deployed model still emits raw-scale predictions and nothing downstream
    // (predict_return, snapshots) needs to change.
    let (label_mean, label_std) = compute_label_normalisation(&labels[..train_len]);
    let norm_labels: Vec<f64> = labels.iter().map(|y| (y - label_mean) / label_std).collect();

    // Walk-forward CV over the training prefix. Pure diagnostic — we still
    // refit on the full training prefix afterwards for the deployable model.
    // The point is to see if the model is consistent across different time
    // slices, or if it only works on one particular regime.
    let walk_forward = if walk_forward_folds >= 2 {
        Some(run_walk_forward_cv(
            &normalised[..train_len],
            &norm_labels[..train_len],
            &architecture,
            activation,
            walk_forward_folds,
            epochs,
            learning_rate,
            l2_regularization,
            batch_size,
            early_stop_patience,
        ))
    } else {
        None
    };

    // ----- Final fit -----
    // Indices addressed by position in the chronological dataset.
    let train_indices: Vec<usize> = (0..train_len).collect();
    let val_indices: Vec<usize> = if val_len == 0 {
        Vec::new()
    } else {
        (train_len..total_samples).collect()
    };

    // This is the actual training loop — see `train_mlp_adam` below.
    let (mut layers, epochs_run) = train_mlp_adam(
        &normalised,
        &norm_labels,
        &train_indices,
        &val_indices,
        &architecture,
        activation,
        epochs,
        learning_rate,
        l2_regularization,
        batch_size,
        early_stop_patience,
    );

    let kind = if architecture.is_empty() {
        ModelKind::Linear
    } else {
        ModelKind::Mlp
    };

    // ----- Diagnostics on the final model -----
    // Computed in standardised-label space (the space the layers currently
    // predict in). val_r2 and directional accuracy are invariant to the linear
    // label transform; loss/MAE are converted back to raw return units below so
    // TrainMetrics keeps its historical meaning.
    let train_loss_norm = mse_on_indices(&normalised, &norm_labels, &train_indices, &layers);
    let (val_loss_norm, val_mae_norm, val_da, val_r2) = if val_indices.is_empty() {
        (train_loss_norm, 0.0, 0.0, 0.0)
    } else {
        validation_metrics(&normalised, &norm_labels, &val_indices, &layers)
    };
    // MSE scales by σ², MAE by σ when we undo the label standardisation.
    let train_loss = train_loss_norm * label_std * label_std;
    let val_loss = val_loss_norm * label_std * label_std;
    let val_mae = val_mae_norm * label_std;

    let walk_forward_folds_metrics = walk_forward.unwrap_or_default();

    let trained_at_unix_ms = chrono::Utc::now().timestamp_millis();
    let metrics = TrainMetrics {
        model_type: kind.name().to_string(),
        samples: total_samples,
        train_samples: train_len,
        val_samples: val_len,
        feature_count: feature_keys.len(),
        final_train_loss: train_loss,
        final_val_loss: val_loss,
        val_mae,
        val_r2,
        val_directional_accuracy: val_da,
        walk_forward_folds: walk_forward_folds_metrics,
        epochs_run,
        trained_at_unix_ms,
    };

    // Permutation importance is O(features × val_samples) extra forward
    // passes — gated behind a config flag because it can be expensive on
    // large feature sets.
    let importance = if want_importance && !val_indices.is_empty() {
        Some(permutation_importance(
            &normalised,
            &norm_labels,
            &val_indices,
            &layers,
            &feature_keys,
        ))
    } else {
        None
    };

    // Fold the inverse label standardisation into the output layer so the model
    // emits RAW-scale predictions. The output neuron is identity-activated, so
    // `raw = σ·(w·h + b) + μ = (σ·w)·h + (σ·b + μ)` is exact: scale its weights
    // by σ and shift its bias. Do this AFTER all diagnostics (which run in
    // standardised space) so they aren't corrupted.
    if let Some(output) = layers.last_mut() {
        for row in &mut output.weights {
            for w in row.iter_mut() {
                *w *= label_std;
            }
        }
        for b in &mut output.biases {
            *b = *b * label_std + label_mean;
        }
    }

    Ok(MlModel {
        kind,
        layers,
        feature_means,
        feature_stds,
        feature_specs: if feature_keys.iter().any(|k| is_ext_key(k)) {
            ml_config.feature_specs.clone()
        } else {
            None
        },
        feature_keys,
        prediction_threshold,
        train_metrics: Some(metrics),
        feature_importance: importance,
    })
}

// -----------------------------------------------------------------------------
// Walk-forward CV (chronological folds, no leakage)
// -----------------------------------------------------------------------------

/// **Walk-forward cross-validation** with expanding training windows.
///
/// Layout for `folds = 4`, dataset of length `n`, fold size `f = n / 5`:
///
/// ```text
///   Fold 1:  [train: 0..f  ]  [val: f..2f ]
///   Fold 2:  [train: 0..2f ]  [val: 2f..3f]
///   Fold 3:  [train: 0..3f ]  [val: 3f..4f]
///   Fold 4:  [train: 0..4f ]  [val: 4f..n ]
/// ```
///
/// Each fold trains a *fresh* model on its train slice and scores it on the
/// val slice. The result is one [`FoldMetric`] per fold. Consistent metrics
/// across folds = the model is learning a stable pattern. Degrading metrics
/// in later folds = the model worked on one regime but not on what came
/// after — a strong sign it won't help live trading either.
///
/// **Critical:** never random-shuffle financial time-series before splitting.
/// Training on bars from May and validating on bars from January would let
/// the model "cheat" by learning patterns that include knowledge of the
/// future. Walk-forward keeps the chronology intact.
#[allow(clippy::too_many_arguments)]
fn run_walk_forward_cv(
    features: &[Vec<f64>],
    labels: &[f64],
    architecture: &[usize],
    activation: Activation,
    folds: usize,
    epochs: usize,
    learning_rate: f64,
    l2_regularization: f64,
    batch_size: usize,
    early_stop_patience: usize,
) -> Vec<FoldMetric> {
    let n = features.len();
    if n < (folds + 1) * 5 {
        // Too few samples for the requested fold count to produce a useful
        // signal — bail out instead of returning misleading zero-sized folds.
        return Vec::new();
    }
    let fold_size = n / (folds + 1);
    let mut out = Vec::with_capacity(folds);
    for fold in 0..folds {
        // Expanding window: each fold trains on everything before its val
        // slice. The 1st fold trains on `fold_size` samples and validates on
        // the next `fold_size`, the 2nd trains on `2*fold_size`, etc.
        let train_end = fold_size * (fold + 1);
        let val_end = (train_end + fold_size).min(n);
        if val_end <= train_end {
            continue;
        }
        let train_indices: Vec<usize> = (0..train_end).collect();
        let val_indices: Vec<usize> = (train_end..val_end).collect();
        let (layers, _) = train_mlp_adam(
            features,
            labels,
            &train_indices,
            &val_indices,
            architecture,
            activation,
            epochs,
            learning_rate,
            l2_regularization,
            batch_size,
            early_stop_patience,
        );
        let (val_loss, val_mae, val_da, _val_r2) =
            validation_metrics(features, labels, &val_indices, &layers);
        out.push(FoldMetric {
            fold: fold + 1,
            train_samples: train_end,
            val_samples: val_indices.len(),
            val_loss,
            val_mae,
            val_directional_accuracy: val_da,
        });
    }
    out
}

// -----------------------------------------------------------------------------
// Backprop + Adam — supports zero hidden layers (linear) and any depth MLP
// -----------------------------------------------------------------------------

/// **The training loop.** Mini-batch stochastic gradient descent with the
/// Adam optimiser, backpropagation, and early stopping.
///
/// **Mini-batch SGD:** instead of computing the gradient on all training
/// samples at once (expensive) or one at a time (noisy), we average gradients
/// over a small *batch* of samples (default 64) and apply one update per
/// batch. That's a sweet spot of speed + stability.
///
/// **One epoch** = one full pass through the training set, with samples
/// shuffled into random batches. The default cap is 200 epochs but early
/// stopping usually kicks in long before that.
///
/// **Early stopping:** after each epoch we measure loss on the validation set
/// (or training set if no val set). If it doesn't improve for `patience`
/// epochs in a row, we stop. We always remember the weights from whichever
/// epoch had the best val loss (`best_layers`) and return those — not the
/// last epoch's weights, which might already be overfit.
#[allow(clippy::too_many_arguments)]
fn train_mlp_adam(
    features: &[Vec<f64>],
    labels: &[f64],
    train_indices: &[usize],
    val_indices: &[usize],
    architecture: &[usize],
    activation: Activation,
    epochs: usize,
    learning_rate: f64,
    l2_regularization: f64,
    batch_size: usize,
    early_stop_patience: usize,
) -> (Vec<Layer>, usize) {
    let feature_count = features.first().map(|f| f.len()).unwrap_or(0);
    // Build the network: random weights, zero biases, one layer per hidden
    // width + one output layer.
    let mut layers = init_layers(feature_count, architecture, activation);
    // Adam keeps running averages of past gradients per weight (see AdamState).
    let mut adam = AdamState::new(&layers);

    // Snapshot of the best-so-far weights — what we'll actually return.
    let mut best_layers = layers.clone();
    let mut best_loss = f64::INFINITY;
    let mut without_improve = 0usize;
    let mut order: Vec<usize> = train_indices.to_vec();
    // `t` = step counter for Adam's bias-correction formula.
    let mut t = 0usize;
    let mut completed_epochs = 0usize;

    for _epoch in 1..=epochs {
        // Shuffle the order in which training samples are visited each epoch.
        // This keeps the model from learning patterns tied to the iteration
        // order rather than the data.
        let mut rng = rng();
        order.shuffle(&mut rng);

        // Process the training set in mini-batches.
        for batch in order.chunks(batch_size.max(1)) {
            t += 1;
            // `grads` accumulates per-weight ∂L/∂w over the batch. Same shape
            // as `layers` but filled with zeros.
            let mut grads = ZeroLikeLayers::new(&layers);
            // Sum gradients from every sample in the batch (backprop happens
            // inside accumulate_gradients).
            for &idx in batch {
                accumulate_gradients(&layers, &features[idx], labels[idx], &mut grads);
            }
            // Average over the batch — we want the mean gradient, not the sum.
            let bn = batch.len().max(1) as f64;
            grads.scale(1.0 / bn);
            // Add the L2 weight-decay term. Mathematically it's the gradient
            // of `λ * Σ w²` w.r.t. each weight, which is `2λw` (constant 2
            // folded into `l2_regularization`).
            grads.add_l2(&layers, l2_regularization);
            // Apply one Adam update step — adjusts every weight in `layers`
            // in-place using the running gradient statistics.
            adam.apply(&mut layers, &grads, learning_rate, t);
        }

        // End-of-epoch evaluation: have we improved on the held-out set?
        let loss = if val_indices.is_empty() {
            mse_on_indices(features, labels, train_indices, &layers)
        } else {
            mse_on_indices(features, labels, val_indices, &layers)
        };
        completed_epochs = _epoch;
        if loss + 1e-9 < best_loss {
            // New best. Remember these weights and reset the patience counter.
            best_loss = loss;
            best_layers = layers.clone();
            without_improve = 0;
        } else {
            without_improve += 1;
            if without_improve >= early_stop_patience {
                // The model has stopped improving on the holdout — further
                // training would just overfit. Stop and return the best
                // weights we've seen so far.
                break;
            }
        }
    }

    (best_layers, completed_epochs)
}

/// Build the layer stack with random starting weights.
///
/// For an architecture `[16, 8]` with 10 input features, this produces:
/// - Layer 0: 10 → 16, ReLU (hidden)
/// - Layer 1: 16 → 8,  ReLU (hidden)
/// - Layer 2: 8  → 1,  Identity (output / regression head)
///
/// The output layer is always 1 neuron with identity activation because we
/// want a single real-valued prediction that can be positive or negative.
fn init_layers(feature_count: usize, architecture: &[usize], activation: Activation) -> Vec<Layer> {
    let mut layers = Vec::with_capacity(architecture.len() + 1);
    let mut input_dim = feature_count;
    let mut rng = rng();

    for &hidden in architecture {
        layers.push(random_layer(&mut rng, input_dim, hidden, activation));
        input_dim = hidden;
    }
    // Output layer (regression head — identity activation).
    layers.push(random_layer(&mut rng, input_dim, 1, Activation::Identity));
    layers
}

/// Create one layer with sensibly-randomised starting weights.
///
/// **Why initialisation matters:** if every weight starts at 0, every neuron
/// computes the same thing, gets the same gradient, and stays identical
/// forever. We need random starting values to break that symmetry. But the
/// *scale* of those randoms matters — too big and activations explode, too
/// small and gradients vanish.
///
/// **He initialisation** (for ReLU): draw weights from `N(0, σ²)` with
/// `σ = sqrt(2 / fan_in)`. The factor of 2 compensates for ReLU killing
/// half the activations on average. Empirically keeps signals well-scaled
/// through a ReLU network.
///
/// **Xavier / Glorot initialisation** (for tanh/identity): same idea but
/// `σ = sqrt(1 / fan_in)`. No factor of 2 because these activations don't
/// zero out half their inputs.
fn random_layer<R: Rng>(rng: &mut R, in_dim: usize, out_dim: usize, activation: Activation) -> Layer {
    // He initialisation for ReLU, Xavier for tanh/identity.
    let scale = match activation {
        Activation::Relu => (2.0_f64 / in_dim.max(1) as f64).sqrt(),
        _ => (1.0_f64 / in_dim.max(1) as f64).sqrt(),
    };
    let mut weights = Vec::with_capacity(out_dim);
    for _ in 0..out_dim {
        let mut row = Vec::with_capacity(in_dim);
        for _ in 0..in_dim {
            // Draw from N(0, scale²) via the Box-Muller transform: turn two
            // uniforms in [0,1) into one standard normal sample. The clamp
            // on `u1` keeps us from taking log(0) when the RNG returns 0.
            let u1: f64 = rng.random::<f64>().clamp(1e-12_f64, 1.0_f64);
            let u2: f64 = rng.random::<f64>();
            let z = (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos();
            row.push(z * scale);
        }
        weights.push(row);
    }
    // Biases start at 0 — there's no symmetry issue with biases, and zero
    // is a fine starting point for both ReLU and identity.
    let biases = vec![0.0; out_dim];
    Layer {
        weights,
        biases,
        activation,
    }
}

/// A scratch buffer of "same shape as the network's layers, all zeros". Used
/// to accumulate per-weight gradients across a mini-batch before applying
/// them.
#[derive(Debug, Clone)]
struct ZeroLikeLayers {
    weights: Vec<Vec<Vec<f64>>>,
    biases: Vec<Vec<f64>>,
}

impl ZeroLikeLayers {
    fn new(layers: &[Layer]) -> Self {
        let weights = layers
            .iter()
            .map(|l| l.weights.iter().map(|row| vec![0.0; row.len()]).collect())
            .collect();
        let biases = layers.iter().map(|l| vec![0.0; l.biases.len()]).collect();
        Self { weights, biases }
    }
    /// Multiply every gradient by `k`. Used to divide by batch size after
    /// summing per-sample gradients (turning sum → mean).
    fn scale(&mut self, k: f64) {
        for layer in &mut self.weights {
            for row in layer {
                for w in row {
                    *w *= k;
                }
            }
        }
        for layer in &mut self.biases {
            for b in layer {
                *b *= k;
            }
        }
    }
    /// **L2 regularisation contribution to the gradient.**
    ///
    /// Adding `λ * Σ w²` to the loss makes the gradient w.r.t. each weight
    /// include an extra `2λw` term. We fold the constant 2 into `l2`. The
    /// effect is to pull weights toward zero each update — small weights are
    /// kept small, large weights get pulled down. The model can still grow a
    /// weight large if the data really demands it, but only if the
    /// data-driven gradient outweighs the decay.
    ///
    /// Why this helps: overfitting often shows up as weights growing
    /// arbitrarily large to memorise noisy training points. Bounding their
    /// magnitude → simpler, more general model.
    ///
    /// Biases are NOT regularised — that's standard practice. Biases don't
    /// contribute to model complexity in the same way weights do.
    fn add_l2(&mut self, layers: &[Layer], l2: f64) {
        if l2 == 0.0 {
            return;
        }
        for (li, layer) in layers.iter().enumerate() {
            for (i, row) in layer.weights.iter().enumerate() {
                for (j, w) in row.iter().enumerate() {
                    self.weights[li][i][j] += l2 * w;
                }
            }
        }
    }
}

/// **Adam optimiser state.** "Adam" = "Adaptive Moment Estimation".
///
/// For every weight in the network we keep two extra numbers across updates:
/// - `m` ("first moment") — exponentially-weighted moving average of past
///   gradients. Smooths out noise → momentum-like behaviour.
/// - `v` ("second moment") — moving average of past *squared* gradients.
///   Tracks how big the gradients have been recently.
///
/// The update is `w -= lr * m_hat / (sqrt(v_hat) + ε)`. Dividing by
/// `sqrt(v_hat)` is the "adaptive" part: weights with large recent gradients
/// get *smaller* effective steps (because we divide by something big),
/// weights with small recent gradients get larger steps. Result: every weight
/// makes consistent progress regardless of how noisy/quiet its raw gradient is.
///
/// Default hyperparameters `β₁=0.9, β₂=0.999, ε=1e-8` are the values from the
/// original Adam paper and almost universally just work.
struct AdamState {
    m_w: Vec<Vec<Vec<f64>>>,
    v_w: Vec<Vec<Vec<f64>>>,
    m_b: Vec<Vec<f64>>,
    v_b: Vec<Vec<f64>>,
}

impl AdamState {
    fn new(layers: &[Layer]) -> Self {
        let zero = ZeroLikeLayers::new(layers);
        Self {
            m_w: zero.weights.clone(),
            v_w: zero.weights,
            m_b: zero.biases.clone(),
            v_b: zero.biases,
        }
    }

    /// Apply one Adam update to every weight and bias.
    ///
    /// `t` is the global step counter (1, 2, 3, …). Adam includes a
    /// bias-correction step because `m` and `v` start at zero and are biased
    /// toward zero for the first few updates — dividing by `1 - β^t`
    /// compensates.
    fn apply(&mut self, layers: &mut [Layer], grads: &ZeroLikeLayers, lr: f64, t: usize) {
        let beta1 = 0.9_f64;
        let beta2 = 0.999_f64;
        let eps = 1e-8_f64;
        // Bias-correction denominators. After many steps these → 1 and the
        // correction stops mattering.
        let bc1 = 1.0 - beta1.powi(t as i32);
        let bc2 = 1.0 - beta2.powi(t as i32);
        for (li, layer) in layers.iter_mut().enumerate() {
            for (i, row) in layer.weights.iter_mut().enumerate() {
                for (j, w) in row.iter_mut().enumerate() {
                    let g = grads.weights[li][i][j];
                    // m = β₁ * m_prev + (1 - β₁) * g   ← momentum-like average
                    let m = beta1 * self.m_w[li][i][j] + (1.0 - beta1) * g;
                    // v = β₂ * v_prev + (1 - β₂) * g²  ← squared-gradient average
                    let v = beta2 * self.v_w[li][i][j] + (1.0 - beta2) * g * g;
                    self.m_w[li][i][j] = m;
                    self.v_w[li][i][j] = v;
                    // Weight update: subtract a step proportional to the
                    // smoothed gradient, normalised by recent gradient size.
                    *w -= lr * (m / bc1) / ((v / bc2).sqrt() + eps);
                }
            }
            // Same update rule for the biases.
            for (i, b) in layer.biases.iter_mut().enumerate() {
                let g = grads.biases[li][i];
                let m = beta1 * self.m_b[li][i] + (1.0 - beta1) * g;
                let v = beta2 * self.v_b[li][i] + (1.0 - beta2) * g * g;
                self.m_b[li][i] = m;
                self.v_b[li][i] = v;
                *b -= lr * (m / bc1) / ((v / bc2).sqrt() + eps);
            }
        }
    }
}

/// Forward pass that ALSO stores per-layer activations, so the caller can
/// backprop through them. Returns `(activations including input, scalar pred)`.
///
/// Plain inference doesn't need the intermediate activations — but
/// backpropagation does, because the chain-rule expression for each layer's
/// weight gradient is `delta[i] * previous_layer_activation[j]`. So during
/// training we cache them.
fn forward_with_cache(layers: &[Layer], input: &[f64]) -> (Vec<Vec<f64>>, f64) {
    let mut activations = Vec::with_capacity(layers.len() + 1);
    // activations[0] is the input itself — convenient when backprop reaches
    // the first hidden layer and needs to multiply by the input values.
    activations.push(input.to_vec());
    for layer in layers {
        let prev = activations.last().expect("non-empty");
        let mut next = Vec::with_capacity(layer.biases.len());
        for (i, bias) in layer.biases.iter().enumerate() {
            let z: f64 = layer.weights[i]
                .iter()
                .zip(prev.iter())
                .map(|(w, x)| w * x)
                .sum::<f64>()
                + bias;
            next.push(layer.activation.apply(z));
        }
        activations.push(next);
    }
    let pred = activations
        .last()
        .and_then(|v| v.first().copied())
        .unwrap_or(0.0);
    (activations, pred)
}

/// **Backpropagation.** Given one training sample `(input, label)`, computes
/// the partial derivative of the loss w.r.t. *every* weight and bias in the
/// network — and adds those into the shared `grads` buffer.
///
/// **The chain rule, made concrete:**
///
/// Loss `L = (pred - label)²`. We want `∂L/∂w` for every weight `w`. Doing
/// this by hand for every weight in even a tiny network would be insane.
/// Backprop is just a clever bookkeeping trick that computes them all in one
/// backward pass.
///
/// **The recipe (per layer, working from output → input):**
///
/// 1. Start with `delta = ∂L/∂y_pred = 2 * (pred - label)`. We absorb the
///    constant 2 into the learning rate and use `(pred - label)` directly.
/// 2. For each layer (going backwards):
///    - Multiply `delta` by the activation's derivative. This converts
///      "gradient w.r.t. the layer's *output*" into "gradient w.r.t. the
///      layer's pre-activation `z`".
///    - The weight gradient is `delta[i] * prev_activation[j]` — the
///      contribution this weight made to the error is its inputs times how
///      sensitive the output is to it. The bias gradient is just `delta[i]`.
///    - Propagate `delta` to the previous layer using the transpose of this
///      layer's weight matrix: `delta_prev[j] = Σᵢ W[i][j] * delta[i]`.
fn accumulate_gradients(
    layers: &[Layer],
    input: &[f64],
    label: f64,
    grads: &mut ZeroLikeLayers,
) {
    let (activations, pred) = forward_with_cache(layers, input);
    // dL/dy_pred for MSE = 2 * (pred - label); the constant 2 is folded into
    // the learning rate so we use (pred - label) directly.
    let mut delta: Vec<f64> = vec![pred - label];

    for li in (0..layers.len()).rev() {
        let layer = &layers[li];
        let prev = &activations[li];     // input to this layer
        let cur = &activations[li + 1];  // output of this layer

        // Apply activation derivative element-wise *first* (output of this
        // layer is `activation(z)` and we received delta w.r.t. that output).
        // After this multiply, `delta[i]` = ∂L/∂z[i].
        for (i, d) in delta.iter_mut().enumerate() {
            *d *= layer.activation.derivative_from_output(cur[i]);
        }

        // Accumulate gradients for weights[i][j] = delta[i] * prev[j].
        // Bias gradient is just delta[i] (a bias acts on a constant input 1).
        for (i, row_grad) in grads.weights[li].iter_mut().enumerate() {
            for (j, g) in row_grad.iter_mut().enumerate() {
                *g += delta[i] * prev[j];
            }
            grads.biases[li][i] += delta[i];
        }

        // Propagate delta backwards to the previous layer:
        //   delta_prev[j] = Σᵢ (W[i][j] * delta[i])
        // This is the transposed weight matrix multiplied by the current
        // delta — the chain rule at work.
        if li > 0 {
            let in_dim = prev.len();
            let mut next_delta = vec![0.0; in_dim];
            for (i, row) in layer.weights.iter().enumerate() {
                let d = delta[i];
                for (j, w) in row.iter().enumerate() {
                    next_delta[j] += d * w;
                }
            }
            delta = next_delta;
        }
    }
}

// -----------------------------------------------------------------------------
// Diagnostics — how we measure if the model is any good
// -----------------------------------------------------------------------------

/// **Mean Squared Error** over a set of samples. This is the loss function
/// the trainer is trying to minimise.
///
/// `MSE = (1/N) * Σ (pred - label)²`
///
/// Squaring (rather than absolute value) penalises big errors much more than
/// small ones — being off by 0.1 contributes 0.01 to the sum; being off by
/// 1.0 contributes 1.0. This makes MSE a good fit for regression problems
/// where occasional large mistakes are worse than many small ones.
fn mse_on_indices(features: &[Vec<f64>], labels: &[f64], indices: &[usize], layers: &[Layer]) -> f64 {
    if indices.is_empty() {
        return 0.0;
    }
    let mut sum = 0.0;
    for &idx in indices {
        let (_, pred) = forward_with_cache(layers, &features[idx]);
        let err = pred - labels[idx];
        sum += err * err;
    }
    sum / indices.len() as f64
}

/// Compute the four headline validation metrics in one pass:
///
/// - **MSE** — same as `mse_on_indices`. Lower is better.
/// - **MAE** — mean absolute error, in raw label units. More interpretable
///   than MSE because it's in the same units as the prediction (e.g. an MAE
///   of 0.003 means "on average the model is off by 0.3% in return units").
/// - **Directional accuracy** — fraction of validation rows where the sign
///   of the prediction matches the sign of the realised return. > 0.5 means
///   better than coin-flip on direction. This is the metric the trading
///   signal cares about most — magnitude doesn't matter if the bot is just
///   going to threshold the sign anyway.
/// - **R²** ("coefficient of determination") — measures how much of the
///   variance in the label is explained by the model's predictions.
///   - R² = 1.0 → perfect predictions.
///   - R² = 0.0 → no better than always predicting the mean.
///   - R² < 0  → *worse* than always predicting the mean. Bad sign.
///   Computed as `1 - residual_sum_of_squares / total_sum_of_squares`.
fn validation_metrics(
    features: &[Vec<f64>],
    labels: &[f64],
    indices: &[usize],
    layers: &[Layer],
) -> (f64, f64, f64, f64) {
    if indices.is_empty() {
        return (0.0, 0.0, 0.0, 0.0);
    }
    let n = indices.len() as f64;
    let mut mse = 0.0;
    let mut mae = 0.0;
    let mut directional = 0usize;
    let mut sum_y = 0.0;
    let mut sum_y_sq = 0.0;
    let mut residual_sq = 0.0;

    for &idx in indices {
        let (_, pred) = forward_with_cache(layers, &features[idx]);
        let y = labels[idx];
        let err = pred - y;
        mse += err * err;
        mae += err.abs();
        sum_y += y;
        sum_y_sq += y * y;
        residual_sq += err * err;
        // Same-sign check for directional accuracy. (Predicting 0 exactly
        // doesn't count for either direction — rare in practice.)
        if (pred > 0.0 && y > 0.0) || (pred < 0.0 && y < 0.0) {
            directional += 1;
        }
    }
    let mean_y = sum_y / n;
    // Total sum of squares = Σ (y - mean_y)² = Σ y² - n * mean_y².
    let total_ss = sum_y_sq - n * mean_y * mean_y;
    let r2 = if total_ss > 1e-12 {
        1.0 - residual_sq / total_ss
    } else {
        0.0
    };
    (mse / n, mae / n, directional as f64 / n, r2)
}

/// **Permutation feature importance.**
///
/// Idea: how much does the model rely on each input feature? Measure by
/// breaking it deliberately and seeing how much worse the predictions get.
///
/// For each feature in turn:
/// 1. Take the validation-set column for that feature.
/// 2. Randomly shuffle it — this destroys the link between that feature and
///    the label, but keeps the column's *distribution* identical (so we're
///    not just feeding the model out-of-range values).
/// 3. Score MSE on the validation set with that column shuffled.
/// 4. `importance = permuted_mse - baseline_mse`. The bigger this gap, the
///    more the model depended on that feature for its predictions.
///
/// Result: a ranked list of features. The dashboard ML tab renders this as
/// a bar chart so you can see at a glance which indicators the model
/// actually found useful.
///
/// Permutation importance is **model-agnostic** — it works on any model, not
/// just neural nets, and you don't have to peek at the model's weights to
/// compute it. The cost is O(features × val_samples) extra forward passes.
fn permutation_importance(
    features: &[Vec<f64>],
    labels: &[f64],
    indices: &[usize],
    layers: &[Layer],
    feature_keys: &[String],
) -> Vec<FeatureImportance> {
    let baseline = mse_on_indices(features, labels, indices, layers);
    let mut out = Vec::with_capacity(feature_keys.len());
    let mut rng = rng();
    for (j, name) in feature_keys.iter().enumerate() {
        // Build a shuffled copy of column `j` over the validation indices, then
        // score MSE with that column scrambled. Larger MSE rise = the feature
        // mattered more.
        let original: Vec<f64> = indices.iter().map(|&i| features[i][j]).collect();
        let mut shuffled = original.clone();
        shuffled.shuffle(&mut rng);
        let mut sum = 0.0;
        for (k, &idx) in indices.iter().enumerate() {
            let mut row = features[idx].clone();
            row[j] = shuffled[k];
            let (_, pred) = forward_with_cache(layers, &row);
            let err = pred - labels[idx];
            sum += err * err;
        }
        let permuted = sum / indices.len() as f64;
        // Clamp to ≥ 0: if shuffling actually *improved* the MSE, that
        // feature was effectively noise and we'd rather report 0 than a
        // misleading negative score.
        let importance = (permuted - baseline).max(0.0);
        out.push(FeatureImportance {
            feature: name.clone(),
            importance,
        });
    }
    // Sort descending so the UI renders most-important first.
    out.sort_by(|a, b| {
        b.importance
            .partial_cmp(&a.importance)
            .unwrap_or(std::cmp::Ordering::Equal)
    });
    out
}

/// Legacy snapshot shim: when serialising a linear model, copy its single
/// layer's weights into the flat `weights` field so older readers still get
/// a usable model.
fn legacy_weights_for(kind: &ModelKind, layers: &[Layer]) -> Vec<f64> {
    match kind {
        ModelKind::Linear => layers
            .first()
            .and_then(|l| l.weights.first())
            .cloned()
            .unwrap_or_default(),
        ModelKind::Mlp => Vec::new(),
    }
}

fn legacy_bias_for(kind: &ModelKind, layers: &[Layer]) -> f64 {
    match kind {
        ModelKind::Linear => layers
            .first()
            .and_then(|l| l.biases.first())
            .copied()
            .unwrap_or(0.0),
        ModelKind::Mlp => 0.0,
    }
}

/// Compute per-feature mean and standard deviation over a dataset. Used to
/// build the normalisation parameters that get frozen into the trained model.
///
/// Mean is the obvious `Σ x / n`. Standard deviation is the *population* std
/// — `sqrt(Σ (x - mean)² / n)` — not the sample std. Either is fine here;
/// they only differ by a factor of `sqrt(n/(n-1))` which is ≈ 1 for our
/// sample sizes.
///
/// The `if *std == 0.0 { 1.0 }` guard prevents divide-by-zero downstream
/// when a feature is constant across the training set (which means it
/// carries no information anyway).
/// Mean and std of the label/target over the training prefix. Std is floored at
/// 1.0 when the labels are constant (or near it) so we never divide by ~0.
fn compute_label_normalisation(labels: &[f64]) -> (f64, f64) {
    let n = labels.len().max(1) as f64;
    let mean = labels.iter().sum::<f64>() / n;
    let var = labels.iter().map(|y| (y - mean) * (y - mean)).sum::<f64>() / n;
    let std = var.sqrt();
    (mean, if std == 0.0 { 1.0 } else { std })
}

fn compute_normalisation(features: &[Vec<f64>]) -> (Vec<f64>, Vec<f64>) {
    let feature_count = features.first().map(|f| f.len()).unwrap_or(0);
    let mut means = vec![0.0; feature_count];
    let mut stds = vec![0.0; feature_count];
    let n = features.len().max(1) as f64;
    // First pass: sums for the mean.
    for sample in features {
        for (idx, value) in sample.iter().enumerate() {
            means[idx] += value;
        }
    }
    for mean in &mut means {
        *mean /= n;
    }
    // Second pass: sums of squared deviations for the variance.
    for sample in features {
        for (idx, value) in sample.iter().enumerate() {
            let diff = value - means[idx];
            stds[idx] += diff * diff;
        }
    }
    for std in &mut stds {
        *std = (*std / n).sqrt();
        if *std == 0.0 {
            *std = 1.0;
        }
    }
    (means, stds)
}

fn default_hidden_layers() -> Vec<usize> {
    // Deliberately small — these features are low-dimensional (≤18) and the
    // training set is at most a few thousand bars; bigger nets just overfit.
    vec![16, 8]
}

// -----------------------------------------------------------------------------
// Public utilities reused by the API + backtest paths
// -----------------------------------------------------------------------------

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
    validate_feature_keys_with_specs(feature_keys, None)
}

/// Strict key validation. Indicator keys must be in the supported set;
/// `ext:<col>` keys must be producible by one of the configured
/// `feature_specs` (checked against `FeatureSpec::column_names`). Unknown
/// keys are hard errors — a typo must never train a model missing a feature.
fn validate_feature_keys_with_specs(
    feature_keys: &[String],
    specs: Option<&[crate::data::FeatureSpec]>,
) -> Result<()> {
    let supported = supported_feature_keys();
    let ext_available: std::collections::HashSet<String> = specs
        .map(|s| s.iter().flat_map(|sp| sp.column_names()).collect())
        .unwrap_or_default();
    let mut unknown = Vec::new();
    for key in feature_keys {
        if let Some(col) = key.strip_prefix(EXT_KEY_PREFIX) {
            if !ext_available.contains(col) {
                unknown.push(format!("{key} (no feature_spec produces \"{col}\")"));
            }
        } else if !supported.contains(&key.as_str()) {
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

/// The default 10 features used when no `feature_keys` is configured. Picked
/// to give the model a spread of momentum (RSI, ROC, MOM), trend (EMAs,
/// MACD, ADX), mean-reversion (Bollinger %, VWAP), and volatility (ATR)
/// signals, without redundancy.
pub fn ml_default_feature_keys() -> Vec<&'static str> {
    vec![
        "ema_short",
        "ema_long",
        "rsi",
        "macd_hist",
        "bollinger_pct",
        "vwap",
        "atr",
        "momentum",
        "roc",
        "adx",
    ]
}

/// The full set of features the user can pick from in `ml_config.feature_keys`.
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
        calculator.add_price_data(
            candle.open,
            candle.close,
            candle.volume,
            candle.high,
            candle.low,
        );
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

/// **Feature extraction.** Reads off the indicator values for the *current*
/// bar from a `TechnicalIndicatorCalculator` and returns them as a `Vec<f64>`
/// in the order specified by `feature_keys`.
///
/// This is the bridge between the indicator code (which produces `Decimal`s
/// of varying meaning — RSI is 0..100, MACD histogram is a small number near
/// 0, etc.) and the ML model (which just wants a flat vector of `f64`s).
///
/// Returns `None` if *any* requested feature can't be computed — e.g. asking
/// for a 14-period RSI on a calculator with only 5 bars of history. The
/// training loop drops those rows.
fn extract_features(
    calculator: &mut TechnicalIndicatorCalculator,
    current_price: Decimal,
    bot: &TradingBot,
    indicator_cfg: &IndicatorConfig,
    feature_keys: &[String],
) -> Option<Vec<f64>> {
    let params = indicator_params(indicator_cfg);
    // MACD returns three values from one calculation — only compute it once.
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
                // %B = (price - lower band) / (upper band - lower band) * 100.
                // 0 = at lower band, 100 = at upper band, > 100 = above upper.
                let (upper, lower, _) = calculator
                    .calculate_bollinger_bands(bot.bollinger_period as usize, params.bollinger_stddev)?;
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
        // Reject NaN / Inf — would corrupt the dataset and explode training.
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

/// **The label.** Computes the realised percentage return between `current`
/// and `future` prices, clipped to ±`label_clip`.
///
/// Why clip: a single flash-crash bar can produce a label of -90%, and the
/// MSE loss (which squares errors) would let that one outlier dominate
/// training. Capping at ±20% by default keeps training stable without
/// hiding "this was a moderately big move" signal.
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
            open_time_ms: kline.open_time,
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

// Silence the unused-import warning when feature `db-postgres` triggers
// alternate `FromStr` paths in this module's transitive deps.
#[allow(dead_code)]
fn _force_fromstr_used() -> Option<f64> {
    f64::from_str("0").ok()
}

#[cfg(test)]
impl ExtFeatures {
    fn for_test(cols: Vec<String>, by_time: HashMap<i64, Vec<f64>>) -> Self {
        Self { cols, by_time }
    }
}

#[cfg(test)]
mod ext_feature_tests {
    use super::*;
    use crate::data::{FeatureSpec, SeriesKind};
    use crate::research::{build_trading_bot, HistoricalRunnerConfig};

    fn bot() -> TradingBot {
        build_trading_bot(&HistoricalRunnerConfig::default()).expect("test bot")
    }

    fn ml_config_with(keys: &[&str], specs: Option<Vec<FeatureSpec>>) -> MlConfig {
        MlConfig {
            enabled: true,
            feature_keys: keys.iter().map(|s| s.to_string()).collect(),
            feature_specs: specs,
            ..MlConfig::default()
        }
    }

    #[test]
    fn ext_key_requires_covering_spec() {
        let no_specs = ml_config_with(&["price", "ext:funding_z"], None);
        assert!(resolve_feature_keys(&no_specs).is_err());

        let wrong_spec = ml_config_with(
            &["price", "ext:funding_z"],
            Some(vec![FeatureSpec::new(SeriesKind::TakerFlow)]),
        );
        assert!(resolve_feature_keys(&wrong_spec).is_err());

        let covered = ml_config_with(
            &["price", "ext:funding_z"],
            Some(vec![FeatureSpec::new(SeriesKind::Funding)]),
        );
        assert!(resolve_feature_keys(&covered).is_ok());

        // Plain indicator sets stay valid with no specs at all.
        let plain = ml_config_with(&["price", "rsi"], None);
        assert!(resolve_feature_keys(&plain).is_ok());
    }

    fn candles(n: usize) -> Vec<MlCandleInput> {
        (0..n)
            .map(|i| {
                let p = Decimal::from(100 + i as i64);
                MlCandleInput::from_ohlcv(p, p, p, p, Decimal::from(10))
                    .at_time((i as i64 + 1) * 300_000)
            })
            .collect()
    }

    #[test]
    fn ext_columns_interleave_in_configured_order() {
        let keys = vec![
            "ext:funding_z".to_string(),
            "price".to_string(),
            "ext:ofi_z".to_string(),
        ];
        let mut by_time = HashMap::new();
        for i in 0..10i64 {
            by_time.insert((i + 1) * 300_000, vec![0.5 + i as f64, -0.25]);
        }
        let ext = ExtFeatures::for_test(
            vec!["funding_z".to_string(), "ofi_z".to_string()],
            by_time,
        );
        let (features, _labels, kept) = build_dataset_for_target_ext(
            &candles(10),
            &bot(),
            &IndicatorConfig::default(),
            &keys,
            1,
            0.2,
            MlTarget::Direction,
            Some(&ext),
        );
        assert!(!features.is_empty());
        let row = &features[0];
        let idx = kept[0] as f64;
        assert_eq!(row.len(), 3);
        assert!((row[0] - (0.5 + idx)).abs() < 1e-12, "slot 0 = funding_z");
        assert!(row[1] >= 100.0, "slot 1 = price indicator");
        assert!((row[2] + 0.25).abs() < 1e-12, "slot 2 = ofi_z");
    }

    #[test]
    fn rows_without_ext_values_are_dropped_fail_closed() {
        let keys = vec!["price".to_string(), "ext:funding_z".to_string()];
        // Ext values only exist for the first 3 bars; bar 3 is NaN.
        let mut by_time = HashMap::new();
        by_time.insert(300_000, vec![1.0]);
        by_time.insert(600_000, vec![2.0]);
        by_time.insert(900_000, vec![f64::NAN]);
        let ext = ExtFeatures::for_test(vec!["funding_z".to_string()], by_time);
        let (features, _, kept) = build_dataset_for_target_ext(
            &candles(10),
            &bot(),
            &IndicatorConfig::default(),
            &keys,
            1,
            0.2,
            MlTarget::Direction,
            Some(&ext),
        );
        assert_eq!(features.len(), 2, "NaN and missing bars must drop");
        assert_eq!(kept, vec![0, 1]);

        // No table at all → every row drops (never a silent zero-fill).
        let (features, _, _) = build_dataset_for_target_ext(
            &candles(10),
            &bot(),
            &IndicatorConfig::default(),
            &keys,
            1,
            0.2,
            MlTarget::Direction,
            None,
        );
        assert!(features.is_empty());
    }

    /// Full e2e on the real corpus: train + walk-forward-validate a model
    /// mixing indicator features with `ext:funding_z`, then round-trip the
    /// snapshot. `#[ignore]`d (needs past_data and ~a minute of CPU); run:
    /// `cargo test --lib ext_funding_ml_trains -- --ignored --nocapture`
    #[test]
    #[ignore]
    fn ext_funding_ml_trains_and_validates_e2e() {
        let data_dir = concat!(env!("CARGO_MANIFEST_DIR"), "/past_data");
        let bot = bot();
        if !std::path::Path::new(data_dir)
            .join(&bot.symbol)
            .join("funding")
            .exists()
        {
            eprintln!("skipping: no funding CSV for {}", bot.symbol);
            return;
        }
        let ml_config = MlConfig {
            enabled: true,
            feature_keys: vec![
                "return".to_string(),
                "rsi".to_string(),
                "ext:funding_z".to_string(),
            ],
            feature_specs: Some(vec![FeatureSpec::new(SeriesKind::Funding)]),
            data_timeframe: Some("1h".to_string()),
            data_dir: Some(data_dir.to_string()),
            horizon: Some(12),
            min_samples: Some(300),
            epochs: Some(30),
            model_type: Some("linear".to_string()),
            feature_importance: Some(false),
            walk_forward_folds: Some(0),
            ..MlConfig::default()
        };
        let (model, report) =
            train_and_validate_for_bot(&bot, &IndicatorConfig::default(), &ml_config, 4)
                .expect("ext-ML training + validation runs end-to-end");
        assert!(model.has_ext_keys());
        assert!(report.n_folds >= 3, "expected >=3 WF folds, got {}", report.n_folds);
        eprintln!(
            "e2e verdict: {} (median OOS R2 {:.4}, folds {})",
            report.verdict, report.median_oos_r2, report.n_folds
        );
        // Snapshot round trip keeps the specs (live inference contract).
        let restored =
            MlModel::from_snapshot(model.to_snapshot()).expect("snapshot round-trips");
        assert!(restored.feature_specs().is_some_and(|s| !s.is_empty()));
    }

    #[test]
    fn snapshot_with_ext_keys_but_no_specs_refuses_to_load() {
        let snapshot = MlModelSnapshot {
            weights: vec![1.0, 1.0],
            bias: 0.0,
            feature_means: vec![0.0, 0.0],
            feature_stds: vec![1.0, 1.0],
            feature_keys: vec!["price".to_string(), "ext:funding_z".to_string()],
            prediction_threshold: 0.0,
            kind: None,
            layers: None,
            train_metrics: None,
            feature_importance: None,
            feature_specs: None,
        };
        assert!(MlModel::from_snapshot(snapshot.clone()).is_err());

        let with_specs = MlModelSnapshot {
            feature_specs: Some(vec![FeatureSpec::new(SeriesKind::Funding)]),
            ..snapshot
        };
        let model = MlModel::from_snapshot(with_specs).expect("loads with specs");
        assert!(model.has_ext_keys());

        // Ext-keyed model with no live ext values fails closed on inference.
        let calc = TechnicalIndicatorCalculator::default();
        assert!(model
            .predict_return_with_ext(
                &calc,
                Decimal::from(100),
                &bot(),
                &IndicatorConfig::default(),
                None,
            )
            .is_none());
    }
}
