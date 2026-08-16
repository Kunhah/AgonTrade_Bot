//! The trained model: two small multi-layer perceptrons behind one file.
//!
//! * the **chart-type head** decides what kind of picture arrived (candlestick,
//!   line, OHLC bar, or not-a-chart) so the extractor picks the right reader and
//!   refuses non-charts instead of hallucinating bars out of a selfie;
//! * the **glyph head** reads the numerals on the price axis, which is what
//!   turns pixel geometry into actual prices.
//!
//! Everything else in `vision` is deterministic computer vision. That split is
//! deliberate: classification and character recognition are genuinely learned
//! problems, while "where is the top of this candle" is a measurement, and a
//! measurement should be reproducible and auditable rather than inferred.
//!
//! The weights are plain JSON. The file is a few hundred kilobytes, diffable,
//! and carries a `version` plus a `trained_with` provenance string so a
//! deployed model can always be traced back to the run that produced it.

use serde::{Deserialize, Serialize};

/// Side of the square thumbnail the chart-type head sees.
///
/// Small on purpose. At 32x32 the patch is 1024 of 1032 inputs, and the head
/// spends its capacity memorising thumbnails: training loss collapses while
/// held-out candlestick accuracy sits near chance, because a candlestick and an
/// OHLC-bar chart look nearly identical once blurred to a thumbnail. The
/// structural statistics below are what actually separate the classes, so the
/// patch is kept only as coarse layout context and is no longer allowed to
/// dominate the input.
pub const CHART_INPUT_SIZE: usize = 16;
/// Number of inputs to the chart-type head: the downsampled ink patch plus the
/// summary statistics from `chart_type_features`.
pub const CHART_FEATURE_COUNT: usize = CHART_INPUT_SIZE * CHART_INPUT_SIZE + CHART_EXTRA_FEATURES;
/// Hand-computed features appended to the patch — run lengths, periodicity,
/// column occupancy and colour balance. These carry the marks' *shape*, which
/// is the whole distinction between the chart types and is exactly what a
/// downsample destroys.
pub const CHART_EXTRA_FEATURES: usize = 16;

/// Normalised glyph box fed to the OCR head.
pub const GLYPH_NORM_WIDTH: usize = 10;
pub const GLYPH_NORM_HEIGHT: usize = 14;
/// Glyph inputs: the normalised bitmap plus aspect ratio, fill ratio, and the
/// glyph's vertical placement inside its text line (which is the only thing
/// separating '.' from ',' and both from a small '0').
pub const GLYPH_EXTRA_FEATURES: usize = 4;
pub const GLYPH_FEATURE_COUNT: usize =
    GLYPH_NORM_WIDTH * GLYPH_NORM_HEIGHT + GLYPH_EXTRA_FEATURES;

/// Chart-type classes, in model class order. Order is part of the serialized
/// contract.
pub const CHART_CLASSES: [&str; 4] = ["candlestick", "line", "ohlc_bar", "not_a_chart"];

/// A dense ReLU layer stack ending in softmax. Deliberately tiny: the inputs
/// are low-resolution and the label sets are small, so a large network would
/// only memorise the synthetic renderer.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Mlp {
    pub input_size: usize,
    pub hidden_size: usize,
    pub output_size: usize,
    /// `hidden_size` rows of `input_size` weights.
    pub hidden_weights: Vec<Vec<f32>>,
    pub hidden_bias: Vec<f32>,
    /// `output_size` rows of `hidden_size` weights.
    pub output_weights: Vec<Vec<f32>>,
    pub output_bias: Vec<f32>,
}

impl Mlp {
    /// He-initialised network. The scale matters more than usual here: with
    /// zero-initialised hidden weights every hidden unit would receive an
    /// identical gradient and the layer would never differentiate.
    pub fn new(
        input_size: usize,
        hidden_size: usize,
        output_size: usize,
        rng: &mut super::rng::Rng,
    ) -> Self {
        let hidden_scale = (2.0 / input_size as f32).sqrt();
        let output_scale = (2.0 / hidden_size as f32).sqrt();
        Mlp {
            input_size,
            hidden_size,
            output_size,
            hidden_weights: (0..hidden_size)
                .map(|_| (0..input_size).map(|_| rng.normal() * hidden_scale).collect())
                .collect(),
            hidden_bias: vec![0.0; hidden_size],
            output_weights: (0..output_size)
                .map(|_| (0..hidden_size).map(|_| rng.normal() * output_scale).collect())
                .collect(),
            output_bias: vec![0.0; output_size],
        }
    }

    /// Structural validation. A model file is external input — it may be an old
    /// version, a truncated download, or the wrong artifact entirely — so every
    /// dimension is checked before inference rather than trusted into a panic.
    pub fn validate(&self, expected_input: usize, expected_output: usize) -> Result<(), String> {
        if self.input_size != expected_input {
            return Err(format!(
                "model expects {} inputs, this build produces {expected_input}",
                self.input_size
            ));
        }
        if self.output_size != expected_output {
            return Err(format!(
                "model has {} classes, this build expects {expected_output}",
                self.output_size
            ));
        }
        if self.hidden_size == 0 || self.input_size == 0 || self.output_size == 0 {
            return Err("model has a zero-sized layer".to_string());
        }
        if self.hidden_weights.len() != self.hidden_size
            || self.hidden_bias.len() != self.hidden_size
            || self.output_weights.len() != self.output_size
            || self.output_bias.len() != self.output_size
        {
            return Err("model layer shapes are inconsistent".to_string());
        }
        if self.hidden_weights.iter().any(|row| row.len() != self.input_size)
            || self.output_weights.iter().any(|row| row.len() != self.hidden_size)
        {
            return Err("model weight rows have the wrong width".to_string());
        }
        if self
            .hidden_weights
            .iter()
            .chain(self.output_weights.iter())
            .flatten()
            .chain(self.hidden_bias.iter())
            .chain(self.output_bias.iter())
            .any(|value| !value.is_finite())
        {
            return Err("model contains non-finite weights".to_string());
        }
        Ok(())
    }

    /// Hidden activations (post-ReLU). Exposed so training can reuse the
    /// forward pass it needs for backprop.
    pub fn hidden(&self, features: &[f32]) -> Vec<f32> {
        self.hidden_weights
            .iter()
            .zip(&self.hidden_bias)
            .map(|(row, bias)| {
                let sum: f32 = row.iter().zip(features).map(|(w, x)| w * x).sum();
                (sum + bias).max(0.0)
            })
            .collect()
    }

    /// Class probabilities. Returns `None` when the feature vector does not
    /// match the model — callers surface that as "model unavailable" rather
    /// than guessing.
    pub fn predict(&self, features: &[f32]) -> Option<Vec<f32>> {
        if features.len() != self.input_size {
            return None;
        }
        let hidden = self.hidden(features);
        let logits: Vec<f32> = self
            .output_weights
            .iter()
            .zip(&self.output_bias)
            .map(|(row, bias)| row.iter().zip(&hidden).map(|(w, h)| w * h).sum::<f32>() + bias)
            .collect();
        Some(softmax(&logits))
    }
}

/// Numerically stable softmax.
pub fn softmax(logits: &[f32]) -> Vec<f32> {
    let max = logits.iter().copied().fold(f32::NEG_INFINITY, f32::max);
    if !max.is_finite() {
        // Degenerate input: return a uniform distribution rather than NaNs, so
        // downstream confidence checks reject it on low confidence instead of
        // propagating a NaN through the response.
        return vec![1.0 / logits.len().max(1) as f32; logits.len()];
    }
    let mut values: Vec<f32> = logits.iter().map(|value| (value - max).exp()).collect();
    let total: f32 = values.iter().sum();
    if total <= 0.0 || !total.is_finite() {
        return vec![1.0 / logits.len().max(1) as f32; logits.len()];
    }
    for value in &mut values {
        *value /= total;
    }
    values
}

/// The highest-probability class and its probability.
pub fn argmax(probabilities: &[f32]) -> Option<(usize, f32)> {
    probabilities
        .iter()
        .enumerate()
        .max_by(|left, right| left.1.total_cmp(right.1))
        .map(|(index, value)| (index, *value))
}

/// Both heads plus provenance, as written to `CHART_READER_MODEL_PATH`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct VisionModel {
    /// Bumped whenever the feature layout or class list changes. A model whose
    /// version this build does not understand is rejected, not coerced.
    pub version: u32,
    /// Free-text provenance written by the trainer (seed, sample counts,
    /// epochs, holdout accuracy) so a deployed file is traceable to its run.
    #[serde(default)]
    pub trained_with: String,
    pub chart_type_labels: Vec<String>,
    pub chart_type: Mlp,
    pub glyph_labels: Vec<String>,
    pub glyph: Mlp,
    /// Holdout accuracy measured by the trainer on data it never fit. Surfaced
    /// in the API's capability descriptor: a chart reader that will not tell
    /// you how good its model is has something to hide.
    #[serde(default)]
    pub chart_type_holdout_accuracy: f32,
    #[serde(default)]
    pub glyph_holdout_accuracy: f32,
}

/// The model version this build understands.
///
/// Bump whenever the feature layout or the class list changes, so an older
/// model file is rejected outright instead of being fed features it was never
/// fit on — which would not error, it would just be quietly wrong.
pub const MODEL_VERSION: u32 = 3;

impl VisionModel {
    pub fn validate(&self) -> Result<(), String> {
        if self.version != MODEL_VERSION {
            return Err(format!(
                "model version {} is not supported by this build (expected {MODEL_VERSION})",
                self.version
            ));
        }
        if self.chart_type_labels.len() != CHART_CLASSES.len()
            || self
                .chart_type_labels
                .iter()
                .zip(CHART_CLASSES)
                .any(|(stored, expected)| stored != expected)
        {
            return Err("model chart-type labels do not match this build".to_string());
        }
        if self.glyph_labels.len() != super::font::ALPHABET.len() {
            return Err("model glyph alphabet does not match this build".to_string());
        }
        self.chart_type
            .validate(CHART_FEATURE_COUNT, CHART_CLASSES.len())?;
        self.glyph
            .validate(GLYPH_FEATURE_COUNT, super::font::ALPHABET.len())?;
        Ok(())
    }

    /// Load and validate a model file.
    pub fn load(path: &std::path::Path) -> Result<Self, String> {
        let raw = std::fs::read(path)
            .map_err(|error| format!("could not read model file: {error}"))?;
        let model: VisionModel = serde_json::from_slice(&raw)
            .map_err(|error| format!("model file is not valid JSON: {error}"))?;
        model.validate()?;
        Ok(model)
    }

    /// Classify the picture. Returns every class probability so the API can
    /// report runners-up instead of a bare label.
    pub fn classify_chart(&self, features: &[f32]) -> Option<Vec<f32>> {
        self.chart_type.predict(features)
    }

    /// Recognise one glyph, returning the character and its probability.
    pub fn read_glyph(&self, features: &[f32]) -> Option<(char, f32)> {
        let probabilities = self.glyph.predict(features)?;
        let (class, confidence) = argmax(&probabilities)?;
        super::font::char_of(class).map(|character| (character, confidence))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::rng::Rng;

    #[test]
    fn softmax_sums_to_one() {
        let values = softmax(&[1.0, 2.0, 3.0, -4.0]);
        assert!((values.iter().sum::<f32>() - 1.0).abs() < 1e-5);
        assert!(values.iter().all(|value| *value > 0.0));
    }

    #[test]
    fn softmax_survives_non_finite_logits() {
        let values = softmax(&[f32::NAN, f32::NAN]);
        assert!(values.iter().all(|value| value.is_finite()));
        assert!((values.iter().sum::<f32>() - 1.0).abs() < 1e-5);
    }

    #[test]
    fn softmax_is_shift_invariant() {
        let base = softmax(&[1.0, 2.0, 3.0]);
        let shifted = softmax(&[101.0, 102.0, 103.0]);
        for (left, right) in base.iter().zip(&shifted) {
            assert!((left - right).abs() < 1e-5);
        }
    }

    #[test]
    fn predict_rejects_wrong_width_features() {
        let mut rng = Rng::new(1);
        let model = Mlp::new(8, 4, 3, &mut rng);
        assert!(model.predict(&[0.0; 7]).is_none());
        assert!(model.predict(&[0.0; 8]).is_some());
    }

    #[test]
    fn validate_catches_shape_drift() {
        let mut rng = Rng::new(2);
        let mut model = Mlp::new(8, 4, 3, &mut rng);
        assert!(model.validate(8, 3).is_ok());
        assert!(model.validate(9, 3).is_err());
        assert!(model.validate(8, 4).is_err());
        model.hidden_weights[0].push(0.0);
        assert!(model.validate(8, 3).is_err());
    }

    #[test]
    fn validate_catches_non_finite_weights() {
        let mut rng = Rng::new(3);
        let mut model = Mlp::new(4, 3, 2, &mut rng);
        model.output_bias[0] = f32::INFINITY;
        assert!(model.validate(4, 2).is_err());
    }

    #[test]
    fn he_initialisation_breaks_symmetry() {
        let mut rng = Rng::new(4);
        let model = Mlp::new(16, 8, 3, &mut rng);
        assert_ne!(model.hidden_weights[0], model.hidden_weights[1]);
    }
}
