//! Training both heads from synthetic data, with a real holdout.
//!
//! Two things make this more than a fit loop.
//!
//! **The holdout is generated after the training set, from the same seeded
//! stream but never shown to the optimiser.** Accuracy on it is written into
//! the model file and echoed by the API, so "how good is the deployed model"
//! has an answer that does not require trusting a README.
//!
//! **The glyph head trains through the production segmenter.** Rather than
//! feeding it clean font bitmaps, `render_text_sample` draws a label, the real
//! `ocr::segment_text_lines` cuts it up, and a sample is kept only when
//! segmentation recovers exactly the characters that were drawn. The head
//! therefore learns the distribution it will actually be asked about —
//! including blur, noise and resampling — instead of one that only exists in
//! the trainer.
//!
//! Everything is seeded, so a given config produces byte-identical weights.

use super::font;
use super::image_ops::{chart_type_features, prepare, prepare_any_size};
use super::model::{
    CHART_CLASSES, CHART_FEATURE_COUNT, GLYPH_FEATURE_COUNT, MODEL_VERSION, Mlp, VisionModel,
    argmax, softmax,
};
use super::ocr::{glyph_features, segment_text_lines};
use super::render::{random_axis_label, render_chart, render_text_sample};
use super::rng::Rng;
use image::DynamicImage;

/// Knobs for one training run.
#[derive(Debug, Clone)]
pub struct TrainingConfig {
    pub seed: u64,
    /// Charts rendered per class for the chart-type head.
    pub chart_samples_per_class: usize,
    pub chart_epochs: usize,
    /// Axis labels rendered for the glyph head. Each yields several glyphs.
    pub glyph_samples: usize,
    pub glyph_epochs: usize,
    /// Share of each corpus held back for evaluation.
    pub holdout_fraction: f32,
    pub learning_rate: f32,
    /// L2 penalty applied to every weight on every step.
    ///
    /// The chart corpus is generated, so the head can drive training loss to
    /// near zero by memorising renders while held-out accuracy stalls. Decay is
    /// the cheapest brake on that, and it costs nothing at inference.
    pub weight_decay: f32,
    pub hidden_chart: usize,
    pub hidden_glyph: usize,
    pub verbose: bool,
}

impl Default for TrainingConfig {
    /// The shipping configuration. Chosen so a release-mode run finishes in a
    /// couple of minutes on one core — this is a bootstrap model, and a bigger
    /// one would only memorise the renderer harder.
    fn default() -> Self {
        TrainingConfig {
            seed: 20_260_808,
            chart_samples_per_class: 900,
            chart_epochs: 60,
            glyph_samples: 2_600,
            glyph_epochs: 30,
            holdout_fraction: 0.15,
            learning_rate: 0.03,
            weight_decay: 2e-4,
            hidden_chart: 48,
            hidden_glyph: 48,
            verbose: true,
        }
    }
}

/// What a training run produced.
#[derive(Debug, Clone)]
pub struct TrainingReport {
    pub model: VisionModel,
    pub chart_train_samples: usize,
    pub chart_holdout_samples: usize,
    pub chart_holdout_accuracy: f32,
    /// Per-class holdout accuracy, in `CHART_CLASSES` order. A high average can
    /// hide a class the model never gets right, so it is reported separately.
    pub chart_per_class_accuracy: Vec<f32>,
    pub glyph_train_samples: usize,
    pub glyph_holdout_samples: usize,
    pub glyph_holdout_accuracy: f32,
    /// Characters the glyph head confuses most, worst first.
    pub glyph_worst_characters: Vec<(char, f32)>,
    /// Share of rendered label images the segmenter could not cut cleanly.
    /// A rising number here means the segmenter, not the model, is the problem.
    pub glyph_segmentation_reject_rate: f32,
}

impl TrainingReport {
    /// One-line provenance string, stored inside the model file.
    pub fn provenance(&self, config: &TrainingConfig) -> String {
        format!(
            "seed={} chart_train={} chart_holdout={} chart_acc={:.4} glyph_train={} glyph_holdout={} glyph_acc={:.4} epochs={}/{} lr={} decay={}",
            config.seed,
            self.chart_train_samples,
            self.chart_holdout_samples,
            self.chart_holdout_accuracy,
            self.glyph_train_samples,
            self.glyph_holdout_samples,
            self.glyph_holdout_accuracy,
            config.chart_epochs,
            config.glyph_epochs,
            config.learning_rate,
            config.weight_decay,
        )
    }
}

type Sample = (Vec<f32>, usize);

/// Train both heads and return the model plus its evaluation.
pub fn train(config: &TrainingConfig) -> TrainingReport {
    let mut rng = Rng::new(config.seed);

    // --- chart-type head -------------------------------------------------
    if config.verbose {
        println!("rendering chart corpus…");
    }
    let mut chart_samples: Vec<Sample> = Vec::new();
    for class in 0..CHART_CLASSES.len() {
        for _ in 0..config.chart_samples_per_class {
            let chart = render_chart(&mut rng, class);
            let Ok(prepared) = prepare(DynamicImage::ImageRgb8(chart.image)) else {
                continue;
            };
            chart_samples.push((chart_type_features(&prepared), class));
        }
    }
    rng.shuffle(&mut chart_samples);
    let (chart_train, chart_holdout) = split_holdout(chart_samples, config.holdout_fraction);

    let mut chart_head = Mlp::new(
        CHART_FEATURE_COUNT,
        config.hidden_chart,
        CHART_CLASSES.len(),
        &mut rng,
    );
    fit(
        &mut chart_head,
        &chart_train,
        config.chart_epochs,
        config.learning_rate,
        config.weight_decay,
        &mut rng,
        config.verbose.then_some("chart-type"),
    );
    let (chart_accuracy, chart_per_class) =
        evaluate(&chart_head, &chart_holdout, CHART_CLASSES.len());

    // --- glyph head ------------------------------------------------------
    if config.verbose {
        println!("rendering axis-label corpus…");
    }
    let (glyph_samples, reject_rate) = build_glyph_corpus(&mut rng, config.glyph_samples);
    let mut glyph_samples = glyph_samples;
    rng.shuffle(&mut glyph_samples);
    let (glyph_train, glyph_holdout) = split_holdout(glyph_samples, config.holdout_fraction);

    let mut glyph_head = Mlp::new(
        GLYPH_FEATURE_COUNT,
        config.hidden_glyph,
        font::ALPHABET.len(),
        &mut rng,
    );
    fit(
        &mut glyph_head,
        &glyph_train,
        config.glyph_epochs,
        config.learning_rate,
        config.weight_decay,
        &mut rng,
        config.verbose.then_some("glyph"),
    );
    let (glyph_accuracy, glyph_per_class) =
        evaluate(&glyph_head, &glyph_holdout, font::ALPHABET.len());
    let mut worst: Vec<(char, f32)> = glyph_per_class
        .iter()
        .enumerate()
        .filter_map(|(class, accuracy)| font::char_of(class).map(|c| (c, *accuracy)))
        .collect();
    worst.sort_by(|left, right| left.1.total_cmp(&right.1));
    worst.truncate(5);

    let model = VisionModel {
        version: MODEL_VERSION,
        trained_with: String::new(),
        chart_type_labels: CHART_CLASSES.iter().map(|label| (*label).to_string()).collect(),
        chart_type: chart_head,
        glyph_labels: font::ALPHABET.iter().map(|c| c.to_string()).collect(),
        glyph: glyph_head,
        chart_type_holdout_accuracy: chart_accuracy,
        glyph_holdout_accuracy: glyph_accuracy,
    };

    let mut report = TrainingReport {
        chart_train_samples: chart_train.len(),
        chart_holdout_samples: chart_holdout.len(),
        chart_holdout_accuracy: chart_accuracy,
        chart_per_class_accuracy: chart_per_class,
        glyph_train_samples: glyph_train.len(),
        glyph_holdout_samples: glyph_holdout.len(),
        glyph_holdout_accuracy: glyph_accuracy,
        glyph_worst_characters: worst,
        glyph_segmentation_reject_rate: reject_rate,
        model,
    };
    report.model.trained_with = report.provenance(config);
    report
}

/// Render labels, segment them with the production segmenter, and keep only the
/// samples where segmentation and the drawn text agree.
fn build_glyph_corpus(rng: &mut Rng, target_labels: usize) -> (Vec<Sample>, f32) {
    let mut samples = Vec::new();
    let mut rejected = 0usize;
    for index in 0..target_labels {
        // Every fourth label is a run of one character, cycling through the
        // alphabet rather than sampling it. Sampling leaves coverage to luck,
        // and a class that happens to get no examples is a character the model
        // can never read — which shows up later as a mangled axis label, not as
        // a training error.
        let text = if index % 4 == 3 {
            let character = font::ALPHABET[(index / 4) % font::ALPHABET.len()];
            let count = rng.range_usize(1, 4);
            std::iter::repeat_n(character, count).collect::<String>()
        } else {
            random_axis_label(rng)
        };
        let (image, _) = render_text_sample(rng, &text);
        // `prepare_any_size`: a rendered label is far smaller than the minimum
        // an uploaded photo must meet, and padding it up would change the
        // glyph scale the head is meant to learn.
        let Ok(prepared) = prepare_any_size(DynamicImage::ImageRgb8(image)) else {
            rejected += 1;
            continue;
        };
        let region = super::image_ops::Rect::new(0, 0, prepared.width, prepared.height);
        let lines = segment_text_lines(&prepared, region);
        let characters: Vec<char> = text.chars().collect();
        // One line, one component per character, or we cannot trust the
        // label→glyph alignment and the sample would teach the wrong thing.
        if lines.len() != 1 || lines[0].glyphs.len() != characters.len() {
            rejected += 1;
            continue;
        }
        let line = &lines[0];
        for (glyph, character) in line.glyphs.iter().zip(&characters) {
            if let Some(class) = font::class_of(*character) {
                samples.push((glyph_features(glyph, line.top, line.height()), class));
            }
        }
    }
    let reject_rate = if target_labels == 0 {
        0.0
    } else {
        rejected as f32 / target_labels as f32
    };
    (samples, reject_rate)
}

/// Split a shuffled corpus into (train, holdout). The holdout is taken from the
/// front of an already-shuffled list, so it is a random sample rather than a
/// tail slice that could correlate with generation order.
fn split_holdout(mut samples: Vec<Sample>, fraction: f32) -> (Vec<Sample>, Vec<Sample>) {
    let holdout_count = ((samples.len() as f32) * fraction.clamp(0.0, 0.5)) as usize;
    let train = samples.split_off(holdout_count.min(samples.len()));
    (train, samples)
}

/// Plain SGD with cross-entropy. No momentum, no schedule: with a corpus this
/// small and a network this shallow, they buy nothing but reproducibility risk.
#[allow(clippy::too_many_arguments)]
fn fit(
    network: &mut Mlp,
    samples: &[Sample],
    epochs: usize,
    learning_rate: f32,
    weight_decay: f32,
    rng: &mut Rng,
    progress: Option<&str>,
) {
    if samples.is_empty() {
        return;
    }
    let mut order: Vec<usize> = (0..samples.len()).collect();
    for epoch in 0..epochs {
        rng.shuffle(&mut order);
        let mut loss_total = 0.0f32;
        for index in &order {
            let (features, target) = &samples[*index];
            if features.len() != network.input_size || *target >= network.output_size {
                continue;
            }
            loss_total += step(network, features, *target, learning_rate, weight_decay);
        }
        if let Some(name) = progress {
            if epoch % 5 == 0 || epoch + 1 == epochs {
                println!(
                    "  {name} epoch {:>3}/{epochs}  mean loss {:.4}",
                    epoch + 1,
                    loss_total / samples.len() as f32
                );
            }
        }
    }
}

/// One forward/backward pass. Returns the sample's cross-entropy loss.
fn step(
    network: &mut Mlp,
    features: &[f32],
    target: usize,
    learning_rate: f32,
    weight_decay: f32,
) -> f32 {
    let hidden = network.hidden(features);
    let logits: Vec<f32> = network
        .output_weights
        .iter()
        .zip(&network.output_bias)
        .map(|(row, bias)| row.iter().zip(&hidden).map(|(w, h)| w * h).sum::<f32>() + bias)
        .collect();
    let probabilities = softmax(&logits);
    let loss = -probabilities[target].max(1e-9).ln();

    // dL/dlogit for softmax + cross-entropy.
    let output_delta: Vec<f32> = probabilities
        .iter()
        .enumerate()
        .map(|(class, probability)| probability - if class == target { 1.0 } else { 0.0 })
        .collect();

    // Backprop into the hidden layer before the output weights are updated —
    // the gradient uses the pre-update weights.
    let mut hidden_delta = vec![0.0f32; network.hidden_size];
    for (class, delta) in output_delta.iter().enumerate() {
        for (unit, weight) in network.output_weights[class].iter().enumerate() {
            hidden_delta[unit] += delta * weight;
        }
    }
    for (unit, delta) in hidden_delta.iter_mut().enumerate() {
        // ReLU derivative.
        if hidden[unit] <= 0.0 {
            *delta = 0.0;
        }
    }

    // Biases are deliberately excluded from decay: shrinking them biases the
    // model toward the uniform prediction without reducing overfitting.
    let decay = learning_rate * weight_decay;
    for (class, delta) in output_delta.iter().enumerate() {
        for (unit, activation) in hidden.iter().enumerate() {
            let weight = &mut network.output_weights[class][unit];
            *weight -= learning_rate * delta * activation + decay * *weight;
        }
        network.output_bias[class] -= learning_rate * delta;
    }
    for (unit, delta) in hidden_delta.iter().enumerate() {
        if *delta == 0.0 {
            continue;
        }
        for (input, feature) in features.iter().enumerate() {
            let weight = &mut network.hidden_weights[unit][input];
            *weight -= learning_rate * delta * feature + decay * *weight;
        }
        network.hidden_bias[unit] -= learning_rate * delta;
    }
    loss
}

/// Overall and per-class accuracy on a holdout set.
fn evaluate(network: &Mlp, samples: &[Sample], classes: usize) -> (f32, Vec<f32>) {
    if samples.is_empty() {
        return (0.0, vec![0.0; classes]);
    }
    let mut correct = 0usize;
    let mut class_total = vec![0usize; classes];
    let mut class_correct = vec![0usize; classes];
    for (features, target) in samples {
        class_total[*target] += 1;
        let Some(probabilities) = network.predict(features) else { continue };
        if argmax(&probabilities).is_some_and(|(class, _)| class == *target) {
            correct += 1;
            class_correct[*target] += 1;
        }
    }
    let per_class = class_correct
        .iter()
        .zip(&class_total)
        .map(|(correct, total)| if *total == 0 { 0.0 } else { *correct as f32 / *total as f32 })
        .collect();
    (correct as f32 / samples.len() as f32, per_class)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn tiny_config() -> TrainingConfig {
        TrainingConfig {
            seed: 77,
            chart_samples_per_class: 20,
            chart_epochs: 8,
            glyph_samples: 200,
            glyph_epochs: 10,
            holdout_fraction: 0.2,
            learning_rate: 0.05,
            weight_decay: 1e-4,
            hidden_chart: 24,
            hidden_glyph: 24,
            verbose: false,
        }
    }

    #[test]
    fn a_trained_model_validates() {
        let report = train(&tiny_config());
        report.model.validate().expect("trained model must validate");
        assert_eq!(report.model.version, MODEL_VERSION);
        assert!(!report.model.trained_with.is_empty(), "provenance is recorded");
    }

    #[test]
    fn training_is_reproducible_for_a_seed() {
        let left = train(&tiny_config()).model;
        let right = train(&tiny_config()).model;
        assert_eq!(left.chart_type.output_bias, right.chart_type.output_bias);
        assert_eq!(left.glyph.hidden_bias, right.glyph.hidden_bias);
        assert_eq!(left.trained_with, right.trained_with);
    }

    #[test]
    fn both_heads_beat_chance_on_held_out_data() {
        // Even at this size the heads must learn something; if they do not, the
        // gradient or the feature layout is broken, not merely under-trained.
        let report = train(&tiny_config());
        let chart_chance = 1.0 / CHART_CLASSES.len() as f32;
        let glyph_chance = 1.0 / font::ALPHABET.len() as f32;
        assert!(
            report.chart_holdout_accuracy > chart_chance * 1.8,
            "chart accuracy {:.3} vs chance {:.3}",
            report.chart_holdout_accuracy,
            chart_chance
        );
        assert!(
            report.glyph_holdout_accuracy > glyph_chance * 3.0,
            "glyph accuracy {:.3} vs chance {:.3}",
            report.glyph_holdout_accuracy,
            glyph_chance
        );
    }

    #[test]
    fn holdout_is_disjoint_and_correctly_sized() {
        let samples: Vec<Sample> = (0..100).map(|index| (vec![index as f32], index % 3)).collect();
        let (train_set, holdout) = split_holdout(samples, 0.2);
        assert_eq!(holdout.len(), 20);
        assert_eq!(train_set.len(), 80);
        let holdout_keys: std::collections::HashSet<u32> =
            holdout.iter().map(|(features, _)| features[0].to_bits()).collect();
        assert!(
            train_set.iter().all(|(features, _)| !holdout_keys.contains(&features[0].to_bits())),
            "no sample may appear in both sets"
        );
    }

    #[test]
    fn holdout_fraction_is_clamped() {
        let samples: Vec<Sample> = (0..10).map(|index| (vec![index as f32], 0)).collect();
        let (train_set, holdout) = split_holdout(samples.clone(), 5.0);
        assert_eq!(holdout.len(), 5, "never hold out more than half");
        assert_eq!(train_set.len(), 5);
        let (train_set, holdout) = split_holdout(samples, 0.0);
        assert!(holdout.is_empty());
        assert_eq!(train_set.len(), 10);
    }

    #[test]
    fn the_glyph_corpus_is_mostly_usable_and_covers_the_alphabet() {
        let mut rng = Rng::new(5);
        let (samples, reject_rate) = build_glyph_corpus(&mut rng, 400);
        assert!(reject_rate < 0.6, "segmenter rejected {reject_rate:.2} of labels");
        assert!(samples.len() > 400, "only {} glyphs harvested", samples.len());
        let classes: std::collections::HashSet<usize> = samples.iter().map(|(_, class)| *class).collect();
        assert_eq!(
            classes.len(),
            font::ALPHABET.len(),
            "every character must appear in the corpus"
        );
        assert!(samples.iter().all(|(features, _)| features.len() == GLYPH_FEATURE_COUNT));
    }

    #[test]
    fn a_single_step_reduces_that_sample_loss() {
        let mut rng = Rng::new(6);
        let mut network = Mlp::new(6, 8, 3, &mut rng);
        let features = vec![0.2, 0.9, 0.1, 0.4, 0.7, 0.3];
        let before = step(&mut network, &features, 2, 0.1, 0.0);
        let after = step(&mut network, &features, 2, 0.1, 0.0);
        assert!(after < before, "loss {before} -> {after}");
    }

    #[test]
    fn fit_tolerates_malformed_samples() {
        // A short feature vector must be skipped, not panic the trainer.
        let mut rng = Rng::new(8);
        let mut network = Mlp::new(4, 4, 2, &mut rng);
        let samples = vec![(vec![0.1; 3], 0), (vec![0.1; 4], 9), (vec![0.1; 4], 1)];
        fit(&mut network, &samples, 2, 0.05, 1e-4, &mut rng, None);
        assert!(network.output_bias.iter().all(|value| value.is_finite()));
    }

    #[test]
    fn evaluate_reports_per_class_accuracy() {
        let mut rng = Rng::new(10);
        let network = Mlp::new(3, 4, 2, &mut rng);
        let (overall, per_class) = evaluate(&network, &[], 2);
        assert_eq!(overall, 0.0);
        assert_eq!(per_class, vec![0.0, 0.0]);
    }
}
