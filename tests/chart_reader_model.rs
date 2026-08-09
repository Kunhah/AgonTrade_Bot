//! Guards the model file this repository actually ships.
//!
//! The unit tests in `src/vision` train a model in memory, so they verify the
//! pipeline but say nothing about `models/chart_reader_model.json` — the file
//! baked into the Docker image and pointed at by `CHART_READER_MODEL_PATH`.
//! Those two can drift apart silently: change the feature layout and the code
//! keeps passing its own tests while every deployed request starts returning
//! 503, or worse, an older file loads and is fed features it was never fit on.
//!
//! These tests close that gap by loading the committed artifact and running a
//! real chart through it.

use std::path::Path;

use epochalquant::vision::model::{CHART_CLASSES, MODEL_VERSION, VisionModel};
use epochalquant::vision::render::render_chart;
use epochalquant::vision::rng::Rng;
use epochalquant::vision::{ReadOptions, image_ops, read_prepared};

const MODEL_PATH: &str = "models/chart_reader_model.json";

/// The shipped model must load and match this build's contract.
///
/// Not skipped when the file is missing: an absent model is exactly the
/// deployment failure this test exists to catch.
#[test]
fn the_shipped_model_loads_and_matches_this_build() {
    let path = Path::new(MODEL_PATH);
    assert!(
        path.exists(),
        "{MODEL_PATH} is missing. The Docker image copies it and the API needs it; \
         regenerate with `cargo run --release --bin train_chart_reader -- {MODEL_PATH}`."
    );
    let model = VisionModel::load(path).unwrap_or_else(|error| {
        panic!("{MODEL_PATH} did not load: {error}. Retrain it against this build.")
    });
    assert_eq!(model.version, MODEL_VERSION);
    assert_eq!(model.chart_type_labels.len(), CHART_CLASSES.len());
    assert!(
        !model.trained_with.is_empty(),
        "the shipped model has no provenance string, so it cannot be traced to a training run"
    );
}

/// The shipped model must be good enough to deploy.
///
/// The trainer refuses to write a model below its gate, but a file can also
/// arrive by other routes — a hand-edit, a bad merge, a copy from an older
/// branch. This re-checks the claim at the artifact rather than trusting that
/// whoever produced it used the trainer.
#[test]
fn the_shipped_model_meets_its_accuracy_floor() {
    let Ok(model) = VisionModel::load(Path::new(MODEL_PATH)) else {
        return; // Reported by the test above; no need to fail twice.
    };
    assert!(
        model.chart_type_holdout_accuracy >= 0.80,
        "shipped chart-type accuracy is {:.3}",
        model.chart_type_holdout_accuracy
    );
    assert!(
        model.glyph_holdout_accuracy >= 0.85,
        "shipped axis-OCR accuracy is {:.3}",
        model.glyph_holdout_accuracy
    );
}

/// End to end through the artifact: a rendered candlestick chart, read with the
/// file on disk, produces bars inside the price range it was told about.
#[test]
fn the_shipped_model_reads_a_chart() {
    let Ok(model) = VisionModel::load(Path::new(MODEL_PATH)) else {
        return;
    };
    let mut rng = Rng::new(2_026);
    let mut read = 0;
    for _ in 0..12 {
        let chart = render_chart(&mut rng, 0);
        let high = chart.bars.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max);
        let low = chart.bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
        let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image))
            .expect("rendered charts are always large enough");
        let options = ReadOptions {
            symbol: Some("BTCUSDT".to_string()),
            timeframe: Some("1h".to_string()),
            price_high: Some(high),
            price_low: Some(low),
            ..ReadOptions::default()
        };
        let Ok(reading) = read_prepared(&model, &prepared, &options) else {
            continue;
        };
        assert!(reading.is_calibrated(), "supplied bounds must produce real prices");
        assert!(!reading.bars.is_empty());
        let slack = (high - low) * 0.05;
        for bar in &reading.bars {
            assert!(bar.high <= high + slack, "{} above the series high", bar.high);
            assert!(bar.low >= low - slack, "{} below the series low", bar.low);
            assert!(bar.low > 0.0, "prices must stay positive");
        }
        // The scanner must accept what the reader produced — this is the seam
        // the whole feature rests on.
        let klines = reading.to_klines();
        assert_eq!(klines.len(), reading.bars.len());
        read += 1;
    }
    assert!(read >= 6, "the shipped model only read {read}/12 rendered charts");
}

/// A non-chart must be refused by the shipped model, not measured.
#[test]
fn the_shipped_model_refuses_a_non_chart() {
    let Ok(model) = VisionModel::load(Path::new(MODEL_PATH)) else {
        return;
    };
    let mut rng = Rng::new(4_052);
    let mut refused = 0;
    for _ in 0..10 {
        let chart = render_chart(&mut rng, 3);
        let prepared =
            image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
        if read_prepared(&model, &prepared, &ReadOptions::default()).is_err() {
            refused += 1;
        }
    }
    assert!(refused >= 8, "the shipped model refused only {refused}/10 non-charts");
}
