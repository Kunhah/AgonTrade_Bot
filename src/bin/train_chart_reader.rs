//! Trains the chart-reader model and writes it to disk.
//!
//! ```text
//! cargo run --release --bin train_chart_reader -- chart_reader_model.json
//! ```
//!
//! Build in **release**: the debug build is roughly two orders of magnitude
//! slower here and turns a two-minute job into an afternoon.
//!
//! The output path is what `CHART_READER_MODEL_PATH` should point at. Training
//! is fully seeded, so re-running with the same `--seed` reproduces the file
//! byte for byte — which is the only way "which model is in production" stays
//! an answerable question.
//!
//! Every number printed here is measured on a holdout the optimiser never saw,
//! and the same numbers are embedded in the model file and served by
//! `GET /api/chart-reader/capabilities`. They are accuracy on *generated*
//! charts, so read them as an upper bound on real screenshots, never as a
//! promise about them.

use epochalquant::vision::train::{TrainingConfig, train};

fn main() -> std::process::ExitCode {
    let mut args = std::env::args().skip(1);
    let mut output = "chart_reader_model.json".to_string();
    let mut config = TrainingConfig::default();
    let mut min_chart_accuracy = 0.80f32;
    let mut min_glyph_accuracy = 0.85f32;

    while let Some(argument) = args.next() {
        let mut value = || args.next().unwrap_or_default();
        match argument.as_str() {
            "--seed" => config.seed = value().parse().unwrap_or(config.seed),
            "--chart-samples" => {
                config.chart_samples_per_class =
                    value().parse().unwrap_or(config.chart_samples_per_class);
            }
            "--chart-epochs" => config.chart_epochs = value().parse().unwrap_or(config.chart_epochs),
            "--glyph-samples" => config.glyph_samples = value().parse().unwrap_or(config.glyph_samples),
            "--glyph-epochs" => config.glyph_epochs = value().parse().unwrap_or(config.glyph_epochs),
            "--learning-rate" => config.learning_rate = value().parse().unwrap_or(config.learning_rate),
            "--min-chart-accuracy" => min_chart_accuracy = value().parse().unwrap_or(min_chart_accuracy),
            "--min-glyph-accuracy" => min_glyph_accuracy = value().parse().unwrap_or(min_glyph_accuracy),
            "--quiet" => config.verbose = false,
            "--help" | "-h" => {
                print_help();
                return std::process::ExitCode::SUCCESS;
            }
            other if other.starts_with("--") => {
                eprintln!("unknown flag {other}; try --help");
                return std::process::ExitCode::FAILURE;
            }
            path => output = path.to_string(),
        }
    }

    println!("training chart-reader model (seed {})…", config.seed);
    let started = std::time::Instant::now();
    let report = train(&config);
    let elapsed = started.elapsed();

    println!("\n── holdout results ─────────────────────────────");
    println!(
        "chart type   {:.2}%  ({} train / {} holdout)",
        report.chart_holdout_accuracy * 100.0,
        report.chart_train_samples,
        report.chart_holdout_samples
    );
    for (label, accuracy) in report
        .model
        .chart_type_labels
        .iter()
        .zip(&report.chart_per_class_accuracy)
    {
        println!("  {label:<18} {:.2}%", accuracy * 100.0);
    }
    println!(
        "axis OCR     {:.2}%  ({} train / {} holdout)",
        report.glyph_holdout_accuracy * 100.0,
        report.glyph_train_samples,
        report.glyph_holdout_samples
    );
    print!("  weakest characters:");
    for (character, accuracy) in &report.glyph_worst_characters {
        print!(" {character}={:.0}%", accuracy * 100.0);
    }
    println!();
    println!(
        "  segmenter rejected {:.1}% of rendered labels",
        report.glyph_segmentation_reject_rate * 100.0
    );
    println!("trained in {:.1}s", elapsed.as_secs_f32());

    // Refuse to write a model that is not good enough to deploy. A weak model
    // does not fail loudly in production — it produces confident, wrong prices
    // — so the gate belongs here, before the file exists.
    let mut failures = Vec::new();
    if report.chart_holdout_accuracy < min_chart_accuracy {
        failures.push(format!(
            "chart-type accuracy {:.3} is below the {min_chart_accuracy:.3} gate",
            report.chart_holdout_accuracy
        ));
    }
    if report.glyph_holdout_accuracy < min_glyph_accuracy {
        failures.push(format!(
            "axis-OCR accuracy {:.3} is below the {min_glyph_accuracy:.3} gate",
            report.glyph_holdout_accuracy
        ));
    }
    if !failures.is_empty() {
        eprintln!("\nNOT WRITING THE MODEL:");
        for failure in &failures {
            eprintln!("  - {failure}");
        }
        eprintln!("Raise --chart-samples/--glyph-samples or --chart-epochs/--glyph-epochs, or lower the gate deliberately.");
        return std::process::ExitCode::FAILURE;
    }

    let encoded = match serde_json::to_vec(&report.model) {
        Ok(encoded) => encoded,
        Err(error) => {
            eprintln!("could not serialize the model: {error}");
            return std::process::ExitCode::FAILURE;
        }
    };
    if let Err(error) = std::fs::write(&output, &encoded) {
        eprintln!("could not write {output}: {error}");
        return std::process::ExitCode::FAILURE;
    }

    println!(
        "\nwrote {output} ({:.1} KB)\nprovenance: {}",
        encoded.len() as f32 / 1024.0,
        report.model.trained_with
    );
    println!("point CHART_READER_MODEL_PATH at it and restart the API.");
    std::process::ExitCode::SUCCESS
}

fn print_help() {
    println!(
        "train_chart_reader [OUTPUT_PATH] [flags]\n\n\
         Flags:\n  \
         --seed N                 RNG seed; the same seed reproduces the model exactly\n  \
         --chart-samples N        charts rendered per class\n  \
         --chart-epochs N         chart-type training epochs\n  \
         --glyph-samples N        axis labels rendered for the OCR head\n  \
         --glyph-epochs N         OCR training epochs\n  \
         --learning-rate F        SGD step size\n  \
         --min-chart-accuracy F   refuse to write below this holdout accuracy (default 0.80)\n  \
         --min-glyph-accuracy F   refuse to write below this holdout accuracy (default 0.85)\n  \
         --quiet                  suppress per-epoch progress\n"
    );
}
