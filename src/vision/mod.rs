//! Chart photo → OHLCV bars → the market scanner.
//!
//! # What this module is for
//!
//! Screenshot chart-readers on the app stores return a label ("Head and
//! Shoulders — 87% confidence") and stop there. That number is unfalsifiable:
//! there is no data behind it, so nothing about it can be checked, replayed or
//! backtested. This module does the opposite. It recovers the **series** —
//! open, high, low, close, and relative volume for every bar it can see — and
//! then hands that series to the same `trading::scanner` engine that runs
//! against live exchange klines. Whatever the user is told about their photo is
//! computed by the same code, from the same kind of input, as everything else
//! on the platform.
//!
//! # The honest bit
//!
//! A photograph is a lossy encoding of a price series and this reader says so
//! out loud, in three places:
//!
//! * **Calibration.** Without a price axis it can read (or bounds the user
//!   supplies), pixel rows are not prices. Rather than invent a scale, an
//!   uncalibrated reading is published in *panel units* and only the metrics
//!   that are provably invariant to that choice are computed — see
//!   [`trading::scanner::ScanMetric::is_affine_invariant`]. RSI, ADX, Bollinger
//!   position, range position and volume ratio survive; anything with a "% of
//!   price" in it does not, and is reported as unavailable instead of wrong.
//! * **Quality.** Every reading carries a 0–1 score and a list of specific
//!   warnings (clipped bars, irregular candle spacing, unresolved candle
//!   colours, a large axis residual).
//! * **Provenance.** Whether the scale came from OCR or from the user, how many
//!   axis ticks agreed, and what the worst residual was.
//!
//! # Privacy
//!
//! The image is decoded, measured, and dropped. Nothing in this module writes
//! the photo, its EXIF, its filename, or the extracted series to a database,
//! filesystem, cache, queue or log line. The model is never fit on user
//! uploads — see `render` for what the corpus actually is.

pub mod calibrate;
pub mod extract;
pub mod font;
pub mod image_ops;
pub mod model;
pub mod ocr;
pub mod render;
pub mod rng;
pub mod train;

use rust_decimal::Decimal;
use rust_decimal::prelude::FromPrimitive;
use serde::{Deserialize, Serialize};

use crate::brokers::traits::Kline;
use calibrate::{Calibration, ScaleKind};
use extract::{Geometry, MIN_BARS_DETECTED};
use image_ops::{Prepared, Rect};
use model::{CHART_CLASSES, VisionModel, argmax};

/// Panel-relative prices are placed in this band when no calibration is
/// available. The exact numbers are arbitrary — that is the point, and it is
/// why only affine-invariant metrics may be computed from them — but they are
/// kept positive and away from zero so no indicator divides by a price of 0.
const PANEL_UNITS_TOP: f64 = 1_000.0;
const PANEL_UNITS_BOTTOM: f64 = 100.0;

/// Below this the chart-type head is not confident enough to route on, and the
/// reading is refused rather than guessed.
const MIN_CHART_TYPE_CONFIDENCE: f32 = 0.45;

/// What the caller knows that the picture does not carry reliably.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct ReadOptions {
    /// Ticker the chart shows. Recorded, never inferred.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Bar interval, e.g. `1h`. Used only to stamp bar timestamps for export.
    #[serde(default)]
    pub timeframe: Option<String>,
    /// The **highest price the chart shows** — the top of the tallest wick,
    /// not the top of the image. Supplying this and `price_low` calibrates the
    /// reading without relying on axis OCR.
    ///
    /// This is anchored to the series' own extent rather than to the panel
    /// border because that is the only quantity a user can read off their
    /// screen unambiguously, and it is what the detected plot rectangle
    /// measures: its first inked row *is* the highest point of the series.
    /// Anchoring to a border the reader has to guess at would stretch the whole
    /// price scale by however much padding the charting app happened to draw.
    #[serde(default)]
    pub price_high: Option<f64>,
    /// The lowest price the chart shows — the bottom of the lowest wick.
    #[serde(default)]
    pub price_low: Option<f64>,
    /// Set when the chart's price axis is logarithmic.
    #[serde(default)]
    pub logarithmic: bool,
    /// Bars to reconstruct from a line chart. Ignored for candlesticks.
    #[serde(default)]
    pub line_buckets: Option<usize>,
}

/// One recovered bar. Prices are in the units named by
/// [`ChartReading::price_basis`].
#[derive(Debug, Clone, Serialize)]
pub struct ExtractedBar {
    pub index: usize,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    /// Volume-bar height in relative units. `0.0` when the chart had no volume
    /// panel. Never an absolute quantity: volume axes are essentially never
    /// labelled, so only ratios between these numbers mean anything.
    pub volume: f64,
    /// False when the candle's colour could not be resolved, so which of
    /// open/close is which is a guess.
    pub direction_known: bool,
}

/// Units the prices in a reading are expressed in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PriceBasis {
    /// Real prices, from a verified axis calibration.
    Absolute,
    /// Arbitrary panel units. Shape is faithful; levels are not prices.
    PanelRelative,
}

/// An axis label as read, exposed so a user can see what the OCR actually saw.
#[derive(Debug, Clone, Serialize)]
pub struct ReadLabel {
    pub text: String,
    pub value: Option<f64>,
    pub y: f32,
    pub confidence: f32,
}

/// Everything one photo produced.
#[derive(Debug, Clone, Serialize)]
pub struct ChartReading {
    /// One of `model::CHART_CLASSES`.
    pub chart_type: String,
    pub chart_type_confidence: f32,
    pub chart_type_alternatives: Vec<(String, f32)>,
    pub bars: Vec<ExtractedBar>,
    pub price_basis: PriceBasis,
    pub calibration: Option<Calibration>,
    pub axis_labels: Vec<ReadLabel>,
    /// 0–1. A blend of model confidence, candle-spacing regularity, colour
    /// resolution, clipping and calibration residual.
    pub quality: f32,
    /// Specific, actionable problems. Empty is a real answer.
    pub warnings: Vec<String>,
    pub symbol: Option<String>,
    pub timeframe: Option<String>,
    /// Pixel rectangle of the price panel, for drawing an overlay.
    pub plot_area: [usize; 4],
    /// Set when the chart drew a volume subpanel.
    pub has_volume: bool,
    /// True when bars were reconstructed by bucketing a line, so highs and lows
    /// come from the close line rather than from real bar extremes.
    pub bars_from_line: bool,
    /// Model provenance, echoed so a result can be traced to a model file.
    pub model_version: u32,
}

impl ChartReading {
    /// Convert to the engine's `Kline` type, which is what the scanner,
    /// indicators and setup detectors consume.
    ///
    /// Timestamps are synthesised from the bar index and the caller's declared
    /// timeframe. They order the series correctly and make a CSV export usable;
    /// they are not claims about when these bars happened, and nothing
    /// downstream reads them as such.
    pub fn to_klines(&self) -> Vec<Kline> {
        let step = self
            .timeframe
            .as_deref()
            .and_then(timeframe_millis)
            .unwrap_or(60_000);
        let count = self.bars.len() as i64;
        self.bars
            .iter()
            .enumerate()
            .filter_map(|(index, bar)| {
                let open_time = -(count - index as i64) * step;
                Some(Kline {
                    open_time,
                    open: Decimal::from_f64(bar.open)?,
                    high: Decimal::from_f64(bar.high)?,
                    low: Decimal::from_f64(bar.low)?,
                    close: Decimal::from_f64(bar.close)?,
                    volume: Decimal::from_f64(bar.volume)?,
                    close_time: open_time + step,
                })
            })
            .collect()
    }

    /// True when the reading has real prices behind it.
    pub fn is_calibrated(&self) -> bool {
        self.price_basis == PriceBasis::Absolute
    }
}

/// Bar interval in milliseconds, for the intervals the platform trades.
pub fn timeframe_millis(timeframe: &str) -> Option<i64> {
    let trimmed = timeframe.trim().to_lowercase();
    let (value, unit) = trimmed.split_at(trimmed.find(|c: char| c.is_alphabetic())?);
    let value: i64 = value.parse().ok()?;
    if value <= 0 {
        return None;
    }
    let unit_millis = match unit {
        "m" => 60_000,
        "h" => 3_600_000,
        "d" => 86_400_000,
        "w" => 604_800_000,
        _ => return None,
    };
    value.checked_mul(unit_millis)
}

/// Read one chart image.
///
/// Errors describe what the user can do about them, because the most common
/// failure is a photo that is too small, too blurry, or not a chart — all of
/// which are fixable by retaking it.
pub fn read_chart(
    model: &VisionModel,
    bytes: &[u8],
    options: &ReadOptions,
) -> Result<ChartReading, String> {
    let image = image_ops::decode(bytes)?;
    read_prepared(model, &image, options)
}

/// The pipeline, on an already-decoded image. Split out so tests can drive it
/// from the renderer without a JPEG round-trip.
pub fn read_prepared(
    model: &VisionModel,
    image: &Prepared,
    options: &ReadOptions,
) -> Result<ChartReading, String> {
    let mut warnings: Vec<String> = Vec::new();

    // 0. Validate the caller's own input first. Rejecting a malformed request
    // should not depend on whether the image happened to classify, and doing it
    // here avoids running the whole pipeline to reach a rejection.
    if options.price_high.is_some() != options.price_low.is_some() {
        return Err(
            "Supply both the highest and lowest price shown on the chart, or neither.".to_string(),
        );
    }

    // 1. What kind of picture is this?
    let features = image_ops::chart_type_features(image);
    let probabilities = model
        .classify_chart(&features)
        .ok_or_else(|| "The chart-reader model rejected this image's features.".to_string())?;
    let (class, confidence) = argmax(&probabilities)
        .ok_or_else(|| "The chart-reader model returned no classes.".to_string())?;
    let chart_type = CHART_CLASSES[class].to_string();
    let mut alternatives: Vec<(String, f32)> = probabilities
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != class)
        .map(|(index, score)| (CHART_CLASSES[index].to_string(), *score))
        .collect();
    alternatives.sort_by(|left, right| right.1.total_cmp(&left.1));

    if chart_type == "not_a_chart" {
        return Err(
            "That does not look like a price chart. Frame the chart so it fills most of the photo."
                .to_string(),
        );
    }
    if confidence < MIN_CHART_TYPE_CONFIDENCE {
        return Err(
            "The chart could not be identified confidently. Try a straight-on screenshot with less glare."
                .to_string(),
        );
    }

    // 2. Geometry.
    let palette = extract::detect_palette(image);
    let mask = extract::series_mask(image, &palette);
    let panels = extract::detect_panels(image, &mask)
        .ok_or_else(|| "No plot area was found in the image.".to_string())?;

    let line_buckets = options.line_buckets.unwrap_or(120);
    let mut bars_from_line = chart_type == "line";
    let geometry: Geometry = if bars_from_line {
        extract::read_line_series(image, &mask, &panels, line_buckets)
            .ok_or_else(|| "The price line could not be traced.".to_string())?
    } else {
        match extract::read_candles(image, &mask, &panels, &palette) {
            Some(geometry) => geometry,
            None => {
                // A candlestick chart too dense to separate still has a
                // readable envelope; say so rather than failing outright.
                bars_from_line = true;
                warnings.push(
                    "Individual candles could not be separated, so bars were reconstructed from the price outline. Highs and lows are approximate.".to_string(),
                );
                extract::read_line_series(image, &mask, &panels, line_buckets)
                    .ok_or_else(|| "No price series could be read from the plot area.".to_string())?
            }
        }
    };
    if geometry.bars.len() < MIN_BARS_DETECTED {
        return Err(format!(
            "Only {} bars were readable; at least {MIN_BARS_DETECTED} are needed.",
            geometry.bars.len()
        ));
    }

    // 3. Scale. User bounds win over OCR: the caller is asserting a fact about
    // their own chart, and they can see the axis better than we can.
    let plot = panels.price;
    let bottom_row = plot.bottom.saturating_sub(1) as f32;
    let scale_kind = if options.logarithmic { ScaleKind::Logarithmic } else { ScaleKind::Linear };
    let mut axis_labels: Vec<ReadLabel> = Vec::new();
    let calibration = match (options.price_high, options.price_low) {
        (Some(high), Some(low)) => Some(
            // The panel's first and last inked rows are the series' high and low.
            calibrate::from_bounds(plot.top as f32, high, bottom_row, low, scale_kind)?,
        ),
        // The one-sided case is rejected at step 0.
        (Some(_), None) | (None, Some(_)) => None,
        (None, None) => {
            let labels = ocr::read_labels(model, image, axis_region(image, plot));
            axis_labels = labels
                .iter()
                .map(|label| ReadLabel {
                    text: label.text.clone(),
                    value: label.value,
                    y: label.y,
                    confidence: label.confidence,
                })
                .collect();
            calibrate::from_axis_labels(&labels)
        }
    };
    let calibration = calibration.filter(|fit| {
        let usable = fit.is_usable(plot.top as f32, bottom_row);
        if !usable {
            warnings.push("The price axis was read but produced an unusable scale, so prices are shown in panel units.".to_string());
        }
        usable
    });

    // 4. Prices.
    let price_basis = if calibration.is_some() { PriceBasis::Absolute } else { PriceBasis::PanelRelative };
    let to_price: Box<dyn Fn(f32) -> f64> = match &calibration {
        Some(fit) => {
            let fit = fit.clone();
            Box::new(move |y| fit.price_at(y))
        }
        None => {
            let top = plot.top as f64;
            let rows = (bottom_row as f64 - top).max(1.0);
            Box::new(move |y| {
                PANEL_UNITS_TOP - (f64::from(y) - top) / rows * (PANEL_UNITS_TOP - PANEL_UNITS_BOTTOM)
            })
        }
    };

    let bars: Vec<ExtractedBar> = geometry
        .bars
        .iter()
        .enumerate()
        .map(|(index, bar)| {
            let open = to_price(bar.open_y());
            let close = to_price(bar.close_y());
            // Pixel highs/lows are the outer extent, so clamp the body inside
            // them; a one-pixel anti-aliasing difference must never produce a
            // bar whose open sits above its high.
            let high = to_price(bar.high_y).max(open).max(close);
            let low = to_price(bar.low_y).min(open).min(close);
            ExtractedBar {
                index,
                open,
                high,
                low,
                close,
                volume: f64::from(bar.volume_px.unwrap_or(0.0)),
                direction_known: bar.bullish.is_some(),
            }
        })
        .collect();

    // 5. Quality and warnings.
    collect_warnings(&mut warnings, &geometry, &calibration, &bars, bars_from_line);
    let quality = quality_score(confidence, &geometry, &calibration, &bars);

    Ok(ChartReading {
        chart_type,
        chart_type_confidence: confidence,
        chart_type_alternatives: alternatives,
        bars,
        price_basis,
        calibration,
        axis_labels,
        quality,
        warnings,
        symbol: options.symbol.as_ref().map(|value| value.trim().to_uppercase()),
        timeframe: options.timeframe.as_ref().map(|value| value.trim().to_lowercase()),
        plot_area: [plot.left, plot.top, plot.right, plot.bottom],
        has_volume: panels.volume.is_some(),
        bars_from_line,
        model_version: model.version,
    })
}

/// Where to look for price-axis labels: the strip outside whichever side of the
/// plot has more room, since that is where the axis is drawn.
fn axis_region(image: &Prepared, plot: Rect) -> Rect {
    let right_gap = image.width.saturating_sub(plot.right);
    let left_gap = plot.left;
    if right_gap >= left_gap {
        Rect::new(plot.right, plot.top.saturating_sub(8), image.width, (plot.bottom + 8).min(image.height))
    } else {
        Rect::new(0, plot.top.saturating_sub(8), plot.left, (plot.bottom + 8).min(image.height))
    }
}

fn collect_warnings(
    warnings: &mut Vec<String>,
    geometry: &Geometry,
    calibration: &Option<Calibration>,
    bars: &[ExtractedBar],
    bars_from_line: bool,
) {
    if calibration.is_none() {
        warnings.push(
            "The price axis could not be read, so prices are in panel units and only scale-free indicators (RSI, ADX, Bollinger position, range position, volume ratio) were computed. Enter the chart's highest and lowest axis prices to unlock the rest.".to_string(),
        );
    } else if let Some(fit) = calibration {
        if fit.max_residual_pct > 0.4 {
            warnings.push(format!(
                "The price axis fit has up to {:.2}% error, so treat the price levels as approximate.",
                fit.max_residual_pct
            ));
        }
        if fit.ticks_rejected > 0 {
            warnings.push(format!(
                "{} axis label(s) disagreed with the rest and were ignored.",
                fit.ticks_rejected
            ));
        }
    }
    if geometry.clipped_bars > 0 {
        warnings.push(format!(
            "{} bar(s) touch the edge of the plot and may be cut off.",
            geometry.clipped_bars
        ));
    }
    if geometry.used_pitch_fallback {
        warnings.push(
            "Candles were too close together to separate cleanly, so bar boundaries were estimated from their spacing.".to_string(),
        );
    }
    if geometry.pitch_regularity < 0.75 {
        warnings.push(
            "Candle spacing is irregular, which usually means part of the chart is obscured or the photo is skewed.".to_string(),
        );
    }
    if geometry.unresolved_direction * 5 > bars.len() {
        warnings.push(format!(
            "{} bar(s) had no readable up/down colour, so their open and close may be swapped.",
            geometry.unresolved_direction
        ));
    }
    if bars.iter().all(|bar| bar.volume == 0.0) && !bars_from_line {
        warnings.push(
            "No volume panel was found, so volume-based screens and the breakout detector cannot run.".to_string(),
        );
    }
}

/// Blend the independent quality signals into one number. Weights are a
/// judgement call, so the components are all reported separately in
/// `warnings` — the score is a sort key, not evidence.
fn quality_score(
    chart_confidence: f32,
    geometry: &Geometry,
    calibration: &Option<Calibration>,
    bars: &[ExtractedBar],
) -> f32 {
    let direction = if bars.is_empty() {
        0.0
    } else {
        1.0 - geometry.unresolved_direction as f32 / bars.len() as f32
    };
    let clipping = if bars.is_empty() {
        0.0
    } else {
        1.0 - (geometry.clipped_bars as f32 / bars.len() as f32).min(1.0)
    };
    let scale = match calibration {
        Some(fit) => (1.0 - (fit.max_residual_pct as f32 / 1.5)).clamp(0.35, 1.0),
        None => 0.30,
    };
    let score = 0.20 * chart_confidence
        + 0.20 * geometry.pitch_regularity
        + 0.15 * direction
        + 0.15 * clipping
        + 0.30 * scale;
    score.clamp(0.0, 1.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vision::render::render_chart;
    use crate::vision::rng::Rng;

    /// One model, trained once, shared by every test in this module.
    ///
    /// Trained down from the shipping config but not to the point of being a
    /// different thing: these tests exercise the pipeline the model routes, so
    /// a model that misclassifies half its inputs would turn every assertion
    /// here into a coin flip and the suite into a flake generator. Training
    /// once and sharing it is also faster than six separate tiny runs.
    /// The highest and lowest price a rendered chart actually draws — which is
    /// what a user reads off their screen, and what `price_high`/`price_low`
    /// mean. Not the same as the panel's padded price range.
    fn series_high(chart: &crate::vision::render::SyntheticChart) -> f64 {
        chart.bars.iter().map(|bar| bar.high).fold(f64::NEG_INFINITY, f64::max)
    }
    fn series_low(chart: &crate::vision::render::SyntheticChart) -> f64 {
        chart.bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min)
    }

    fn shared_model() -> &'static VisionModel {
        static MODEL: std::sync::OnceLock<VisionModel> = std::sync::OnceLock::new();
        MODEL.get_or_init(|| {
            train::train(&train::TrainingConfig {
                seed: 4242,
                chart_samples_per_class: 90,
                chart_epochs: 20,
                glyph_samples: 700,
                glyph_epochs: 15,
                holdout_fraction: 0.15,
                learning_rate: 0.04,
                weight_decay: 2e-4,
                hidden_chart: 48,
                hidden_glyph: 40,
                verbose: false,
            })
            .model
        })
    }

    #[test]
    fn timeframe_parsing_covers_the_platform_intervals() {
        assert_eq!(timeframe_millis("1m"), Some(60_000));
        assert_eq!(timeframe_millis("15m"), Some(900_000));
        assert_eq!(timeframe_millis("4h"), Some(14_400_000));
        assert_eq!(timeframe_millis("1d"), Some(86_400_000));
        assert_eq!(timeframe_millis(" 1W "), Some(604_800_000));
        assert_eq!(timeframe_millis("0h"), None);
        assert_eq!(timeframe_millis("h"), None);
        assert_eq!(timeframe_millis("1y"), None);
        assert_eq!(timeframe_millis(""), None);
    }

    #[test]
    fn a_reading_converts_to_ordered_klines() {
        let reading = ChartReading {
            chart_type: "candlestick".into(),
            chart_type_confidence: 0.9,
            chart_type_alternatives: Vec::new(),
            bars: (0..5)
                .map(|index| ExtractedBar {
                    index,
                    open: 100.0,
                    high: 110.0,
                    low: 90.0,
                    close: 105.0,
                    volume: 3.0,
                    direction_known: true,
                })
                .collect(),
            price_basis: PriceBasis::Absolute,
            calibration: None,
            axis_labels: Vec::new(),
            quality: 0.8,
            warnings: Vec::new(),
            symbol: None,
            timeframe: Some("1h".into()),
            plot_area: [0, 0, 10, 10],
            has_volume: true,
            bars_from_line: false,
            model_version: model::MODEL_VERSION,
        };
        let klines = reading.to_klines();
        assert_eq!(klines.len(), 5);
        assert!(klines.windows(2).all(|pair| pair[0].open_time < pair[1].open_time));
        assert_eq!(klines[1].open_time - klines[0].open_time, 3_600_000);
        assert!(klines.last().expect("last").close_time <= 0, "bars end at the present");
    }

    #[test]
    fn a_rendered_candlestick_reads_end_to_end() {
        let model = shared_model();
        let mut rng = Rng::new(31);
        let mut succeeded = 0;
        for _ in 0..12 {
            let chart = render_chart(&mut rng, 0);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
            let options = ReadOptions { timeframe: Some("1h".into()), ..ReadOptions::default() };
            if let Ok(reading) = read_prepared(model, &prepared, &options) {
                assert!(reading.bars.len() >= MIN_BARS_DETECTED);
                for bar in &reading.bars {
                    assert!(bar.high >= bar.open.max(bar.close), "high below body");
                    assert!(bar.low <= bar.open.min(bar.close), "low above body");
                    assert!(bar.low > 0.0, "prices must stay positive");
                }
                assert!((0.0..=1.0).contains(&reading.quality));
                succeeded += 1;
            }
        }
        assert!(succeeded >= 6, "only {succeeded}/12 rendered charts read end to end");
    }

    #[test]
    fn supplied_bounds_produce_absolute_prices_in_range() {
        let model = shared_model();
        let mut rng = Rng::new(32);
        for _ in 0..12 {
            let chart = render_chart(&mut rng, 0);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image.clone())).expect("prepare");
            let options = ReadOptions {
                price_high: Some(series_high(&chart)),
                price_low: Some(series_low(&chart)),
                ..ReadOptions::default()
            };
            let Ok(reading) = read_prepared(model, &prepared, &options) else { continue };
            assert_eq!(reading.price_basis, PriceBasis::Absolute);
            assert!(reading.is_calibrated());
            // Every recovered price must sit inside the range the series
            // actually spans, with a little slack for pixel quantisation.
            let (high, low) = (series_high(&chart), series_low(&chart));
            let slack = (high - low) * 0.03;
            for bar in &reading.bars {
                assert!(bar.high <= high + slack, "{} above the series high", bar.high);
                assert!(bar.low >= low - slack, "{} below the series low", bar.low);
            }
            return;
        }
        panic!("no rendered chart accepted supplied bounds");
    }

    #[test]
    fn calibrated_closes_land_near_the_truth() {
        // The end-to-end accuracy claim: told the true panel bounds, recovered
        // closes match the drawn closes.
        //
        // Pooled across charts and judged on the distribution, for the same
        // reason as the geometry-level test: a single chart's worst bar is
        // dominated by pixel-quantisation luck, so asserting on it measures the
        // seed rather than the reader. The median and the 95th percentile are
        // what move when something is actually broken.
        let model = shared_model();
        let mut rng = Rng::new(33);
        let mut errors: Vec<f64> = Vec::new();
        let mut charts_compared = 0;
        for _ in 0..20 {
            let chart = render_chart(&mut rng, 0);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image.clone())).expect("prepare");
            let options = ReadOptions {
                price_high: Some(series_high(&chart)),
                price_low: Some(series_low(&chart)),
                ..ReadOptions::default()
            };
            let Ok(reading) = read_prepared(model, &prepared, &options) else { continue };
            if reading.bars.len() != chart.bars.len() || reading.bars_from_line {
                continue;
            }
            charts_compared += 1;
            let span = chart.price_top - chart.price_bottom;
            errors.extend(
                reading
                    .bars
                    .iter()
                    .zip(&chart.bars)
                    .map(|(bar, truth)| (bar.close - truth.close).abs() / span),
            );
        }
        assert!(charts_compared >= 3, "only {charts_compared} charts compared bar-for-bar");
        assert!(errors.len() > 100, "only {} close comparisons", errors.len());
        errors.sort_by(f64::total_cmp);
        let quantile = |q: f64| errors[((errors.len() - 1) as f64 * q) as usize];
        let (median, p95, worst) = (quantile(0.5), quantile(0.95), errors[errors.len() - 1]);
        assert!(median < 0.020, "median close error {median:.4} of the panel range");
        assert!(p95 < 0.080, "95th-percentile close error {p95:.4} of the panel range");
        assert!(worst < 0.250, "worst close error {worst:.4} of the panel range");
    }

    #[test]
    fn an_uncalibrated_reading_is_labelled_panel_relative() {
        let model = shared_model();
        let mut rng = Rng::new(34);
        for _ in 0..12 {
            let chart = render_chart(&mut rng, 0);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
            let Ok(reading) = read_prepared(model, &prepared, &ReadOptions::default()) else { continue };
            if reading.price_basis == PriceBasis::PanelRelative {
                assert!(!reading.is_calibrated());
                assert!(
                    reading.warnings.iter().any(|warning| warning.contains("panel units")),
                    "an uncalibrated reading must say so: {:?}",
                    reading.warnings
                );
                for bar in &reading.bars {
                    assert!(bar.close >= PANEL_UNITS_BOTTOM - 1.0 && bar.close <= PANEL_UNITS_TOP + 1.0);
                }
                return;
            }
        }
        // Reading the axis is the better outcome; only the labelling is under
        // test, so a fully-calibrated run is not a failure.
    }

    #[test]
    fn one_sided_bounds_are_rejected() {
        let model = shared_model();
        let mut rng = Rng::new(35);
        let chart = render_chart(&mut rng, 0);
        let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
        let options = ReadOptions { price_high: Some(100.0), ..ReadOptions::default() };
        let error = read_prepared(model, &prepared, &options).unwrap_err();
        assert!(error.contains("highest and lowest"), "{error}");
    }

    #[test]
    fn non_charts_are_refused_with_advice() {
        let model = shared_model();
        let mut rng = Rng::new(36);
        let mut refused = 0;
        for _ in 0..10 {
            let chart = render_chart(&mut rng, 3);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
            if read_prepared(model, &prepared, &ReadOptions::default()).is_err() {
                refused += 1;
            }
        }
        assert!(refused >= 7, "only {refused}/10 non-charts were refused");
    }

    #[test]
    fn symbol_and_timeframe_are_normalised_not_inferred() {
        let model = shared_model();
        let mut rng = Rng::new(37);
        for _ in 0..12 {
            let chart = render_chart(&mut rng, 0);
            let prepared = image_ops::prepare(image::DynamicImage::ImageRgb8(chart.image)).expect("prepare");
            let options = ReadOptions {
                symbol: Some("  btcusdt ".into()),
                timeframe: Some(" 4H ".into()),
                ..ReadOptions::default()
            };
            let Ok(reading) = read_prepared(model, &prepared, &options) else { continue };
            assert_eq!(reading.symbol.as_deref(), Some("BTCUSDT"));
            assert_eq!(reading.timeframe.as_deref(), Some("4h"));
            return;
        }
        panic!("no chart read successfully");
    }
}
