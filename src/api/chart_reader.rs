//! Chart-photo reader endpoints.
//!
//! A photo comes in, an OHLCV series comes out, and that series is handed to
//! the same `trading::scanner` engine that runs against live exchange klines.
//! The user gets indicator readings and setup detections computed by shared
//! code — not a bespoke "pattern confidence" number invented for the camera.
//!
//! # Data handling
//!
//! The request body is decoded, measured, and dropped when the handler
//! returns. No image, EXIF block, filename, extracted series or result is
//! written to Postgres, Cassandra, Valkey, the filesystem, or a log line.
//! `retained: false` on every response is a statement about this file, and
//! it is enforced by there being no writer here to enforce.
//!
//! # Why the work is offloaded
//!
//! Reading a chart is hundreds of passes over a couple of million pixels — a
//! solidly CPU-bound job. Running that inline would park a Tokio worker for
//! the duration and stall unrelated requests, so every heavy call goes through
//! `spawn_blocking`.

use axum::{
    body::Bytes,
    extract::Query,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::sync::{Arc, OnceLock};

use crate::brokers::traits::Kline;
use crate::trading::education::{self, Entry as GlossaryEntry};
use crate::trading::patterns::{self, PatternReport};
use crate::trading::playbook::{self, PlanInputs, TradePlan};
use crate::trading::scanner::{
    detect_setups_for_series, summarize_series, MetricReading, ScanMetric, SetupDetection,
    MIN_BARS, SERIES_SUMMARY_METRICS,
};
use crate::vision::{self, model::VisionModel, ChartReading, PriceBasis, ReadOptions};

/// Env var pointing at the trained model produced by `train_chart_reader`.
pub const MODEL_PATH_ENV: &str = "CHART_READER_MODEL_PATH";

/// Largest number of bars a caller may post back to `/scan`. Comfortably above
/// what the reader itself can produce, and bounded so the request body cannot
/// drive unbounded indicator work.
const MAX_POSTED_BARS: usize = 1_000;

/// The honesty caveat. A reading of a picture is evidence about the picture.
const DISCLAIMER: &str = "This reads a price series out of an image and runs the same indicators the platform uses on live data. \
It is a measurement of the chart you photographed, not a signal, a recommendation, a forecast, or a validated edge. \
Pixel measurement introduces error; validate anything you find against real market data and a walk-forward backtest before trading it.";

// ---------------------------------------------------------------------------
// Model loading
// ---------------------------------------------------------------------------

/// Loaded once per process.
///
/// The model is a few hundred kilobytes of JSON and parsing it per request
/// would dominate the request cost. Deploying a new model therefore needs a
/// restart — which is exactly how this service is deployed anyway, and the
/// alternative (re-stat the file on every request) buys nothing.
static MODEL: OnceLock<Result<Arc<VisionModel>, String>> = OnceLock::new();

fn model() -> Result<Arc<VisionModel>, String> {
    MODEL
        .get_or_init(|| {
            let path = std::env::var(MODEL_PATH_ENV)
                .ok()
                .map(|value| value.trim().to_string())
                .filter(|value| !value.is_empty())
                .ok_or_else(|| format!("{MODEL_PATH_ENV} is not set"))?;
            let model = VisionModel::load(std::path::Path::new(&path))?;
            tracing::info!(
                version = model.version,
                chart_accuracy = model.chart_type_holdout_accuracy,
                glyph_accuracy = model.glyph_holdout_accuracy,
                provenance = %model.trained_with,
                "chart-reader model loaded"
            );
            Ok(Arc::new(model))
        })
        .clone()
}

// ---------------------------------------------------------------------------
// POST /api/chart-reader/analyze
// ---------------------------------------------------------------------------

/// Reading hints, passed as query parameters so the body stays raw image bytes.
///
/// Multipart would let a client attach a filename and form metadata that we
/// would then have to be careful not to keep. Raw bytes plus a query string
/// removes that whole category of accident.
#[derive(Debug, Default, Deserialize)]
pub struct AnalyzeQuery {
    /// Ticker the chart shows. Recorded on the response; never inferred.
    #[serde(default)]
    pub symbol: Option<String>,
    /// Bar interval, e.g. `4h`. Used to stamp exported bar timestamps.
    #[serde(default)]
    pub timeframe: Option<String>,
    /// The highest price the chart shows (top of the tallest wick). Supplying
    /// this and `price_low` calibrates the reading without relying on axis
    /// OCR, and unlocks every scale-dependent indicator.
    #[serde(default)]
    pub price_high: Option<f64>,
    /// The lowest price the chart shows (bottom of the lowest wick).
    #[serde(default)]
    pub price_low: Option<f64>,
    /// Set when the chart's price axis is logarithmic.
    #[serde(default)]
    pub logarithmic: Option<bool>,
    /// Bars to reconstruct from a line chart.
    #[serde(default)]
    pub line_buckets: Option<usize>,
    /// Omit the per-bar array from the response. The mobile client asks for
    /// this on its summary screen; the bars are still used to compute the
    /// indicators, they are simply not sent back.
    #[serde(default)]
    pub include_bars: Option<bool>,
    /// Account equity, in the chart's currency, so the plan can work its
    /// sizing example. Never stored; used only to format one sentence.
    #[serde(default)]
    pub account_equity: Option<f64>,
    /// Fraction of equity to risk on one position. Defaults to 1%.
    #[serde(default)]
    pub risk_fraction: Option<f64>,
}

impl AnalyzeQuery {
    fn into_options(self) -> ReadOptions {
        ReadOptions {
            symbol: self.symbol,
            timeframe: self.timeframe,
            price_high: self.price_high,
            price_low: self.price_low,
            logarithmic: self.logarithmic.unwrap_or(false),
            line_buckets: self.line_buckets,
        }
    }

    fn plan_inputs(&self) -> PlanInputs {
        PlanInputs {
            account_equity: self
                .account_equity
                .filter(|value| value.is_finite() && *value > 0.0),
            risk_fraction: self
                .risk_fraction
                .filter(|value| value.is_finite() && *value > 0.0)
                .unwrap_or(0.01),
        }
    }
}

/// The scanner's verdict on a series.
#[derive(Debug, Serialize)]
pub struct ScannerReport {
    pub bars_used: usize,
    /// `absolute` when the series carries real prices, `panel_relative` when it
    /// is shape-only.
    pub price_basis: PriceBasis,
    pub metrics: Vec<MetricReading>,
    pub setups: Vec<SetupDetection>,
    /// Caveats attached to the detections above, e.g. that their price levels
    /// are in panel units.
    pub setup_caveats: Vec<String>,
    /// Present when the series is too short for any indicator.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// Everything computed from one recovered series.
///
/// Three layers, deliberately kept separate in the response rather than
/// flattened into one verdict: the indicator panel (`scanner`), the geometry
/// (`patterns`), and what a rules-based reading of both would do (`plan`). A
/// client can render any one of them alone, and a reader can disagree with the
/// plan while still trusting the measurements underneath it.
#[derive(Debug, Serialize)]
pub struct SeriesAnalysis {
    pub scanner: ScannerReport,
    pub patterns: PatternReport,
    pub plan: TradePlan,
}

#[derive(Debug, Serialize)]
pub struct AnalyzeResponse {
    pub success: bool,
    pub reading: ChartReading,
    pub scanner: ScannerReport,
    pub patterns: PatternReport,
    pub plan: TradePlan,
    /// Glossary entries for every label used above, so a client can explain
    /// its own screen without a second round trip.
    pub education: Vec<&'static GlossaryEntry>,
    /// Always false. See the module docs.
    pub retained: bool,
    pub disclaimer: String,
}

/// `POST /api/chart-reader/analyze` — raw image bytes, `Content-Type` set to
/// `image/jpeg`, `image/png` or `image/webp`.
pub async fn analyze_chart_photo(
    Query(query): Query<AnalyzeQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let content_type = headers
        .get("content-type")
        .and_then(|value| value.to_str().ok())
        .map(|value| value.split(';').next().unwrap_or("").trim().to_lowercase())
        .unwrap_or_default();
    if !matches!(
        content_type.as_str(),
        "image/jpeg" | "image/png" | "image/webp"
    ) {
        return error(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "Send raw JPEG, PNG, or WebP bytes with a matching Content-Type header.",
        );
    }
    if body.is_empty() {
        return error(StatusCode::BAD_REQUEST, "The image body is empty.");
    }

    let model = match model() {
        Ok(model) => model,
        Err(reason) => {
            // The reason is operator-facing (a path or a version mismatch), so
            // it is logged rather than returned.
            tracing::error!(%reason, "chart-reader model unavailable");
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "The chart reader is not available right now.",
            );
        }
    };

    let include_bars = query.include_bars.unwrap_or(true);
    let plan_inputs = query.plan_inputs();
    let options = query.into_options();
    let outcome = tokio::task::spawn_blocking(move || {
        let reading = vision::read_chart(&model, &body, &options)?;
        let klines = reading.to_klines();
        let analysis = analyze_series(
            &klines,
            reading.is_calibrated(),
            &SERIES_SUMMARY_METRICS,
            plan_inputs,
        );
        Ok::<_, String>((reading, analysis))
    })
    .await;

    let (mut reading, analysis) = match outcome {
        Ok(Ok(result)) => result,
        Ok(Err(message)) => return error(StatusCode::UNPROCESSABLE_ENTITY, &message),
        Err(join_error) => {
            tracing::error!(error = %join_error, "chart-reader task failed");
            return error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "The chart reader failed on that image.",
            );
        }
    };
    if !include_bars {
        reading.bars.clear();
    }

    let education = glossary_for(&analysis);
    Json(AnalyzeResponse {
        success: true,
        reading,
        scanner: analysis.scanner,
        patterns: analysis.patterns,
        plan: analysis.plan,
        education,
        retained: false,
        disclaimer: DISCLAIMER.to_string(),
    })
    .into_response()
}

/// Run every layer over one series. Shared by `/analyze` and `/scan` so both
/// paths report identically — a user who calibrates after the fact must get
/// the same patterns and the same plan they would have got up front.
fn analyze_series(
    klines: &[Kline],
    absolute_prices: bool,
    metrics: &[ScanMetric],
    plan_inputs: PlanInputs,
) -> SeriesAnalysis {
    let scanner = scan_series(klines, absolute_prices, metrics);
    let bars = patterns::bars_from_klines(klines);
    let pattern_report = patterns::analyze(&bars, absolute_prices);
    let plan = playbook::build_plan(&bars, &pattern_report, &scanner.metrics, plan_inputs);
    SeriesAnalysis {
        scanner,
        patterns: pattern_report,
        plan,
    }
}

/// Collect the glossary entries for everything the analysis actually
/// mentioned, deduplicated and in a stable order.
///
/// Shipping the whole glossary on every response would be simpler and would
/// also be 40 KB of text the client did not ask for; shipping none of it would
/// mean a label the app cannot explain offline.
fn glossary_for(analysis: &SeriesAnalysis) -> Vec<&'static GlossaryEntry> {
    let mut keys: Vec<String> = Vec::new();
    keys.extend(
        analysis
            .patterns
            .chart_patterns
            .iter()
            .map(|pattern| pattern.kind.clone()),
    );
    keys.extend(
        analysis
            .patterns
            .candlesticks
            .iter()
            .map(|candle| candle.kind.clone()),
    );
    keys.extend(
        analysis
            .patterns
            .levels
            .iter()
            .map(|level| level.role.clone()),
    );
    if !analysis.patterns.trendlines.is_empty() {
        keys.push("trendline".to_string());
    }
    if analysis
        .plan
        .targets
        .iter()
        .any(|target| target.basis == "measured_move")
    {
        keys.push("measured_move".to_string());
    }
    if analysis.plan.reward_risk.is_some() {
        keys.push("reward_risk".to_string());
    }
    if analysis.plan.bias == playbook::Bias::StandAside {
        keys.push("stand_aside".to_string());
    }
    if analysis.scanner.price_basis == PriceBasis::PanelRelative {
        keys.push("panel_units".to_string());
    }

    let mut entries: Vec<&'static GlossaryEntry> = Vec::new();
    let mut push = |entry: Option<&'static GlossaryEntry>,
                    into: &mut Vec<&'static GlossaryEntry>| {
        if let Some(entry) = entry {
            if !into.iter().any(|existing| existing.key == entry.key) {
                into.push(entry);
            }
        }
    };
    for key in keys {
        push(education::lookup(&key), &mut entries);
    }
    // `pivot` is a level role with no entry of its own — it is a level that
    // has acted as both, so both explanations apply.
    for metric in &analysis.scanner.metrics {
        push(education::lookup_metric(&metric.key), &mut entries);
    }
    entries
}

/// Run the scanner over a series. Shared by `/analyze` and `/scan` so both
/// paths report identically.
fn scan_series(klines: &[Kline], absolute_prices: bool, metrics: &[ScanMetric]) -> ScannerReport {
    let (setups, setup_caveats) = detect_setups_for_series(klines, absolute_prices);
    ScannerReport {
        bars_used: klines.len(),
        price_basis: if absolute_prices {
            PriceBasis::Absolute
        } else {
            PriceBasis::PanelRelative
        },
        metrics: summarize_series(klines, metrics, absolute_prices),
        setups,
        setup_caveats,
        note: (klines.len() < MIN_BARS).then(|| {
            format!(
                "Only {} bars were readable. Indicators need at least {MIN_BARS}; \
                 photograph a wider slice of the chart to get them.",
                klines.len()
            )
        }),
    }
}

// ---------------------------------------------------------------------------
// POST /api/chart-reader/scan
// ---------------------------------------------------------------------------

/// One bar as a client posts it back.
#[derive(Debug, Clone, Deserialize)]
pub struct PostedBar {
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    #[serde(default)]
    pub volume: f64,
}

#[derive(Debug, Deserialize)]
pub struct ScanSeriesRequest {
    pub bars: Vec<PostedBar>,
    /// Whether `bars` carry real prices. Defaults to false — the conservative
    /// reading, which withholds scale-dependent metrics rather than quoting
    /// them off panel units.
    #[serde(default)]
    pub absolute_prices: bool,
    /// Metrics to compute. Defaults to the standard panel.
    #[serde(default)]
    pub metrics: Vec<ScanMetric>,
    /// Rescale the series onto a real price range before scanning: the caller
    /// read the axis after the fact and wants their bars calibrated without
    /// re-uploading the photo. Applied as the affine map that sends the
    /// series' own high and low to these values.
    #[serde(default)]
    pub price_high: Option<f64>,
    #[serde(default)]
    pub price_low: Option<f64>,
    /// Account equity, for the plan's sizing example. Never stored.
    #[serde(default)]
    pub account_equity: Option<f64>,
    /// Fraction of equity to risk per position. Defaults to 1%.
    #[serde(default)]
    pub risk_fraction: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct ScanSeriesResponse {
    pub success: bool,
    pub scanner: ScannerReport,
    pub patterns: PatternReport,
    pub plan: TradePlan,
    pub education: Vec<&'static GlossaryEntry>,
    /// True when `price_high`/`price_low` were applied.
    pub rescaled: bool,
    pub retained: bool,
    pub disclaimer: String,
}

/// `POST /api/chart-reader/scan` — re-run the indicators on a series the client
/// already has.
///
/// This exists so a user who typed their axis prices *after* seeing the first
/// result does not have to re-upload the photo: the reading they already hold
/// is enough, and the image never leaves their device a second time.
pub async fn scan_chart_series(JsonBody(request): JsonBody<ScanSeriesRequest>) -> Response {
    if request.bars.is_empty() {
        return error(StatusCode::BAD_REQUEST, "Provide at least one bar.");
    }
    if request.bars.len() > MAX_POSTED_BARS {
        return error(
            StatusCode::BAD_REQUEST,
            &format!("At most {MAX_POSTED_BARS} bars may be scanned in one call."),
        );
    }
    for (index, bar) in request.bars.iter().enumerate() {
        if ![bar.open, bar.high, bar.low, bar.close, bar.volume]
            .iter()
            .all(|v| v.is_finite())
        {
            return error(
                StatusCode::BAD_REQUEST,
                &format!("Bar {index} has a non-finite value."),
            );
        }
        if bar.high < bar.low
            || bar.high < bar.open.max(bar.close)
            || bar.low > bar.open.min(bar.close)
        {
            return error(
                StatusCode::BAD_REQUEST,
                &format!("Bar {index} is inconsistent: high/low do not enclose open/close."),
            );
        }
        if bar.volume < 0.0 {
            return error(
                StatusCode::BAD_REQUEST,
                &format!("Bar {index} has negative volume."),
            );
        }
    }
    if request.metrics.len() > 24 {
        return error(
            StatusCode::BAD_REQUEST,
            "At most 24 metrics may be requested.",
        );
    }
    for metric in &request.metrics {
        if let Err(reason) = metric.validate() {
            return error(StatusCode::BAD_REQUEST, &reason);
        }
    }

    let (bars, rescaled, absolute_prices) = match (request.price_high, request.price_low) {
        (Some(high), Some(low)) => match rescale(&request.bars, high, low) {
            Ok(bars) => (bars, true, true),
            Err(reason) => return error(StatusCode::BAD_REQUEST, &reason),
        },
        (None, None) => (request.bars.clone(), false, request.absolute_prices),
        _ => {
            return error(
                StatusCode::BAD_REQUEST,
                "Supply both price_high and price_low, or neither.",
            );
        }
    };

    let klines = match to_klines(&bars) {
        Ok(klines) => klines,
        Err(reason) => return error(StatusCode::BAD_REQUEST, &reason),
    };
    let metrics: Vec<ScanMetric> = if request.metrics.is_empty() {
        SERIES_SUMMARY_METRICS.to_vec()
    } else {
        request.metrics
    };

    let plan_inputs = PlanInputs {
        account_equity: request
            .account_equity
            .filter(|value| value.is_finite() && *value > 0.0),
        risk_fraction: request
            .risk_fraction
            .filter(|value| value.is_finite() && *value > 0.0)
            .unwrap_or(0.01),
    };
    let analysis = analyze_series(&klines, absolute_prices, &metrics, plan_inputs);
    let education = glossary_for(&analysis);
    Json(ScanSeriesResponse {
        success: true,
        scanner: analysis.scanner,
        patterns: analysis.patterns,
        plan: analysis.plan,
        education,
        rescaled,
        retained: false,
        disclaimer: DISCLAIMER.to_string(),
    })
    .into_response()
}

/// Map a series' own high/low onto a real price range.
///
/// This is exactly the affine transform the invariant metrics are immune to —
/// which is why applying it after the fact is legitimate rather than a fudge.
/// The scale-dependent metrics become computable because the caller has now
/// supplied the missing offset and scale.
fn rescale(bars: &[PostedBar], price_high: f64, price_low: f64) -> Result<Vec<PostedBar>, String> {
    if !price_high.is_finite() || !price_low.is_finite() {
        return Err("Price bounds must be finite numbers.".to_string());
    }
    if price_high <= price_low {
        return Err("price_high must be greater than price_low.".to_string());
    }
    if price_low <= 0.0 {
        return Err("price_low must be greater than zero.".to_string());
    }
    let observed_high = bars
        .iter()
        .map(|bar| bar.high)
        .fold(f64::NEG_INFINITY, f64::max);
    let observed_low = bars.iter().map(|bar| bar.low).fold(f64::INFINITY, f64::min);
    let span = observed_high - observed_low;
    if !span.is_finite() || span <= 0.0 {
        return Err("The series is flat, so it cannot be mapped onto a price range.".to_string());
    }
    let scale = (price_high - price_low) / span;
    let map = |value: f64| price_low + (value - observed_low) * scale;
    Ok(bars
        .iter()
        .map(|bar| PostedBar {
            open: map(bar.open),
            high: map(bar.high),
            low: map(bar.low),
            close: map(bar.close),
            volume: bar.volume,
        })
        .collect())
}

fn to_klines(bars: &[PostedBar]) -> Result<Vec<Kline>, String> {
    use rust_decimal::prelude::FromPrimitive;
    use rust_decimal::Decimal;
    bars.iter()
        .enumerate()
        .map(|(index, bar)| {
            let convert = |value: f64| {
                Decimal::from_f64(value)
                    .ok_or_else(|| format!("Bar {index} has a value outside the supported range."))
            };
            Ok(Kline {
                open_time: index as i64,
                open: convert(bar.open)?,
                high: convert(bar.high)?,
                low: convert(bar.low)?,
                close: convert(bar.close)?,
                volume: convert(bar.volume)?,
                close_time: index as i64 + 1,
            })
        })
        .collect()
}

// ---------------------------------------------------------------------------
// GET /api/chart-reader/capabilities
// ---------------------------------------------------------------------------

/// Everything a client needs to render the reader's UI, plus the model's own
/// measured accuracy.
///
/// Publishing the holdout numbers is deliberate. A chart reader that will not
/// say how often its model is right is asking to be trusted on vibes, and the
/// figures here are the honest ones: accuracy on synthetic data the optimiser
/// never saw, which is an upper bound on real-world performance, not a promise
/// about it.
pub async fn get_capabilities() -> Json<Value> {
    let (available, detail) = match model() {
        Ok(model) => (
            true,
            json!({
                "version": model.version,
                "chart_types": model.chart_type_labels,
                "chart_type_holdout_accuracy": model.chart_type_holdout_accuracy,
                "axis_ocr_holdout_accuracy": model.glyph_holdout_accuracy,
                "trained_with": model.trained_with,
                "corpus": "Rendered charts only. The model is never fitted on user uploads.",
                "accuracy_caveat": "Holdout accuracy is measured on generated charts the optimiser never saw. \
            Real screenshots and camera photos are a wider distribution, so treat these as an upper bound.",
            }),
        ),
        Err(_) => (false, Value::Null),
    };

    let metrics: Vec<Value> = SERIES_SUMMARY_METRICS
        .iter()
        .map(|metric| {
            json!({
                "key": metric.key(),
                "affine_invariant": metric.is_affine_invariant(),
                "available_without_calibration": metric.is_affine_invariant(),
            })
        })
        .collect();

    Json(json!({
        "success": true,
        "model_available": available,
        "model": detail,
        "accepted_content_types": ["image/jpeg", "image/png", "image/webp"],
        "max_image_bytes": 8 * 1024 * 1024,
        "min_image_side_px": crate::vision::image_ops::MIN_DIMENSION,
        "min_bars_required": MIN_BARS,
        "default_metrics": metrics,
        "chart_patterns": education::by_category("chart_pattern")
            .iter()
            .map(|entry| json!({ "key": entry.key, "title": entry.title }))
            .collect::<Vec<_>>(),
        "candlestick_patterns": education::by_category("candlestick")
            .iter()
            .map(|entry| json!({ "key": entry.key, "title": entry.title }))
            .collect::<Vec<_>>(),
        "pattern_detection": {
            "scale_invariant": true,
            "statement": "Every pattern tolerance is a fraction of the chart's own high-low range rather than of price, \
    so shapes are detected identically with and without a price scale. Calibration changes what the reported levels mean, not which patterns were found.",
            "min_bars": crate::trading::patterns::MIN_PATTERN_BARS,
        },
        "trade_plan": {
            "outcomes": ["long", "short", "stand_aside"],
            "statement": "The plan is rules-based and deterministic: the same bars always produce the same plan, every observation that moved the decision is listed with its weight, and the disconfirming case is published alongside the supporting one. \
    It carries no probability, because none has been measured.",
            "gates": {
                "net_agreement": "at least 2 points of net observation weight",
                "stop_outside_noise": "stop at least 0.9x the median bar range from the entry",
                "reward_risk": "best available target at least 1:1 against the stop",
            },
        },
        "calibration": {
            "how": "Enter the highest and lowest price the chart shows (top of the tallest wick, bottom of the lowest), or let the reader OCR the price axis itself.",
            "why": "Without a price scale, only indicators that are invariant to an affine change of price can be computed. \
    The reader computes those and withholds the rest rather than quoting them off arbitrary units.",
            "unlocked_by_calibration": SERIES_SUMMARY_METRICS
                .iter()
                .filter(|metric| !metric.is_affine_invariant())
                .map(|metric| metric.key())
                .collect::<Vec<_>>(),
        },
        "privacy": {
            "image_retained": false,
            "series_retained": false,
            "used_for_training": false,
            "statement": "The photo is decoded in memory, measured, and discarded when the request ends. \
    Nothing about it is stored or used to train anything.",
        },
        "disclaimer": DISCLAIMER,
    }))
}

// ---------------------------------------------------------------------------
// GET /api/chart-reader/education
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
pub struct EducationQuery {
    /// One key, e.g. `head_and_shoulders`. Metric keys carrying a period
    /// (`rsi_14`) resolve to their base entry.
    #[serde(default)]
    pub key: Option<String>,
    /// `chart_pattern`, `candlestick`, `metric`, `level` or `plan`.
    #[serde(default)]
    pub category: Option<String>,
}

/// The glossary behind every label the reader prints.
///
/// Unauthenticated and unmetered on purpose: it is static reference text with
/// no market data in it, and the app caches it so an education screen works
/// offline. Gating it would only mean a user cannot look up what a shape is
/// while they are looking at one.
pub async fn get_education(Query(query): Query<EducationQuery>) -> Response {
    let entries: Vec<&'static GlossaryEntry> = match (&query.key, &query.category) {
        (Some(key), _) => match education::lookup_metric(key).or_else(|| education::lookup(key)) {
            Some(entry) => vec![entry],
            None => {
                return error(
                    StatusCode::NOT_FOUND,
                    "No glossary entry for that key. Call this endpoint without parameters to list them all.",
                );
            }
        },
        (None, Some(category)) => education::by_category(category),
        (None, None) => education::GLOSSARY.iter().collect(),
    };

    Json(json!({
        "success": true,
        "count": entries.len(),
        "entries": entries,
        "categories": ["chart_pattern", "candlestick", "metric", "level", "plan"],
        "note": "Every entry states how this platform measures the thing, what it is not, and how it usually fails. \
The middle two are the parts a label on its own leaves out.",
        "disclaimer": DISCLAIMER,
    }))
    .into_response()
}

fn error(status: StatusCode, message: &str) -> Response {
    (
        status,
        Json(json!({ "success": false, "error": message, "retained": false })),
    )
        .into_response()
}

/// `POST /api/public/chart-reader/analyze` — the same reading, for a caller
/// with no account.
///
/// The site runs the chart reader as one of its free online tools, where the
/// visitor has no JWT and therefore no tier meter. The per-tier limiter that
/// guards the authenticated route cannot express "three a day for a browser we
/// have never seen", so the anonymous quota is counted in the Frontend backend
/// (IP + signed cookie) and this route exists only for it to call.
///
/// It is not open to the internet: `INTERNAL_SYNC_SECRET` must match, the same
/// shared-secret gate the other internal endpoints use. Without the secret
/// configured the route refuses everything rather than falling open, because
/// this is the one reader entry point with no user attached to bill or throttle.
pub async fn analyze_chart_photo_public(
    Query(query): Query<AnalyzeQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let configured_secret = std::env::var("INTERNAL_SYNC_SECRET")
        .ok()
        .map(|value| value.trim().to_string())
        .filter(|value| !value.is_empty());
    let Some(configured_secret) = configured_secret else {
        return error(
            StatusCode::SERVICE_UNAVAILABLE,
            "The public chart reader is not configured.",
        );
    };
    let provided_secret = headers
        .get("x-internal-sync-secret")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if !crate::security::constant_time_eq(provided_secret.as_bytes(), configured_secret.as_bytes()) {
        return error(StatusCode::UNAUTHORIZED, "Unauthorized.");
    }

    analyze_chart_photo(Query(query), headers, body).await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bar(open: f64, high: f64, low: f64, close: f64, volume: f64) -> PostedBar {
        PostedBar {
            open,
            high,
            low,
            close,
            volume,
        }
    }

    fn ramp(count: usize) -> Vec<PostedBar> {
        (0..count)
            .map(|index| {
                let base = 100.0 + (index as f64 * 0.4).sin() * 6.0;
                bar(base, base + 1.0, base - 1.0, base + 0.3, 1_000.0)
            })
            .collect()
    }

    #[test]
    fn rescale_maps_the_series_extremes_onto_the_given_range() {
        let bars = ramp(40);
        let rescaled = rescale(&bars, 70_000.0, 60_000.0).expect("rescale");
        let high = rescaled
            .iter()
            .map(|bar| bar.high)
            .fold(f64::NEG_INFINITY, f64::max);
        let low = rescaled
            .iter()
            .map(|bar| bar.low)
            .fold(f64::INFINITY, f64::min);
        assert!((high - 70_000.0).abs() < 1e-6);
        assert!((low - 60_000.0).abs() < 1e-6);
        assert_eq!(rescaled.len(), bars.len());
        assert_eq!(rescaled[0].volume, bars[0].volume, "volume is untouched");
    }

    #[test]
    fn rescale_preserves_the_invariant_metrics() {
        // The whole justification for post-hoc calibration: the numbers the
        // user was already shown must not change when they add a price scale.
        let bars = ramp(120);
        let before = to_klines(&bars).expect("klines");
        let after =
            to_klines(&rescale(&bars, 70_000.0, 60_000.0).expect("rescale")).expect("klines");
        for metric in SERIES_SUMMARY_METRICS
            .iter()
            .filter(|m| m.is_affine_invariant())
        {
            let left = crate::trading::scanner::compute_metric(metric, &before);
            let right = crate::trading::scanner::compute_metric(metric, &after);
            match (left, right) {
                (Some(a), Some(b)) => assert!(
                    (a - b).abs() < 1e-6,
                    "{} changed from {a} to {b} after rescaling",
                    metric.key()
                ),
                (None, None) => {}
                _ => panic!("{} became computable only on one side", metric.key()),
            }
        }
    }

    #[test]
    fn rescale_rejects_impossible_ranges() {
        let bars = ramp(40);
        assert!(rescale(&bars, 100.0, 200.0).is_err(), "inverted");
        assert!(rescale(&bars, 100.0, 0.0).is_err(), "non-positive low");
        assert!(rescale(&bars, f64::NAN, 10.0).is_err(), "non-finite");
        let flat = vec![bar(100.0, 100.0, 100.0, 100.0, 1.0); 40];
        assert!(rescale(&flat, 200.0, 100.0).is_err(), "flat series");
    }

    #[test]
    fn uncalibrated_scan_withholds_scale_dependent_metrics() {
        let klines = to_klines(&ramp(120)).expect("klines");
        let report = scan_series(&klines, false, &SERIES_SUMMARY_METRICS);
        assert_eq!(report.price_basis, PriceBasis::PanelRelative);
        assert!(report.note.is_none());
        let withheld: Vec<&str> = report
            .metrics
            .iter()
            .filter(|reading| reading.value.is_none())
            .map(|reading| reading.key.as_str())
            .collect();
        assert!(
            withheld.contains(&"price"),
            "price cannot be quoted: {withheld:?}"
        );
        assert!(
            report
                .metrics
                .iter()
                .any(|reading| reading.key.starts_with("rsi") && reading.value.is_some()),
            "RSI is scale-free and must still be reported"
        );
    }

    #[test]
    fn a_short_series_gets_an_explanatory_note() {
        let klines = to_klines(&ramp(8)).expect("klines");
        let report = scan_series(&klines, true, &SERIES_SUMMARY_METRICS);
        let note = report.note.expect("short series must be explained");
        assert!(note.contains("8"), "{note}");
        assert!(note.contains(&MIN_BARS.to_string()), "{note}");
    }

    #[test]
    fn to_klines_round_trips_prices() {
        let klines = to_klines(&[bar(1.5, 2.0, 1.0, 1.75, 10.0)]).expect("klines");
        assert_eq!(klines.len(), 1);
        assert_eq!(klines[0].close.to_string(), "1.75");
        assert!(klines[0].open_time < klines[0].close_time);
    }

    #[test]
    fn to_klines_rejects_unrepresentable_values() {
        assert!(to_klines(&[bar(f64::INFINITY, 2.0, 1.0, 1.5, 1.0)]).is_err());
    }

    #[test]
    fn query_hints_map_onto_read_options() {
        let query = AnalyzeQuery {
            symbol: Some("BTCUSDT".into()),
            timeframe: Some("4h".into()),
            price_high: Some(70_000.0),
            price_low: Some(60_000.0),
            logarithmic: Some(true),
            line_buckets: Some(80),
            include_bars: Some(false),
            account_equity: None,
            risk_fraction: None,
        };
        let options = query.into_options();
        assert_eq!(options.symbol.as_deref(), Some("BTCUSDT"));
        assert!(options.logarithmic);
        assert_eq!(options.line_buckets, Some(80));
        assert_eq!(options.price_high, Some(70_000.0));
    }

    #[test]
    fn query_defaults_are_conservative() {
        let options = AnalyzeQuery::default().into_options();
        assert!(!options.logarithmic);
        assert!(options.price_high.is_none() && options.price_low.is_none());
        assert!(options.line_buckets.is_none());
    }

    #[tokio::test]
    async fn scan_rejects_inconsistent_bars() {
        let request = ScanSeriesRequest {
            // high below the close is not a bar.
            bars: vec![bar(100.0, 100.0, 99.0, 105.0, 1.0)],
            absolute_prices: true,
            metrics: Vec::new(),
            price_high: None,
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        let response = scan_chart_series(JsonBody(request)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn scan_rejects_an_empty_or_oversized_series() {
        let empty = ScanSeriesRequest {
            bars: Vec::new(),
            absolute_prices: false,
            metrics: Vec::new(),
            price_high: None,
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        assert_eq!(
            scan_chart_series(JsonBody(empty)).await.status(),
            StatusCode::BAD_REQUEST
        );

        let huge = ScanSeriesRequest {
            bars: ramp(MAX_POSTED_BARS + 1),
            absolute_prices: false,
            metrics: Vec::new(),
            price_high: None,
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        assert_eq!(
            scan_chart_series(JsonBody(huge)).await.status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn scan_rejects_one_sided_price_bounds() {
        let request = ScanSeriesRequest {
            bars: ramp(40),
            absolute_prices: false,
            metrics: Vec::new(),
            price_high: Some(100.0),
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        assert_eq!(
            scan_chart_series(JsonBody(request)).await.status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn scan_rejects_invalid_metric_parameters() {
        let request = ScanSeriesRequest {
            bars: ramp(40),
            absolute_prices: true,
            metrics: vec![ScanMetric::Rsi { period: 0 }],
            price_high: None,
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        assert_eq!(
            scan_chart_series(JsonBody(request)).await.status(),
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn scan_succeeds_on_a_valid_series() {
        let request = ScanSeriesRequest {
            bars: ramp(120),
            absolute_prices: true,
            metrics: Vec::new(),
            price_high: None,
            price_low: None,
            account_equity: None,
            risk_fraction: None,
        };
        assert_eq!(
            scan_chart_series(JsonBody(request)).await.status(),
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn analyze_rejects_the_wrong_content_type() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", "application/pdf".parse().expect("header"));
        let response = analyze_chart_photo(
            Query(AnalyzeQuery::default()),
            headers,
            Bytes::from_static(b"x"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }

    #[tokio::test]
    async fn analyze_accepts_a_content_type_with_parameters() {
        // `image/jpeg; charset=binary` is legal and some clients send it, so it
        // must not be rejected as an unsupported type — it should fail later,
        // on the empty body.
        let mut headers = HeaderMap::new();
        headers.insert(
            "content-type",
            "image/jpeg; charset=binary".parse().expect("header"),
        );
        let response =
            analyze_chart_photo(Query(AnalyzeQuery::default()), headers, Bytes::new()).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn capabilities_are_served_even_without_a_model() {
        let response = get_capabilities().await;
        let body = response.0;
        assert_eq!(body["success"], json!(true));
        assert_eq!(body["privacy"]["image_retained"], json!(false));
        assert!(body["default_metrics"]
            .as_array()
            .is_some_and(|list| !list.is_empty()));
        // The list of what calibration unlocks must be non-empty, or the UI has
        // nothing to explain to the user.
        assert!(body["calibration"]["unlocked_by_calibration"]
            .as_array()
            .is_some_and(|list| !list.is_empty()));
    }
}
