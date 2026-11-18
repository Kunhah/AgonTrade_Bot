//! Recorded derivatives-market context for the market-intelligence workspace.
//!
//! The recorded series (open interest, liquidations, settled funding,
//! microstructure) come only from the deployment's own collector files. A
//! missing or stale series is returned as such, never filled with a vendor
//! estimate, so callers can tell "no activity" from "no data".
//!
//! Two figures are live rather than recorded, and every response labels them
//! as such: the Binance 24h ticker (price, 24h change, turnover) and the
//! venue's predicted next funding rate. The ticker is what turns open interest,
//! which the collector records in coin units, into a dollar figure that can be
//! compared across symbols.
//!
//! A market the collector does not record can still be asked for (`symbols=`
//! or `top=`). Its open interest and settled funding then come from the
//! venue's own published history, and `coverage.*_source` says `venue`
//! instead of `recorded`. Liquidations and microstructure have no public
//! history, so for those markets they stay empty and are reported as such.

use std::{
    collections::HashMap,
    env, fs,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    extract::{Extension, Query},
    http::StatusCode,
    Json,
};
use serde::{Deserialize, Serialize};

use crate::market::sources::{self, Interval, Venue};
use crate::security::auth::UserInfo;

const DEFAULT_SYMBOLS: &[&str] = &["BTCUSDT", "ETHUSDT", "SOLUSDT"];
const DEFAULT_WINDOW_MINUTES: u64 = 60;
const MAX_WINDOW_MINUTES: u64 = 24 * 60;
const MAX_SYMBOLS: usize = 20;
/// Bases that are dollar stand-ins; their perps say nothing about positioning.
const STABLE_BASES: &[&str] = &["USDC", "FDUSD", "TUSD", "USDP", "DAI", "BUSD", "USDE"];
/// Settled prints asked of the venue: seven days even at a 1h interval.
const VENUE_FUNDING_PRINTS: usize = 7 * 24 + 1;
/// Bars in the liquidation timeline, whatever the window.
const LIQUIDATION_BUCKETS: usize = 12;
/// Open-interest history returned for the sparkline.
const OI_HISTORY_HOURS: i64 = 7 * 24;
const OI_HISTORY_POINTS: usize = 56;
/// Settled funding prints returned for the sparkline (7 days at 8h).
const FUNDING_HISTORY_POINTS: usize = 21;
/// The settled-funding file is a multi-year backfill; only its tail matters.
const FUNDING_TAIL_BYTES: u64 = 64 * 1024;
const HOUR_MS: i64 = 60 * 60 * 1000;
const DAY_MS: i64 = 24 * HOUR_MS;

#[derive(Debug, Deserialize)]
pub struct OverviewQuery {
    /// Comma-separated collector symbols. The endpoint only permits safe
    /// exchange symbols, so user input cannot become a filesystem path. When
    /// omitted, every symbol the collector is recording is returned.
    pub symbols: Option<String>,
    /// Without `symbols`: pad the recorded markets with the venue's most
    /// liquid USDT perpetuals up to this many rows (at most 20).
    pub top: Option<usize>,
    pub window_minutes: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct OverviewResponse {
    pub success: bool,
    pub source: &'static str,
    /// Where the live (non-recorded) figures come from.
    pub live_source: &'static str,
    pub window_minutes: u64,
    pub generated_at_ms: i64,
    pub symbols: Vec<SymbolOverview>,
    pub disclaimer: &'static str,
}

#[derive(Debug, Serialize)]
pub struct SymbolOverview {
    pub symbol: String,
    /// Live venue ticker. `None` when the venue did not answer.
    pub price: Option<PriceSnapshot>,
    pub open_interest: Option<OpenInterestSnapshot>,
    pub funding: Option<FundingSnapshot>,
    pub microstructure: Option<MicrostructureSnapshot>,
    pub liquidations: LiquidationSnapshot,
    /// Plain-language descriptions of what the numbers above show together.
    /// Context, not a trade instruction; ordered most notable first.
    pub readings: Vec<Reading>,
    /// A concise, machine-readable coverage statement for an honest UI.
    pub coverage: Coverage,
}

#[derive(Debug, Serialize, Clone, Copy)]
pub struct PriceSnapshot {
    pub last: f64,
    pub change_24h_pct: f64,
    pub high_24h: f64,
    pub low_24h: f64,
    pub quote_volume_24h: f64,
}

#[derive(Debug, Serialize, Clone, Copy, PartialEq)]
pub struct SeriesPoint {
    pub t: i64,
    pub v: f64,
}

#[derive(Debug, Serialize, Clone)]
pub struct OpenInterestSnapshot {
    /// In base-asset units, as the venue reports it.
    pub value: f64,
    /// `value` at the live price; `None` without a ticker.
    pub value_usd: Option<f64>,
    pub observed_at_ms: i64,
    pub change_24h_pct: Option<f64>,
    pub change_7d_pct: Option<f64>,
    /// Open interest divided by 24h turnover: how many days of trading the
    /// open positions represent. High values mean a crowded, leveraged market.
    pub oi_to_volume: Option<f64>,
    /// Up to seven days of recorded points, oldest first.
    pub history: Vec<SeriesPoint>,
}

#[derive(Debug, Serialize, Clone)]
pub struct FundingSnapshot {
    /// Last settled rate the collector recorded.
    pub rate: f64,
    pub rate_bps: f64,
    pub observed_at_ms: i64,
    /// Settlement interval inferred from the recorded prints.
    pub interval_hours: Option<f64>,
    /// `rate_bps` compounded naively to a year, in percent.
    pub annualized_pct: Option<f64>,
    pub avg_7d_bps: Option<f64>,
    /// The venue's live, predicted rate for the next settlement.
    pub predicted_bps: Option<f64>,
    pub next_funding_ms: Option<i64>,
    /// Settled prints, oldest first, rate in bps.
    pub history: Vec<SeriesPoint>,
}

/// Per-minute L2/trade features distilled by `l2_collector`. These are
/// observed market microstructure, not a prediction or a trade signal.
#[derive(Debug, Serialize)]
pub struct MicrostructureSnapshot {
    pub observed_at_ms: i64,
    pub spread_bps: Option<f64>,
    /// 0 = all displayed top size at ask, 1 = all at bid.
    pub top_imbalance: Option<f64>,
    /// Aggressive-buy minus aggressive-sell volume, normalized to [-1, 1].
    pub order_flow_imbalance: Option<f64>,
}

#[derive(Debug, Serialize, Default)]
pub struct LiquidationSnapshot {
    pub window_start_ms: i64,
    pub observed_at_ms: Option<i64>,
    /// Binance force-order side SELL: forced closing of a long position.
    pub long_usd: f64,
    /// Binance force-order side BUY: forced closing of a short position.
    pub short_usd: f64,
    pub events: usize,
    pub largest_usd: f64,
    /// Equal-width slices of the window, oldest first.
    pub buckets: Vec<LiquidationBucket>,
    pub window_partial: bool,
}

#[derive(Debug, Serialize, Default, Clone, Copy, PartialEq)]
pub struct LiquidationBucket {
    pub start_ms: i64,
    pub long_usd: f64,
    pub short_usd: f64,
}

#[derive(Debug, Serialize, Clone, PartialEq)]
pub struct Reading {
    /// Stable identifier, e.g. `oi_price_regime`.
    pub key: &'static str,
    /// `high`, `medium` or `low`.
    pub notability: &'static str,
    /// Which side of the market the condition concerns: `long`, `short`,
    /// `neutral`, or `data` for a coverage warning.
    pub tone: &'static str,
    pub headline: String,
    pub evidence: String,
}

#[derive(Debug, Serialize)]
pub struct Coverage {
    pub open_interest_available: bool,
    pub liquidations_available: bool,
    pub open_interest_age_seconds: Option<i64>,
    pub liquidation_age_seconds: Option<i64>,
    pub funding_age_seconds: Option<i64>,
    pub microstructure_age_seconds: Option<i64>,
    /// First recorded open-interest point still on disk.
    pub open_interest_since_ms: Option<i64>,
    pub price_available: bool,
    /// `recorded` (this deployment's collector) or `venue` (the exchange's
    /// published history); absent when neither answered.
    pub open_interest_source: Option<&'static str>,
    pub funding_source: Option<&'static str>,
}

const DISCLAIMER: &str = "Recorded market context, not a signal or a recommendation. Open interest and liquidation coverage begins when this deployment's collector started; missing or stale values are not estimates. Price, turnover and predicted funding are live Binance figures.";

/// Live inputs fetched once per request and shared by every symbol.
#[derive(Default)]
struct LiveInputs {
    tickers: HashMap<String, PriceSnapshot>,
    predicted_funding: HashMap<String, (f64, Option<i64>)>,
}

/// Venue-published series for markets the collector has no file for.
#[derive(Default)]
struct VenueSeries {
    open_interest: HashMap<String, OpenInterestSnapshot>,
    funding: HashMap<String, FundingSnapshot>,
}

/// Return the current view over collector output. Authentication is intentional:
/// this is a product feature and the underlying raw market history should not be
/// exposed as an unauthenticated scraping endpoint.
pub async fn get_overview(
    Extension(_user): Extension<UserInfo>,
    Query(query): Query<OverviewQuery>,
) -> Result<Json<OverviewResponse>, (StatusCode, Json<serde_json::Value>)> {
    let data_dir = configured_data_dir();
    let symbols = match query.symbols.as_deref() {
        Some(raw) => parse_symbols(Some(raw))?,
        None => {
            let recorded = discover_symbols(&data_dir);
            match query.top.filter(|top| *top > 0) {
                Some(top) => with_liquid_markets(recorded, top).await,
                None => recorded,
            }
        }
    };
    let window_minutes = query
        .window_minutes
        .unwrap_or(DEFAULT_WINDOW_MINUTES)
        .clamp(1, MAX_WINDOW_MINUTES);
    let now_ms = now_ms();
    let window_start_ms = now_ms.saturating_sub((window_minutes * 60 * 1000) as i64);
    let mut snapshots: Vec<SymbolOverview> = symbols
        .iter()
        .map(|symbol| read_symbol_overview(&data_dir, symbol, window_start_ms, now_ms))
        .collect();
    let (live, venue) = futures::join!(fetch_live_inputs(&symbols), fetch_venue_series(&snapshots));
    for overview in &mut snapshots {
        apply_venue_series(overview, &venue);
        apply_live_inputs(overview, &live);
        overview.readings = derive_readings(overview, window_minutes);
    }

    Ok(Json(OverviewResponse {
        success: true,
        source: "deployment-recorded Binance futures collector data",
        live_source: "Binance USDⓈ-M futures 24h ticker and premium index",
        window_minutes,
        generated_at_ms: now_ms,
        symbols: snapshots,
        disclaimer: DISCLAIMER,
    }))
}

fn configured_data_dir() -> PathBuf {
    env::var("MARKET_INTELLIGENCE_DATA_DIR")
        .or_else(|_| env::var("agontrade_MARKET_DATA_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/app/past_data"))
}

/// Every symbol the live collector is writing for, so a symbol added to the
/// collector shows up without a code change. Falls back to the majors when the
/// directory is empty or unreadable.
fn discover_symbols(data_dir: &Path) -> Vec<String> {
    let mut found: Vec<String> = fs::read_dir(data_dir)
        .map(|entries| {
            entries
                .filter_map(Result::ok)
                .filter_map(|entry| entry.file_name().into_string().ok())
                .filter(|symbol| valid_symbol(symbol))
                .filter(|symbol| {
                    let dir = data_dir.join(symbol);
                    dir.join("liquidations").join(format!("{symbol}-liq.csv")).is_file()
                        || dir
                            .join("open_interest")
                            .join(format!("{symbol}-oi-live.csv"))
                            .is_file()
                })
                .collect()
        })
        .unwrap_or_default();
    if found.is_empty() {
        return DEFAULT_SYMBOLS.iter().map(|value| (*value).to_string()).collect();
    }
    // Majors first, in a fixed order, then the rest alphabetically.
    found.sort_by_key(|symbol| {
        let rank = DEFAULT_SYMBOLS
            .iter()
            .position(|major| major == symbol)
            .unwrap_or(DEFAULT_SYMBOLS.len());
        (rank, symbol.clone())
    });
    found.truncate(MAX_SYMBOLS);
    found
}

/// The recorded markets first, then the venue's most liquid USDT perpetuals
/// until there are `top` rows. A venue failure leaves the recorded list as is.
async fn with_liquid_markets(mut symbols: Vec<String>, top: usize) -> Vec<String> {
    let target = top.min(MAX_SYMBOLS).max(symbols.len());
    if let Ok(liquid) = sources::liquid_symbols(Venue::Binance, 100).await {
        for symbol in liquid {
            if symbols.len() >= target {
                break;
            }
            if valid_symbol(&symbol) && is_directional_usdt_perp(&symbol) && !symbols.contains(&symbol) {
                symbols.push(symbol);
            }
        }
    }
    symbols
}

fn is_directional_usdt_perp(symbol: &str) -> bool {
    symbol
        .strip_suffix("USDT")
        .is_some_and(|base| !base.is_empty() && !STABLE_BASES.contains(&base))
}

fn parse_symbols(raw: Option<&str>) -> Result<Vec<String>, (StatusCode, Json<serde_json::Value>)> {
    let symbols: Vec<String> = raw
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|value| !value.is_empty())
                .map(str::to_uppercase)
                .collect()
        })
        .unwrap_or_else(|| {
            DEFAULT_SYMBOLS
                .iter()
                .map(|value| (*value).to_string())
                .collect()
        });
    if symbols.is_empty()
        || symbols.len() > MAX_SYMBOLS
        || symbols.iter().any(|symbol: &String| !valid_symbol(symbol))
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(serde_json::json!({
                "success": false,
                "error": "symbols must contain 1–20 uppercase alphanumeric exchange symbols"
            })),
        ));
    }
    Ok(symbols)
}

fn valid_symbol(symbol: &str) -> bool {
    (3..=30).contains(&symbol.len())
        && symbol
            .bytes()
            .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit())
}

/// One ticker call for every symbol, plus one cached premium-index call per
/// symbol, all concurrently. A venue failure leaves the live fields empty; it
/// never fails the recorded view.
async fn fetch_live_inputs(symbols: &[String]) -> LiveInputs {
    let tickers = sources::all_tickers(Venue::Binance);
    let funding = futures::future::join_all(symbols.iter().map(|symbol| async move {
        (
            symbol.clone(),
            sources::funding_now(Venue::Binance, symbol).await,
        )
    }));
    let (tickers, funding) = futures::join!(tickers, funding);

    let mut live = LiveInputs::default();
    if let Ok(rows) = tickers {
        for row in rows {
            if symbols.contains(&row.symbol) && row.last_price > 0.0 {
                live.tickers.insert(
                    row.symbol.clone(),
                    PriceSnapshot {
                        last: row.last_price,
                        change_24h_pct: row.change_pct_24h,
                        high_24h: row.high_24h,
                        low_24h: row.low_24h,
                        quote_volume_24h: row.quote_volume_24h,
                    },
                );
            }
        }
    }
    for (symbol, result) in funding {
        if let Ok((point, next)) = result {
            if point.rate.is_finite() {
                live.predicted_funding.insert(symbol, (point.rate * 10_000.0, next));
            }
        }
    }
    live
}

/// Open-interest and funding history from the venue, for every market whose
/// recorded file is missing. Recorded series are never replaced.
async fn fetch_venue_series(overviews: &[SymbolOverview]) -> VenueSeries {
    let oi_wanted: Vec<&str> = overviews
        .iter()
        .filter(|overview| overview.open_interest.is_none())
        .map(|overview| overview.symbol.as_str())
        .collect();
    let funding_wanted: Vec<&str> = overviews
        .iter()
        .filter(|overview| overview.funding.is_none())
        .map(|overview| overview.symbol.as_str())
        .collect();
    let open_interest = futures::future::join_all(oi_wanted.into_iter().map(|symbol| async move {
        let (history, current) = futures::join!(
            sources::open_interest_history(Venue::Binance, symbol, Interval::OneHour, OI_HISTORY_HOURS as usize + 1),
            sources::open_interest(Venue::Binance, symbol),
        );
        let mut points: Vec<(i64, f64)> = history
            .unwrap_or_default()
            .into_iter()
            .map(|point| (point.time_ms, point.value))
            .collect();
        if let Ok(current) = current {
            if points.last().is_none_or(|(time, _)| current.time_ms > *time) {
                points.push((current.time_ms, current.value));
            }
        }
        (symbol.to_string(), open_interest_from_points(&points))
    }));
    let funding = futures::future::join_all(funding_wanted.into_iter().map(|symbol| async move {
        let prints = sources::funding_history(Venue::Binance, symbol, VENUE_FUNDING_PRINTS)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|point| point.rate.is_finite())
            .map(|point| (point.time_ms, point.rate))
            .collect();
        (symbol.to_string(), funding_from_prints(prints))
    }));
    let (open_interest, funding) = futures::join!(open_interest, funding);

    let mut venue = VenueSeries::default();
    for (symbol, snapshot) in open_interest {
        if let Some(snapshot) = snapshot {
            venue.open_interest.insert(symbol, snapshot);
        }
    }
    for (symbol, snapshot) in funding {
        if let Some(snapshot) = snapshot {
            venue.funding.insert(symbol, snapshot);
        }
    }
    venue
}

fn apply_venue_series(overview: &mut SymbolOverview, venue: &VenueSeries) {
    if overview.open_interest.is_none() {
        if let Some(snapshot) = venue.open_interest.get(&overview.symbol) {
            overview.open_interest = Some(snapshot.clone());
            overview.coverage.open_interest_source = Some("venue");
        }
    }
    if overview.funding.is_none() {
        if let Some(snapshot) = venue.funding.get(&overview.symbol) {
            overview.funding = Some(snapshot.clone());
            overview.coverage.funding_source = Some("venue");
        }
    }
}

fn apply_live_inputs(overview: &mut SymbolOverview, live: &LiveInputs) {
    if let Some(price) = live.tickers.get(&overview.symbol) {
        if let Some(oi) = overview.open_interest.as_mut() {
            let usd = oi.value * price.last;
            oi.value_usd = Some(usd);
            if price.quote_volume_24h > 0.0 {
                oi.oi_to_volume = Some(usd / price.quote_volume_24h);
            }
        }
        overview.price = Some(*price);
        overview.coverage.price_available = true;
    }
    if let Some((bps, next)) = live.predicted_funding.get(&overview.symbol) {
        if let Some(funding) = overview.funding.as_mut() {
            funding.predicted_bps = Some(*bps);
            funding.next_funding_ms = *next;
        }
    }
}

fn read_symbol_overview(
    data_dir: &Path,
    symbol: &str,
    window_start_ms: i64,
    now_ms: i64,
) -> SymbolOverview {
    let funding_path = data_dir
        .join(symbol)
        .join("funding")
        .join(format!("{symbol}-funding.csv"));
    let liquidation_path = data_dir
        .join(symbol)
        .join("liquidations")
        .join(format!("{symbol}-liq.csv"));
    let open_interest = read_open_interest(data_dir, symbol);
    let funding = read_funding(&funding_path);
    let microstructure = read_latest_microstructure(data_dir, symbol);
    let liquidations = read_liquidations(&liquidation_path, window_start_ms, now_ms);
    let coverage = Coverage {
        open_interest_available: open_interest.is_some(),
        liquidations_available: liquidations.observed_at_ms.is_some(),
        open_interest_age_seconds: open_interest
            .as_ref()
            .map(|row| age_seconds(now_ms, row.observed_at_ms)),
        liquidation_age_seconds: liquidations
            .observed_at_ms
            .map(|time| age_seconds(now_ms, time)),
        funding_age_seconds: funding
            .as_ref()
            .map(|row| age_seconds(now_ms, row.observed_at_ms)),
        microstructure_age_seconds: microstructure
            .as_ref()
            .map(|row| age_seconds(now_ms, row.observed_at_ms)),
        open_interest_since_ms: open_interest
            .as_ref()
            .and_then(|row| row.history.first().map(|point| point.t)),
        price_available: false,
        open_interest_source: open_interest.as_ref().map(|_| "recorded"),
        funding_source: funding.as_ref().map(|_| "recorded"),
    };
    SymbolOverview {
        symbol: symbol.to_string(),
        price: None,
        open_interest,
        funding,
        microstructure,
        liquidations,
        readings: Vec::new(),
        coverage,
    }
}

fn read_funding(path: &Path) -> Option<FundingSnapshot> {
    use crate::market::collector::read_tail;

    let (contents, _) = read_tail(path, FUNDING_TAIL_BYTES)?;
    let prints: Vec<(i64, f64)> = contents
        .lines()
        .filter_map(|line| {
            let mut fields = line.split(',');
            let time = fields.next()?.trim().parse::<i64>().ok()?;
            let rate = fields.next()?.trim().parse::<f64>().ok()?;
            rate.is_finite().then_some((time, rate))
        })
        .collect();
    funding_from_prints(prints)
}

/// Summarise settled funding prints (`(time_ms, rate)`, any order).
fn funding_from_prints(mut prints: Vec<(i64, f64)>) -> Option<FundingSnapshot> {
    prints.sort_by_key(|(time, _)| *time);
    prints.dedup_by_key(|(time, _)| *time);
    let (observed_at_ms, rate) = *prints.last()?;
    let rate_bps = rate * 10_000.0;

    // Settlement times carry a few ms of jitter, so round to the nearest hour.
    let interval_hours = prints
        .windows(2)
        .rev()
        .take(3)
        .map(|pair| ((pair[1].0 - pair[0].0) as f64 / HOUR_MS as f64).round())
        .filter(|hours| *hours >= 1.0)
        .fold(None, |min: Option<f64>, hours| Some(min.map_or(hours, |m| m.min(hours))));
    let annualized_pct =
        interval_hours.map(|hours| rate * (24.0 / hours) * 365.0 * 100.0);
    let week_ago = observed_at_ms - 7 * DAY_MS;
    let week: Vec<f64> = prints
        .iter()
        .filter(|(time, _)| *time > week_ago)
        .map(|(_, rate)| rate * 10_000.0)
        .collect();
    let avg_7d_bps = (!week.is_empty()).then(|| week.iter().sum::<f64>() / week.len() as f64);
    let history = prints
        .iter()
        .rev()
        .take(FUNDING_HISTORY_POINTS)
        .rev()
        .map(|(t, rate)| SeriesPoint { t: *t, v: rate * 10_000.0 })
        .collect();

    Some(FundingSnapshot {
        rate,
        rate_bps,
        observed_at_ms,
        interval_hours,
        annualized_pct,
        avg_7d_bps,
        predicted_bps: None,
        next_funding_ms: None,
        history,
    })
}

fn read_latest_microstructure(data_dir: &Path, symbol: &str) -> Option<MicrostructureSnapshot> {
    let dir = data_dir.join(symbol).join("microstructure");
    let latest = fs::read_dir(dir)
        .ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "csv"))
        .max()?;
    let contents = fs::read_to_string(latest).ok()?;
    let row = contents
        .lines()
        .rev()
        .find(|line| !line.starts_with("minute_ms"))?;
    let values: Vec<&str> = row.split(',').collect();
    if values.len() < 10 {
        return None;
    }
    let parse = |index: usize| {
        values
            .get(index)
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value: &f64| value.is_finite())
    };
    Some(MicrostructureSnapshot {
        observed_at_ms: values[0].parse().ok()?,
        spread_bps: parse(2),
        top_imbalance: parse(3),
        order_flow_imbalance: parse(8),
    })
}

fn read_open_interest(data_dir: &Path, symbol: &str) -> Option<OpenInterestSnapshot> {
    use crate::market::collector;

    let read = collector::read_open_interest(data_dir, symbol, 0);
    open_interest_from_points(&read.rows)
}

/// Summarise open-interest points (`(time_ms, coins)`, oldest first).
fn open_interest_from_points(points: &[(i64, f64)]) -> Option<OpenInterestSnapshot> {
    let (observed_at_ms, value) = *points.last()?;
    let change_since = |offset_ms: i64| {
        let cutoff = observed_at_ms.saturating_sub(offset_ms);
        points
            .iter()
            .rev()
            .find(|(time, value)| *time <= cutoff && *value > 0.0)
            .map(|(_, previous)| (value - previous) / previous * 100.0)
    };
    let history_start = observed_at_ms - OI_HISTORY_HOURS * HOUR_MS;
    let recent: Vec<SeriesPoint> = points
        .iter()
        .filter(|(time, _)| *time >= history_start)
        .map(|(t, v)| SeriesPoint { t: *t, v: *v })
        .collect();
    Some(OpenInterestSnapshot {
        value,
        value_usd: None,
        observed_at_ms,
        change_24h_pct: change_since(DAY_MS),
        change_7d_pct: change_since(7 * DAY_MS),
        oi_to_volume: None,
        history: downsample(&recent, OI_HISTORY_POINTS),
    })
}

/// Keep at most `max` points, evenly spaced, always including the newest.
fn downsample(points: &[SeriesPoint], max: usize) -> Vec<SeriesPoint> {
    if points.len() <= max || max < 2 {
        return points.to_vec();
    }
    let step = (points.len() - 1) as f64 / (max - 1) as f64;
    (0..max)
        .map(|index| points[((index as f64 * step).round() as usize).min(points.len() - 1)])
        .collect()
}

/// Aggregate recorded force-orders over a window.
///
/// The row parsing and — critically — the side mapping live in
/// `market::collector`, which is the single definition of what a `SELL`
/// force-order means. A second copy of that mapping here is exactly the kind
/// of thing that drifts: inverting it produces charts that look right and mean
/// the opposite, and nothing in a review would catch it.
fn read_liquidations(path: &Path, window_start_ms: i64, now_ms: i64) -> LiquidationSnapshot {
    use crate::market::collector::{parse_liquidations, read_tail, LiquidatedSide, MAX_TAIL_BYTES};

    let span = (now_ms - window_start_ms).max(1);
    let bucket_ms = (span + LIQUIDATION_BUCKETS as i64 - 1) / LIQUIDATION_BUCKETS as i64;
    let mut snapshot = LiquidationSnapshot {
        window_start_ms,
        buckets: (0..LIQUIDATION_BUCKETS)
            .map(|index| LiquidationBucket {
                start_ms: window_start_ms + index as i64 * bucket_ms,
                ..Default::default()
            })
            .collect(),
        ..Default::default()
    };
    let Some((contents, starts_mid_file)) = read_tail(path, MAX_TAIL_BYTES) else {
        return snapshot;
    };
    // Parsed from the beginning of the retained tail rather than from the
    // window, because `observed_at_ms` must reflect the newest row on disk even
    // when it is older than the window the caller asked about — that is how a
    // stale collector is distinguished from a quiet market.
    let events = parse_liquidations(&contents, starts_mid_file, 0);
    let first_timestamp = events.first().map(|event| event.time_ms);
    for event in &events {
        snapshot.observed_at_ms = Some(
            snapshot
                .observed_at_ms
                .map_or(event.time_ms, |previous| previous.max(event.time_ms)),
        );
        if event.time_ms < window_start_ms {
            continue;
        }
        let bucket_index = (((event.time_ms - window_start_ms) / bucket_ms) as usize)
            .min(LIQUIDATION_BUCKETS - 1);
        let bucket = &mut snapshot.buckets[bucket_index];
        match event.liquidated_side() {
            LiquidatedSide::Long => {
                snapshot.long_usd += event.notional;
                bucket.long_usd += event.notional;
            }
            LiquidatedSide::Short => {
                snapshot.short_usd += event.notional;
                bucket.short_usd += event.notional;
            }
        }
        snapshot.largest_usd = snapshot.largest_usd.max(event.notional);
        snapshot.events += 1;
    }
    snapshot.window_partial =
        starts_mid_file && first_timestamp.is_some_and(|time| time > window_start_ms);
    snapshot
}

/// Describe what the numbers show together.
///
/// Every rule here is a textbook reading of derivatives positioning, stated as
/// what the data shows rather than what to do about it, and each one carries
/// the figures it was derived from so a reader can disagree with it.
fn derive_readings(overview: &SymbolOverview, window_minutes: u64) -> Vec<Reading> {
    let mut readings = Vec::new();
    let symbol = overview.symbol.as_str();

    // Open interest against price: who is driving the move.
    if let (Some(oi), Some(price)) = (overview.open_interest.as_ref(), overview.price.as_ref()) {
        if let Some(oi_change) = oi.change_24h_pct {
            let price_change = price.change_24h_pct;
            if oi_change.abs() >= 3.0 && price_change.abs() >= 1.0 {
                let notability = if oi_change.abs() >= 8.0 && price_change.abs() >= 3.0 {
                    "high"
                } else {
                    "medium"
                };
                let evidence = format!("OI {oi_change:+.1}% · price {price_change:+.1}% over 24h");
                let (tone, headline) = match (oi_change > 0.0, price_change > 0.0) {
                    (true, true) => ("long", format!("{symbol}: new positions are opening into the rally — leverage is building behind the move up")),
                    (true, false) => ("short", format!("{symbol}: positions are opening into the decline, typically fresh shorts")),
                    (false, true) => ("neutral", format!("{symbol}: the rally comes with falling open interest — shorts closing rather than new buying")),
                    (false, false) => ("short", format!("{symbol}: price and open interest are both falling — longs are closing or being forced out")),
                };
                readings.push(Reading { key: "oi_price_regime", notability, tone, headline, evidence });
            }
        }
        if let Some(ratio) = oi.oi_to_volume {
            if ratio >= 1.5 {
                readings.push(Reading {
                    key: "oi_crowding",
                    notability: if ratio >= 3.0 { "high" } else { "medium" },
                    tone: "neutral",
                    headline: format!("{symbol}: open interest is large relative to turnover — a crowded, leveraged market that moves sharply when it unwinds"),
                    evidence: format!("OI is {ratio:.1}× the last 24h of turnover"),
                });
            }
        }
    }

    // Funding: who is paying to hold their side.
    if let Some(funding) = overview.funding.as_ref() {
        let current = funding.predicted_bps.unwrap_or(funding.rate_bps);
        let per_8h = current * 8.0 / funding.interval_hours.unwrap_or(8.0);
        let apr = per_8h * 3.0 * 365.0 / 100.0;
        let label = if funding.predicted_bps.is_some() { "predicted" } else { "last settled" };
        if per_8h >= 3.0 {
            readings.push(Reading {
                key: "funding_hot",
                notability: if per_8h >= 7.5 { "high" } else { "medium" },
                tone: "long",
                headline: format!("{symbol}: longs are paying elevated funding — positioning is crowded on the long side"),
                evidence: format!("{label} {current:+.2} bps (≈{apr:+.0}% a year) against a 1 bp baseline"),
            });
        } else if per_8h <= -1.0 {
            readings.push(Reading {
                key: "funding_negative",
                notability: if per_8h <= -3.0 { "high" } else { "medium" },
                tone: "short",
                headline: format!("{symbol}: funding is negative — shorts are paying longs to hold their position"),
                evidence: format!("{label} {current:+.2} bps (≈{apr:+.0}% a year)"),
            });
        }
        if let (Some(predicted), Some(avg)) = (funding.predicted_bps, funding.avg_7d_bps) {
            if (predicted - avg).abs() >= 3.0 {
                readings.push(Reading {
                    key: "funding_shift",
                    notability: "low",
                    tone: if predicted > avg { "long" } else { "short" },
                    headline: format!("{symbol}: funding has moved away from its weekly norm"),
                    evidence: format!("predicted {predicted:+.2} bps vs 7-day average {avg:+.2} bps"),
                });
            }
        }
    }

    // Liquidations: which side is being forced out right now.
    let liq = &overview.liquidations;
    let total = liq.long_usd + liq.short_usd;
    if total > 0.0 && liq.events >= 5 {
        let long_share = liq.long_usd / total;
        let window = window_label(window_minutes);
        if long_share >= 0.75 || long_share <= 0.25 {
            let (side, share, tone) = if long_share >= 0.75 {
                ("Longs", long_share, "short")
            } else {
                ("Shorts", 1.0 - long_share, "long")
            };
            readings.push(Reading {
                key: "liquidation_skew",
                notability: if total >= 5_000_000.0 { "high" } else if total >= 500_000.0 { "medium" } else { "low" },
                tone,
                headline: format!("{symbol}: {side} are being forced out — one-sided liquidation flow"),
                evidence: format!("{:.0}% of ${} liquidated in the last {window} ({} events)", share * 100.0, compact(total), liq.events),
            });
        }
        if liq.largest_usd >= 1_000_000.0 {
            readings.push(Reading {
                key: "liquidation_large",
                notability: "medium",
                tone: "neutral",
                headline: format!("{symbol}: a single liquidation above $1M in the last {window}"),
                evidence: format!("largest order ${}", compact(liq.largest_usd)),
            });
        }
    }

    // Order book: who is leaning on the top of book.
    if let Some(micro) = overview.microstructure.as_ref() {
        if let Some(flow) = micro.order_flow_imbalance.filter(|flow| flow.abs() >= 0.4) {
            readings.push(Reading {
                key: "order_flow",
                notability: "low",
                tone: if flow > 0.0 { "long" } else { "short" },
                headline: format!("{symbol}: aggressive {} dominated the last recorded minute", if flow > 0.0 { "buying" } else { "selling" }),
                evidence: format!("order-flow imbalance {flow:+.2}"),
            });
        }
    }

    // Coverage: say so when a series has stopped arriving.
    let coverage = &overview.coverage;
    let stale = [
        ("open interest", coverage.open_interest_age_seconds, 3 * 3600),
        ("liquidations", coverage.liquidation_age_seconds, 12 * 3600),
        ("settled funding", coverage.funding_age_seconds, 2 * 8 * 3600 + 1800),
    ];
    for (series, age, limit) in stale {
        if let Some(age) = age.filter(|age| *age > limit) {
            readings.push(Reading {
                key: "stale_series",
                notability: "low",
                tone: "data",
                headline: format!("{symbol}: no new {series} recorded recently"),
                evidence: format!("last row {} ago — the collector may be stopped", age_label(age)),
            });
        }
    }

    let rank = |notability: &str| match notability {
        "high" => 0,
        "medium" => 1,
        _ => 2,
    };
    readings.sort_by_key(|reading| (reading.tone == "data", rank(reading.notability)));
    readings
}

fn window_label(minutes: u64) -> String {
    if minutes % 60 == 0 {
        let hours = minutes / 60;
        if hours == 1 { "hour".to_string() } else { format!("{hours}h") }
    } else {
        format!("{minutes} min")
    }
}

fn age_label(seconds: i64) -> String {
    if seconds < 3600 {
        format!("{}m", seconds / 60)
    } else if seconds < 2 * 86_400 {
        format!("{}h", seconds / 3600)
    } else {
        format!("{}d", seconds / 86_400)
    }
}

fn compact(value: f64) -> String {
    if value >= 1_000_000_000.0 {
        format!("{:.2}B", value / 1_000_000_000.0)
    } else if value >= 1_000_000.0 {
        format!("{:.2}M", value / 1_000_000.0)
    } else if value >= 1_000.0 {
        format!("{:.1}K", value / 1_000.0)
    } else {
        format!("{value:.0}")
    }
}

fn age_seconds(now_ms: i64, observed_at_ms: i64) -> i64 {
    now_ms.saturating_sub(observed_at_ms) / 1000
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis()
        .min(i64::MAX as u128) as i64
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_root(tag: &str) -> PathBuf {
        std::env::temp_dir().join(format!("eq-market-intelligence-{tag}-{}", now_ms()))
    }

    #[test]
    fn overview_uses_only_recorded_rows_and_separates_liquidation_sides() {
        let root = temp_root("sides");
        let symbol = "BTCUSDT";
        let oi_dir = root.join(symbol).join("open_interest");
        let liq_dir = root.join(symbol).join("liquidations");
        fs::create_dir_all(&oi_dir).unwrap();
        fs::create_dir_all(&liq_dir).unwrap();
        fs::write(
            oi_dir.join("BTCUSDT-oi-live.csv"),
            "timeMs,openInterest\n1000,100\n86401000,125\n",
        )
        .unwrap();
        fs::write(
            liq_dir.join("BTCUSDT-liq.csv"),
            "timeMs,side,price,qty,notional\n86400000,SELL,10,2,20\n86400001,BUY,10,3,30\n",
        )
        .unwrap();

        let overview = read_symbol_overview(&root, symbol, 86_400_000, 86_401_000);
        let oi = overview.open_interest.as_ref().unwrap();
        assert_eq!(oi.change_24h_pct, Some(25.0));
        assert_eq!(oi.history.len(), 2);
        assert_eq!(overview.liquidations.long_usd, 20.0);
        assert_eq!(overview.liquidations.short_usd, 30.0);
        assert_eq!(overview.liquidations.events, 2);
        assert_eq!(overview.liquidations.largest_usd, 30.0);
        let bucketed: f64 = overview
            .liquidations
            .buckets
            .iter()
            .map(|bucket| bucket.long_usd + bucket.short_usd)
            .sum();
        assert_eq!(bucketed, 50.0, "every in-window event lands in a bucket");
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn funding_infers_interval_and_annualises() {
        let root = temp_root("funding");
        let dir = root.join("ETHUSDT").join("funding");
        fs::create_dir_all(&dir).unwrap();
        let eight_h = 8 * HOUR_MS;
        let body = format!(
            "fundingTime_ms,fundingRate\n{},0.0001\n{},0.0001\n{},0.0002\n",
            eight_h + 3,
            2 * eight_h + 9,
            3 * eight_h + 1
        );
        fs::write(dir.join("ETHUSDT-funding.csv"), body).unwrap();
        let funding = read_funding(&dir.join("ETHUSDT-funding.csv")).unwrap();
        assert_eq!(funding.interval_hours, Some(8.0));
        assert!((funding.rate_bps - 2.0).abs() < 1e-9);
        assert!((funding.annualized_pct.unwrap() - 0.0002 * 3.0 * 365.0 * 100.0).abs() < 1e-9);
        assert_eq!(funding.history.len(), 3);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn discovery_lists_recorded_symbols_majors_first() {
        let root = temp_root("discover");
        for symbol in ["XRPUSDT", "BTCUSDT", "AAVEUSDT"] {
            let dir = root.join(symbol).join("liquidations");
            fs::create_dir_all(&dir).unwrap();
            fs::write(dir.join(format!("{symbol}-liq.csv")), "timeMs,side,price,qty,notional\n").unwrap();
        }
        // A backfill-only directory is not a live-recorded symbol.
        fs::create_dir_all(root.join("ADAUSDT").join("5m")).unwrap();
        assert_eq!(discover_symbols(&root), vec!["BTCUSDT", "AAVEUSDT", "XRPUSDT"]);
        fs::remove_dir_all(&root).unwrap();
        assert_eq!(discover_symbols(&root).len(), DEFAULT_SYMBOLS.len());
    }

    #[test]
    fn readings_describe_oi_price_regime_and_liquidation_skew() {
        let root = temp_root("readings");
        let mut overview = read_symbol_overview(&root, "BTCUSDT", 0, 1);
        overview.price = Some(PriceSnapshot {
            last: 100.0,
            change_24h_pct: -4.0,
            high_24h: 0.0,
            low_24h: 0.0,
            quote_volume_24h: 1.0e9,
        });
        overview.open_interest = Some(OpenInterestSnapshot {
            value: 1.0,
            value_usd: Some(1.0e8),
            observed_at_ms: 0,
            change_24h_pct: Some(-9.0),
            change_7d_pct: None,
            oi_to_volume: Some(0.1),
            history: Vec::new(),
        });
        overview.liquidations.long_usd = 9_000_000.0;
        overview.liquidations.short_usd = 1_000_000.0;
        overview.liquidations.events = 40;
        let readings = derive_readings(&overview, 60);
        let regime = readings.iter().find(|r| r.key == "oi_price_regime").unwrap();
        assert_eq!((regime.tone, regime.notability), ("short", "high"));
        let skew = readings.iter().find(|r| r.key == "liquidation_skew").unwrap();
        assert!(skew.headline.contains("Longs"));
        assert!(skew.evidence.starts_with("90%"));
        assert_eq!(readings[0].notability, "high");
    }

    #[test]
    fn downsample_keeps_endpoints() {
        let points: Vec<SeriesPoint> = (0..200).map(|i| SeriesPoint { t: i, v: i as f64 }).collect();
        let out = downsample(&points, 10);
        assert_eq!(out.len(), 10);
        assert_eq!(out.first().unwrap().t, 0);
        assert_eq!(out.last().unwrap().t, 199);
    }

    #[test]
    fn liquid_padding_skips_stablecoin_and_non_usdt_markets() {
        assert!(is_directional_usdt_perp("SOLUSDT"));
        assert!(!is_directional_usdt_perp("USDCUSDT"));
        assert!(!is_directional_usdt_perp("BTCUSDC"));
        assert!(!is_directional_usdt_perp("USDT"));
    }

    #[test]
    fn venue_series_fill_gaps_but_never_replace_recordings() {
        let root = temp_root("venue");
        let oi_dir = root.join("BTCUSDT").join("open_interest");
        fs::create_dir_all(&oi_dir).unwrap();
        fs::write(oi_dir.join("BTCUSDT-oi-live.csv"), "timeMs,openInterest\n1000,100\n").unwrap();
        let mut recorded = read_symbol_overview(&root, "BTCUSDT", 0, 2000);
        let mut unrecorded = read_symbol_overview(&root, "DOGEUSDT", 0, 2000);

        let mut venue = VenueSeries::default();
        for symbol in ["BTCUSDT", "DOGEUSDT"] {
            venue.open_interest.insert(symbol.into(), open_interest_from_points(&[(1, 5.0), (2, 7.0)]).unwrap());
            venue.funding.insert(symbol.into(), funding_from_prints(vec![(2, 0.0002), (1, 0.0001)]).unwrap());
        }
        apply_venue_series(&mut recorded, &venue);
        apply_venue_series(&mut unrecorded, &venue);

        assert_eq!(recorded.open_interest.as_ref().unwrap().value, 100.0);
        assert_eq!(recorded.coverage.open_interest_source, Some("recorded"));
        assert_eq!(recorded.coverage.funding_source, Some("venue"));
        assert_eq!(unrecorded.open_interest.as_ref().unwrap().value, 7.0);
        assert_eq!(unrecorded.coverage.open_interest_source, Some("venue"));
        assert!(!unrecorded.coverage.open_interest_available, "venue data is not a recording");
        assert!((unrecorded.funding.as_ref().unwrap().rate_bps - 2.0).abs() < 1e-9);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn symbol_parser_rejects_paths() {
        assert!(parse_symbols(Some("BTCUSDT,../../etc")).is_err());
        assert_eq!(parse_symbols(Some("BTCUSDT,ETHUSDT")).unwrap().len(), 2);
    }
}
