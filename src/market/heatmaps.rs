//! Market-wide screens: one number per symbol, rendered as a grid.
//!
//! A heatmap is a cheap idea with an expensive failure mode. Five hundred
//! symbols coloured red and green is persuasive whether or not the underlying
//! numbers are comparable, so the rules here are:
//!
//! * **Every cell says which venue it came from.** Funding on Binance and
//!   funding on Bybit settle on different schedules; putting them in one grid
//!   without saying so invents a market-wide rate that does not exist.
//! * **A symbol that failed is a cell that says it failed**, not a cell that
//!   is missing. A grid with silent holes reads as "nothing interesting here".
//! * **Buckets are stated.** "Overbought" is a threshold somebody chose; the
//!   thresholds are in the response so a client is not left guessing where the
//!   colour changed.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::sources::{self, Interval, RatioKind, Venue};
use super::{Coverage, Provenance, VenueFailure, correlation, now_ms, percentile, returns, z_score};
use crate::trading::scanner::{ScanMetric, compute_metric};

/// How many upstream requests may be in flight at once.
///
/// Public endpoints are IP rate-limited and a heatmap is the single heaviest
/// fan-out in the product. Eight is comfortably inside every venue's weight
/// budget at the request sizes used here, and the TTL cache absorbs repeats.
const CONCURRENCY: usize = 8;

/// Most symbols one heatmap may cover.
pub const MAX_SYMBOLS: usize = 200;

/// One cell of a heatmap.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Cell {
    pub symbol: String,
    pub venue: String,
    pub value: Option<f64>,
    /// Which named bucket `value` fell into, e.g. `overbought`.
    pub bucket: Option<String>,
    /// Extra context the grid can show on hover — last price, 24h change.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub change_pct_24h: Option<f64>,
    /// Set when `value` is `None`. A cell that failed says why rather than
    /// silently reading as "nothing here".
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

impl Cell {
    fn failed(symbol: &str, venue: Venue, reason: String) -> Self {
        Cell {
            symbol: symbol.to_string(),
            venue: venue.as_str().to_string(),
            value: None,
            bucket: None,
            last_price: None,
            change_pct_24h: None,
            unavailable_reason: Some(reason),
        }
    }
}

/// A named value band, published with the grid so the colouring is legible.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Bucket {
    pub name: String,
    /// Inclusive lower bound, or `None` for open-ended.
    pub from: Option<f64>,
    /// Exclusive upper bound, or `None` for open-ended.
    pub to: Option<f64>,
}

impl Bucket {
    fn new(name: &str, from: Option<f64>, to: Option<f64>) -> Self {
        Bucket { name: name.to_string(), from, to }
    }

    fn contains(&self, value: f64) -> bool {
        self.from.is_none_or(|from| value >= from) && self.to.is_none_or(|to| value < to)
    }
}

fn bucket_for(buckets: &[Bucket], value: f64) -> Option<String> {
    buckets.iter().find(|bucket| bucket.contains(value)).map(|bucket| bucket.name.clone())
}

/// A finished grid.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Heatmap {
    /// Stable key, e.g. `rsi`.
    pub kind: String,
    pub title: String,
    /// What one cell holds, in words.
    pub measures: String,
    pub unit: String,
    pub provenance: Provenance,
    pub interval: Option<String>,
    pub generated_at_ms: i64,
    pub buckets: Vec<Bucket>,
    pub cells: Vec<Cell>,
    pub coverage: Coverage,
    /// The specific thing a reader of this grid most often gets wrong.
    pub caveat: String,
}

fn finish(mut coverage: Coverage, cells: &[Cell], venue: Venue) -> Coverage {
    if cells.iter().any(|cell| cell.value.is_some()) {
        coverage.venues_ok.push(venue.as_str().to_string());
    }
    for cell in cells.iter().filter(|cell| cell.value.is_none()) {
        coverage.symbols_missing.push(cell.symbol.clone());
    }
    coverage.summarise();
    coverage
}

// ---------------------------------------------------------------------------
// RSI
// ---------------------------------------------------------------------------

/// RSI for many symbols at once.
pub async fn rsi_heatmap(
    symbols: &[String],
    venue: Venue,
    interval: Interval,
    period: usize,
) -> Heatmap {
    let period = period.clamp(2, 200);
    let need = period * 4 + 10;
    let cells = fan_out(symbols, venue, move |symbol| async move {
        let candles = sources::klines(venue, &symbol, interval, need).await?;
        if candles.len() < period + 1 {
            return Err(format!("Only {} bars available; RSI({period}) needs {}.", candles.len(), period + 1));
        }
        let klines = sources::to_klines(&candles, interval);
        // Deliberately the scanner's own metric path rather than a local
        // reimplementation: a heatmap that disagreed with the symbol page
        // about the same symbol's RSI would be worse than no heatmap.
        let value = compute_metric(&ScanMetric::Rsi { period }, &klines)
            .ok_or_else(|| "RSI could not be computed on this series.".to_string())?;
        Ok((value, candles.last().map(|candle| candle.close)))
    })
    .await;

    let buckets = vec![
        Bucket::new("deeply_oversold", None, Some(20.0)),
        Bucket::new("oversold", Some(20.0), Some(30.0)),
        Bucket::new("neutral", Some(30.0), Some(70.0)),
        Bucket::new("overbought", Some(70.0), Some(80.0)),
        Bucket::new("deeply_overbought", Some(80.0), None),
    ];
    let cells = apply_buckets(cells, &buckets);
    let coverage = finish(Coverage::default(), &cells, venue);

    Heatmap {
        kind: "rsi".into(),
        title: format!("RSI({period}) — {}", interval.as_str()),
        measures: format!("Wilder RSI over {period} bars, per symbol."),
        unit: "index".into(),
        provenance: Provenance::Derived,
        interval: Some(interval.as_str().to_string()),
        generated_at_ms: now_ms(),
        buckets,
        cells,
        coverage,
        caveat: "RSI is a mean-reversion reading. In a trending market it sits in one band for the whole move, so a grid full of red is as likely to mean 'everything is trending up' as 'everything is due a fall'.".into(),
    }
}

// ---------------------------------------------------------------------------
// Moving averages
// ---------------------------------------------------------------------------

/// Distance from an EMA, as a percentage of price, for many symbols.
pub async fn ema_heatmap(symbols: &[String], venue: Venue, interval: Interval, period: usize) -> Heatmap {
    let period = period.clamp(2, 400);
    let need = period * 3 + 10;
    let cells = fan_out(symbols, venue, move |symbol| async move {
        let candles = sources::klines(venue, &symbol, interval, need).await?;
        if candles.len() < period {
            return Err(format!("Only {} bars available; EMA({period}) needs {period}.", candles.len()));
        }
        let closes: Vec<f64> = candles.iter().map(|candle| candle.close).collect();
        let ema = exponential_moving_average(&closes, period)
            .ok_or_else(|| "The EMA could not be computed.".to_string())?;
        let last = *closes.last().ok_or("Empty series.")?;
        if ema <= 0.0 {
            return Err("The EMA came out non-positive, so a percentage distance is meaningless.".to_string());
        }
        Ok(((last / ema - 1.0) * 100.0, Some(last)))
    })
    .await;

    let buckets = vec![
        Bucket::new("far_below", None, Some(-10.0)),
        Bucket::new("below", Some(-10.0), Some(-2.0)),
        Bucket::new("at", Some(-2.0), Some(2.0)),
        Bucket::new("above", Some(2.0), Some(10.0)),
        Bucket::new("far_above", Some(10.0), None),
    ];
    let cells = apply_buckets(cells, &buckets);
    let coverage = finish(Coverage::default(), &cells, venue);

    Heatmap {
        kind: "ema".into(),
        title: format!("Distance from EMA({period}) — {}", interval.as_str()),
        measures: format!("Percentage distance of the last close from its {period}-bar exponential moving average."),
        unit: "pct".into(),
        provenance: Provenance::Derived,
        interval: Some(interval.as_str().to_string()),
        generated_at_ms: now_ms(),
        buckets,
        cells,
        coverage,
        caveat: "Price is above its own average roughly half the time by construction. A green grid is a description of where price is, not evidence that it will keep going.".into(),
    }
}

fn exponential_moving_average(values: &[f64], period: usize) -> Option<f64> {
    if values.len() < period || period == 0 {
        return None;
    }
    let alpha = 2.0 / (period as f64 + 1.0);
    let mut ema = values[..period].iter().sum::<f64>() / period as f64;
    for value in &values[period..] {
        ema = value * alpha + ema * (1.0 - alpha);
    }
    ema.is_finite().then_some(ema)
}

// ---------------------------------------------------------------------------
// Funding
// ---------------------------------------------------------------------------

/// Current funding across many symbols, annualised.
///
/// Annualising is the whole point of the grid: a raw 0.0001 tells a reader
/// nothing, while "11% a year paid by longs" is immediately comparable across
/// symbols *and* against the cost of the hedge that would collect it.
pub async fn funding_heatmap(symbols: &[String], venue: Venue) -> Heatmap {
    let settlements_per_year = 3.0 * 365.0;
    let cells = fan_out(symbols, venue, move |symbol| async move {
        let (point, _) = sources::funding_now(venue, &symbol).await?;
        Ok((point.rate * settlements_per_year * 100.0, None))
    })
    .await;

    let buckets = vec![
        Bucket::new("shorts_pay_heavily", None, Some(-30.0)),
        Bucket::new("shorts_pay", Some(-30.0), Some(-5.0)),
        Bucket::new("flat", Some(-5.0), Some(5.0)),
        Bucket::new("longs_pay", Some(5.0), Some(30.0)),
        Bucket::new("longs_pay_heavily", Some(30.0), None),
    ];
    let cells = apply_buckets(cells, &buckets);
    let coverage = finish(Coverage::default(), &cells, venue);

    Heatmap {
        kind: "funding".into(),
        title: format!("Funding, annualised — {}", venue.as_str()),
        measures: "The current funding rate, multiplied out to a yearly percentage at three settlements a day.".into(),
        unit: "pct_per_year".into(),
        provenance: Provenance::Derived,
        interval: None,
        generated_at_ms: now_ms(),
        buckets,
        cells,
        coverage,
        caveat: "Annualising assumes the current rate persists, which it does not. It is a unit conversion for comparison, not a yield you can book. Funding schedules also differ by venue, so a cross-venue grid would not be comparable — this one is single-venue for that reason.".into(),
    }
}

/// Funding measured against its own history, so a symbol that always pays 20%
/// does not sit permanently at the top of the grid.
pub async fn funding_zscore_heatmap(symbols: &[String], venue: Venue, lookback: usize) -> Heatmap {
    let lookback = lookback.clamp(10, 500);
    let cells = fan_out(symbols, venue, move |symbol| async move {
        let history = sources::funding_history(venue, &symbol, lookback).await?;
        if history.len() < 10 {
            return Err(format!("Only {} funding settlements available; at least 10 are needed.", history.len()));
        }
        let rates: Vec<f64> = history.iter().map(|point| point.rate).collect();
        let score = z_score(&rates)
            .ok_or_else(|| "Funding has been constant over this window, so it has no z-score.".to_string())?;
        Ok((score, None))
    })
    .await;

    let buckets = vec![
        Bucket::new("extreme_negative", None, Some(-2.0)),
        Bucket::new("negative", Some(-2.0), Some(-1.0)),
        Bucket::new("normal", Some(-1.0), Some(1.0)),
        Bucket::new("positive", Some(1.0), Some(2.0)),
        Bucket::new("extreme_positive", Some(2.0), None),
    ];
    let cells = apply_buckets(cells, &buckets);
    let coverage = finish(Coverage::default(), &cells, venue);

    Heatmap {
        kind: "funding_zscore".into(),
        title: "Funding versus its own history".into(),
        measures: format!("Standard deviations of the latest funding rate from this symbol's own mean over the last {lookback} settlements."),
        unit: "sigma".into(),
        provenance: Provenance::Derived,
        interval: None,
        generated_at_ms: now_ms(),
        buckets,
        cells,
        coverage,
        caveat: "Funding readings are context, not a trading signal. An earlier funding-fade test on BTC and ETH looked strong (t = 3.36), but a 2026-11-22 replay of the live bot's exact rules was not statistically significant and lost money at double fees. This grid is a screen, not a strategy.".into(),
    }
}

// ---------------------------------------------------------------------------
// Positioning
// ---------------------------------------------------------------------------

/// Long/short participation across symbols. Binance only — see
/// [`sources::long_short_ratio`].
pub async fn long_short_heatmap(symbols: &[String], kind: RatioKind, interval: Interval) -> Heatmap {
    let cells = fan_out(symbols, Venue::Binance, move |symbol| async move {
        let points = sources::long_short_ratio(&symbol, kind, interval, 2).await?;
        let latest = points.last().ok_or_else(|| "No positioning data for this symbol.".to_string())?;
        Ok((latest.ratio, None))
    })
    .await;

    let buckets = vec![
        Bucket::new("short_heavy", None, Some(0.8)),
        Bucket::new("balanced", Some(0.8), Some(1.3)),
        Bucket::new("long_heavy", Some(1.3), Some(2.5)),
        Bucket::new("very_long_heavy", Some(2.5), None),
    ];
    let cells = apply_buckets(cells, &buckets);
    let coverage = finish(Coverage::default(), &cells, Venue::Binance);

    Heatmap {
        kind: format!("long_short_{}", kind.as_str()),
        title: match kind {
            RatioKind::GlobalAccounts => "Long/short ratio — all accounts".into(),
            RatioKind::TopAccounts => "Long/short ratio — largest accounts".into(),
            RatioKind::TopPositions => "Long/short ratio — largest accounts, size-weighted".into(),
        },
        measures: "Long share divided by short share, in the population named in the title.".into(),
        unit: "ratio".into(),
        provenance: Provenance::Observed,
        interval: Some(interval.as_str().to_string()),
        generated_at_ms: now_ms(),
        buckets,
        cells,
        coverage,
        caveat: match kind {
            RatioKind::GlobalAccounts => "Counts accounts, not money. Ten thousand small longs and one very large short read as 'long heavy' while the notional is short.".into(),
            RatioKind::TopAccounts => "Counts large accounts as accounts. Compare it with the size-weighted version — where they disagree is the interesting part.".into(),
            RatioKind::TopPositions => "Weighted by position size, so it describes money rather than headcount. It is one venue's largest accounts, not the market.".into(),
        },
    }
}

/// Where the crowd and the size-weighted large accounts disagree.
///
/// The disagreement is the product here. Both series are published on their
/// own elsewhere; this one exists because the difference between "most
/// accounts are long" and "most of the money is short" is a fact neither
/// series states by itself.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WhaleRetailDelta {
    pub symbol: String,
    pub interval: String,
    pub generated_at_ms: i64,
    /// Long share among all accounts, 0–1.
    pub retail_long_share: Option<f64>,
    /// Long share among the largest accounts, weighted by size, 0–1.
    pub whale_long_share: Option<f64>,
    /// Whale minus retail, in percentage points. Positive = the size is more
    /// long than the crowd.
    pub delta_pct_points: Option<f64>,
    /// The delta against its own recent history.
    pub delta_zscore: Option<f64>,
    pub reading: String,
    pub series: Vec<WhaleRetailPoint>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct WhaleRetailPoint {
    pub time_ms: i64,
    pub retail_long_share: f64,
    pub whale_long_share: f64,
    pub delta_pct_points: f64,
}

pub async fn whale_retail_delta(symbol: &str, interval: Interval, limit: usize) -> WhaleRetailDelta {
    let limit = limit.clamp(2, 500);
    let mut coverage = Coverage::default();
    let retail = sources::long_short_ratio(symbol, RatioKind::GlobalAccounts, interval, limit).await;
    let whale = sources::long_short_ratio(symbol, RatioKind::TopPositions, interval, limit).await;

    let (retail, whale) = match (retail, whale) {
        (Ok(retail), Ok(whale)) => {
            coverage.venues_ok.push(Venue::Binance.as_str().to_string());
            (retail, whale)
        }
        (retail, whale) => {
            let reason = retail
                .err()
                .or_else(|| whale.err())
                .unwrap_or_else(|| "unknown".to_string());
            coverage.venues_failed.push(VenueFailure { venue: Venue::Binance.as_str().into(), reason });
            coverage.summarise();
            return WhaleRetailDelta {
                symbol: symbol.to_string(),
                interval: interval.as_str().to_string(),
                generated_at_ms: now_ms(),
                retail_long_share: None,
                whale_long_share: None,
                delta_pct_points: None,
                delta_zscore: None,
                reading: "Positioning data was not available for this symbol.".into(),
                series: Vec::new(),
                coverage,
                caveat: CROWD_CAVEAT.into(),
            };
        }
    };

    // Align on timestamp rather than on position: the two endpoints can and do
    // return different numbers of points, and zipping them by index silently
    // compares different moments.
    let mut series: Vec<WhaleRetailPoint> = Vec::new();
    for point in &retail {
        if let Some(matching) = whale.iter().find(|other| other.time_ms == point.time_ms) {
            series.push(WhaleRetailPoint {
                time_ms: point.time_ms,
                retail_long_share: point.long_share,
                whale_long_share: matching.long_share,
                delta_pct_points: (matching.long_share - point.long_share) * 100.0,
            });
        }
    }
    series.sort_by_key(|point| point.time_ms);

    let latest = series.last().copied();
    let deltas: Vec<f64> = series.iter().map(|point| point.delta_pct_points).collect();
    let delta_zscore = (deltas.len() >= 10).then(|| z_score(&deltas)).flatten();

    let reading = match latest {
        Some(point) if point.delta_pct_points > 5.0 => format!(
            "The largest accounts are {:.1} points more long than the crowd.",
            point.delta_pct_points
        ),
        Some(point) if point.delta_pct_points < -5.0 => format!(
            "The largest accounts are {:.1} points more short than the crowd.",
            -point.delta_pct_points
        ),
        Some(_) => "The largest accounts and the crowd are positioned about the same way.".to_string(),
        None => "The two series had no timestamps in common, so they could not be compared.".to_string(),
    };

    if series.is_empty() {
        coverage.window_truncated = true;
    }
    coverage.summarise();

    WhaleRetailDelta {
        symbol: symbol.to_string(),
        interval: interval.as_str().to_string(),
        generated_at_ms: now_ms(),
        retail_long_share: latest.map(|point| point.retail_long_share),
        whale_long_share: latest.map(|point| point.whale_long_share),
        delta_pct_points: latest.map(|point| point.delta_pct_points),
        delta_zscore,
        reading,
        series,
        coverage,
        caveat: CROWD_CAVEAT.into(),
    }
}

const CROWD_CAVEAT: &str = "Both series describe one venue's futures accounts, not the market. \
'Whale' here means 'in the top tier of accounts by size on Binance', which is a definition Binance chose and does not publish the threshold for. \
A crowded position is a fact about positioning, not a prediction that it unwinds.";

// ---------------------------------------------------------------------------
// Correlation
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CorrelationMatrix {
    pub symbols: Vec<String>,
    pub interval: String,
    pub bars: usize,
    pub generated_at_ms: i64,
    /// Row-major, `symbols.len()` square. `None` where a pair had too little
    /// overlapping history or one leg was constant.
    pub matrix: Vec<Vec<Option<f64>>>,
    /// The most and least correlated pairs, for a UI with no room for a grid.
    pub most_correlated: Vec<PairCorrelation>,
    pub least_correlated: Vec<PairCorrelation>,
    /// Mean off-diagonal correlation — how much of the board is one trade.
    pub average_pairwise: Option<f64>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PairCorrelation {
    pub left: String,
    pub right: String,
    pub correlation: f64,
}

pub async fn correlation_matrix(
    symbols: &[String],
    venue: Venue,
    interval: Interval,
    bars: usize,
) -> CorrelationMatrix {
    let bars = bars.clamp(20, 1_000);
    let mut coverage = Coverage::default();

    let fetched: Vec<(String, Result<Vec<f64>, String>)> = stream::iter(symbols.to_vec())
        .map(|symbol| async move {
            let result = sources::klines(venue, &symbol, interval, bars)
                .await
                .map(|candles| candles.iter().map(|candle| candle.close).collect::<Vec<f64>>());
            (symbol, result)
        })
        .buffer_unordered(CONCURRENCY)
        .collect()
        .await;

    let mut usable: Vec<(String, Vec<f64>)> = Vec::new();
    for (symbol, result) in fetched {
        match result {
            Ok(closes) if closes.len() >= 20 => usable.push((symbol, returns(&closes))),
            Ok(_) => coverage.symbols_missing.push(symbol),
            Err(_) => coverage.symbols_missing.push(symbol),
        }
    }
    if !usable.is_empty() {
        coverage.venues_ok.push(venue.as_str().to_string());
    }
    // Order by the caller's list so the matrix indices are predictable.
    usable.sort_by_key(|(symbol, _)| symbols.iter().position(|wanted| wanted == symbol).unwrap_or(usize::MAX));

    // Correlation over different-length series is not correlation, so every
    // pair is truncated to their common tail before it is computed.
    let names: Vec<String> = usable.iter().map(|(symbol, _)| symbol.clone()).collect();
    let mut matrix = vec![vec![None; names.len()]; names.len()];
    let mut pairs: Vec<PairCorrelation> = Vec::new();
    for row in 0..names.len() {
        matrix[row][row] = Some(1.0);
        for column in row + 1..names.len() {
            let left = &usable[row].1;
            let right = &usable[column].1;
            let overlap = left.len().min(right.len());
            let value = if overlap >= 20 {
                correlation(&left[left.len() - overlap..], &right[right.len() - overlap..])
            } else {
                None
            };
            matrix[row][column] = value;
            matrix[column][row] = value;
            if let Some(value) = value {
                pairs.push(PairCorrelation {
                    left: names[row].clone(),
                    right: names[column].clone(),
                    correlation: value,
                });
            }
        }
    }

    let average_pairwise = (!pairs.is_empty())
        .then(|| pairs.iter().map(|pair| pair.correlation).sum::<f64>() / pairs.len() as f64);
    pairs.sort_by(|left, right| right.correlation.total_cmp(&left.correlation));
    let most_correlated: Vec<PairCorrelation> = pairs.iter().take(5).cloned().collect();
    let least_correlated: Vec<PairCorrelation> = pairs.iter().rev().take(5).cloned().collect();

    coverage.summarise();
    CorrelationMatrix {
        symbols: names,
        interval: interval.as_str().to_string(),
        bars,
        generated_at_ms: now_ms(),
        matrix,
        most_correlated,
        least_correlated,
        average_pairwise,
        coverage,
        caveat: "Correlation of simple returns over one window. It is unstable — crypto pairs that look independent in a quiet month move as one asset in a bad week, which is exactly when the diversification was supposed to help.".into(),
    }
}

// ---------------------------------------------------------------------------
// Altcoin index
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AltcoinIndex {
    pub generated_at_ms: i64,
    pub lookback_days: usize,
    /// Share of the sampled alts that outperformed BTC, 0–100.
    pub index: Option<f64>,
    pub sampled: usize,
    pub outperforming: usize,
    pub btc_change_pct: Option<f64>,
    /// `bitcoin_season`, `mixed` or `altcoin_season`.
    pub regime: String,
    pub leaders: Vec<SymbolChange>,
    pub laggards: Vec<SymbolChange>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SymbolChange {
    pub symbol: String,
    pub change_pct: f64,
    pub excess_over_btc_pct: f64,
}

/// What share of the liquid alt universe is beating BTC over a window.
pub async fn altcoin_index(venue: Venue, lookback_days: usize, universe: usize) -> AltcoinIndex {
    let lookback_days = lookback_days.clamp(1, 90);
    let universe = universe.clamp(10, MAX_SYMBOLS);
    let mut coverage = Coverage::default();

    let symbols = match sources::liquid_symbols(venue, universe + 5).await {
        Ok(symbols) => symbols,
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return AltcoinIndex {
                generated_at_ms: now_ms(),
                lookback_days,
                index: None,
                sampled: 0,
                outperforming: 0,
                btc_change_pct: None,
                regime: "unknown".into(),
                leaders: Vec::new(),
                laggards: Vec::new(),
                coverage,
                caveat: ALT_CAVEAT.into(),
            };
        }
    };

    let btc = venue.symbol_for("BTCUSDT");
    let alts: Vec<String> = symbols
        .into_iter()
        .filter(|symbol| *symbol != btc && !symbol.starts_with("BTC"))
        .take(universe)
        .collect();

    let change = |symbol: String| async move {
        let candles = sources::klines(venue, &symbol, Interval::OneDay, lookback_days + 2).await?;
        if candles.len() < 2 {
            return Err("Not enough daily history.".to_string());
        }
        let first = candles[candles.len().saturating_sub(lookback_days + 1)].close;
        let last = candles[candles.len() - 1].close;
        if first <= 0.0 {
            return Err("A non-positive reference close.".to_string());
        }
        Ok::<f64, String>((last / first - 1.0) * 100.0)
    };

    let btc_change = change(btc.clone()).await.ok();
    let Some(btc_change) = btc_change else {
        coverage
            .venues_failed
            .push(VenueFailure { venue: venue.as_str().into(), reason: "BTC history was unavailable".into() });
        coverage.summarise();
        return AltcoinIndex {
            generated_at_ms: now_ms(),
            lookback_days,
            index: None,
            sampled: 0,
            outperforming: 0,
            btc_change_pct: None,
            regime: "unknown".into(),
            leaders: Vec::new(),
            laggards: Vec::new(),
            coverage,
            caveat: ALT_CAVEAT.into(),
        };
    };

    let results: Vec<(String, Result<f64, String>)> = stream::iter(alts)
        .map(|symbol| {
            let change = change.clone();
            async move {
                let outcome = change(symbol.clone()).await;
                (symbol, outcome)
            }
        })
        .buffer_unordered(CONCURRENCY)
        .collect()
        .await;

    let mut changes: Vec<SymbolChange> = Vec::new();
    for (symbol, result) in results {
        match result {
            Ok(value) => changes.push(SymbolChange {
                symbol,
                change_pct: value,
                excess_over_btc_pct: value - btc_change,
            }),
            Err(_) => coverage.symbols_missing.push(symbol),
        }
    }
    if !changes.is_empty() {
        coverage.venues_ok.push(venue.as_str().to_string());
    }

    let sampled = changes.len();
    let outperforming = changes.iter().filter(|entry| entry.excess_over_btc_pct > 0.0).count();
    let index = (sampled > 0).then(|| outperforming as f64 / sampled as f64 * 100.0);
    let regime = match index {
        Some(value) if value >= 75.0 => "altcoin_season",
        Some(value) if value <= 25.0 => "bitcoin_season",
        Some(_) => "mixed",
        None => "unknown",
    };

    changes.sort_by(|left, right| right.excess_over_btc_pct.total_cmp(&left.excess_over_btc_pct));
    let leaders: Vec<SymbolChange> = changes.iter().take(10).cloned().collect();
    let laggards: Vec<SymbolChange> = changes.iter().rev().take(10).cloned().collect();

    coverage.summarise();
    AltcoinIndex {
        generated_at_ms: now_ms(),
        lookback_days,
        index,
        sampled,
        outperforming,
        btc_change_pct: Some(btc_change),
        regime: regime.to_string(),
        leaders,
        laggards,
        coverage,
        caveat: ALT_CAVEAT.into(),
    }
}

const ALT_CAVEAT: &str = "The sample is the most-traded perpetuals on one venue over one window, which is survivorship-biased by construction: \
coins that collapsed out of the liquid set are not in it. The 75/25 thresholds for 'season' are a convention with nothing behind them.";

// ---------------------------------------------------------------------------
// Session analysis
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionAnalysis {
    pub symbol: String,
    pub venue: String,
    pub days: usize,
    pub generated_at_ms: i64,
    pub sessions: Vec<SessionStats>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SessionStats {
    /// `asia`, `europe` or `americas`.
    pub name: String,
    /// UTC hours the session spans, inclusive start, exclusive end.
    pub utc_from: u32,
    pub utc_to: u32,
    pub bars: usize,
    /// Mean hourly return within the session, in percent.
    pub mean_return_pct: f64,
    /// Sum of hourly returns — what the session contributed over the window.
    pub total_return_pct: f64,
    /// Share of the window's total traded volume.
    pub volume_share_pct: f64,
    /// Mean bar range as a percentage of price: where the movement happens.
    pub mean_range_pct: f64,
    pub up_bars_pct: f64,
}

/// Split hourly bars by UTC session and describe each one.
pub async fn session_analysis(symbol: &str, venue: Venue, days: usize) -> SessionAnalysis {
    let days = days.clamp(1, 40);
    let mut coverage = Coverage::default();
    let candles = match sources::klines(venue, symbol, Interval::OneHour, days * 24 + 2).await {
        Ok(candles) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            candles
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return SessionAnalysis {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                days,
                generated_at_ms: now_ms(),
                sessions: Vec::new(),
                coverage,
                caveat: SESSION_CAVEAT.into(),
            };
        }
    };

    // Session boundaries in UTC. Approximate by design — the point is to
    // separate Asian, European and US hours, not to model exchange calendars,
    // and crypto has no close.
    let definitions: [(&str, u32, u32); 3] = [("asia", 0, 8), ("europe", 8, 14), ("americas", 14, 24)];
    let total_volume: f64 = candles.iter().map(|candle| candle.quote_volume.max(candle.volume)).sum();

    let sessions = definitions
        .into_iter()
        .map(|(name, from, to)| {
            let members: Vec<&sources::Candle> = candles
                .iter()
                .filter(|candle| {
                    let hour = ((candle.open_time / 3_600_000) % 24) as u32;
                    hour >= from && hour < to
                })
                .collect();
            let bars = members.len();
            let returns_pct: Vec<f64> = members
                .iter()
                .filter(|candle| candle.open > 0.0)
                .map(|candle| (candle.close / candle.open - 1.0) * 100.0)
                .filter(|value| value.is_finite())
                .collect();
            let volume: f64 = members.iter().map(|candle| candle.quote_volume.max(candle.volume)).sum();
            let ranges: Vec<f64> = members
                .iter()
                .filter(|candle| candle.close > 0.0)
                .map(|candle| (candle.high - candle.low) / candle.close * 100.0)
                .filter(|value| value.is_finite())
                .collect();
            SessionStats {
                name: name.to_string(),
                utc_from: from,
                utc_to: to,
                bars,
                mean_return_pct: mean(&returns_pct),
                total_return_pct: returns_pct.iter().sum(),
                volume_share_pct: if total_volume > 0.0 { volume / total_volume * 100.0 } else { 0.0 },
                mean_range_pct: mean(&ranges),
                up_bars_pct: if bars > 0 {
                    members.iter().filter(|candle| candle.close > candle.open).count() as f64 / bars as f64 * 100.0
                } else {
                    0.0
                },
            }
        })
        .collect();

    coverage.summarise();
    SessionAnalysis {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        days,
        generated_at_ms: now_ms(),
        sessions,
        coverage,
        caveat: SESSION_CAVEAT.into(),
    }
}

const SESSION_CAVEAT: &str = "Sessions are fixed UTC blocks, so they drift against daylight saving and ignore weekends. \
Over a few weeks the difference between two sessions' mean returns is almost always inside the noise; this is a description of where volume and range concentrate, not a schedule to trade.";

fn mean(values: &[f64]) -> f64 {
    if values.is_empty() { 0.0 } else { values.iter().sum::<f64>() / values.len() as f64 }
}

// ---------------------------------------------------------------------------
// Probability histograms
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ReturnDistribution {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub bars: usize,
    pub generated_at_ms: i64,
    pub bins: Vec<HistogramBin>,
    pub mean_pct: f64,
    pub median_pct: f64,
    pub stddev_pct: Option<f64>,
    /// Percentiles of the per-bar return, in percent.
    pub percentiles: Vec<(f64, f64)>,
    /// Share of bars that moved more than 1, 2 and 3 standard deviations —
    /// published next to what a normal distribution would give, because the
    /// gap is the entire point.
    pub tail_observed_pct: Vec<(f64, f64)>,
    pub tail_gaussian_pct: Vec<(f64, f64)>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct HistogramBin {
    pub from_pct: f64,
    pub to_pct: f64,
    pub count: usize,
    pub share_pct: f64,
}

/// The empirical distribution of one symbol's per-bar returns.
pub async fn return_distribution(
    symbol: &str,
    venue: Venue,
    interval: Interval,
    bars: usize,
) -> ReturnDistribution {
    let bars = bars.clamp(30, 1_000);
    let mut coverage = Coverage::default();
    let candles = match sources::klines(venue, symbol, interval, bars).await {
        Ok(candles) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            candles
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return empty_distribution(symbol, venue, interval, coverage);
        }
    };

    let closes: Vec<f64> = candles.iter().map(|candle| candle.close).collect();
    let values: Vec<f64> = returns(&closes).into_iter().map(|value| value * 100.0).collect();
    if values.len() < 20 {
        coverage.window_truncated = true;
        coverage.summarise();
        return empty_distribution(symbol, venue, interval, coverage);
    }

    let mut sorted = values.clone();
    sorted.sort_by(f64::total_cmp);
    let mean_pct = mean(&values);
    let deviation = super::stddev(&values);

    // Bin edges from the observed range rather than from a fixed grid, so a
    // quiet market does not collapse into one bar and a violent one does not
    // spill off the end.
    let low = sorted.first().copied().unwrap_or(0.0);
    let high = sorted.last().copied().unwrap_or(0.0);
    let bin_count = 21usize;
    let width = ((high - low) / bin_count as f64).max(f64::MIN_POSITIVE);
    let mut bins: Vec<HistogramBin> = (0..bin_count)
        .map(|index| HistogramBin {
            from_pct: low + width * index as f64,
            to_pct: low + width * (index + 1) as f64,
            count: 0,
            share_pct: 0.0,
        })
        .collect();
    for value in &values {
        let index = (((value - low) / width) as usize).min(bin_count - 1);
        bins[index].count += 1;
    }
    for bin in &mut bins {
        bin.share_pct = bin.count as f64 / values.len() as f64 * 100.0;
    }

    let percentiles = [1.0, 5.0, 25.0, 50.0, 75.0, 95.0, 99.0]
        .into_iter()
        .map(|percent| (percent, percentile(&sorted, percent)))
        .collect();

    let (tail_observed_pct, tail_gaussian_pct) = match deviation {
        Some(deviation) if deviation > 0.0 => {
            let observed = [1.0, 2.0, 3.0]
                .into_iter()
                .map(|sigma| {
                    let threshold = deviation * sigma;
                    let count = values.iter().filter(|value| (**value - mean_pct).abs() > threshold).count();
                    (sigma, count as f64 / values.len() as f64 * 100.0)
                })
                .collect();
            // Two-sided normal tail masses, to one decimal place. Hard-coded
            // rather than computed because the error function is not in std
            // and a three-entry table is not worth a dependency.
            let gaussian = vec![(1.0, 31.7), (2.0, 4.6), (3.0, 0.3)];
            (observed, gaussian)
        }
        _ => (Vec::new(), Vec::new()),
    };

    coverage.summarise();
    ReturnDistribution {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        bars: values.len(),
        generated_at_ms: now_ms(),
        bins,
        mean_pct,
        median_pct: percentile(&sorted, 50.0),
        stddev_pct: deviation,
        percentiles,
        tail_observed_pct,
        tail_gaussian_pct,
        coverage,
        caveat: "Compare the observed tail shares with the Gaussian ones next to them: crypto returns have far more three-sigma bars than a normal distribution allows. \
Any risk figure that assumes normality — including most 'probability of touching' calculators — understates exactly the moves that matter.".into(),
    }
}

fn empty_distribution(symbol: &str, venue: Venue, interval: Interval, coverage: Coverage) -> ReturnDistribution {
    ReturnDistribution {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        bars: 0,
        generated_at_ms: now_ms(),
        bins: Vec::new(),
        mean_pct: 0.0,
        median_pct: 0.0,
        stddev_pct: None,
        percentiles: Vec::new(),
        tail_observed_pct: Vec::new(),
        tail_gaussian_pct: Vec::new(),
        coverage,
        caveat: "Not enough history to describe a distribution.".into(),
    }
}

// ---------------------------------------------------------------------------
// Fan-out
// ---------------------------------------------------------------------------

/// Run one per-symbol computation across the list, bounded, collecting
/// failures as cells rather than dropping them.
async fn fan_out<F, Fut>(symbols: &[String], venue: Venue, compute: F) -> Vec<Cell>
where
    F: Fn(String) -> Fut + Clone + Send + Sync + 'static,
    Fut: std::future::Future<Output = Result<(f64, Option<f64>), String>> + Send,
{
    let symbols: Vec<String> = symbols.iter().take(MAX_SYMBOLS).cloned().collect();
    let mut cells: Vec<Cell> = stream::iter(symbols)
        .map(|symbol| {
            let compute = compute.clone();
            async move {
                match compute(symbol.clone()).await {
                    Ok((value, last_price)) => Cell {
                        symbol,
                        venue: venue.as_str().to_string(),
                        value: value.is_finite().then_some(value),
                        bucket: None,
                        last_price,
                        change_pct_24h: None,
                        unavailable_reason: (!value.is_finite())
                            .then(|| "The computation produced a non-finite value.".to_string()),
                    },
                    Err(reason) => Cell::failed(&symbol, venue, reason),
                }
            }
        })
        .buffer_unordered(CONCURRENCY)
        .collect()
        .await;
    cells.sort_by(|left, right| left.symbol.cmp(&right.symbol));
    cells
}

fn apply_buckets(mut cells: Vec<Cell>, buckets: &[Bucket]) -> Vec<Cell> {
    for cell in &mut cells {
        if let Some(value) = cell.value {
            cell.bucket = bucket_for(buckets, value);
        }
    }
    cells
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn buckets_partition_the_line_without_gaps_or_overlaps() {
        let buckets = vec![
            Bucket::new("low", None, Some(30.0)),
            Bucket::new("mid", Some(30.0), Some(70.0)),
            Bucket::new("high", Some(70.0), None),
        ];
        for value in [-100.0, 0.0, 29.999, 30.0, 69.999, 70.0, 1e9] {
            let matches: Vec<&Bucket> = buckets.iter().filter(|bucket| bucket.contains(value)).collect();
            assert_eq!(matches.len(), 1, "{value} matched {} buckets", matches.len());
        }
        assert_eq!(bucket_for(&buckets, 30.0).as_deref(), Some("mid"));
        assert_eq!(bucket_for(&buckets, 29.9).as_deref(), Some("low"));
    }

    #[test]
    fn a_failed_cell_carries_its_reason_rather_than_vanishing() {
        let cell = Cell::failed("BTCUSDT", Venue::Binance, "rate limited".into());
        assert!(cell.value.is_none());
        assert_eq!(cell.unavailable_reason.as_deref(), Some("rate limited"));
        assert_eq!(cell.venue, "binance");
    }

    #[test]
    fn the_ema_matches_a_hand_computed_value() {
        // Seed = mean of the first `period`, then the standard recursion.
        let values = vec![1.0, 2.0, 3.0, 4.0, 5.0];
        let ema = exponential_moving_average(&values, 3).expect("ema");
        let alpha = 2.0 / 4.0;
        let mut expected = (1.0 + 2.0 + 3.0) / 3.0;
        expected = 4.0 * alpha + expected * (1.0 - alpha);
        expected = 5.0 * alpha + expected * (1.0 - alpha);
        assert!((ema - expected).abs() < 1e-12);
        assert_eq!(exponential_moving_average(&values, 9), None);
    }

    #[test]
    fn mean_of_nothing_is_zero_not_a_nan() {
        assert_eq!(mean(&[]), 0.0);
        assert_eq!(mean(&[1.0, 3.0]), 2.0);
    }
}
