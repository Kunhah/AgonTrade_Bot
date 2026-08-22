//! Order flow: what the tape and the book actually show.
//!
//! Two data sources, and the difference between them decides what each tool
//! can honestly claim:
//!
//! * **The trade tape** is complete for the window it covers. Every trade has
//!   a price, a size and an aggressor side, so cumulative delta, volume
//!   profiles and footprints computed from it are `Observed` arithmetic.
//! * **The order book is a snapshot.** A REST call returns the book as it is
//!   now. A "liquidity heatmap" built from snapshots can show where resting
//!   size *is*; it cannot show size being pulled, which is the thing those
//!   heatmaps are usually read for. Every tool here that touches the book says
//!   so in its own caveat rather than relying on the reader to know.
//!
//! Reconstructing a continuous book requires a persistent feed. This platform
//! runs one — `bin/l2_collector` and `bin/bybit_l2_collector` — but it writes
//! to the research host's disk, not to a service this API can query, so the
//! honest position is a snapshot tool that says it is one.

use serde::{Deserialize, Serialize};

use super::sources::{self, DepthSnapshot, Interval, Trade, Venue};
use super::{Coverage, Measure, VenueFailure, now_ms, percentile};

// ---------------------------------------------------------------------------
// Cumulative volume delta
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CvdReport {
    pub symbol: String,
    pub venue: String,
    pub bucket_seconds: u64,
    pub generated_at_ms: i64,
    pub trades_used: usize,
    pub window_start_ms: Option<i64>,
    pub window_end_ms: Option<i64>,
    pub points: Vec<CvdPoint>,
    /// Net signed notional over the whole window.
    pub net_notional: f64,
    /// Whether price and cumulative delta ended the window pointing the same
    /// way. Divergence is what this chart is read for, and it is stated rather
    /// than left for the eye.
    pub divergence: Option<String>,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct CvdPoint {
    pub time_ms: i64,
    pub price: f64,
    /// Signed notional in this bucket: taker buys minus taker sells.
    pub delta: f64,
    /// Running total of `delta`.
    pub cumulative: f64,
    pub buy_notional: f64,
    pub sell_notional: f64,
}

/// Cumulative volume delta from the trade tape.
pub async fn cvd(symbol: &str, venue: Venue, bucket_seconds: u64, trade_limit: usize) -> CvdReport {
    let bucket_seconds = bucket_seconds.clamp(1, 3_600);
    let mut coverage = Coverage::default();
    let trades = match sources::recent_trades(venue, symbol, trade_limit).await {
        Ok(trades) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            trades
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return CvdReport {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                bucket_seconds,
                generated_at_ms: now_ms(),
                trades_used: 0,
                window_start_ms: None,
                window_end_ms: None,
                points: Vec::new(),
                net_notional: 0.0,
                divergence: None,
                measures: Vec::new(),
                coverage,
                caveat: CVD_CAVEAT.into(),
            };
        }
    };

    let points = bucket_trades(&trades, bucket_seconds);
    let net_notional = points.last().map(|point| point.cumulative).unwrap_or(0.0);

    // Divergence needs both series to have moved; comparing signs on a flat
    // tape produces a "divergence" on every rounding error.
    let divergence = match (points.first(), points.last()) {
        (Some(first), Some(last)) if points.len() >= 3 => {
            let price_move = last.price - first.price;
            let delta_move = last.cumulative;
            let price_scale = points.iter().map(|point| point.price).fold(f64::NEG_INFINITY, f64::max)
                - points.iter().map(|point| point.price).fold(f64::INFINITY, f64::min);
            if price_scale <= 0.0 || price_move.abs() < price_scale * 0.05 {
                Some("Price barely moved over the window, so there is nothing for the delta to diverge from.".to_string())
            } else if price_move > 0.0 && delta_move < 0.0 {
                Some("Price rose while cumulative delta fell: the advance was not led by aggressive buying.".to_string())
            } else if price_move < 0.0 && delta_move > 0.0 {
                Some("Price fell while cumulative delta rose: aggressive buyers were absorbed.".to_string())
            } else {
                Some("Price and cumulative delta moved the same way.".to_string())
            }
        }
        _ => None,
    };

    let measures = vec![
        Measure::observed("net_taker_notional", net_notional, "usd"),
        Measure::derived(
            "buy_share_pct",
            {
                let buys: f64 = points.iter().map(|point| point.buy_notional).sum();
                let sells: f64 = points.iter().map(|point| point.sell_notional).sum();
                if buys + sells > 0.0 { buys / (buys + sells) * 100.0 } else { f64::NAN }
            },
            "pct",
        ),
    ];

    coverage.summarise();
    CvdReport {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        bucket_seconds,
        generated_at_ms: now_ms(),
        trades_used: trades.len(),
        window_start_ms: trades.first().map(|trade| trade.time_ms),
        window_end_ms: trades.last().map(|trade| trade.time_ms),
        points,
        net_notional,
        divergence,
        measures,
        coverage,
        caveat: CVD_CAVEAT.into(),
    }
}

const CVD_CAVEAT: &str = "Every trade has a buyer and a seller. Delta measures which side crossed the spread, not net demand — a large passive buyer absorbing aggressive sellers shows as strongly negative delta while accumulating. \
The window is the venue's recent-trades endpoint, typically the last few thousand prints, so this is minutes of tape rather than a session.";

/// Group trades into fixed-width time buckets and accumulate signed notional.
fn bucket_trades(trades: &[Trade], bucket_seconds: u64) -> Vec<CvdPoint> {
    if trades.is_empty() {
        return Vec::new();
    }
    let width = bucket_seconds as i64 * 1_000;
    let mut points: Vec<CvdPoint> = Vec::new();
    let mut cumulative = 0.0;
    for trade in trades {
        let bucket = trade.time_ms / width * width;
        let notional = trade.notional();
        match points.last_mut().filter(|point| point.time_ms == bucket) {
            Some(point) => {
                if trade.buyer_is_maker {
                    point.sell_notional += notional;
                    point.delta -= notional;
                } else {
                    point.buy_notional += notional;
                    point.delta += notional;
                }
                point.price = trade.price;
            }
            None => {
                let (buy, sell) = if trade.buyer_is_maker { (0.0, notional) } else { (notional, 0.0) };
                points.push(CvdPoint {
                    time_ms: bucket,
                    price: trade.price,
                    delta: buy - sell,
                    cumulative: 0.0,
                    buy_notional: buy,
                    sell_notional: sell,
                });
            }
        }
    }
    for point in &mut points {
        cumulative += point.delta;
        point.cumulative = cumulative;
    }
    points
}

// ---------------------------------------------------------------------------
// Volume profile
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct VolumeProfile {
    pub symbol: String,
    pub venue: String,
    pub interval: String,
    pub bars: usize,
    pub generated_at_ms: i64,
    pub rows: Vec<ProfileRow>,
    /// Price level with the most volume.
    pub point_of_control: Option<f64>,
    /// Bounds of the 70% value area.
    pub value_area_high: Option<f64>,
    pub value_area_low: Option<f64>,
    /// Where the last close sits relative to the value area.
    pub position: Option<String>,
    /// Levels with unusually little volume — where price tends to move fast.
    pub low_volume_nodes: Vec<f64>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct ProfileRow {
    pub price_from: f64,
    pub price_to: f64,
    pub volume: f64,
    pub share_pct: f64,
    pub in_value_area: bool,
    pub is_point_of_control: bool,
}

/// Volume by price level, built from klines.
///
/// Each bar's volume is spread evenly across its own high-low range. That is
/// an approximation and it is the standard one for kline-derived profiles: the
/// alternative needs tick data over the whole window, which no venue serves
/// for free at this depth. The approximation is stated in the caveat, not
/// buried.
pub async fn volume_profile(
    symbol: &str,
    venue: Venue,
    interval: Interval,
    bars: usize,
    levels: usize,
) -> VolumeProfile {
    let bars = bars.clamp(10, 1_000);
    let levels = levels.clamp(10, 200);
    let mut coverage = Coverage::default();
    let candles = match sources::klines(venue, symbol, interval, bars).await {
        Ok(candles) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            candles
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return VolumeProfile {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                interval: interval.as_str().to_string(),
                bars: 0,
                generated_at_ms: now_ms(),
                rows: Vec::new(),
                point_of_control: None,
                value_area_high: None,
                value_area_low: None,
                position: None,
                low_volume_nodes: Vec::new(),
                coverage,
                caveat: PROFILE_CAVEAT.into(),
            };
        }
    };

    let high = candles.iter().map(|candle| candle.high).fold(f64::NEG_INFINITY, f64::max);
    let low = candles.iter().map(|candle| candle.low).fold(f64::INFINITY, f64::min);
    if !(high.is_finite() && low.is_finite()) || high <= low {
        coverage.window_truncated = true;
        coverage.summarise();
        return VolumeProfile {
            symbol: symbol.to_string(),
            venue: venue.as_str().to_string(),
            interval: interval.as_str().to_string(),
            bars: candles.len(),
            generated_at_ms: now_ms(),
            rows: Vec::new(),
            point_of_control: None,
            value_area_high: None,
            value_area_low: None,
            position: None,
            low_volume_nodes: Vec::new(),
            coverage,
            caveat: PROFILE_CAVEAT.into(),
        };
    }

    let step = (high - low) / levels as f64;
    let mut buckets = vec![0.0_f64; levels];
    for candle in &candles {
        let bar_low = candle.low.max(low);
        let bar_high = candle.high.min(high);
        if bar_high <= bar_low {
            let index = (((candle.close - low) / step) as usize).min(levels - 1);
            buckets[index] += candle.volume;
            continue;
        }
        let first = (((bar_low - low) / step) as usize).min(levels - 1);
        let last = (((bar_high - low) / step) as usize).min(levels - 1);
        let touched = (last - first + 1) as f64;
        let share = candle.volume / touched;
        for bucket in buckets.iter_mut().take(last + 1).skip(first) {
            *bucket += share;
        }
    }

    let total: f64 = buckets.iter().sum();
    let poc_index = buckets
        .iter()
        .enumerate()
        .max_by(|left, right| left.1.total_cmp(right.1))
        .map(|(index, _)| index);

    // Value area: expand from the point of control, always taking the richer
    // neighbour, until 70% of the volume is enclosed. This is the standard
    // construction and it is deterministic.
    let mut in_value = vec![false; levels];
    let (mut value_low, mut value_high) = (0usize, 0usize);
    if let Some(poc) = poc_index {
        let target = total * 0.70;
        let (mut lower, mut upper) = (poc, poc);
        let mut accumulated = buckets[poc];
        in_value[poc] = true;
        while accumulated < target && (lower > 0 || upper + 1 < levels) {
            let below = if lower > 0 { buckets[lower - 1] } else { f64::NEG_INFINITY };
            let above = if upper + 1 < levels { buckets[upper + 1] } else { f64::NEG_INFINITY };
            if above >= below && upper + 1 < levels {
                upper += 1;
                accumulated += buckets[upper];
                in_value[upper] = true;
            } else if lower > 0 {
                lower -= 1;
                accumulated += buckets[lower];
                in_value[lower] = true;
            } else {
                break;
            }
        }
        value_low = lower;
        value_high = upper;
    }

    let rows: Vec<ProfileRow> = buckets
        .iter()
        .enumerate()
        .map(|(index, volume)| ProfileRow {
            price_from: low + step * index as f64,
            price_to: low + step * (index + 1) as f64,
            volume: *volume,
            share_pct: if total > 0.0 { volume / total * 100.0 } else { 0.0 },
            in_value_area: in_value[index],
            is_point_of_control: poc_index == Some(index),
        })
        .collect();

    // Low-volume nodes: below a quarter of the median. These are the levels
    // price crosses quickly, which is a different and more useful reading than
    // "where the volume is".
    let mut sorted: Vec<f64> = buckets.iter().copied().filter(|value| *value > 0.0).collect();
    sorted.sort_by(f64::total_cmp);
    let median = percentile(&sorted, 50.0);
    let low_volume_nodes: Vec<f64> = rows
        .iter()
        .filter(|row| median > 0.0 && row.volume < median * 0.25)
        .map(|row| (row.price_from + row.price_to) / 2.0)
        .collect();

    let last_close = candles.last().map(|candle| candle.close);
    let value_area_high = poc_index.map(|_| low + step * (value_high + 1) as f64);
    let value_area_low = poc_index.map(|_| low + step * value_low as f64);
    let position = match (last_close, value_area_low, value_area_high) {
        (Some(close), Some(area_low), Some(area_high)) if close > area_high => {
            Some("Price is above the value area — accepted higher than where most volume traded.".to_string())
        }
        (Some(close), Some(area_low), Some(_)) if close < area_low => {
            Some("Price is below the value area.".to_string())
        }
        (Some(_), Some(_), Some(_)) => Some("Price is inside the value area.".to_string()),
        _ => None,
    };

    coverage.summarise();
    VolumeProfile {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        interval: interval.as_str().to_string(),
        bars: candles.len(),
        generated_at_ms: now_ms(),
        rows,
        point_of_control: poc_index.map(|index| low + step * (index as f64 + 0.5)),
        value_area_high,
        value_area_low,
        position,
        low_volume_nodes,
        coverage,
        caveat: PROFILE_CAVEAT.into(),
    }
}

const PROFILE_CAVEAT: &str = "Built from klines, so each bar's volume is spread evenly across that bar's high-low range rather than placed at the prices it actually traded at. \
On a wide bar that smears real concentration. A tick-accurate profile needs a continuous trade feed over the whole window, which no venue serves free at this depth. \
The 70% value area is a convention from futures pit practice, not a statistical interval.";

// ---------------------------------------------------------------------------
// Footprint
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Footprint {
    pub symbol: String,
    pub venue: String,
    pub bucket_seconds: u64,
    pub price_step: f64,
    pub generated_at_ms: i64,
    pub bars: Vec<FootprintBar>,
    pub trades_used: usize,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FootprintBar {
    pub time_ms: i64,
    pub open: f64,
    pub high: f64,
    pub low: f64,
    pub close: f64,
    pub delta: f64,
    pub total_notional: f64,
    /// Per price level inside the bar.
    pub cells: Vec<FootprintCell>,
    /// The level with the largest buy/sell imbalance, where one stands out.
    pub imbalance_price: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct FootprintCell {
    pub price: f64,
    pub buy_notional: f64,
    pub sell_notional: f64,
    pub delta: f64,
}

/// Buy and sell volume at each price inside each bar.
pub async fn footprint(
    symbol: &str,
    venue: Venue,
    bucket_seconds: u64,
    price_levels: usize,
    trade_limit: usize,
) -> Footprint {
    let bucket_seconds = bucket_seconds.clamp(5, 3_600);
    let price_levels = price_levels.clamp(5, 60);
    let mut coverage = Coverage::default();
    let trades = match sources::recent_trades(venue, symbol, trade_limit).await {
        Ok(trades) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            trades
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return Footprint {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                bucket_seconds,
                price_step: 0.0,
                generated_at_ms: now_ms(),
                bars: Vec::new(),
                trades_used: 0,
                coverage,
                caveat: FOOTPRINT_CAVEAT.into(),
            };
        }
    };

    let high = trades.iter().map(|trade| trade.price).fold(f64::NEG_INFINITY, f64::max);
    let low = trades.iter().map(|trade| trade.price).fold(f64::INFINITY, f64::min);
    let step = if high > low { (high - low) / price_levels as f64 } else { 0.0 };
    let width = bucket_seconds as i64 * 1_000;

    let mut bars: Vec<FootprintBar> = Vec::new();
    for trade in &trades {
        let bucket = trade.time_ms / width * width;
        let level = if step > 0.0 { (((trade.price - low) / step).floor() * step) + low } else { trade.price };
        let notional = trade.notional();
        let bar = match bars.last_mut().filter(|bar| bar.time_ms == bucket) {
            Some(bar) => bar,
            None => {
                bars.push(FootprintBar {
                    time_ms: bucket,
                    open: trade.price,
                    high: trade.price,
                    low: trade.price,
                    close: trade.price,
                    delta: 0.0,
                    total_notional: 0.0,
                    cells: Vec::new(),
                    imbalance_price: None,
                });
                bars.last_mut().expect("just pushed")
            }
        };
        bar.high = bar.high.max(trade.price);
        bar.low = bar.low.min(trade.price);
        bar.close = trade.price;
        bar.total_notional += notional;
        let signed = if trade.buyer_is_maker { -notional } else { notional };
        bar.delta += signed;
        match bar.cells.iter_mut().find(|cell| (cell.price - level).abs() < f64::EPSILON) {
            Some(cell) => {
                if trade.buyer_is_maker {
                    cell.sell_notional += notional;
                } else {
                    cell.buy_notional += notional;
                }
                cell.delta += signed;
            }
            None => bar.cells.push(FootprintCell {
                price: level,
                buy_notional: if trade.buyer_is_maker { 0.0 } else { notional },
                sell_notional: if trade.buyer_is_maker { notional } else { 0.0 },
                delta: signed,
            }),
        }
    }

    for bar in &mut bars {
        bar.cells.sort_by(|left, right| right.price.total_cmp(&left.price));
        bar.imbalance_price = bar
            .cells
            .iter()
            .max_by(|left, right| left.delta.abs().total_cmp(&right.delta.abs()))
            .filter(|cell| bar.total_notional > 0.0 && cell.delta.abs() > bar.total_notional * 0.2)
            .map(|cell| cell.price);
    }

    coverage.summarise();
    Footprint {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        bucket_seconds,
        price_step: step,
        generated_at_ms: now_ms(),
        bars,
        trades_used: trades.len(),
        coverage,
        caveat: FOOTPRINT_CAVEAT.into(),
    }
}

const FOOTPRINT_CAVEAT: &str = "Built from the venue's recent-trades endpoint, which returns a few thousand prints — minutes of tape, not a session. \
Price levels are bucketed to a fixed grid derived from the window's own range, not to the instrument's tick size. \
Aggressor side is the venue's own flag; on aggregated-trade feeds several fills are merged into one print, so per-level counts are coarser than a raw tape would give.";

// ---------------------------------------------------------------------------
// Order book
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DepthReport {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub snapshot_time_ms: i64,
    pub mid: Option<f64>,
    pub spread_bps: Option<f64>,
    /// Resting size grouped into price bands either side of mid.
    pub bands: Vec<DepthBand>,
    /// Bid size over total size in the top of book, 0–1.
    pub top_imbalance: Option<f64>,
    /// Same, over the whole returned book.
    pub book_imbalance: Option<f64>,
    /// Individual levels far larger than their neighbours.
    pub walls: Vec<DepthWall>,
    /// What it would cost to cross a given notional, both ways.
    pub slippage: Vec<SlippageEstimate>,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct DepthBand {
    /// Distance from mid, in basis points, for the far edge of the band.
    pub to_bps: f64,
    pub bid_notional: f64,
    pub ask_notional: f64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DepthWall {
    pub price: f64,
    /// `bid` or `ask`.
    pub side: String,
    pub notional: f64,
    /// How many times the median level size this one is.
    pub times_median: f64,
    pub distance_bps: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct SlippageEstimate {
    pub notional_usd: f64,
    /// Average fill price against mid, in basis points, buying.
    pub buy_slippage_bps: Option<f64>,
    pub sell_slippage_bps: Option<f64>,
    /// True when the visible book could not absorb the order at all.
    pub exceeds_book: bool,
}

/// One order-book snapshot, described.
pub async fn depth_report(symbol: &str, venue: Venue, levels: usize) -> DepthReport {
    let mut coverage = Coverage::default();
    let snapshot = match sources::depth(venue, symbol, levels).await {
        Ok(snapshot) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            snapshot
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return DepthReport {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                generated_at_ms: now_ms(),
                snapshot_time_ms: 0,
                mid: None,
                spread_bps: None,
                bands: Vec::new(),
                top_imbalance: None,
                book_imbalance: None,
                walls: Vec::new(),
                slippage: Vec::new(),
                measures: Vec::new(),
                coverage,
                caveat: DEPTH_CAVEAT.into(),
            };
        }
    };

    let mid = snapshot.mid();
    let bands = depth_bands(&snapshot, mid);
    let top_imbalance = match (snapshot.bids.first(), snapshot.asks.first()) {
        (Some(bid), Some(ask)) if bid.quantity + ask.quantity > 0.0 => {
            Some(bid.quantity / (bid.quantity + ask.quantity))
        }
        _ => None,
    };
    let bid_total: f64 = snapshot.bids.iter().map(|level| level.price * level.quantity).sum();
    let ask_total: f64 = snapshot.asks.iter().map(|level| level.price * level.quantity).sum();
    let book_imbalance = (bid_total + ask_total > 0.0).then(|| bid_total / (bid_total + ask_total));

    let walls = find_walls(&snapshot, mid);
    let slippage = [10_000.0, 100_000.0, 1_000_000.0]
        .into_iter()
        .map(|notional| estimate_slippage(&snapshot, notional))
        .collect();

    let mut measures = Vec::new();
    if let Some(value) = snapshot.spread_bps() {
        measures.push(Measure::observed("spread_bps", value, "bps"));
    }
    if let Some(value) = book_imbalance {
        measures.push(Measure::derived("book_imbalance", value, "ratio"));
    }
    measures.push(Measure::observed("visible_bid_notional", bid_total, "usd"));
    measures.push(Measure::observed("visible_ask_notional", ask_total, "usd"));

    coverage.summarise();
    DepthReport {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        snapshot_time_ms: snapshot.time_ms,
        mid,
        spread_bps: snapshot.spread_bps(),
        bands,
        top_imbalance,
        book_imbalance,
        walls,
        slippage,
        measures,
        coverage,
        caveat: DEPTH_CAVEAT.into(),
    }
}

const DEPTH_CAVEAT: &str = "One snapshot, taken now. It shows resting size that is displayed; it cannot show size that is pulled as price approaches, which is what most large visible levels do. \
A 'wall' is therefore evidence about the current book and not about where price will stop. Hidden and iceberg orders are invisible here by construction, and the slippage estimates assume the book does not move while the order fills, which for anything above the smallest size it will.";

fn depth_bands(snapshot: &DepthSnapshot, mid: Option<f64>) -> Vec<DepthBand> {
    let Some(mid) = mid.filter(|value| *value > 0.0) else { return Vec::new() };
    let edges = [5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0];
    edges
        .into_iter()
        .map(|to_bps| {
            let limit = mid * to_bps / 10_000.0;
            DepthBand {
                to_bps,
                bid_notional: snapshot
                    .bids
                    .iter()
                    .filter(|level| mid - level.price <= limit)
                    .map(|level| level.price * level.quantity)
                    .sum(),
                ask_notional: snapshot
                    .asks
                    .iter()
                    .filter(|level| level.price - mid <= limit)
                    .map(|level| level.price * level.quantity)
                    .sum(),
            }
        })
        .collect()
}

fn find_walls(snapshot: &DepthSnapshot, mid: Option<f64>) -> Vec<DepthWall> {
    let Some(mid) = mid.filter(|value| *value > 0.0) else { return Vec::new() };
    let mut sizes: Vec<f64> = snapshot
        .bids
        .iter()
        .chain(snapshot.asks.iter())
        .map(|level| level.price * level.quantity)
        .filter(|value| *value > 0.0)
        .collect();
    if sizes.len() < 10 {
        return Vec::new();
    }
    sizes.sort_by(f64::total_cmp);
    let median = percentile(&sizes, 50.0);
    if median <= 0.0 {
        return Vec::new();
    }

    let mut walls: Vec<DepthWall> = snapshot
        .bids
        .iter()
        .map(|level| (level, "bid"))
        .chain(snapshot.asks.iter().map(|level| (level, "ask")))
        .filter_map(|(level, side)| {
            let notional = level.price * level.quantity;
            let times = notional / median;
            (times >= 8.0).then_some(DepthWall {
                price: level.price,
                side: side.to_string(),
                notional,
                times_median: times,
                distance_bps: (level.price - mid).abs() / mid * 10_000.0,
            })
        })
        .collect();
    walls.sort_by(|left, right| right.times_median.total_cmp(&left.times_median));
    walls.truncate(10);
    walls
}

/// Walk the book to estimate the average fill price for a given notional.
fn estimate_slippage(snapshot: &DepthSnapshot, notional_usd: f64) -> SlippageEstimate {
    let Some(mid) = snapshot.mid().filter(|value| *value > 0.0) else {
        return SlippageEstimate {
            notional_usd,
            buy_slippage_bps: None,
            sell_slippage_bps: None,
            exceeds_book: true,
        };
    };

    let walk = |levels: &[sources::BookLevel]| -> Option<f64> {
        let mut remaining = notional_usd;
        let mut spent = 0.0;
        let mut acquired = 0.0;
        for level in levels {
            let available = level.price * level.quantity;
            let take = available.min(remaining);
            spent += take;
            acquired += take / level.price;
            remaining -= take;
            if remaining <= 0.0 {
                break;
            }
        }
        // The book did not hold the order. Returning a price computed from a
        // partial walk would understate the cost, so this returns nothing and
        // the caller reports `exceeds_book`.
        if remaining > 0.0 || acquired <= 0.0 {
            return None;
        }
        Some(spent / acquired)
    };

    let buy_price = walk(&snapshot.asks);
    let sell_price = walk(&snapshot.bids);
    SlippageEstimate {
        notional_usd,
        buy_slippage_bps: buy_price.map(|price| (price / mid - 1.0) * 10_000.0),
        sell_slippage_bps: sell_price.map(|price| (1.0 - price / mid) * 10_000.0),
        exceeds_book: buy_price.is_none() || sell_price.is_none(),
    }
}

// ---------------------------------------------------------------------------
// Screener
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderflowScreenerRow {
    pub symbol: String,
    pub last_price: f64,
    pub change_pct_24h: f64,
    pub quote_volume_24h: f64,
    pub spread_bps: Option<f64>,
    pub book_imbalance: Option<f64>,
    pub net_taker_notional: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub unavailable_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OrderflowScreener {
    pub venue: String,
    pub generated_at_ms: i64,
    pub rows: Vec<OrderflowScreenerRow>,
    pub sorted_by: String,
    pub coverage: Coverage,
    pub caveat: String,
}

/// Rank symbols by live order-flow characteristics.
///
/// Bounded hard at 25 symbols: each row is two upstream calls, and a screener
/// over the whole board would be several hundred requests per refresh, which
/// is how a deployment earns a rate-limit ban.
pub async fn orderflow_screener(symbols: &[String], venue: Venue, sort_by: &str) -> OrderflowScreener {
    use futures::stream::{self, StreamExt};
    const MAX_ROWS: usize = 25;

    let mut coverage = Coverage::default();
    let tickers = sources::all_tickers(venue).await.unwrap_or_default();
    if !tickers.is_empty() {
        coverage.venues_ok.push(venue.as_str().to_string());
    }

    let rows: Vec<OrderflowScreenerRow> = stream::iter(symbols.iter().take(MAX_ROWS).cloned())
        .map(|symbol| {
            let tickers = tickers.clone();
            async move {
                let venue_symbol = venue.symbol_for(&symbol);
                let ticker = tickers.iter().find(|ticker| ticker.symbol == venue_symbol);
                let depth = sources::depth(venue, &symbol, 50).await;
                let trades = sources::recent_trades(venue, &symbol, 500).await;
                let (spread, imbalance) = match &depth {
                    Ok(snapshot) => {
                        let bid: f64 = snapshot.bids.iter().map(|level| level.price * level.quantity).sum();
                        let ask: f64 = snapshot.asks.iter().map(|level| level.price * level.quantity).sum();
                        (
                            snapshot.spread_bps(),
                            (bid + ask > 0.0).then(|| bid / (bid + ask)),
                        )
                    }
                    Err(_) => (None, None),
                };
                let net = trades
                    .as_ref()
                    .ok()
                    .map(|trades| trades.iter().map(|trade| trade.signed_notional()).sum::<f64>());
                OrderflowScreenerRow {
                    symbol,
                    last_price: ticker.map(|ticker| ticker.last_price).unwrap_or(0.0),
                    change_pct_24h: ticker.map(|ticker| ticker.change_pct_24h).unwrap_or(0.0),
                    quote_volume_24h: ticker.map(|ticker| ticker.quote_volume_24h).unwrap_or(0.0),
                    spread_bps: spread,
                    book_imbalance: imbalance,
                    net_taker_notional: net,
                    unavailable_reason: depth.err().or_else(|| trades.err()),
                }
            }
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut rows = rows;
    let sorted_by = match sort_by {
        "spread" => {
            rows.sort_by(|left, right| {
                left.spread_bps.unwrap_or(f64::MAX).total_cmp(&right.spread_bps.unwrap_or(f64::MAX))
            });
            "spread_bps ascending"
        }
        "imbalance" => {
            rows.sort_by(|left, right| {
                right.book_imbalance.unwrap_or(0.0).total_cmp(&left.book_imbalance.unwrap_or(0.0))
            });
            "book_imbalance descending"
        }
        "taker_flow" => {
            rows.sort_by(|left, right| {
                right.net_taker_notional.unwrap_or(0.0).total_cmp(&left.net_taker_notional.unwrap_or(0.0))
            });
            "net_taker_notional descending"
        }
        _ => {
            rows.sort_by(|left, right| right.quote_volume_24h.total_cmp(&left.quote_volume_24h));
            "quote_volume_24h descending"
        }
    };

    for row in rows.iter().filter(|row| row.unavailable_reason.is_some()) {
        coverage.symbols_missing.push(row.symbol.clone());
    }
    coverage.summarise();

    OrderflowScreener {
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        rows,
        sorted_by: sorted_by.to_string(),
        coverage,
        caveat: "Each row is one book snapshot and a few hundred prints. Ranking on those is ranking on a moment, and the ordering will differ on the next refresh. \
Capped at 25 symbols per call because each row costs two upstream requests.".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::sources::BookLevel;

    fn trade(time_ms: i64, price: f64, quantity: f64, buyer_is_maker: bool) -> Trade {
        Trade { time_ms, price, quantity, buyer_is_maker }
    }

    #[test]
    fn cvd_signs_by_aggressor_and_accumulates() {
        let trades = vec![
            trade(0, 100.0, 1.0, false),   // taker buy, +100
            trade(1_000, 100.0, 2.0, true),  // taker sell, -200
            trade(61_000, 100.0, 1.0, false), // next bucket, +100
        ];
        let points = bucket_trades(&trades, 60);
        assert_eq!(points.len(), 2);
        assert!((points[0].delta + 100.0).abs() < 1e-9, "{:?}", points[0]);
        assert!((points[0].cumulative + 100.0).abs() < 1e-9);
        assert!((points[1].cumulative - 0.0).abs() < 1e-9, "{:?}", points[1]);
    }

    #[test]
    fn an_empty_tape_produces_no_points_rather_than_a_zero_point() {
        assert!(bucket_trades(&[], 60).is_empty());
    }

    /// Walking a book that cannot absorb the order must not report a price.
    /// Averaging a partial walk understates the cost of the trade, which is
    /// the single most dangerous way for a slippage estimate to be wrong.
    #[test]
    fn slippage_refuses_to_price_an_order_the_book_cannot_fill() {
        let snapshot = DepthSnapshot {
            time_ms: 0,
            bids: vec![BookLevel { price: 99.0, quantity: 1.0 }],
            asks: vec![BookLevel { price: 101.0, quantity: 1.0 }],
        };
        let small = estimate_slippage(&snapshot, 50.0);
        assert!(small.buy_slippage_bps.is_some());
        assert!(!small.exceeds_book);

        let huge = estimate_slippage(&snapshot, 1_000_000.0);
        assert!(huge.buy_slippage_bps.is_none());
        assert!(huge.exceeds_book);
    }

    #[test]
    fn slippage_grows_as_the_order_eats_further_into_the_book() {
        let snapshot = DepthSnapshot {
            time_ms: 0,
            bids: vec![
                BookLevel { price: 99.0, quantity: 10.0 },
                BookLevel { price: 98.0, quantity: 100.0 },
            ],
            asks: vec![
                BookLevel { price: 101.0, quantity: 10.0 },
                BookLevel { price: 105.0, quantity: 100.0 },
            ],
        };
        let small = estimate_slippage(&snapshot, 500.0).buy_slippage_bps.expect("small");
        let large = estimate_slippage(&snapshot, 5_000.0).buy_slippage_bps.expect("large");
        assert!(large > small, "small {small} large {large}");
    }

    #[test]
    fn depth_bands_are_cumulative_outward_from_mid() {
        let snapshot = DepthSnapshot {
            time_ms: 0,
            bids: vec![
                BookLevel { price: 99.99, quantity: 1.0 },
                BookLevel { price: 99.0, quantity: 1.0 },
            ],
            asks: vec![
                BookLevel { price: 100.01, quantity: 1.0 },
                BookLevel { price: 101.0, quantity: 1.0 },
            ],
        };
        let bands = depth_bands(&snapshot, snapshot.mid());
        assert!(bands.len() > 2);
        for pair in bands.windows(2) {
            assert!(pair[1].bid_notional >= pair[0].bid_notional);
            assert!(pair[1].ask_notional >= pair[0].ask_notional);
        }
    }

    #[test]
    fn a_wall_needs_to_stand_out_from_its_neighbours() {
        let mut bids: Vec<BookLevel> = (0..20)
            .map(|index| BookLevel { price: 100.0 - index as f64 * 0.1, quantity: 1.0 })
            .collect();
        let asks: Vec<BookLevel> = (0..20)
            .map(|index| BookLevel { price: 100.1 + index as f64 * 0.1, quantity: 1.0 })
            .collect();
        let snapshot = DepthSnapshot { time_ms: 0, bids: bids.clone(), asks: asks.clone() };
        assert!(find_walls(&snapshot, snapshot.mid()).is_empty(), "a flat book has no walls");

        bids[5].quantity = 50.0;
        let snapshot = DepthSnapshot { time_ms: 0, bids, asks };
        let walls = find_walls(&snapshot, snapshot.mid());
        assert_eq!(walls.len(), 1);
        assert_eq!(walls[0].side, "bid");
        assert!(walls[0].times_median >= 8.0);
    }
}
