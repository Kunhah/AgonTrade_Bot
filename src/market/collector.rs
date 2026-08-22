//! Reader for the deployment's own recorded market history.
//!
//! `bin/live_collector` captures the two series that cannot be bought back
//! later — open interest and liquidations — into append-only CSVs under one
//! data directory. This module is the single place that knows that layout and
//! the semantics of the rows in it.
//!
//! # The rule that must not drift
//!
//! Binance's force-order feed reports the side of the *order the engine sent*,
//! not the side of the position that died. A `SELL` force-order is the
//! forced sale of somebody's **long**; a `BUY` is a short being bought back.
//! Getting that backwards inverts every liquidation reading downstream while
//! producing entirely plausible-looking charts, which is why the mapping lives
//! in one function ([`LiquidationEvent::liquidated_side`]) with a test, rather
//! than as a `match` repeated at each call site.
//!
//! Coverage begins when the collector started. There is no backfill for
//! liquidations — the data is unobtainable after the fact — so every consumer
//! must report the window it actually has rather than implying history it
//! does not.

use std::fs;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

/// Never read an unbounded append-only file into memory inside a request.
pub const MAX_TAIL_BYTES: u64 = 8 * 1024 * 1024;

/// Where the collector writes. Same resolution order as
/// `api::market_intelligence`, which reads the same files.
pub fn data_dir() -> PathBuf {
    std::env::var("MARKET_INTELLIGENCE_DATA_DIR")
        .or_else(|_| std::env::var("EPOCHALQUANT_MARKET_DATA_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/app/past_data"))
}

pub fn liquidation_path(data_dir: &Path, symbol: &str) -> PathBuf {
    data_dir.join(symbol).join("liquidations").join(format!("{symbol}-liq.csv"))
}

pub fn open_interest_path(data_dir: &Path, symbol: &str) -> PathBuf {
    data_dir.join(symbol).join("open_interest").join(format!("{symbol}-oi-live.csv"))
}

/// One force-order as the collector recorded it.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize)]
pub struct LiquidationEvent {
    pub time_ms: i64,
    /// The side of the *order*, exactly as the venue reported it.
    pub order_side: OrderSide,
    pub price: f64,
    pub quantity: f64,
    pub notional: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderSide {
    Buy,
    Sell,
}

/// The side of the position that was closed out.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiquidatedSide {
    Long,
    Short,
}

impl LiquidationEvent {
    /// A forced SELL closes a long; a forced BUY closes a short.
    pub fn liquidated_side(&self) -> LiquidatedSide {
        match self.order_side {
            OrderSide::Sell => LiquidatedSide::Long,
            OrderSide::Buy => LiquidatedSide::Short,
        }
    }
}

/// What a read of the collector's files actually returned.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CollectorRead<T> {
    pub rows: Vec<T>,
    /// True when the file existed but older rows were deliberately skipped to
    /// bound the read.
    pub truncated: bool,
    /// True when there is no file at all for this symbol — the collector has
    /// never run for it here.
    pub no_data: bool,
    /// Oldest and newest timestamps actually present in `rows`.
    pub first_time_ms: Option<i64>,
    pub last_time_ms: Option<i64>,
}

impl<T> CollectorRead<T> {
    fn absent() -> Self {
        CollectorRead { rows: Vec::new(), truncated: false, no_data: true, first_time_ms: None, last_time_ms: None }
    }
}

/// Read liquidation events at or after `since_ms`.
pub fn read_liquidations(data_dir: &Path, symbol: &str, since_ms: i64) -> CollectorRead<LiquidationEvent> {
    let path = liquidation_path(data_dir, symbol);
    let Some((contents, starts_mid_file)) = read_tail(&path, MAX_TAIL_BYTES) else {
        return CollectorRead::absent();
    };
    let rows = parse_liquidations(&contents, starts_mid_file, since_ms);
    let first_time_ms = rows.first().map(|event| event.time_ms);
    let last_time_ms = rows.last().map(|event| event.time_ms);
    CollectorRead { rows, truncated: starts_mid_file, no_data: false, first_time_ms, last_time_ms }
}

/// Parse liquidation rows out of a CSV body.
///
/// Split from the IO so the row semantics can be tested without a filesystem —
/// which matters here more than usual, because the side mapping is the thing
/// most likely to be got wrong and least likely to look wrong.
pub fn parse_liquidations(contents: &str, starts_mid_file: bool, since_ms: i64) -> Vec<LiquidationEvent> {
    let mut lines = contents.lines();
    if !starts_mid_file {
        // A complete file opens with the CSV header; a tail has already had
        // its partial first row discarded by `read_tail`.
        let _ = lines.next();
    }
    let mut events: Vec<LiquidationEvent> = Vec::new();
    for line in lines {
        let mut fields = line.split(',');
        let Some(time_ms) = fields.next().and_then(|value| value.trim().parse::<i64>().ok()) else {
            continue;
        };
        let Some(order_side) = fields.next().and_then(|value| match value.trim() {
            "SELL" | "sell" | "Sell" => Some(OrderSide::Sell),
            "BUY" | "buy" | "Buy" => Some(OrderSide::Buy),
            _ => None,
        }) else {
            continue;
        };
        let price = fields.next().and_then(|value| value.trim().parse::<f64>().ok()).unwrap_or(0.0);
        let quantity = fields.next().and_then(|value| value.trim().parse::<f64>().ok()).unwrap_or(0.0);
        let Some(notional) = fields
            .next()
            .and_then(|value| value.trim().parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value >= 0.0)
        else {
            continue;
        };
        if time_ms < since_ms {
            continue;
        }
        events.push(LiquidationEvent { time_ms, order_side, price, quantity, notional });
    }
    events.sort_by_key(|event| event.time_ms);
    events
}

/// Read recorded open-interest points at or after `since_ms`.
pub fn read_open_interest(data_dir: &Path, symbol: &str, since_ms: i64) -> CollectorRead<(i64, f64)> {
    let path = open_interest_path(data_dir, symbol);
    let Some((contents, starts_mid_file)) = read_tail(&path, MAX_TAIL_BYTES) else {
        return CollectorRead::absent();
    };
    let mut lines = contents.lines();
    if !starts_mid_file {
        let _ = lines.next();
    }
    let mut rows: Vec<(i64, f64)> = lines
        .filter_map(|line| {
            let mut fields = line.split(',');
            let time_ms = fields.next()?.trim().parse::<i64>().ok()?;
            let value = fields.next()?.trim().parse::<f64>().ok()?;
            (value.is_finite() && time_ms >= since_ms).then_some((time_ms, value))
        })
        .collect();
    rows.sort_by_key(|(time_ms, _)| *time_ms);
    // Restarts re-append the same hourly timestamps; de-duplicate on read
    // rather than requiring the writer to be transactional.
    rows.dedup_by_key(|(time_ms, _)| *time_ms);
    let first_time_ms = rows.first().map(|(time_ms, _)| *time_ms);
    let last_time_ms = rows.last().map(|(time_ms, _)| *time_ms);
    CollectorRead { rows, truncated: starts_mid_file, no_data: false, first_time_ms, last_time_ms }
}

/// Read at most `max_bytes` from the end of a file, dropping the partial first
/// line. The boolean says whether anything was dropped from the front.
pub fn read_tail(path: &Path, max_bytes: u64) -> Option<(String, bool)> {
    let mut file = fs::File::open(path).ok()?;
    let length = file.metadata().ok()?.len();
    if length <= max_bytes {
        let mut contents = String::new();
        file.read_to_string(&mut contents).ok()?;
        return Some((contents, false));
    }
    file.seek(SeekFrom::Start(length - max_bytes)).ok()?;
    let mut buffer = Vec::with_capacity(max_bytes as usize);
    file.read_to_end(&mut buffer).ok()?;
    let contents = String::from_utf8_lossy(&buffer).into_owned();
    // The first line is almost certainly cut in half, so drop it.
    let trimmed = match contents.find('\n') {
        Some(index) => contents[index + 1..].to_string(),
        None => String::new(),
    };
    Some((trimmed, true))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BODY: &str = "timeMs,side,price,qty,notional\n\
1700000000000,SELL,42000,0.5,21000\n\
1700000060000,BUY,41900,1.0,41900\n\
1700000120000,SELL,41800,2.0,83600\n";

    /// A forced SELL is a long being closed. Inverting this produces charts
    /// that look right and mean the opposite.
    #[test]
    fn a_forced_sell_is_a_liquidated_long() {
        let events = parse_liquidations(BODY, false, 0);
        assert_eq!(events.len(), 3);
        assert_eq!(events[0].liquidated_side(), LiquidatedSide::Long);
        assert_eq!(events[1].liquidated_side(), LiquidatedSide::Short);
    }

    #[test]
    fn the_header_is_skipped_only_on_a_complete_file() {
        assert_eq!(parse_liquidations(BODY, false, 0).len(), 3);
        // A tail has already lost its partial first line, so skipping another
        // would silently drop a real row.
        let tail = "1700000060000,BUY,41900,1.0,41900\n1700000120000,SELL,41800,2.0,83600\n";
        assert_eq!(parse_liquidations(tail, true, 0).len(), 2);
    }

    #[test]
    fn rows_before_the_window_are_excluded() {
        let events = parse_liquidations(BODY, false, 1_700_000_060_000);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].time_ms, 1_700_000_060_000);
    }

    #[test]
    fn malformed_rows_are_skipped_rather_than_zeroed() {
        let body = "timeMs,side,price,qty,notional\n\
not-a-time,SELL,1,1,1\n\
1700000000000,HOLD,1,1,1\n\
1700000000000,SELL,1,1,not-a-number\n\
1700000000000,SELL,1,1,-5\n\
1700000000000,SELL,1,1,10\n";
        let events = parse_liquidations(body, false, 0);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].notional, 10.0);
    }

    #[test]
    fn a_missing_file_reads_as_no_data_not_as_zero_activity() {
        let read = read_liquidations(Path::new("/nonexistent-path-for-tests"), "BTCUSDT", 0);
        assert!(read.no_data);
        assert!(read.rows.is_empty());
        assert!(!read.truncated);
    }
}
