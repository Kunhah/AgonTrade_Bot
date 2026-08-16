//! Recorded derivatives-market context for the market-intelligence workspace.
//!
//! This deliberately reads only data the platform's collectors have recorded.
//! It never fills a missing series with a vendor estimate: a missing/stale value
//! is returned as such, so callers can distinguish "no activity" from "no data".

use std::{
    env, fs,
    io::{Read, Seek, SeekFrom},
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use axum::{
    Json,
    extract::{Extension, Query},
    http::StatusCode,
};
use serde::{Deserialize, Serialize};

use crate::security::auth::UserInfo;

const DEFAULT_SYMBOLS: &[&str] = &["BTCUSDT", "ETHUSDT", "SOLUSDT"];
const DEFAULT_WINDOW_MINUTES: u64 = 60;
const MAX_WINDOW_MINUTES: u64 = 24 * 60;
const MAX_SYMBOLS: usize = 20;
/// Never load an unbounded append-only liquidation history in a request. This
/// holds many hours of force-order rows in practice; a response marks the
/// window partial if a requested window reaches beyond this tail.
const MAX_LIQUIDATION_TAIL_BYTES: u64 = 4 * 1024 * 1024;

#[derive(Debug, Deserialize)]
pub struct OverviewQuery {
    /// Comma-separated collector symbols. The endpoint only permits safe
    /// exchange symbols, so user input cannot become a filesystem path.
    pub symbols: Option<String>,
    pub window_minutes: Option<u64>,
}

#[derive(Debug, Serialize)]
pub struct OverviewResponse {
    pub success: bool,
    pub source: &'static str,
    pub window_minutes: u64,
    pub generated_at_ms: i64,
    pub symbols: Vec<SymbolOverview>,
    pub disclaimer: &'static str,
}

#[derive(Debug, Serialize)]
pub struct SymbolOverview {
    pub symbol: String,
    pub open_interest: Option<OpenInterestSnapshot>,
    pub funding: Option<FundingSnapshot>,
    pub microstructure: Option<MicrostructureSnapshot>,
    pub liquidations: LiquidationSnapshot,
    /// A concise, machine-readable coverage statement for an honest UI.
    pub coverage: Coverage,
}

#[derive(Debug, Serialize)]
pub struct OpenInterestSnapshot {
    pub value: f64,
    pub observed_at_ms: i64,
    pub change_24h_pct: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct FundingSnapshot {
    pub rate: f64,
    pub rate_bps: f64,
    pub observed_at_ms: i64,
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
    pub window_partial: bool,
}

#[derive(Debug, Serialize)]
pub struct Coverage {
    pub open_interest_available: bool,
    pub liquidations_available: bool,
    pub open_interest_age_seconds: Option<i64>,
    pub liquidation_age_seconds: Option<i64>,
}

const DISCLAIMER: &str = "Recorded market context, not a signal or a recommendation. Open interest and liquidation coverage begins when this deployment's collector started; missing or stale values are not estimates.";

/// Return the current view over collector output. Authentication is intentional:
/// this is a product feature and the underlying raw market history should not be
/// exposed as an unauthenticated scraping endpoint.
pub async fn get_overview(
    Extension(_user): Extension<UserInfo>,
    Query(query): Query<OverviewQuery>,
) -> Result<Json<OverviewResponse>, (StatusCode, Json<serde_json::Value>)> {
    let symbols = parse_symbols(query.symbols.as_deref())?;
    let window_minutes = query
        .window_minutes
        .unwrap_or(DEFAULT_WINDOW_MINUTES)
        .clamp(1, MAX_WINDOW_MINUTES);
    let data_dir = configured_data_dir();
    let now_ms = now_ms();
    let window_start_ms = now_ms.saturating_sub((window_minutes * 60 * 1000) as i64);
    let snapshots = symbols
        .iter()
        .map(|symbol| read_symbol_overview(&data_dir, symbol, window_start_ms, now_ms))
        .collect();

    Ok(Json(OverviewResponse {
        success: true,
        source: "deployment-recorded Binance futures collector data",
        window_minutes,
        generated_at_ms: now_ms,
        symbols: snapshots,
        disclaimer: DISCLAIMER,
    }))
}

fn configured_data_dir() -> PathBuf {
    env::var("MARKET_INTELLIGENCE_DATA_DIR")
        .or_else(|_| env::var("EPOCHALQUANT_MARKET_DATA_DIR"))
        .map(PathBuf::from)
        .unwrap_or_else(|_| PathBuf::from("/app/past_data"))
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

fn read_symbol_overview(
    data_dir: &Path,
    symbol: &str,
    window_start_ms: i64,
    now_ms: i64,
) -> SymbolOverview {
    let oi_path = data_dir
        .join(symbol)
        .join("open_interest")
        .join(format!("{symbol}-oi-live.csv"));
    let funding_path = data_dir
        .join(symbol)
        .join("funding")
        .join(format!("{symbol}-funding.csv"));
    let liquidation_path = data_dir
        .join(symbol)
        .join("liquidations")
        .join(format!("{symbol}-liq.csv"));
    let open_interest = read_open_interest(&oi_path);
    let funding = read_funding(&funding_path);
    let microstructure = read_latest_microstructure(data_dir, symbol);
    let liquidations = read_liquidations(&liquidation_path, window_start_ms);
    let coverage = Coverage {
        open_interest_available: open_interest.is_some(),
        liquidations_available: liquidations.observed_at_ms.is_some(),
        open_interest_age_seconds: open_interest
            .as_ref()
            .map(|row| age_seconds(now_ms, row.observed_at_ms)),
        liquidation_age_seconds: liquidations
            .observed_at_ms
            .map(|time| age_seconds(now_ms, time)),
    };
    SymbolOverview {
        symbol: symbol.to_string(),
        open_interest,
        funding,
        microstructure,
        liquidations,
        coverage,
    }
}

fn read_funding(path: &Path) -> Option<FundingSnapshot> {
    let contents = fs::read_to_string(path).ok()?;
    let (observed_at_ms, rate) = contents.lines().rev().find_map(|line| {
        let mut fields = line.split(',');
        Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
    })?;
    Some(FundingSnapshot { rate, rate_bps: rate * 10_000.0, observed_at_ms })
}

fn read_latest_microstructure(data_dir: &Path, symbol: &str) -> Option<MicrostructureSnapshot> {
    let dir = data_dir.join(symbol).join("microstructure");
    let latest = fs::read_dir(dir).ok()?
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "csv"))
        .max()?;
    let contents = fs::read_to_string(latest).ok()?;
    let row = contents.lines().rev().find(|line| !line.starts_with("minute_ms"))?;
    let values: Vec<&str> = row.split(',').collect();
    if values.len() < 10 { return None; }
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

fn read_open_interest(path: &Path) -> Option<OpenInterestSnapshot> {
    let contents = fs::read_to_string(path).ok()?;
    let points: Vec<(i64, f64)> = contents
        .lines()
        .skip(1)
        .filter_map(|line| {
            let mut fields = line.split(',');
            Some((fields.next()?.parse().ok()?, fields.next()?.parse().ok()?))
        })
        .collect();
    let (observed_at_ms, value) = *points.last()?;
    let day_ago = observed_at_ms.saturating_sub(24 * 60 * 60 * 1000);
    let change_24h_pct = points
        .iter()
        .rev()
        .find(|(time, value)| *time <= day_ago && *value > 0.0)
        .map(|(_, previous)| (value - previous) / previous * 100.0);
    Some(OpenInterestSnapshot {
        value,
        observed_at_ms,
        change_24h_pct,
    })
}

fn read_liquidations(path: &Path, window_start_ms: i64) -> LiquidationSnapshot {
    let mut snapshot = LiquidationSnapshot {
        window_start_ms,
        ..Default::default()
    };
    let Some((contents, starts_mid_file)) = read_file_tail(path, MAX_LIQUIDATION_TAIL_BYTES) else {
        return snapshot;
    };
    let mut lines = contents.lines();
    if !starts_mid_file {
        // The complete file begins with the CSV header; a tail has already
        // discarded its partial first row and begins directly with data.
        let _ = lines.next();
    }
    let mut first_timestamp = None;
    for line in lines {
        let mut fields = line.split(',');
        let Some(time_ms) = fields.next().and_then(|value| value.parse::<i64>().ok()) else {
            continue;
        };
        first_timestamp.get_or_insert(time_ms);
        let Some(side) = fields.next() else {
            continue;
        };
        let _price = fields.next();
        let _quantity = fields.next();
        let Some(notional) = fields
            .next()
            .and_then(|value| value.parse::<f64>().ok())
            .filter(|value| value.is_finite() && *value >= 0.0)
        else {
            continue;
        };
        snapshot.observed_at_ms = Some(
            snapshot
                .observed_at_ms
                .map_or(time_ms, |previous| previous.max(time_ms)),
        );
        if time_ms < window_start_ms {
            continue;
        }
        match side {
            "SELL" => snapshot.long_usd += notional,
            "BUY" => snapshot.short_usd += notional,
            _ => continue,
        }
        snapshot.events += 1;
    }
    snapshot.window_partial = starts_mid_file && first_timestamp.is_some_and(|time| time > window_start_ms);
    snapshot
}

/// Read only the newest complete lines of an append-only CSV. The boolean
/// indicates that old rows were intentionally omitted from the returned tail.
fn read_file_tail(path: &Path, max_bytes: u64) -> Option<(String, bool)> {
    let mut file = fs::File::open(path).ok()?;
    let len = file.metadata().ok()?.len();
    let offset = len.saturating_sub(max_bytes);
    file.seek(SeekFrom::Start(offset)).ok()?;
    let mut bytes = Vec::with_capacity((len - offset) as usize);
    file.read_to_end(&mut bytes).ok()?;
    let mut contents = String::from_utf8_lossy(&bytes).into_owned();
    if offset > 0 {
        // The seek can land in the middle of a CSV row; discard that fragment.
        contents = contents.split_once('\n').map(|(_, rest)| rest.to_string()).unwrap_or_default();
    }
    Some((contents, offset > 0))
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

    #[test]
    fn overview_uses_only_recorded_rows_and_separates_liquidation_sides() {
        let root = std::env::temp_dir().join(format!("eq-market-intelligence-{}", now_ms()));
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
        assert_eq!(overview.open_interest.unwrap().change_24h_pct, Some(25.0));
        assert_eq!(overview.liquidations.long_usd, 20.0);
        assert_eq!(overview.liquidations.short_usd, 30.0);
        assert_eq!(overview.liquidations.events, 2);
        fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn symbol_parser_rejects_paths() {
        assert!(parse_symbols(Some("BTCUSDT,../../etc")).is_err());
        assert_eq!(parse_symbols(Some("BTCUSDT,ETHUSDT")).unwrap().len(), 2);
    }
}
