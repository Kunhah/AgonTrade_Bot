//! Market scanner / screener API.
//!
//! HTTP + I/O wrapper around the pure `trading::scanner` engine. This layer:
//!   * bounds the universe by the caller's tier (Cryptohopper's "scanning power
//!     of N bots" lever, expressed as how many symbols one scan may cover),
//!   * fetches klines for that universe concurrently through the public-data
//!     broker path,
//!   * hands each symbol to the pure evaluator, ranks, truncates, and
//!   * attaches the honesty caveat every screener output needs.
//!
//! Tiering is by universe SIZE, not by feature access: everyone can screen, but
//! a bigger plan screens a wider market in one call. That mirrors how the
//! competitors meter it and keeps the free tier genuinely useful.

use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use futures::stream::{FuturesUnordered, StreamExt};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use crate::api::AppState;
use crate::brokers::{factory::BrokerConfig, parse_broker_type, BrokerFactory};
use crate::security::auth::{UserInfo, UserTier};
use crate::trading::scanner::{
    detect_setups, evaluate_symbol, rank_rows, ScanFilter, ScanMetric, ScanRow, SetupDetection,
    MIN_BARS,
};

/// The scannable universe. Kept broad and liquid on purpose — a screener is
/// only as good as the markets it can see, but every symbol added here is a
/// kline fetch on every scan, so this is capped rather than "all pairs".
const SCAN_UNIVERSE: &[&str] = &[
    "BTCUSDT",
    "ETHUSDT",
    "SOLUSDT",
    "BNBUSDT",
    "XRPUSDT",
    "ADAUSDT",
    "DOGEUSDT",
    "AVAXUSDT",
    "DOTUSDT",
    "MATICUSDT",
    "LINKUSDT",
    "LTCUSDT",
    "BCHUSDT",
    "ATOMUSDT",
    "UNIUSDT",
    "ETCUSDT",
    "XLMUSDT",
    "NEARUSDT",
    "APTUSDT",
    "FILUSDT",
    "ARBUSDT",
    "OPUSDT",
    "INJUSDT",
    "SUIUSDT",
    "TIAUSDT",
    "SEIUSDT",
    "RUNEUSDT",
    "AAVEUSDT",
    "GALAUSDT",
    "SANDUSDT",
    "AXSUSDT",
    "FTMUSDT",
    "ALGOUSDT",
    "EGLDUSDT",
    "FLOWUSDT",
    "CHZUSDT",
    "MANAUSDT",
    "GRTUSDT",
    "SNXUSDT",
    "CRVUSDT",
];

/// Concurrent kline fetches. Above this we would hammer the upstream exchange
/// hard enough to get rate-limited (which fails the whole scan), so this is a
/// politeness bound, not a performance ceiling.
const FETCH_CONCURRENCY: usize = 8;

/// How many bars to pull per symbol. Enough for the longest default lookback
/// with headroom, capped so one scan is not a data-transfer event.
const KLINE_FETCH_LIMIT: u32 = 300;

/// Per-tier universe budget. Starter sees the majors; paid tiers see
/// progressively more of the market in a single scan.
fn universe_limit_for_tier(tier: &UserTier) -> usize {
    match tier {
        UserTier::Free => 10,
        UserTier::Basic => 20,
        UserTier::Pro => 30,
        UserTier::Advanced | UserTier::VIP | UserTier::Fund | UserTier::Enterprise => {
            SCAN_UNIVERSE.len()
        }
    }
}

/// Max rows a caller may ask to see back. Independent of the universe budget —
/// a wide scan can still return a short leaderboard.
const MAX_RESULT_LIMIT: usize = 100;

#[derive(Debug, Deserialize)]
pub struct ScanRequest {
    /// Screening criteria. At least one is required — an unfiltered scan is a
    /// market-data dump, not a screen, and would return the whole universe.
    pub filters: Vec<ScanFilter>,
    /// Timeframe for every symbol. Defaults to `1h`.
    #[serde(default)]
    pub timeframe: Option<String>,
    /// Extra metrics to report (and allow sorting on) without filtering by them.
    #[serde(default)]
    pub extra_metrics: Vec<ScanMetric>,
    /// Metric key to rank by. Defaults to the first filter's metric.
    #[serde(default)]
    pub sort_by: Option<String>,
    /// Descending by default — a screener leads with the strongest hit.
    #[serde(default = "default_descending")]
    pub descending: bool,
    /// Cap on returned rows.
    #[serde(default)]
    pub limit: Option<usize>,
    /// Restrict the scan to these symbols (still clamped to the tier budget and
    /// intersected with the supported universe). Absent = the whole budgeted
    /// universe.
    #[serde(default)]
    pub symbols: Option<Vec<String>>,
}

fn default_descending() -> bool {
    true
}

#[derive(Debug, Serialize)]
pub struct ScanResponse {
    pub success: bool,
    pub timeframe: String,
    pub sort_by: String,
    pub descending: bool,
    /// Symbols actually evaluated (post tier-clamp and universe intersection).
    pub universe_scanned: usize,
    /// Symbols that returned data. Lower than `universe_scanned` when some
    /// symbols lacked enough history for the requested metrics.
    pub symbols_with_data: usize,
    pub matches: usize,
    pub results: Vec<ScanRow>,
    /// Symbols we could not fetch this cycle, so a partial scan is never
    /// silently presented as complete.
    pub skipped_symbols: Vec<String>,
    /// The honesty caveat. A scan is a shortlist, not a signal.
    pub disclaimer: String,
}

const SCAN_DISCLAIMER: &str =
    "A scan is a shortlist of markets matching your criteria right now — \
not a signal, a recommendation, or a validated edge. Screening on an indicator selects for \
in-sample coincidences; confirm anything you find with a walk-forward backtest before trading it.";

const SETUP_SCAN_DISCLAIMER: &str = "Setup detections describe a deterministic condition in current OHLCV data — not a signal, recommendation, probability of profit, or validated edge. Validate the rule on unseen data and include fees, slippage, and liquidity before trading.";

/// A deliberately small first setup-scanner contract. More setup families can
/// share this response shape without changing the dashboard integration.
#[derive(Debug, Deserialize)]
pub struct SetupScanRequest {
    #[serde(default)]
    pub timeframe: Option<String>,
    #[serde(default)]
    pub symbols: Option<Vec<String>>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Serialize)]
pub struct SetupScanRow {
    pub symbol: String,
    pub setup: SetupDetection,
    pub bars_used: usize,
}

#[derive(Debug, Serialize)]
pub struct SetupScanResponse {
    pub success: bool,
    pub timeframe: String,
    pub universe_scanned: usize,
    pub symbols_with_data: usize,
    pub matches: usize,
    pub results: Vec<SetupScanRow>,
    pub skipped_symbols: Vec<String>,
    pub disclaimer: String,
}

/// Scan the tier-budgeted universe for explainable, deterministic setups.
/// This first endpoint intentionally exposes one carefully specified setup
/// rather than an uncalibrated collection of classic chart-pattern labels.
pub async fn scan_setups(
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<SetupScanRequest>,
) -> Result<Json<SetupScanResponse>, Response> {
    let timeframe = request
        .timeframe
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("1h")
        .to_string();
    let universe = resolve_universe(&user.tier, request.symbols.as_deref());
    if universe.is_empty() {
        return Err(bad_request(
            "None of the requested symbols are in the supported scan universe.",
        ));
    }
    let broker_type =
        parse_broker_type("binance_spot").ok_or_else(|| internal("scanner broker unavailable"))?;

    let mut pending = FuturesUnordered::new();
    let mut queue = universe.iter().cloned();
    for _ in 0..FETCH_CONCURRENCY {
        if let Some(symbol) = queue.next() {
            pending.push(fetch_klines(broker_type, symbol, timeframe.clone()));
        }
    }

    let mut rows = Vec::new();
    let mut symbols_with_data = 0usize;
    let mut skipped_symbols = Vec::new();
    while let Some((symbol, result)) = pending.next().await {
        if let Some(next) = queue.next() {
            pending.push(fetch_klines(broker_type, next, timeframe.clone()));
        }
        match result {
            Some(klines) if klines.len() >= MIN_BARS => {
                symbols_with_data += 1;
                for setup in detect_setups(&klines) {
                    rows.push(SetupScanRow {
                        symbol: symbol.clone(),
                        setup,
                        bars_used: klines.len(),
                    });
                }
            }
            Some(_) => {}
            None => skipped_symbols.push(symbol),
        }
    }

    rows.sort_by(|left, right| {
        right
            .setup
            .score
            .partial_cmp(&left.setup.score)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then_with(|| left.symbol.cmp(&right.symbol))
    });
    let matches = rows.len();
    rows.truncate(request.limit.unwrap_or(50).clamp(1, MAX_RESULT_LIMIT));
    skipped_symbols.sort();

    Ok(Json(SetupScanResponse {
        success: true,
        timeframe,
        universe_scanned: universe.len(),
        symbols_with_data,
        matches,
        results: rows,
        skipped_symbols,
        disclaimer: SETUP_SCAN_DISCLAIMER.to_string(),
    }))
}

pub async fn scan_markets(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<ScanRequest>,
) -> Result<Json<ScanResponse>, Response> {
    if request.filters.is_empty() {
        return Err(bad_request(
            "Provide at least one filter — an unfiltered scan would return the entire universe.",
        ));
    }
    // Cheap to spam, so bound the request shape before doing any work.
    if request.filters.len() > 12 {
        return Err(bad_request("A scan may use at most 12 filters."));
    }
    if request.extra_metrics.len() > 12 {
        return Err(bad_request("A scan may report at most 12 extra metrics."));
    }
    for filter in &request.filters {
        filter.validate().map_err(|reason| bad_request(&reason))?;
    }
    for metric in &request.extra_metrics {
        metric.validate().map_err(|reason| bad_request(&reason))?;
    }

    let timeframe = request
        .timeframe
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .unwrap_or("1h")
        .to_string();

    // The sort key must be a metric the scan actually computes, otherwise every
    // row would be "missing the key" and the ranking would be meaningless. When
    // unspecified we rank by the first filter's metric.
    let sort_by = request
        .sort_by
        .clone()
        .unwrap_or_else(|| request.filters[0].metric.key());
    let computed_keys: Vec<String> = request
        .filters
        .iter()
        .map(|f| f.metric.key())
        .chain(request.extra_metrics.iter().map(|m| m.key()))
        .collect();
    if !computed_keys.contains(&sort_by) {
        return Err(bad_request(&format!(
            "sort_by '{sort_by}' is not one of this scan's metrics: {}",
            computed_keys.join(", ")
        )));
    }

    let universe = resolve_universe(&user.tier, request.symbols.as_deref());
    if universe.is_empty() {
        return Err(bad_request(
            "None of the requested symbols are in the supported scan universe.",
        ));
    }

    let broker_type =
        parse_broker_type("binance_spot").ok_or_else(|| internal("scanner broker unavailable"))?;

    // Fetch klines concurrently, but bounded — see FETCH_CONCURRENCY.
    let mut pending = FuturesUnordered::new();
    let mut queue = universe.iter().cloned();
    for _ in 0..FETCH_CONCURRENCY {
        if let Some(symbol) = queue.next() {
            pending.push(fetch_klines(broker_type, symbol, timeframe.clone()));
        }
    }

    let filters = &request.filters;
    let extras = &request.extra_metrics;
    let mut rows: Vec<ScanRow> = Vec::new();
    let mut symbols_with_data = 0usize;
    let mut skipped_symbols: Vec<String> = Vec::new();

    while let Some((symbol, result)) = pending.next().await {
        if let Some(next) = queue.next() {
            pending.push(fetch_klines(broker_type, next, timeframe.clone()));
        }
        match result {
            Some(klines) if klines.len() >= MIN_BARS => {
                symbols_with_data += 1;
                if let Some(row) = evaluate_symbol(&symbol, &klines, filters, extras) {
                    rows.push(row);
                }
            }
            // Distinguish "fetched but too little history" from "could not
            // fetch". Only the latter is a scan gap worth reporting.
            Some(_) => {}
            None => skipped_symbols.push(symbol),
        }
    }

    let matches = rows.len();
    rank_rows(&mut rows, &sort_by, request.descending);

    let limit = request.limit.unwrap_or(50).clamp(1, MAX_RESULT_LIMIT);
    rows.truncate(limit);

    skipped_symbols.sort();

    Ok(Json(ScanResponse {
        success: true,
        timeframe,
        sort_by,
        descending: request.descending,
        universe_scanned: universe.len(),
        symbols_with_data,
        matches,
        results: rows,
        skipped_symbols,
        disclaimer: SCAN_DISCLAIMER.to_string(),
    }))
}

/// Advertise the scannable universe and the caller's budget so a client can
/// build the screener UI without guessing.
pub async fn get_scan_universe(Extension(user): Extension<UserInfo>) -> Json<Value> {
    let limit = universe_limit_for_tier(&user.tier);
    let visible: Vec<&str> = SCAN_UNIVERSE.iter().take(limit).copied().collect();
    Json(json!({
        "success": true,
        "tier_universe_limit": limit,
        "total_universe": SCAN_UNIVERSE.len(),
        "symbols": visible,
        "available_metrics": available_metrics(),
        "disclaimer": SCAN_DISCLAIMER,
    }))
}

/// The metric vocabulary, so the frontend renders the builder from the server
/// rather than duplicating this list.
fn available_metrics() -> Value {
    json!([
        { "metric": "price", "params": [], "description": "Latest close price" },
        { "metric": "change_pct", "params": ["period"], "description": "Percent change over N bars" },
        { "metric": "rsi", "params": ["period"], "description": "Wilder RSI" },
        { "metric": "volume_ratio", "params": ["period"], "description": "Latest volume vs N-bar average" },
        { "metric": "atr_pct", "params": ["period"], "description": "ATR as a percent of price (volatility)" },
        { "metric": "adx", "params": ["period"], "description": "Trend strength (not direction)" },
        { "metric": "sma_distance_pct", "params": ["period"], "description": "Signed percent distance from SMA" },
        { "metric": "ema_distance_pct", "params": ["period"], "description": "Signed percent distance from EMA" },
        { "metric": "bollinger_position", "params": ["period"], "description": "Position in the Bollinger channel, 0=lower 100=upper" },
        { "metric": "macd_histogram_pct", "params": ["fast", "slow", "signal"], "description": "MACD histogram as a percent of price" },
        { "metric": "range_position_pct", "params": ["period"], "description": "Position in the N-bar high/low range, 0=low 100=high" },
    ])
}

/// Clamp the request's symbol list (or the default universe) to the tier
/// budget, preserving the canonical universe order so the budget always keeps
/// the most-liquid names.
fn resolve_universe(tier: &UserTier, requested: Option<&[String]>) -> Vec<String> {
    let budget = universe_limit_for_tier(tier);
    match requested {
        Some(symbols) => {
            let wanted: std::collections::HashSet<String> =
                symbols.iter().map(|s| canonical(s)).collect();
            SCAN_UNIVERSE
                .iter()
                .filter(|candidate| wanted.contains(&canonical(candidate)))
                .take(budget)
                .map(|s| s.to_string())
                .collect()
        }
        None => SCAN_UNIVERSE
            .iter()
            .take(budget)
            .map(|s| s.to_string())
            .collect(),
    }
}

fn canonical(symbol: &str) -> String {
    symbol
        .chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(|ch| ch.to_uppercase())
        .collect()
}

/// Fetch klines for one symbol via the keyless public-data broker path (the
/// same `"public_data"` credential the backtester uses). Returns the symbol
/// alongside the result so the concurrent driver can attribute it.
async fn fetch_klines(
    broker_type: crate::brokers::BrokerType,
    symbol: String,
    timeframe: String,
) -> (String, Option<Vec<crate::brokers::traits::Kline>>) {
    let broker = match BrokerFactory::create_broker(BrokerConfig {
        broker_type,
        api_key: "public_data".to_string(),
        secret_key: "public_data".to_string(),
        passphrase: Some("public_data".to_string()),
        is_testnet: false,
        gmx_chain_id: None,
        onchain: None,
    }) {
        Ok(broker) => broker,
        Err(err) => {
            tracing::warn!(%symbol, error = %err, "scanner broker init failed");
            return (symbol, None);
        }
    };

    match broker
        .get_klines(&symbol, &timeframe, Some(KLINE_FETCH_LIMIT))
        .await
    {
        Ok(klines) => (symbol, Some(klines)),
        Err(err) => {
            tracing::warn!(%symbol, %timeframe, error = %err, "scanner kline fetch failed");
            (symbol, None)
        }
    }
}

fn bad_request(message: &str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

fn internal(message: &str) -> Response {
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({ "success": false, "error": message })),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn universe_budget_grows_with_tier() {
        assert!(universe_limit_for_tier(&UserTier::Free) < universe_limit_for_tier(&UserTier::Pro));
        assert!(
            universe_limit_for_tier(&UserTier::Pro) <= universe_limit_for_tier(&UserTier::Advanced)
        );
        assert_eq!(
            universe_limit_for_tier(&UserTier::Advanced),
            SCAN_UNIVERSE.len(),
            "advanced+ scans the full universe"
        );
    }

    #[test]
    fn free_tier_universe_is_the_majors() {
        let universe = resolve_universe(&UserTier::Free, None);
        assert_eq!(universe.len(), universe_limit_for_tier(&UserTier::Free));
        assert_eq!(universe[0], "BTCUSDT");
    }

    #[test]
    fn requested_symbols_are_clamped_to_the_tier_budget() {
        // A free user asking for 40 symbols still only gets their budget.
        let all: Vec<String> = SCAN_UNIVERSE.iter().map(|s| s.to_string()).collect();
        let universe = resolve_universe(&UserTier::Free, Some(&all));
        assert_eq!(universe.len(), universe_limit_for_tier(&UserTier::Free));
    }

    #[test]
    fn requested_symbols_intersect_the_supported_universe() {
        let requested = vec!["BTCUSDT".to_string(), "NOTAREALCOINUSDT".to_string()];
        let universe = resolve_universe(&UserTier::Pro, Some(&requested));
        assert_eq!(universe, vec!["BTCUSDT".to_string()]);
    }

    #[test]
    fn requested_symbols_match_regardless_of_separators() {
        let requested = vec!["btc/usdt".to_string(), "eth-usdt".to_string()];
        let universe = resolve_universe(&UserTier::Pro, Some(&requested));
        assert_eq!(universe, vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]);
    }

    #[test]
    fn unsupported_only_request_yields_empty_universe() {
        let requested = vec!["FAKEUSDT".to_string()];
        assert!(resolve_universe(&UserTier::Pro, Some(&requested)).is_empty());
    }

    #[test]
    fn universe_symbols_are_unique() {
        let set: std::collections::HashSet<_> = SCAN_UNIVERSE.iter().collect();
        assert_eq!(set.len(), SCAN_UNIVERSE.len(), "no duplicate symbols");
    }
}
