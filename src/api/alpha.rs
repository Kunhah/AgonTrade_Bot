//! HTTP surface for the market-analytics engine in `crate::market`.
//!
//! Thin by design: every handler validates its query, calls one function in
//! `market::`, and serialises the result. There is no analysis in this file,
//! because a number computed in a handler is a number that cannot be tested
//! without an HTTP stack.
//!
//! # Two conventions every endpoint follows
//!
//! **Coverage travels with the payload.** Each response carries the `coverage`
//! block its computation produced, so a client can render "Bybit did not
//! answer" rather than silently showing a shorter list.
//!
//! **Caveats are part of the data, not the docs.** Every tool returns the
//! specific thing a reader of *that* tool gets wrong, in the response. A
//! caveat that lives only in documentation is a caveat nobody sees.

use axum::{
    extract::Query,
    http::{HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};

use crate::security::auth::internal_admin_access_from_headers;

use crate::market::{
    self, community, derivatives, fear_greed, heatmaps, liquidations, news, orderflow, reports,
    sentiment,
    sources::{Interval, RatioKind, Venue},
    tools, whales, DISCLAIMER,
};

/// Symbols used when a caller names none. The three with the deepest books,
/// which is also the set the deployment's own collector records.
const DEFAULT_SYMBOLS: &[&str] = &["BTCUSDT", "ETHUSDT", "SOLUSDT"];

// ---------------------------------------------------------------------------
// Shared query handling
// ---------------------------------------------------------------------------

#[derive(Debug, Default, Deserialize)]
pub struct MarketQuery {
    /// Comma-separated exchange symbols.
    #[serde(default)]
    pub symbols: Option<String>,
    /// A single symbol, for the per-symbol tools.
    #[serde(default)]
    pub symbol: Option<String>,
    /// `binance`, `bybit`, `okx`, `bitget` or `kucoin`.
    #[serde(default)]
    pub venue: Option<String>,
    /// `1m`, `5m`, `15m`, `1h`, `4h` or `1d`.
    #[serde(default)]
    pub interval: Option<String>,
    /// Indicator period, bar count or history depth, depending on the tool.
    #[serde(default)]
    pub period: Option<usize>,
    #[serde(default)]
    pub bars: Option<usize>,
    #[serde(default)]
    pub limit: Option<usize>,
    #[serde(default)]
    pub days: Option<usize>,
    #[serde(default)]
    pub window_minutes: Option<u64>,
    /// `long` or `short`, for the tools that need a side.
    #[serde(default)]
    pub side: Option<String>,
    /// `global_accounts`, `top_accounts` or `top_positions`.
    #[serde(default)]
    pub ratio: Option<String>,
    #[serde(default)]
    pub sort_by: Option<String>,
    /// Universe size for the board-wide screens.
    #[serde(default)]
    pub universe: Option<usize>,
    /// Shock size for the cascade model, in percent.
    #[serde(default)]
    pub shock_pct: Option<f64>,
    /// Seconds per bucket for the tape-based tools.
    #[serde(default)]
    pub bucket_seconds: Option<u64>,
    /// Percentile cut for the large-print radar.
    #[serde(default)]
    pub percentile: Option<f64>,
}

type Failure = (StatusCode, Json<Value>);

fn bad_request(message: impl Into<String>) -> Failure {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({ "success": false, "error": message.into() })),
    )
}

impl MarketQuery {
    fn symbol(&self) -> Result<String, Failure> {
        let raw = self
            .symbol
            .as_deref()
            .or_else(|| self.symbols.as_deref())
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .unwrap_or(DEFAULT_SYMBOLS[0]);
        market::validate_symbol(raw).map_err(bad_request)
    }

    fn symbols(&self, max: usize) -> Result<Vec<String>, Failure> {
        market::parse_symbols(
            self.symbols.as_deref().or(self.symbol.as_deref()),
            DEFAULT_SYMBOLS,
            max,
        )
        .map_err(bad_request)
    }

    fn venue(&self) -> Result<Venue, Failure> {
        match self
            .venue
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => Venue::parse(value).ok_or_else(|| {
                bad_request(format!(
                    "`{value}` is not a venue this platform reads. Available: {}.",
                    Venue::ALL
                        .iter()
                        .map(|venue| venue.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                ))
            }),
            None => Ok(Venue::Binance),
        }
    }

    /// A venue that serves funding, open interest and depth. The two
    /// price-only venues are rejected here rather than returning an empty
    /// result that looks like "no activity".
    fn derivatives_venue(&self) -> Result<Venue, Failure> {
        let venue = self.venue()?;
        if !venue.serves_derivatives() {
            return Err(bad_request(format!(
                "{} is read for price and volume only. This tool needs a venue with derivatives endpoints: {}.",
                venue.as_str(),
                Venue::FULL_DERIVATIVES.iter().map(|venue| venue.as_str()).collect::<Vec<_>>().join(", ")
            )));
        }
        Ok(venue)
    }

    fn interval(&self, fallback: Interval) -> Result<Interval, Failure> {
        match self
            .interval
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => Interval::parse(value).ok_or_else(|| {
                bad_request(format!(
                    "`{value}` is not a supported interval. Use 1m, 5m, 15m, 1h, 4h or 1d."
                ))
            }),
            None => Ok(fallback),
        }
    }

    fn ratio_kind(&self) -> Result<RatioKind, Failure> {
        match self
            .ratio
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            Some(value) => RatioKind::parse(value).ok_or_else(|| {
                bad_request("`ratio` must be global_accounts, top_accounts or top_positions.")
            }),
            None => Ok(RatioKind::GlobalAccounts),
        }
    }

    fn is_long(&self) -> Result<bool, Failure> {
        match self
            .side
            .as_deref()
            .map(str::trim)
            .map(str::to_lowercase)
            .as_deref()
        {
            Some("long") | Some("buy") | None => Ok(true),
            Some("short") | Some("sell") => Ok(false),
            Some(other) => Err(bad_request(format!(
                "`{other}` is not a side. Use long or short."
            ))),
        }
    }
}

/// Wrap a payload in the standard envelope.
fn ok<T: serde::Serialize>(payload: T) -> Response {
    match serde_json::to_value(payload) {
        Ok(mut value) => {
            if let Value::Object(map) = &mut value {
                map.insert("success".into(), json!(true));
                map.insert("disclaimer".into(), json!(DISCLAIMER));
            }
            Json(value).into_response()
        }
        Err(error) => {
            tracing::error!(%error, "market analytics payload failed to serialise");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": "The result could not be encoded." })),
            )
                .into_response()
        }
    }
}

/// Turn a `Result<_, Failure>` into a response, so each handler stays one
/// expression rather than a match.
macro_rules! guard {
    ($expression:expr) => {
        match $expression {
            Ok(value) => value,
            Err(failure) => return failure.into_response(),
        }
    };
}

// ---------------------------------------------------------------------------
// Heatmaps
// ---------------------------------------------------------------------------

pub async fn rsi_heatmap(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(heatmaps::MAX_SYMBOLS));
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::rsi_heatmap(&symbols, venue, interval, query.period.unwrap_or(14)).await)
}

pub async fn ema_heatmap(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(heatmaps::MAX_SYMBOLS));
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::ema_heatmap(&symbols, venue, interval, query.period.unwrap_or(50)).await)
}

pub async fn funding_heatmap(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(heatmaps::MAX_SYMBOLS));
    let venue = guard!(query.derivatives_venue());
    ok(heatmaps::funding_heatmap(&symbols, venue).await)
}

pub async fn funding_zscore_heatmap(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(heatmaps::MAX_SYMBOLS));
    let venue = guard!(query.derivatives_venue());
    ok(heatmaps::funding_zscore_heatmap(&symbols, venue, query.limit.unwrap_or(200)).await)
}

pub async fn long_short_heatmap(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(heatmaps::MAX_SYMBOLS));
    let kind = guard!(query.ratio_kind());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::long_short_heatmap(&symbols, kind, interval).await)
}

pub async fn whale_retail_delta(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::whale_retail_delta(&symbol, interval, query.limit.unwrap_or(48)).await)
}

pub async fn correlation_matrix(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(40));
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::correlation_matrix(&symbols, venue, interval, query.bars.unwrap_or(200)).await)
}

pub async fn altcoin_index(Query(query): Query<MarketQuery>) -> Response {
    let venue = guard!(query.venue());
    ok(heatmaps::altcoin_index(
        venue,
        query.days.unwrap_or(30),
        query.universe.unwrap_or(50),
    )
    .await)
}

pub async fn session_analysis(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.venue());
    ok(heatmaps::session_analysis(&symbol, venue, query.days.unwrap_or(14)).await)
}

pub async fn return_distribution(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(heatmaps::return_distribution(&symbol, venue, interval, query.bars.unwrap_or(500)).await)
}

// ---------------------------------------------------------------------------
// Derivatives
// ---------------------------------------------------------------------------

pub async fn open_interest(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(
        derivatives::open_interest_report(&symbol, venue, interval, query.limit.unwrap_or(48))
            .await,
    )
}

pub async fn funding(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(derivatives::funding_report(&symbol, venue, query.limit.unwrap_or(200)).await)
}

pub async fn funding_prediction(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(derivatives::funding_prediction(&symbol, venue).await)
}

pub async fn funding_venues(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    ok(derivatives::funding_across_venues(&symbol).await)
}

pub async fn taker_flow(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let interval = guard!(query.interval(Interval::FiveMinutes));
    ok(derivatives::taker_flow_report(&symbol, interval, query.limit.unwrap_or(96)).await)
}

// ---------------------------------------------------------------------------
// Order flow
// ---------------------------------------------------------------------------

pub async fn cvd(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(orderflow::cvd(
        &symbol,
        venue,
        query.bucket_seconds.unwrap_or(60),
        query.limit.unwrap_or(1_000),
    )
    .await)
}

pub async fn volume_profile(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::FifteenMinutes));
    ok(orderflow::volume_profile(
        &symbol,
        venue,
        interval,
        query.bars.unwrap_or(300),
        query.period.unwrap_or(50),
    )
    .await)
}

pub async fn footprint(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(orderflow::footprint(
        &symbol,
        venue,
        query.bucket_seconds.unwrap_or(60),
        query.period.unwrap_or(20),
        query.limit.unwrap_or(1_000),
    )
    .await)
}

pub async fn depth(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(orderflow::depth_report(&symbol, venue, query.limit.unwrap_or(500)).await)
}

pub async fn orderflow_screener(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(25));
    let venue = guard!(query.derivatives_venue());
    ok(orderflow::orderflow_screener(
        &symbols,
        venue,
        query.sort_by.as_deref().unwrap_or("volume"),
    )
    .await)
}

// ---------------------------------------------------------------------------
// Liquidations
// ---------------------------------------------------------------------------

pub async fn liquidation_levels(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(liquidations::modelled_levels(&symbol, venue, interval, query.bars.unwrap_or(200)).await)
}

pub async fn liquidation_cascade(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    let downward = !guard!(query.is_long());
    ok(
        liquidations::cascade_simulation(&symbol, venue, query.shock_pct.unwrap_or(3.0), downward)
            .await,
    )
}

pub async fn liquidations_observed(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(20));
    // Filesystem reads of an append-only tail: cheap per call, but blocking,
    // so it does not run on a Tokio worker.
    let window = query.window_minutes.unwrap_or(60);
    match tokio::task::spawn_blocking(move || liquidations::observed_liquidations(&symbols, window))
        .await
    {
        Ok(result) => ok(result),
        Err(error) => {
            tracing::error!(%error, "observed-liquidation read failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": "The recorded liquidation history could not be read." })),
            )
                .into_response()
        }
    }
}

pub async fn liquidation_leaderboard(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(20));
    let window = query.window_minutes.unwrap_or(60 * 24);
    match tokio::task::spawn_blocking(move || community::liquidation_leaderboard(&symbols, window))
        .await
    {
        Ok(result) => ok(result),
        Err(error) => {
            tracing::error!(%error, "liquidation leaderboard read failed");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({ "success": false, "error": "The recorded liquidation history could not be read." })),
            )
                .into_response()
        }
    }
}

// ---------------------------------------------------------------------------
// Whales and on-chain
// ---------------------------------------------------------------------------

pub async fn whale_radar(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(whales::whale_radar(
        &symbol,
        venue,
        query.percentile.unwrap_or(97.0),
        query.limit.unwrap_or(1_000),
    )
    .await)
}

pub async fn position_xray(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    ok(whales::position_xray(&symbol, venue).await)
}

pub async fn onchain(Query(query): Query<MarketQuery>) -> Response {
    ok(whales::onchain(query.limit.unwrap_or(25)).await)
}

// ---------------------------------------------------------------------------
// Sentiment, news, community
// ---------------------------------------------------------------------------

pub async fn sentiment(Query(query): Query<MarketQuery>) -> Response {
    let venue = guard!(query.venue());
    ok(fear_greed::cached(venue, query.universe.unwrap_or(50)).await)
}

pub async fn market_news(Query(query): Query<MarketQuery>) -> Response {
    // A blank symbol means the whole feed rather than an error: "show me the
    // news" is a reasonable request.
    let symbol = match query
        .symbol
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
    {
        Some(value) => Some(guard!(market::validate_symbol(value).map_err(bad_request))),
        None => None,
    };
    ok(news::feed(symbol.as_deref(), query.limit.unwrap_or(30)).await)
}

/// Whether the AI news brief is on. Never calls the model, so the dashboard
/// can ask on every load to decide whether to show the tab.
pub async fn ai_news_status() -> Response {
    ok(market::ai_news::status())
}

/// The AI news brief: model sentiment per headline, overall score, summary
/// and opinion. Off (200, `enabled: false`) when no model key is configured.
pub async fn ai_news_brief(
    axum::extract::State(state): axum::extract::State<crate::api::AppState>,
    Query(query): Query<MarketQuery>,
) -> Response {
    use market::ai_news::BriefError;
    let symbol = match query.symbol.as_deref().map(str::trim).filter(|v| !v.is_empty()) {
        Some(value) => Some(guard!(market::validate_symbol(value).map_err(bad_request))),
        None => None,
    };
    match market::ai_news::brief(Some(state.pg_writer()), symbol.as_deref()).await {
        Ok(brief) => ok(&*brief),
        Err(BriefError::Disabled) => ok(json!({ "enabled": false })),
        Err(e) => {
            let status = match e {
                BriefError::NoHeadlines => StatusCode::NOT_FOUND,
                BriefError::OverBudget => StatusCode::TOO_MANY_REQUESTS,
                _ => {
                    tracing::warn!(error = %e, "ai news brief failed");
                    StatusCode::SERVICE_UNAVAILABLE
                }
            };
            (status, Json(json!({ "success": false, "enabled": true, "error": e.to_string() }))).into_response()
        }
    }
}

/// Score headlines the caller supplies.
///
/// A POST because the body is arbitrary text. It exists so the tone score can
/// be checked against text the reader chooses rather than only against the
/// feed — a classifier you cannot poke at is a classifier you have to take on
/// trust, and every response carries the terms that produced each score plus
/// the measured accuracy.
#[derive(Debug, Deserialize)]
pub struct ToneRequest {
    /// Headlines to score. Bounded so one request cannot become a workload.
    pub headlines: Vec<String>,
}

pub async fn score_headlines(Json(request): Json<ToneRequest>) -> Response {
    const MAX_HEADLINES: usize = 50;
    const MAX_LENGTH: usize = 400;

    if request.headlines.is_empty() {
        return bad_request("Supply at least one headline.").into_response();
    }
    if request.headlines.len() > MAX_HEADLINES {
        return bad_request(format!("At most {MAX_HEADLINES} headlines per request."))
            .into_response();
    }
    if request
        .headlines
        .iter()
        .any(|headline| headline.chars().count() > MAX_LENGTH)
    {
        return bad_request(format!("Headlines are limited to {MAX_LENGTH} characters."))
            .into_response();
    }

    let scored: Vec<Value> = request
        .headlines
        .iter()
        .map(|headline| {
            let result = sentiment::score(headline);
            json!({ "headline": headline, "sentiment": result })
        })
        .collect();
    let tone = sentiment::feed_tone(
        &request
            .headlines
            .iter()
            .map(|headline| sentiment::score(headline))
            .collect::<Vec<_>>(),
    );

    ok(json!({
        "scored": scored,
        "tone": tone,
        "accuracy": sentiment::published_accuracy(),
        "accuracy_in_sample": sentiment::tuning_accuracy(),
        "method": {
            "kind": "financial-domain lexicon",
            "mechanisms": [
                "Longest-phrase-first matching, so an idiom is consumed before the words inside it.",
                "A directional-context rule: a move verb aimed through a level noun inverts, which generalises past the listed idioms.",
                "Negation over a four-token window.",
                "Hedging shrinks magnitude without changing the sign.",
                "Abstention when nothing fires, the evidence is thin, or the matches cancel.",
            ],
            "not_a_model": "This is a lexicon, not a trained classifier. It reads wording. It does not know whether the market had already priced the news in, and it is not a forecast.",
        },
        // Generated from the measurement, not typed. A restated accuracy figure
        // drifts from the real one the first time the classifier changes, and a
        // stale claim beside a live number is worse than no claim — which is
        // the whole argument for shipping this feature at all.
        "caveat": format!(
            "Every score lists the terms that produced it. `unclear` is a real answer — on unseen text the classifier declines to call about {:.0}% of headlines, and forcing a call on those would be the failure this design exists to avoid.",
            sentiment::published_accuracy().abstention_pct
        ),
    }))
}

pub async fn new_listings(Query(query): Query<MarketQuery>) -> Response {
    ok(community::new_listings(query.days.unwrap_or(30) as u32).await)
}

pub async fn trending(Query(query): Query<MarketQuery>) -> Response {
    let venue = guard!(query.venue());
    ok(community::trending(venue, query.universe.unwrap_or(50)).await)
}

pub async fn oi_momentum(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(40));
    let venue = guard!(query.derivatives_venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(community::oi_momentum(&symbols, venue, interval, query.bars.unwrap_or(24)).await)
}

// ---------------------------------------------------------------------------
// Tools
// ---------------------------------------------------------------------------

pub async fn stop_target_finder(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::OneHour));
    let long = guard!(query.is_long());
    ok(tools::stop_target_finder(&symbol, venue, interval, long).await)
}

#[derive(Debug, Deserialize)]
pub struct SizingRequest {
    pub entry: f64,
    pub stop: f64,
    #[serde(default)]
    pub side: Option<String>,
    pub account_equity: f64,
    #[serde(default)]
    pub risk_fraction: Option<f64>,
    #[serde(default)]
    pub leverage: Option<f64>,
    /// Per-side taker fee as a fraction, e.g. 0.0005 for 5 bps.
    #[serde(default)]
    pub fee_rate: Option<f64>,
}

/// Position sizing. A POST because it takes account numbers, which have no
/// business in a URL, a proxy log or a browser history.
pub async fn position_sizing(Json(request): Json<SizingRequest>) -> Response {
    let long = match request.side.as_deref().map(str::to_lowercase).as_deref() {
        Some("short") | Some("sell") => false,
        Some("long") | Some("buy") | None => true,
        Some(other) => return bad_request(format!("`{other}` is not a side.")).into_response(),
    };
    match tools::position_sizing(
        request.entry,
        request.stop,
        long,
        request.account_equity,
        request.risk_fraction.unwrap_or(0.01),
        request.leverage,
        request.fee_rate.unwrap_or(0.0005),
    ) {
        Ok(plan) => ok(plan),
        Err(reason) => bad_request(reason).into_response(),
    }
}

pub async fn stop_hunt(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.venue());
    let interval = guard!(query.interval(Interval::FifteenMinutes));
    ok(tools::stop_hunt_detector(&symbol, venue, interval, query.bars.unwrap_or(300)).await)
}

pub async fn exchange_race(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    ok(tools::exchange_race(&symbol).await)
}

pub async fn lead_lag(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let interval = guard!(query.interval(Interval::OneMinute));
    ok(tools::lead_lag(&symbol, interval, query.bars.unwrap_or(500)).await)
}

pub async fn quant_signals(Query(query): Query<MarketQuery>) -> Response {
    let symbol = guard!(query.symbol());
    let venue = guard!(query.derivatives_venue());
    let interval = guard!(query.interval(Interval::OneHour));
    ok(tools::quant_signals(&symbol, venue, interval).await)
}

// ---------------------------------------------------------------------------
// Reports
// ---------------------------------------------------------------------------

pub async fn daily_brief(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(12));
    let venue = guard!(query.derivatives_venue());
    ok(reports::daily_brief(&symbols, venue).await)
}

pub async fn weekly_brief(Query(query): Query<MarketQuery>) -> Response {
    let symbols = guard!(query.symbols(12));
    let venue = guard!(query.derivatives_venue());
    ok(reports::weekly_brief(&symbols, venue).await)
}

/// Service-to-service report access for the notification scheduler. Keeping
/// this separate from the user endpoint means scheduled free reports do not
/// need to impersonate a user or consume that user's market-data allowance.
pub async fn internal_daily_brief(
    headers: HeaderMap,
    Query(query): Query<MarketQuery>,
) -> Response {
    if !internal_admin_access_from_headers(&headers).0 {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Internal admin access required" })),
        )
            .into_response();
    }
    daily_brief(Query(query)).await
}

/// Weekly counterpart to [`internal_daily_brief`].
pub async fn internal_weekly_brief(
    headers: HeaderMap,
    Query(query): Query<MarketQuery>,
) -> Response {
    if !internal_admin_access_from_headers(&headers).0 {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({ "error": "Internal admin access required" })),
        )
            .into_response();
    }
    weekly_brief(Query(query)).await
}

pub async fn alert_catalogue() -> Response {
    ok(json!({
        "alerts": reports::alert_catalogue(),
        "delivery": "Definitions only. Delivery runs through the platform's existing notification paths — the triggers API, the Discord bot and the Telegram bot.",
        "note": "Each definition states its exact condition, roughly how often it fires, and how it produces false positives. An alert whose firing rate you cannot predict is noise you have subscribed to.",
    }))
}

// ---------------------------------------------------------------------------
// Capabilities
// ---------------------------------------------------------------------------

/// A self-describing catalogue of the analytics surface.
///
/// The client renders its navigation from this rather than hard-coding a tool
/// list, so a tool added here appears in the app without shipping a new build —
/// which matters because a mobile app cannot be updated in lockstep with the
/// server.
pub async fn capabilities() -> Response {
    ok(json!({
        "venues": Venue::ALL.iter().map(|venue| json!({
            "key": venue.as_str(),
            "derivatives": venue.serves_derivatives(),
            "note": if venue.serves_derivatives() {
                "Klines, tickers, open interest, funding, depth and trades."
            } else {
                "Klines and tickers only — no funding, open interest or depth endpoint is read here."
            },
        })).collect::<Vec<_>>(),
        "intervals": ["1m", "5m", "15m", "1h", "4h", "1d"],
        "provenance_kinds": [
            { "key": "observed", "meaning": "The venue reported this." },
            { "key": "derived", "meaning": "Arithmetic on observed values, with no extra assumption." },
            { "key": "modelled", "meaning": "An assumption the market does not publish was required. The assumption is in the response." },
        ],
        "groups": [
            {
                "key": "heatmaps",
                "label": "Market-wide screens",
                "tools": [
                    tool("rsi_heatmap", "RSI heatmap", "/api/market/heatmap/rsi", "derived"),
                    tool("ema_heatmap", "Distance from EMA", "/api/market/heatmap/ema", "derived"),
                    tool("funding_heatmap", "Funding, annualised", "/api/market/heatmap/funding", "derived"),
                    tool("funding_zscore", "Funding versus its own history", "/api/market/heatmap/funding-zscore", "derived"),
                    tool("long_short", "Long/short ratio", "/api/market/heatmap/long-short", "observed"),
                    tool("correlation", "Correlation matrix", "/api/market/correlation", "derived"),
                    tool("altcoin_index", "Altcoin index", "/api/market/altcoin-index", "derived"),
                    tool("sessions", "Session analysis", "/api/market/sessions", "derived"),
                    tool("distribution", "Return distribution", "/api/market/distribution", "derived"),
                ],
            },
            {
                "key": "derivatives",
                "label": "Open interest and funding",
                "tools": [
                    tool("open_interest", "Open interest and OI delta", "/api/market/open-interest", "observed"),
                    tool("funding", "Funding history", "/api/market/funding", "observed"),
                    tool("funding_prediction", "Next-settlement projection", "/api/market/funding/prediction", "modelled"),
                    tool("funding_venues", "Funding across venues", "/api/market/funding/venues", "observed"),
                    tool("taker_flow", "Taker buy/sell ratio", "/api/market/taker-flow", "observed"),
                    tool("oi_momentum", "Open-interest momentum", "/api/market/oi-momentum", "derived"),
                ],
            },
            {
                "key": "orderflow",
                "label": "Order flow",
                "tools": [
                    tool("cvd", "Cumulative volume delta", "/api/market/cvd", "derived"),
                    tool("volume_profile", "Volume profile and POC", "/api/market/volume-profile", "derived"),
                    tool("footprint", "Trade footprint", "/api/market/footprint", "derived"),
                    tool("depth", "Depth, walls and slippage", "/api/market/depth", "observed"),
                    tool("orderflow_screener", "Order-flow screener", "/api/market/orderflow-screener", "derived"),
                ],
            },
            {
                "key": "liquidations",
                "label": "Liquidations",
                "tools": [
                    tool("liquidation_levels", "Liquidation map", "/api/market/liquidations/levels", "modelled"),
                    tool("cascade", "Cascade simulator", "/api/market/liquidations/cascade", "modelled"),
                    tool("observed", "Recorded liquidations", "/api/market/liquidations/observed", "observed"),
                    tool("leaderboard", "Largest recorded liquidations", "/api/market/liquidations/leaderboard", "observed"),
                ],
            },
            {
                "key": "positioning",
                "label": "Large participants",
                "tools": [
                    tool("whale_radar", "Large prints", "/api/market/whales/radar", "observed"),
                    tool("whale_retail", "Whale versus retail", "/api/market/whale-retail", "observed"),
                    tool("position_xray", "Position x-ray", "/api/market/whales/xray", "derived"),
                    tool("onchain", "On-chain aggregates", "/api/market/onchain", "observed"),
                ],
            },
            {
                "key": "tools",
                "label": "Calculators",
                "tools": [
                    tool("stop_target", "Stop and target finder", "/api/market/tools/stop-target", "derived"),
                    tool("position_size", "Position sizing", "/api/market/tools/position-size", "derived"),
                    tool("stop_hunt", "Level sweeps", "/api/market/tools/stop-hunt", "derived"),
                    tool("exchange_race", "Venue comparison", "/api/market/tools/exchange-race", "observed"),
                    tool("lead_lag", "Venue lead/lag", "/api/market/tools/lead-lag", "derived"),
                    tool("signals", "Readings with research status", "/api/market/signals", "derived"),
                ],
            },
            {
                "key": "briefings",
                "label": "Briefings and alerts",
                "tools": [
                    tool("daily", "Daily brief", "/api/market/reports/daily", "derived"),
                    tool("weekly", "Weekly review", "/api/market/reports/weekly", "derived"),
                    tool("alerts", "Alert catalogue", "/api/market/alerts", "derived"),
                    tool("sentiment", "Market sentiment index", "/api/market/sentiment", "derived"),
                    tool("news", "Headlines and tone", "/api/market/news", "derived"),
                    tool("tone", "Score your own headlines", "/api/market/news/tone", "derived"),
                    tool("listings", "New listings", "/api/market/listings", "observed"),
                    tool("trending", "Trending", "/api/market/trending", "derived"),
                ],
            },
        ],
        "news_tone": {
            "kind": "financial-domain lexicon with abstention",
            "holdout": sentiment::published_accuracy(),
            "in_sample": sentiment::tuning_accuracy(),
            "statement": "The tone score's accuracy is measured on a corpus written before the lexicon was tuned, and both that number and the in-sample one travel with every response. A tone label without its error rate is the thing this feature was built not to become.",
        },
        "honesty": {
            "no_signals": "Nothing here is labelled buy or sell. `/api/market/signals` returns readings with the research status this platform's own testing produced, and most of those statuses are 'rejected' or 'untested'.",
            "coverage": "Every response carries a coverage block naming the venues that answered and the ones that did not. A shorter list is never returned silently.",
            "modelled": "Liquidation levels and the cascade simulator are models, marked as such, with their assumptions in the response. No venue publishes where positions liquidate.",
        },
    }))
}

fn tool(key: &str, label: &str, path: &str, provenance: &str) -> Value {
    json!({ "key": key, "label": label, "path": path, "provenance": provenance })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(raw: &str) -> MarketQuery {
        serde_urlencoded::from_str(raw).expect("query")
    }

    #[test]
    fn symbols_default_and_validate() {
        assert_eq!(
            query("").symbols(10).expect("symbols"),
            vec!["BTCUSDT", "ETHUSDT", "SOLUSDT"]
        );
        assert_eq!(
            query("symbols=ethusdt").symbols(10).expect("symbols"),
            vec!["ETHUSDT"]
        );
        assert!(query("symbols=../etc").symbols(10).is_err());
        assert!(query("symbols=A,B,C,D").symbols(2).is_err());
    }

    #[test]
    fn a_single_symbol_falls_back_to_the_list_parameter() {
        assert_eq!(
            query("symbols=solusdt").symbol().expect("symbol"),
            "SOLUSDT"
        );
        assert_eq!(query("symbol=ethusdt").symbol().expect("symbol"), "ETHUSDT");
        assert_eq!(query("").symbol().expect("symbol"), "BTCUSDT");
    }

    /// A price-only venue asked for a funding tool must be refused, not served
    /// an empty result that reads as "no funding".
    #[test]
    fn price_only_venues_are_refused_by_the_derivatives_tools() {
        assert!(query("venue=kucoin").derivatives_venue().is_err());
        assert!(query("venue=bitget").derivatives_venue().is_err());
        assert!(query("venue=kucoin").venue().is_ok());
        assert_eq!(
            query("venue=okx").derivatives_venue().expect("venue"),
            Venue::Okx
        );
    }

    #[test]
    fn an_unknown_venue_names_the_ones_that_exist() {
        let error = query("venue=ftx").venue().expect_err("should reject");
        let body = format!("{:?}", error.1 .0);
        assert!(body.contains("binance"), "{body}");
    }

    #[test]
    fn intervals_fall_back_and_reject_nonsense() {
        assert_eq!(
            query("").interval(Interval::FourHours).expect("interval"),
            Interval::FourHours
        );
        assert_eq!(
            query("interval=15m")
                .interval(Interval::OneHour)
                .expect("interval"),
            Interval::FifteenMinutes
        );
        assert!(query("interval=7m").interval(Interval::OneHour).is_err());
    }

    #[test]
    fn sides_parse_both_vocabularies() {
        assert!(query("").is_long().expect("side"));
        assert!(query("side=long").is_long().expect("side"));
        assert!(query("side=buy").is_long().expect("side"));
        assert!(!query("side=short").is_long().expect("side"));
        assert!(!query("side=sell").is_long().expect("side"));
        assert!(query("side=sideways").is_long().is_err());
    }

    #[test]
    fn ratio_kinds_default_to_the_broadest_population() {
        assert_eq!(
            query("").ratio_kind().expect("kind"),
            RatioKind::GlobalAccounts
        );
        assert_eq!(
            query("ratio=top_positions").ratio_kind().expect("kind"),
            RatioKind::TopPositions
        );
        assert!(query("ratio=whales").ratio_kind().is_err());
    }

    /// The app builds its navigation from this, so every tool must carry the
    /// four fields the client renders.
    #[tokio::test]
    async fn the_capability_catalogue_is_complete() {
        let response = capabilities().await;
        let body = axum::body::to_bytes(response.into_body(), 1024 * 1024)
            .await
            .expect("body");
        let value: Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(value.get("success"), Some(&json!(true)));
        let groups = value
            .get("groups")
            .and_then(Value::as_array)
            .expect("groups");
        assert!(groups.len() >= 6);
        let mut count = 0;
        for group in groups {
            for entry in group.get("tools").and_then(Value::as_array).expect("tools") {
                for field in ["key", "label", "path", "provenance"] {
                    assert!(entry.get(field).is_some(), "tool missing {field}: {entry}");
                }
                let provenance = entry
                    .get("provenance")
                    .and_then(Value::as_str)
                    .expect("provenance");
                assert!(
                    ["observed", "derived", "modelled"].contains(&provenance),
                    "unknown provenance {provenance}"
                );
                count += 1;
            }
        }
        assert!(count >= 30, "only {count} tools in the catalogue");
    }

    #[tokio::test]
    async fn position_sizing_rejects_a_stop_on_the_wrong_side() {
        let request = SizingRequest {
            entry: 100.0,
            stop: 110.0,
            side: Some("long".into()),
            account_equity: 10_000.0,
            risk_fraction: Some(0.01),
            leverage: None,
            fee_rate: None,
        };
        let response = position_sizing(Json(request)).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn the_alert_catalogue_serialises() {
        let response = alert_catalogue().await;
        assert_eq!(response.status(), StatusCode::OK);
    }
}
