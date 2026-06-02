//! Crypto-options trading endpoints.
//!
//! Exposes the options pipeline (previously a library only) over HTTP so the
//! dashboard can render the live VRP signal, the option chain, the strategy's
//! current trade intent, and route orders to Deribit.
//!
//! Endpoints (all behind JWT auth):
//!   * `GET  /api/options/vrp?underlying=BTC`    — live IV/RV/spread/z-score
//!   * `GET  /api/options/chain?underlying=BTC`  — ATM chain near the target expiry
//!   * `GET  /api/options/intent?underlying=BTC` — strategy intent for the signal
//!   * `POST /api/options/order`                 — place an option order
//!
//! Market data comes from Deribit public REST (no credentials needed). Order
//! routing uses Deribit's authenticated API when `DERIBIT_CLIENT_ID` /
//! `DERIBIT_CLIENT_SECRET` are set; otherwise it returns a clearly-labelled
//! paper fill at the live mark so the flow is usable end-to-end without keys.

use axum::{extract::Query, http::StatusCode, response::Json};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::brokers::deribit::DeribitBroker;
use crate::brokers::options::{nearest_strike, OptionInstrument, OptionKind, OptionsMarketData};
use crate::security::auth::UserInfo;
use crate::trading::options_strategy::{
    evaluate_vrp_straddle, OptionAction, VolDirection, VrpStraddleParams,
};
use crate::trading::vrp::{iv_from_deribit_mark_iv, VrpSnapshot, VrpTracker};

/// Days of history pulled to build the rolling VRP z-score.
const HISTORY_DAYS: i64 = 90;
/// Trailing window (in daily bars) for the realized-vol estimate.
const RV_WINDOW: usize = 30;
/// Rolling window the z-score is measured against.
const VRP_CAPACITY: usize = 30;
/// Trading days per year used to annualize realized vol.
const ANNUALIZE: f64 = 365.0;

type ApiError = (StatusCode, String);

fn bad_request(msg: impl Into<String>) -> ApiError {
    (StatusCode::BAD_REQUEST, msg.into())
}

fn upstream(msg: impl Into<String>) -> ApiError {
    (StatusCode::BAD_GATEWAY, msg.into())
}

#[derive(Debug, Deserialize)]
pub struct UnderlyingQuery {
    /// "BTC" or "ETH". Defaults to BTC.
    #[serde(default = "default_underlying")]
    pub underlying: String,
}

#[derive(Debug, Deserialize)]
pub struct ChainQuery {
    #[serde(default = "default_underlying")]
    pub underlying: String,
    /// Pick the expiry closest to this many days out. Defaults to 30.
    #[serde(default = "default_expiry_days")]
    pub target_expiry_days: u32,
}

fn default_underlying() -> String {
    "BTC".to_string()
}

fn default_expiry_days() -> u32 {
    30
}

fn normalize_underlying(raw: &str) -> Result<String, ApiError> {
    let u = raw.trim().to_ascii_uppercase();
    match u.as_str() {
        "BTC" | "ETH" => Ok(u),
        other => Err(bad_request(format!(
            "unsupported underlying '{other}' (only BTC and ETH have a DVOL index on Deribit)"
        ))),
    }
}

/* ----------------------------- VRP signal ----------------------------- */

#[derive(Debug, Serialize)]
pub struct VrpResponse {
    pub underlying: String,
    /// Annualized implied vol, decimal (0.77 = 77%).
    pub iv: f64,
    /// Annualized realized vol, decimal.
    pub rv: f64,
    /// IV − RV.
    pub spread: f64,
    /// Spread as a z-score vs. its own history. `None` during warm-up.
    pub zscore: Option<f64>,
    /// Number of (iv, rv) samples that fed the tracker.
    pub samples: usize,
    /// "rich" | "cheap" | "neutral" — the regime the z-score implies.
    pub verdict: String,
}

fn verdict_for(zscore: Option<f64>, params: &VrpStraddleParams) -> String {
    match zscore {
        Some(z) if z >= params.enter_short_zscore => "rich".to_string(),
        Some(z) if z <= params.enter_long_zscore => "cheap".to_string(),
        _ => "neutral".to_string(),
    }
}

/// Annualized realized-vol series from a daily close series: trailing
/// close-to-close stdev of log returns over `window`, oldest first.
fn realized_vol_series(closes: &[f64], window: usize) -> Vec<f64> {
    if closes.len() < window + 1 {
        return Vec::new();
    }
    let rets: Vec<f64> = closes
        .windows(2)
        .filter(|w| w[0] > 0.0 && w[1] > 0.0)
        .map(|w| (w[1] / w[0]).ln())
        .collect();
    if rets.len() < window {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(rets.len() - window + 1);
    for i in window..=rets.len() {
        let slice = &rets[i - window..i];
        let mean = slice.iter().sum::<f64>() / window as f64;
        let var = slice.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / (window as f64 - 1.0);
        out.push(var.sqrt() * ANNUALIZE.sqrt());
    }
    out
}

/// Build a live VRP snapshot for `underlying` by replaying ~90 days of DVOL
/// (implied) and perp-close realized vol through the rolling tracker.
async fn live_vrp_snapshot(
    broker: &DeribitBroker,
    underlying: &str,
) -> Result<(VrpSnapshot, usize), ApiError> {
    let dvol = broker
        .fetch_dvol_history(underlying, HISTORY_DAYS)
        .await
        .map_err(|e| upstream(format!("deribit DVOL history failed: {e}")))?;
    let closes = broker
        .fetch_index_history(underlying, HISTORY_DAYS)
        .await
        .map_err(|e| upstream(format!("deribit price history failed: {e}")))?;

    if dvol.is_empty() {
        return Err(upstream("deribit returned no DVOL history".to_string()));
    }
    let iv_series: Vec<f64> = dvol.iter().map(|p| iv_from_deribit_mark_iv(*p)).collect();
    let rv_series = realized_vol_series(&closes, RV_WINDOW);
    if rv_series.is_empty() {
        return Err(upstream(
            "not enough price history to compute realized vol".to_string(),
        ));
    }

    // Align by the common tail (both series are daily, oldest-first).
    let n = iv_series.len().min(rv_series.len());
    if n < 2 {
        return Err(upstream(
            "not enough aligned IV/RV samples for a z-score".to_string(),
        ));
    }
    let iv_tail = &iv_series[iv_series.len() - n..];
    let rv_tail = &rv_series[rv_series.len() - n..];

    let mut tracker = VrpTracker::new(VRP_CAPACITY);
    let mut last = None;
    for i in 0..n {
        last = Some(tracker.observe(iv_tail[i], rv_tail[i]));
    }
    Ok((last.expect("n >= 2 guarantees a snapshot"), n))
}

pub async fn get_vrp(
    Query(q): Query<UnderlyingQuery>,
) -> Result<Json<VrpResponse>, ApiError> {
    let underlying = normalize_underlying(&q.underlying)?;
    let broker = DeribitBroker::from_env();
    let (snap, samples) = live_vrp_snapshot(&broker, &underlying).await?;
    let params = VrpStraddleParams::default();
    Ok(Json(VrpResponse {
        underlying,
        iv: snap.iv,
        rv: snap.rv,
        spread: snap.spread,
        zscore: snap.zscore,
        samples,
        verdict: verdict_for(snap.zscore, &params),
    }))
}

/* ------------------------------- chain -------------------------------- */

#[derive(Debug, Serialize)]
pub struct ChainLeg {
    pub instrument_name: String,
    pub kind: String,
    pub strike: f64,
    pub expiration_ms: i64,
    pub bid: Option<f64>,
    pub ask: Option<f64>,
    pub mark: Option<f64>,
    pub mark_iv: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct ChainResponse {
    pub underlying: String,
    pub spot: f64,
    pub expiration_ms: i64,
    /// ATM strike nearest spot at the chosen expiry.
    pub atm_strike: f64,
    /// Calls and puts at the chosen expiry, sorted by strike.
    pub legs: Vec<ChainLeg>,
}

fn now_ms() -> i64 {
    use std::time::{SystemTime, UNIX_EPOCH};
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

/// Pick the expiry closest to `target_days` from the live chain.
fn pick_expiry(instruments: &[OptionInstrument], target_days: u32) -> Option<i64> {
    crate::trading::options_strategy::pick_expiry(instruments, now_ms(), target_days)
}

pub async fn get_chain(Query(q): Query<ChainQuery>) -> Result<Json<ChainResponse>, ApiError> {
    let underlying = normalize_underlying(&q.underlying)?;
    let broker = DeribitBroker::from_env();

    let instruments = broker
        .fetch_instruments(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit instruments failed: {e}")))?;
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;
    let quotes = broker
        .fetch_book_summary(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit book summary failed: {e}")))?;

    let expiry = pick_expiry(&instruments, q.target_expiry_days)
        .ok_or_else(|| upstream("no future expiry on the live chain".to_string()))?;

    let at_expiry: Vec<&OptionInstrument> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiry)
        .collect();
    let atm = nearest_strike(
        &at_expiry.iter().map(|i| (*i).clone()).collect::<Vec<_>>(),
        spot,
    )
    .map(|i| i.strike)
    .unwrap_or(spot);

    let mut legs: Vec<ChainLeg> = at_expiry
        .iter()
        .map(|i| {
            let q = quotes.iter().find(|q| q.instrument_name == i.instrument_name);
            ChainLeg {
                instrument_name: i.instrument_name.clone(),
                kind: match i.kind {
                    OptionKind::Call => "call".to_string(),
                    OptionKind::Put => "put".to_string(),
                },
                strike: i.strike,
                expiration_ms: i.expiration_ms,
                bid: q.and_then(|q| q.bid_price),
                ask: q.and_then(|q| q.ask_price),
                mark: q.and_then(|q| q.mark_price),
                mark_iv: q.and_then(|q| q.mark_iv),
            }
        })
        .collect();
    legs.sort_by(|a, b| {
        a.strike
            .partial_cmp(&b.strike)
            .unwrap_or(std::cmp::Ordering::Equal)
            .then(a.kind.cmp(&b.kind))
    });

    Ok(Json(ChainResponse {
        underlying,
        spot,
        expiration_ms: expiry,
        atm_strike: atm,
        legs,
    }))
}

/* ------------------------------- intent ------------------------------- */

#[derive(Debug, Serialize)]
pub struct IntentLeg {
    pub instrument_name: String,
    pub action: String,
    pub quantity: f64,
}

#[derive(Debug, Serialize)]
pub struct IntentResponse {
    pub underlying: String,
    /// `true` when the strategy would route a trade given the current signal.
    pub has_signal: bool,
    pub direction: Option<String>,
    pub legs: Vec<IntentLeg>,
    pub reason: Option<String>,
    /// The signal that drove the decision.
    pub iv: f64,
    pub rv: f64,
    pub spread: f64,
    pub zscore: Option<f64>,
}

pub async fn get_intent(
    Query(q): Query<UnderlyingQuery>,
) -> Result<Json<IntentResponse>, ApiError> {
    let underlying = normalize_underlying(&q.underlying)?;
    let broker = DeribitBroker::from_env();

    let (snap, _) = live_vrp_snapshot(&broker, &underlying).await?;
    let instruments = broker
        .fetch_instruments(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit instruments failed: {e}")))?;
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;

    let params = VrpStraddleParams::default();
    let intent = evaluate_vrp_straddle(&snap, &params, &instruments, spot, now_ms());

    let (has_signal, direction, legs, reason) = match intent {
        Some(it) => {
            let dir = match it.direction {
                VolDirection::Short => "short_straddle",
                VolDirection::Long => "long_straddle",
            };
            let legs = it
                .legs
                .into_iter()
                .map(|l| IntentLeg {
                    instrument_name: l.instrument_name,
                    action: match l.action {
                        OptionAction::Buy => "buy".to_string(),
                        OptionAction::Sell => "sell".to_string(),
                    },
                    quantity: l.quantity,
                })
                .collect();
            (true, Some(dir.to_string()), legs, Some(it.reason))
        }
        None => (false, None, Vec::new(), None),
    };

    Ok(Json(IntentResponse {
        underlying,
        has_signal,
        direction,
        legs,
        reason,
        iv: snap.iv,
        rv: snap.rv,
        spread: snap.spread,
        zscore: snap.zscore,
    }))
}

/* ------------------------------- order -------------------------------- */

#[derive(Debug, Deserialize)]
pub struct PlaceOptionOrderRequest {
    pub instrument_name: String,
    /// "buy" or "sell".
    pub side: String,
    /// Contracts (Deribit BTC/ETH option: 1 contract = 1 unit of the base).
    pub quantity: f64,
    /// "market" or "limit". Defaults to market.
    #[serde(default = "default_order_type")]
    pub order_type: String,
    /// Required for limit orders.
    #[serde(default)]
    pub price: Option<f64>,
}

fn default_order_type() -> String {
    "market".to_string()
}

#[derive(Debug, Serialize)]
pub struct PlaceOptionOrderResponse {
    pub success: bool,
    pub paper: bool,
    pub order_id: String,
    pub instrument_name: String,
    pub side: String,
    pub filled_amount: f64,
    pub average_price: f64,
    pub order_state: String,
    pub message: String,
}

pub async fn place_order(
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<PlaceOptionOrderRequest>,
) -> Result<Json<PlaceOptionOrderResponse>, ApiError> {
    let side = req.side.trim().to_ascii_lowercase();
    if side != "buy" && side != "sell" {
        return Err(bad_request("side must be 'buy' or 'sell'"));
    }
    let order_type = req.order_type.trim().to_ascii_lowercase();
    if order_type != "market" && order_type != "limit" {
        return Err(bad_request("order_type must be 'market' or 'limit'"));
    }
    if order_type == "limit" && req.price.is_none() {
        return Err(bad_request("limit orders require a price"));
    }
    if !(req.quantity.is_finite() && req.quantity > 0.0) {
        return Err(bad_request("quantity must be a positive number"));
    }
    if req.instrument_name.trim().is_empty() {
        return Err(bad_request("instrument_name is required"));
    }

    let broker = DeribitBroker::from_env();

    if broker.has_live_credentials() {
        let result = broker
            .place_live_order(
                &req.instrument_name,
                &side,
                req.quantity,
                &order_type,
                req.price,
            )
            .await
            .map_err(|e| upstream(format!("deribit order failed: {e}")))?;
        info!(
            user_id = %user.id,
            instrument = %result.instrument_name,
            side = %side,
            order_id = %result.order_id,
            "options order routed to deribit"
        );
        return Ok(Json(PlaceOptionOrderResponse {
            success: true,
            paper: false,
            order_id: result.order_id,
            instrument_name: result.instrument_name,
            side,
            filled_amount: result.filled_amount,
            average_price: result.average_price,
            order_state: result.order_state,
            message: "Order placed on Deribit.".to_string(),
        }));
    }

    // No live credentials → simulate a fill at the live mark so the flow is
    // usable end-to-end. Clearly flagged as paper for the UI.
    let ticker = broker
        .fetch_ticker(&req.instrument_name)
        .await
        .map_err(|e| upstream(format!("deribit ticker failed: {e}")))?;
    let fill = match order_type.as_str() {
        "limit" => req.price.unwrap_or(ticker.mark_price),
        _ => ticker.mark_price,
    };
    warn!(
        user_id = %user.id,
        instrument = %req.instrument_name,
        side = %side,
        "options order simulated (no DERIBIT credentials configured)"
    );
    Ok(Json(PlaceOptionOrderResponse {
        success: true,
        paper: true,
        order_id: format!("paper-{}", now_ms()),
        instrument_name: req.instrument_name,
        side,
        filled_amount: req.quantity,
        average_price: fill,
        order_state: "filled".to_string(),
        message: "Paper fill at live mark — set DERIBIT_CLIENT_ID/SECRET for live routing."
            .to_string(),
    }))
}
