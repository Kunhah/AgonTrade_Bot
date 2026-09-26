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

use axum::{
    extract::{Query, State},
    http::StatusCode,
    response::Json,
};
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tracing::{info, warn};
use uuid::Uuid;

use crate::api::billing_tiers::effective_volume_fee_bps;
use crate::api::trading::{
    calculate_volume_fee_state, evaluate_volume_cap, is_performance_billing_model,
    load_user_billing_snapshot, should_enforce_monthly_trade_volume_cap, VolumeCapDecision,
};
use crate::api::AppState;
use crate::brokers::deribit::{DeribitBroker, OptionOrderResult};
use crate::brokers::options::{nearest_strike, OptionInstrument, OptionKind, OptionsMarketData};
use crate::database::cassandra_helpers::from_cassandra_decimal;
use crate::risk::{RiskDecision, RiskService};
use crate::security::auth::UserInfo;
use crate::security::vault::VaultService;
use crate::trading::option_recording::{
    read_orders, read_positions, record_option_fill, OptionOrderRow, OptionPositionRow,
};
use crate::trading::options_management::{
    aggregate_greeks, delta_hedge, evaluate_position_exit, ExitConfig, PositionGreeks,
};
use crate::trading::options_strategy::{
    evaluate_vrp_condor, OptionAction, VolDirection, VrpStraddleParams, DEFAULT_BODY_CALL_DELTA,
    DEFAULT_BODY_PUT_DELTA, DEFAULT_CONDOR_WING_DELTA,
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
/// Dead-band for delta hedging — don't churn the perp under this many coins.
const MIN_HEDGE_COIN: f64 = 0.05;

type ApiError = (StatusCode, String);

/// Deribit perp/future contract size in USD (BTC = $10, ETH = $1).
fn perp_contract_usd(underlying: &str) -> f64 {
    match underlying.to_ascii_uppercase().as_str() {
        "ETH" => 1.0,
        _ => 10.0,
    }
}

fn perp_instrument(underlying: &str) -> String {
    format!("{}-PERPETUAL", underlying.to_ascii_uppercase())
}

/// Deribit option names end in `-C`/`-P`; anything else (e.g. a perp hedge) is
/// treated as a linear delta-one instrument.
fn is_option_instrument(name: &str) -> bool {
    name.ends_with("-C") || name.ends_with("-P")
}

/// "BTC-26JUN26-68000-C" -> "BTC".
fn underlying_of(instrument_name: &str) -> String {
    instrument_name
        .split('-')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase()
}

/* ------------------------------ venues ------------------------------ */
//
// Options venues are a small registry so the page is venue-agnostic (a dropdown
// drives selection, just like the spot/futures broker picker). Today only
// Deribit is registered (live + testnet); adding OKX/Bybit later means a new
// `OptionsMarketData` impl + a row here + a match arm in `build_venue_broker`.

/// `(slug, label, testnet, base_url)`.
const OPTIONS_VENUES: &[(&str, &str, bool, &str)] = &[
    (
        "deribit",
        "Deribit",
        false,
        "https://www.deribit.com/api/v2",
    ),
    (
        "deribit_testnet",
        "Deribit Testnet",
        true,
        "https://test.deribit.com/api/v2",
    ),
];

const DEFAULT_VENUE: &str = "deribit";

/// Look up a venue slug → `(base_url, testnet)`.
fn venue_base(slug: &str) -> Option<(&'static str, bool)> {
    OPTIONS_VENUES
        .iter()
        .find(|(s, _, _, _)| *s == slug)
        .map(|(_, _, testnet, url)| (*url, *testnet))
}

/// Build a broker for a venue with optional credentials. All venues currently
/// map to the Deribit client; this is the single seam to extend for new venues.
fn build_venue_broker(
    slug: &str,
    creds: Option<(String, String)>,
) -> Result<DeribitBroker, ApiError> {
    let (base_url, _testnet) =
        venue_base(slug).ok_or_else(|| bad_request(format!("unknown options venue '{slug}'")))?;
    match slug {
        "deribit" | "deribit_testnet" => Ok(match creds {
            Some((id, secret)) => DeribitBroker::with_credentials(id, secret, base_url.to_string()),
            None => DeribitBroker::with_base_url(base_url.to_string()),
        }),
        other => Err(bad_request(format!("venue '{other}' is not yet wired"))),
    }
}

/// Market-data broker for a venue (no credentials needed). Defaults to Deribit.
fn read_broker(venue: Option<&str>) -> Result<DeribitBroker, ApiError> {
    build_venue_broker(venue.unwrap_or(DEFAULT_VENUE), None)
}

/// Order-routing broker: loads the caller's vault credential (`credential_id`)
/// for the selected venue → live routing; without one, a paper broker on the
/// venue's base URL.
async fn order_broker(
    user_id: &str,
    venue: Option<&str>,
    credential_id: Option<&str>,
) -> Result<DeribitBroker, ApiError> {
    let slug = venue.unwrap_or(DEFAULT_VENUE);
    let cid = credential_id.map(str::trim).filter(|c| !c.is_empty());
    let creds = match cid {
        Some(cid) => {
            let uid = Uuid::parse_str(user_id).map_err(|_| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "invalid user id".to_string(),
                )
            })?;
            let cid_u = Uuid::parse_str(cid).map_err(|_| bad_request("invalid credential id"))?;
            let vault = VaultService::new();
            // Confirm the credential is filed under the venue it's being routed
            // to before any secret is decrypted — never hand one venue's API key
            // to another venue's client (e.g. a Binance key to Deribit).
            let cred_venue = vault
                .credential_broker(uid, None, cid_u)
                .await
                .map_err(|e| {
                    (
                        StatusCode::FORBIDDEN,
                        format!("could not load venue credential: {e}"),
                    )
                })?;
            if cred_venue != slug {
                return Err(bad_request(format!(
                    "credential is for venue '{cred_venue}', not the selected venue '{slug}'"
                )));
            }
            let vc = vault
                .load_credentials(uid, None, cid_u, Some(uid))
                .await
                .map_err(|e| {
                    (
                        StatusCode::FORBIDDEN,
                        format!("could not load venue credential: {e}"),
                    )
                })?;
            Some((vc.api_key, vc.secret_key))
        }
        None => None,
    };
    build_venue_broker(slug, creds)
}

#[derive(Debug, Serialize)]
pub struct VenueInfo {
    pub slug: String,
    pub label: String,
    pub testnet: bool,
}

/// List the options venues the dashboard can offer in its dropdown.
pub async fn get_venues() -> Json<Vec<VenueInfo>> {
    Json(
        OPTIONS_VENUES
            .iter()
            .map(|(slug, label, testnet, _)| VenueInfo {
                slug: slug.to_string(),
                label: label.to_string(),
                testnet: *testnet,
            })
            .collect(),
    )
}

/// Resolve a user's org (first non-suspended membership) so options orders
/// honour org-scoped risk limits, the same way spot/futures do via the bot's org.
async fn resolve_org_id(state: &AppState, user_id: Uuid) -> Option<Uuid> {
    sqlx::query_scalar::<_, Uuid>(
        "SELECT org_id FROM org_memberships \
         WHERE user_id = $1 AND COALESCE(status, 'active') <> 'suspended' \
         ORDER BY org_id LIMIT 1",
    )
    .bind(user_id)
    .fetch_optional(state.pg_reader())
    .await
    .ok()
    .flatten()
}

/// Count a user's currently-open option positions (net quantity != 0). A row
/// exists per instrument; a closed leg nets to zero and does not count against
/// the tier cap. Fails OPEN (returns 0) on a read error — a capacity meter must
/// never wrongly block a legitimate trade during a transient DB blip; the other
/// risk checks in `risk_gate` still apply.
async fn count_open_option_positions(state: &AppState, user_id: &str) -> u32 {
    match read_positions(&state.cassandra, user_id).await {
        Ok(rows) => rows
            .iter()
            .filter(|r| {
                from_cassandra_decimal(r.net_quantity.clone()).unwrap_or(Decimal::ZERO)
                    != Decimal::ZERO
            })
            .count() as u32,
        Err(err) => {
            tracing::warn!(user = %user_id, error = %err, "options position count failed; allowing (fail-open)");
            0
        }
    }
}

/// Pre-trade risk gate for OPENING orders — runs the same checks the
/// spot/futures path uses: the monthly trade-volume cap (tier/billing) and
/// `RiskService::check_pre_trade` (kill-switch, pause, position size, per-order
/// + daily notional, daily loss), scoped to the user AND their org. `contracts`
/// is the order size; `notional_usd` is the underlying USD exposure
/// (`contracts * spot`). Risk-reducing actions (close, hedge) skip this gate.
async fn risk_gate(
    state: &AppState,
    user_id: &str,
    contracts: f64,
    notional_usd: f64,
) -> Result<(), ApiError> {
    let uid = Uuid::parse_str(user_id).map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid user id".to_string(),
        )
    })?;
    let qty = Decimal::from_f64(contracts).unwrap_or(Decimal::ZERO);
    let notional = Decimal::from_f64(notional_usd.max(0.0)).unwrap_or(Decimal::ZERO);

    // Tier limit: monthly trade-volume cap (fixed-volume billing models only).
    let billing = load_user_billing_snapshot(state.pg_reader(), uid)
        .await
        .map_err(|s| (s, "billing snapshot load failed".to_string()))?;

    // Tier CAPACITY gate: options are available on every tier, but the number
    // of concurrent open positions scales with the plan. Lives in `risk_gate`
    // on purpose — it is the shared chokepoint for OPENING a position, and
    // close/hedge deliberately skip it, so a user at their cap (or who dropped a
    // tier) can always still manage and exit what they hold, only not open more.
    let tier = crate::security::auth::UserTier::from_i32(billing.tier);
    if let Some(cap) = crate::security::feature_gate::options_position_cap(&tier) {
        let open = count_open_option_positions(state, user_id).await;
        if open >= cap {
            return Err((
                StatusCode::PAYMENT_REQUIRED,
                format!(
                    "Your plan allows {cap} open options positions and you're at the limit. Close one or upgrade for more."
                ),
            ));
        }
    }

    if should_enforce_monthly_trade_volume_cap(&billing) {
        match evaluate_volume_cap(&billing, notional) {
            VolumeCapDecision::Allow => {}
            VolumeCapDecision::Overage {
                cap,
                projected,
                ceiling,
            } => {
                // Same opt-in, bounded relief as the spot path — an options
                // order shouldn't be the one place a bot still hits a hard wall
                // after the user enabled overage.
                tracing::info!(user = %uid, %cap, %projected, %ceiling, "options: monthly volume cap exceeded within opt-in overage ceiling — allowing");
            }
            VolumeCapDecision::Block { cap, projected } => {
                return Err((
                    StatusCode::FORBIDDEN,
                    format!(
                        "Monthly trade volume cap exceeded. Projected {projected:.2}, cap {cap:.2}. Enable volume overage (with a limit) or use performance billing to trade past the volume cap."
                    ),
                ));
            }
        }
    }

    let org_id = resolve_org_id(state, uid).await;
    let risk = RiskService::new(state.cassandra.clone());
    match risk
        .check_pre_trade(org_id, uid, None, None, qty, Some(notional), None, None)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("risk check failed: {e}"),
            )
        })? {
        RiskDecision::Allow => Ok(()),
        RiskDecision::Deny { reason } => Err((
            StatusCode::FORBIDDEN,
            format!("Risk check failed: {reason}"),
        )),
    }
}

/// Book a fill's economics after it is recorded: (1) USD notional + realized PnL
/// into the daily risk metrics (so `max_daily_notional`/`max_daily_loss`
/// accumulate, including on closes), and (2) the platform volume fee on the
/// fill notional, reusing the same `users` ledger columns the spot/futures sell
/// path uses. `realized_coin` is the premium-currency PnL from
/// [`record_option_fill`]; it is converted to USD via `spot`. Best-effort.
async fn book_fill_economics(
    state: &AppState,
    user_id: &str,
    contracts: f64,
    realized_coin: Decimal,
    spot: f64,
) {
    let Ok(uid) = Uuid::parse_str(user_id) else {
        return;
    };
    let spot_dec = Decimal::from_f64(spot.max(0.0)).unwrap_or(Decimal::ZERO);
    let notional = Decimal::from_f64((contracts * spot).max(0.0)).unwrap_or(Decimal::ZERO);
    let realized_usd = realized_coin * spot_dec;

    let risk = RiskService::new(state.cassandra.clone());
    if let Err(e) = risk
        .record_daily_trade(None, uid, "user", uid, notional, realized_usd)
        .await
    {
        warn!(user_id = %user_id, "failed to record daily risk metrics: {e}");
    }

    // Volume fee on the closing fill's notional (Deribit is a CEX). Charged on
    // realizing fills (realized != 0); reuses the same `users` ledger columns
    // as the spot/futures path for consistency.
    if !realized_usd.is_zero() {
        accrue_options_volume_fee(state, uid, notional, realized_usd).await;
    }
}

/// Accrue the platform volume fee on an options realizing fill, mirroring the
/// spot/futures sell path (`api::trading`). Charged on the fill notional, not
/// on profit. No-op for non-performance (non-fee) billing models. Best-effort.
async fn accrue_options_volume_fee(
    state: &AppState,
    uid: Uuid,
    notional: Decimal,
    realized_usd: Decimal,
) {
    let Ok(billing) = load_user_billing_snapshot(state.pg_reader(), uid).await else {
        return;
    };
    let effective_bps = effective_volume_fee_bps(billing.performance_fee_bps, billing.tier);
    let volume_mode_selected =
        effective_bps > 0 && is_performance_billing_model(billing.billing_model.as_str());
    let fee = calculate_volume_fee_state(
        notional,
        realized_usd,
        billing.performance_net_realized_pnl,
        billing.performance_fee_high_water_mark,
        effective_bps,
        volume_mode_selected,
        true, // Deribit is a CEX
    );
    if let Err(e) = sqlx::query(
        r#"
        UPDATE users
        SET performance_fees_accrued = performance_fees_accrued + $1,
            performance_net_realized_pnl = $2,
            performance_fee_high_water_mark = $3,
            updated_at = NOW()
        WHERE id = $4
        "#,
    )
    .bind(fee.fee_cost)
    .bind(fee.next_net_realized_pnl)
    .bind(fee.next_high_water_mark)
    .bind(uid)
    .execute(state.pg_writer())
    .await
    {
        warn!(user_id = %uid, "failed to accrue options volume fee: {e}");
    }
}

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
    /// Options venue slug (e.g. "deribit", "deribit_testnet"). Defaults to deribit.
    #[serde(default)]
    pub venue: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ChainQuery {
    #[serde(default = "default_underlying")]
    pub underlying: String,
    /// Pick the expiry closest to this many days out. Defaults to 30.
    #[serde(default = "default_expiry_days")]
    pub target_expiry_days: u32,
    #[serde(default)]
    pub venue: Option<String>,
}

/// Query carrying just the venue (for endpoints with no other params).
#[derive(Debug, Deserialize)]
pub struct VenueQuery {
    #[serde(default)]
    pub venue: Option<String>,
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
/// Live VRP z-score for `underlying` (`None` on warm-up or fetch failure).
/// Public so the autonomous manager worker can evaluate exits.
pub async fn live_zscore(broker: &DeribitBroker, underlying: &str) -> Option<f64> {
    live_vrp_snapshot(broker, underlying)
        .await
        .ok()
        .and_then(|(snap, _)| snap.zscore)
}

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

pub async fn get_vrp(Query(q): Query<UnderlyingQuery>) -> Result<Json<VrpResponse>, ApiError> {
    let underlying = normalize_underlying(&q.underlying)?;
    let broker = read_broker(q.venue.as_deref())?;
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
    let broker = read_broker(q.venue.as_deref())?;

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
            let q = quotes
                .iter()
                .find(|q| q.instrument_name == i.instrument_name);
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
    let broker = read_broker(q.venue.as_deref())?;

    let (snap, _) = live_vrp_snapshot(&broker, &underlying).await?;
    let instruments = broker
        .fetch_instruments(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit instruments failed: {e}")))?;
    let quotes = broker
        .fetch_book_summary(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit book summary failed: {e}")))?;
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;

    // The validated edge: a DEFINED-RISK 25Δ/10Δ iron condor entered when IV is
    // rich vs realized (short body + long protective wings cap the tail). The
    // matching 50%-take-profit / 200%-stop exit lives in `evaluate_position_exit`.
    let params = VrpStraddleParams::default();
    let intent = evaluate_vrp_condor(
        &snap,
        &params,
        &instruments,
        &quotes,
        spot,
        now_ms(),
        DEFAULT_BODY_CALL_DELTA,
        DEFAULT_BODY_PUT_DELTA,
        DEFAULT_CONDOR_WING_DELTA,
    );

    let (has_signal, direction, legs, reason) = match intent {
        Some(it) => {
            let dir = match it.direction {
                VolDirection::Short => "short_condor",
                VolDirection::Long => "long_condor",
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
    /// Venue slug + the caller's stored credential for it (live routing). With
    /// no credential the order fills on paper at the venue's live mark.
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub credential_id: Option<String>,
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

/// Validate one leg and return its normalized (side, order_type).
fn validate_leg(
    instrument_name: &str,
    side: &str,
    quantity: f64,
    order_type: &str,
    price: Option<f64>,
) -> Result<(String, String), ApiError> {
    let side = side.trim().to_ascii_lowercase();
    if side != "buy" && side != "sell" {
        return Err(bad_request("side must be 'buy' or 'sell'"));
    }
    let order_type = order_type.trim().to_ascii_lowercase();
    if order_type != "market" && order_type != "limit" {
        return Err(bad_request("order_type must be 'market' or 'limit'"));
    }
    if order_type == "limit" && price.is_none() {
        return Err(bad_request("limit orders require a price"));
    }
    if !(quantity.is_finite() && quantity > 0.0) {
        return Err(bad_request("quantity must be a positive number"));
    }
    if instrument_name.trim().is_empty() {
        return Err(bad_request("instrument_name is required"));
    }
    Ok((side, order_type))
}

/// Execute one leg. Live when credentials are present; otherwise a paper fill
/// at the live mark. `side`/`order_type` must already be normalized. Public so
/// the autonomous manager worker can reuse the exact execution path.
pub async fn fill_leg(
    broker: &DeribitBroker,
    instrument: &str,
    side: &str,
    quantity: f64,
    order_type: &str,
    price: Option<f64>,
    live: bool,
) -> Result<OptionOrderResult, String> {
    if live {
        broker
            .place_live_order(instrument, side, quantity, order_type, price)
            .await
            .map_err(|e| e.to_string())
    } else {
        let ticker = broker
            .fetch_ticker(instrument)
            .await
            .map_err(|e| e.to_string())?;
        let fill = if order_type == "limit" {
            price.unwrap_or(ticker.mark_price)
        } else {
            ticker.mark_price
        };
        Ok(OptionOrderResult {
            order_id: format!("paper-{side}-{}", now_ms()),
            instrument_name: instrument.to_string(),
            direction: side.to_string(),
            filled_amount: quantity,
            average_price: fill,
            order_state: "filled".to_string(),
            paper: true,
        })
    }
}

pub async fn place_order(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<PlaceOptionOrderRequest>,
) -> Result<Json<PlaceOptionOrderResponse>, ApiError> {
    let (side, order_type) = validate_leg(
        &req.instrument_name,
        &req.side,
        req.quantity,
        &req.order_type,
        req.price,
    )?;

    let broker = order_broker(&user.id, req.venue.as_deref(), req.credential_id.as_deref()).await?;

    // Pre-trade risk gate — same limits as the spot/futures path, user-scoped.
    let underlying = underlying_of(&req.instrument_name);
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;
    risk_gate(&state, &user.id, req.quantity, req.quantity * spot).await?;

    let live = broker.has_live_credentials();
    let result = fill_leg(
        &broker,
        &req.instrument_name,
        &side,
        req.quantity,
        &order_type,
        req.price,
        live,
    )
    .await
    .map_err(|e| upstream(format!("deribit order failed: {e}")))?;

    if live {
        info!(user_id = %user.id, instrument = %result.instrument_name, side = %side, order_id = %result.order_id, "options order routed to deribit");
    } else {
        warn!(user_id = %user.id, instrument = %req.instrument_name, side = %side, "options order simulated (no DERIBIT credentials)");
    }

    // Persist the fill + fold it into the user's net position (best-effort),
    // then book the USD notional + realized PnL into daily risk metrics.
    if result.filled_amount > 0.0 {
        match record_option_fill(
            &state.cassandra,
            &user.id,
            &result.instrument_name,
            &side,
            result.filled_amount,
            result.average_price,
            result.paper,
            &result.order_id,
            None,
        )
        .await
        {
            Ok(realized) => {
                book_fill_economics(&state, &user.id, result.filled_amount, realized, spot).await
            }
            Err(e) => warn!(user_id = %user.id, "failed to persist option fill: {e}"),
        }
    }

    let message = if live {
        "Order placed on Deribit.".to_string()
    } else {
        "Paper fill at live mark — set DERIBIT_CLIENT_ID/SECRET for live routing.".to_string()
    };
    Ok(Json(PlaceOptionOrderResponse {
        success: true,
        paper: result.paper,
        order_id: result.order_id,
        instrument_name: result.instrument_name,
        side,
        filled_amount: result.filled_amount,
        average_price: result.average_price,
        order_state: result.order_state,
        message,
    }))
}

/* --------------------------- multi-leg order --------------------------- */

#[derive(Debug, Deserialize)]
pub struct OrderLegRequest {
    pub instrument_name: String,
    pub side: String,
    pub quantity: f64,
    #[serde(default = "default_order_type")]
    pub order_type: String,
    #[serde(default)]
    pub price: Option<f64>,
}

#[derive(Debug, Deserialize)]
pub struct PlaceMultiLegRequest {
    /// 1–4 legs executed all-or-nothing. A 2-leg same-strike call+put is a
    /// straddle; the legs are unit-agnostic so strangles/spreads work too.
    pub legs: Vec<OrderLegRequest>,
    /// Optional label for logs/echo (e.g. "short_straddle").
    #[serde(default)]
    pub strategy: Option<String>,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub credential_id: Option<String>,
    /// "limit" (default) prices each leg at the live mid for price improvement
    /// vs. crossing the spread; "market" crosses for guaranteed immediate fill.
    #[serde(default)]
    pub execution: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct LegFill {
    pub instrument_name: String,
    pub side: String,
    pub filled_amount: f64,
    pub average_price: f64,
    pub order_state: String,
    pub order_id: String,
    /// "filled" | "resting" (limit awaiting fill) | "rolled_back" | "rejected".
    pub status: String,
}

#[derive(Debug, Serialize)]
pub struct MultiLegOrderResponse {
    /// `true` only if EVERY leg filled.
    pub success: bool,
    pub paper: bool,
    pub strategy: Option<String>,
    pub legs: Vec<LegFill>,
    pub message: String,
}

fn leg_fill(r: &OptionOrderResult, status: &str) -> LegFill {
    LegFill {
        instrument_name: r.instrument_name.clone(),
        side: r.direction.clone(),
        filled_amount: r.filled_amount,
        average_price: r.average_price,
        order_state: r.order_state.clone(),
        order_id: r.order_id.clone(),
        status: status.to_string(),
    }
}

/// A normalized, pre-validated leg ready to execute.
pub struct LegSpec {
    pub instrument_name: String,
    pub side: String,
    pub quantity: f64,
    pub order_type: String,
    pub price: Option<f64>,
}

/// When `execution` is "limit" (the default), reprice each leg to the live MID
/// (best_bid+best_ask)/2 so we don't cross the full spread on the wide OTM wings
/// — the single biggest net-P&L lever the backtests found. Legs without a
/// two-sided book are left as-is (market). "market" skips this entirely.
async fn apply_limit_at_mid(
    broker: &DeribitBroker,
    specs: &mut [LegSpec],
    execution: Option<&str>,
) {
    if matches!(execution, Some("market")) {
        return;
    }
    for s in specs.iter_mut() {
        if let Ok((Some(bid), Some(ask))) = broker.fetch_best_bid_ask(&s.instrument_name).await {
            if bid > 0.0 && ask >= bid {
                // Round to the BTC/ETH option tick (0.0001).
                let mid = ((bid + ask) / 2.0 * 10_000.0).round() / 10_000.0;
                if mid > 0.0 {
                    s.order_type = "limit".to_string();
                    s.price = Some(mid);
                }
            }
        }
    }
}

/// Result of an all-or-nothing multi-leg execution.
pub struct MultiLegOutcome {
    pub success: bool,
    pub paper: bool,
    pub legs: Vec<LegFill>,
    pub message: String,
}

/// Execute pre-validated legs all-or-nothing. Legs run sequentially; on the
/// first failure, already-filled legs are immediately unwound with offsetting
/// market orders so the caller is never left holding a naked position.
/// (Deribit's true atomic primitive is a combo instrument; this rollback path
/// is the safe, venue-agnostic equivalent and works in paper mode too.)
///
/// Shared by the HTTP handler and the `options_probe` binary so both exercise
/// the exact same execution logic.
pub async fn execute_multi_leg(broker: &DeribitBroker, legs: &[LegSpec]) -> MultiLegOutcome {
    let live = broker.has_live_credentials();

    // Paper mode is trivially atomic — fill every leg at its mark.
    if !live {
        let mut fills = Vec::with_capacity(legs.len());
        for leg in legs {
            match fill_leg(
                broker,
                &leg.instrument_name,
                &leg.side,
                leg.quantity,
                &leg.order_type,
                leg.price,
                false,
            )
            .await
            {
                Ok(r) => fills.push(leg_fill(&r, "filled")),
                Err(e) => {
                    for f in fills.iter_mut() {
                        f.status = "rolled_back".to_string();
                    }
                    return MultiLegOutcome {
                        success: false,
                        paper: true,
                        legs: fills,
                        message: format!(
                            "Paper leg '{}' could not be priced: {e}",
                            leg.instrument_name
                        ),
                    };
                }
            }
        }
        return MultiLegOutcome {
            success: true,
            paper: true,
            legs: fills,
            message: "Paper fill at live marks (all legs) — set DERIBIT_CLIENT_ID/SECRET for live routing.".to_string(),
        };
    }

    // Live: place sequentially, roll back on the first failure.
    let mut placed: Vec<OptionOrderResult> = Vec::with_capacity(legs.len());
    let mut fills: Vec<LegFill> = Vec::with_capacity(legs.len());
    for (idx, leg) in legs.iter().enumerate() {
        match fill_leg(
            broker,
            &leg.instrument_name,
            &leg.side,
            leg.quantity,
            &leg.order_type,
            leg.price,
            true,
        )
        .await
        {
            Ok(r) => {
                if r.filled_amount > 0.0 {
                    // Filled (market, or a marketable limit that crossed).
                    fills.push(leg_fill(&r, "filled"));
                    placed.push(r);
                } else {
                    // A limit order resting on the book — placed, not yet filled.
                    // Don't add to `placed` (nothing to unwind) and don't treat
                    // it as a hard failure; the position manager / user works the
                    // resting order. This is the limit-at-mid execution path.
                    fills.push(leg_fill(&r, "resting"));
                }
            }
            Err(e) => {
                // Unwind every already-filled leg with an offsetting market order.
                let mut unwind_errors: Vec<String> = Vec::new();
                for p in placed.iter().rev() {
                    if p.filled_amount <= 0.0 {
                        continue;
                    }
                    let opp = if p.direction == "buy" { "sell" } else { "buy" };
                    if let Err(ue) = broker
                        .place_live_order(&p.instrument_name, opp, p.filled_amount, "market", None)
                        .await
                    {
                        unwind_errors.push(format!("{}: {ue}", p.instrument_name));
                    }
                }
                for f in fills.iter_mut() {
                    f.status = "rolled_back".to_string();
                }
                fills.push(LegFill {
                    instrument_name: leg.instrument_name.clone(),
                    side: leg.side.clone(),
                    filled_amount: 0.0,
                    average_price: 0.0,
                    order_state: "rejected".to_string(),
                    order_id: String::new(),
                    status: "rejected".to_string(),
                });
                let message = if unwind_errors.is_empty() {
                    format!(
                        "Leg {} failed ({e}); {} prior leg(s) were unwound — no naked position.",
                        idx + 1,
                        placed.len()
                    )
                } else {
                    format!(
                        "Leg {} failed ({e}); UNWIND FAILED for [{}] — MANUAL ACTION NEEDED.",
                        idx + 1,
                        unwind_errors.join("; ")
                    )
                };
                return MultiLegOutcome {
                    success: false,
                    paper: false,
                    legs: fills,
                    message,
                };
            }
        }
    }

    let all_filled = fills.iter().all(|f| f.status == "filled");
    let resting = fills.iter().filter(|f| f.status == "resting").count();
    MultiLegOutcome {
        success: all_filled,
        paper: false,
        legs: fills,
        message: if all_filled {
            "All legs filled on Deribit.".to_string()
        } else {
            format!("{resting} limit leg(s) resting at mid — awaiting fill (work or cancel them in the positions panel).")
        },
    }
}

/// Place a multi-leg option order all-or-nothing (see [`execute_multi_leg`]).
pub async fn place_multi_leg(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<PlaceMultiLegRequest>,
) -> Result<Json<MultiLegOrderResponse>, ApiError> {
    if req.legs.is_empty() || req.legs.len() > 4 {
        return Err(bad_request("a multi-leg order needs between 1 and 4 legs"));
    }
    // Validate every leg up front — nothing is placed unless all are valid.
    let mut specs: Vec<LegSpec> = Vec::with_capacity(req.legs.len());
    for leg in &req.legs {
        let (side, order_type) = validate_leg(
            &leg.instrument_name,
            &leg.side,
            leg.quantity,
            &leg.order_type,
            leg.price,
        )?;
        specs.push(LegSpec {
            instrument_name: leg.instrument_name.clone(),
            side,
            quantity: leg.quantity,
            order_type,
            price: leg.price,
        });
    }

    let broker = order_broker(&user.id, req.venue.as_deref(), req.credential_id.as_deref()).await?;

    // Pre-trade risk gate per leg — nothing is placed unless every leg passes.
    // (Legs of a straddle share an underlying; spot is fetched once.)
    let underlying = underlying_of(&specs[0].instrument_name);
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;
    for spec in &specs {
        risk_gate(&state, &user.id, spec.quantity, spec.quantity * spot).await?;
    }

    // Price each leg at the live mid (default) for spread improvement.
    apply_limit_at_mid(&broker, &mut specs, req.execution.as_deref()).await;

    let outcome = execute_multi_leg(&broker, &specs).await;

    if outcome.success {
        info!(user_id = %user.id, legs = specs.len(), paper = outcome.paper, "multi-leg options order filled");
    } else {
        warn!(user_id = %user.id, "multi-leg options order failed and rolled back: {}", outcome.message);
    }

    // Persist only the legs that actually filled (best-effort). Rolled-back /
    // rejected legs net to flat and must not touch positions.
    let strategy = req.strategy.as_deref();
    for leg in &outcome.legs {
        if leg.status == "filled" && leg.filled_amount > 0.0 {
            match record_option_fill(
                &state.cassandra,
                &user.id,
                &leg.instrument_name,
                &leg.side,
                leg.filled_amount,
                leg.average_price,
                outcome.paper,
                &leg.order_id,
                strategy,
            )
            .await
            {
                Ok(realized) => {
                    book_fill_economics(&state, &user.id, leg.filled_amount, realized, spot).await
                }
                Err(e) => warn!(user_id = %user.id, "failed to persist multi-leg fill: {e}"),
            }
        }
    }

    Ok(Json(MultiLegOrderResponse {
        success: outcome.success,
        paper: outcome.paper,
        strategy: req.strategy,
        legs: outcome.legs,
        message: outcome.message,
    }))
}

/* --------------------------- positions / orders --------------------------- */

#[derive(Debug, Serialize)]
pub struct PositionView {
    pub instrument_name: String,
    pub underlying: String,
    /// Signed: positive = long, negative = short.
    pub net_quantity: f64,
    /// Average entry premium (in the underlying's units).
    pub avg_entry_price: f64,
    /// Current mark from Deribit, if reachable.
    pub mark_price: Option<f64>,
    pub realized_pnl: f64,
    /// `net_quantity * (mark - avg_entry)`; `None` if the mark is unavailable.
    pub unrealized_pnl: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct PositionsResponse {
    pub positions: Vec<PositionView>,
}

fn dec_to_f64(v: scylla::value::CqlDecimal) -> Result<f64, ApiError> {
    from_cassandra_decimal(v)
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("decimal decode: {e}"),
            )
        })
        .map(|d| d.to_f64().unwrap_or(0.0))
}

/// Open option positions for the caller, marked to the live Deribit price with
/// realized + unrealized PnL.
pub async fn get_positions(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Query(q): Query<VenueQuery>,
) -> Result<Json<PositionsResponse>, ApiError> {
    let rows: Vec<OptionPositionRow> =
        read_positions(&state.cassandra, &user.id)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("read positions: {e}"),
                )
            })?;

    let broker = read_broker(q.venue.as_deref())?;
    let mut positions = Vec::new();
    for r in rows {
        let net = dec_to_f64(r.net_quantity)?;
        if net.abs() < 1e-12 {
            continue; // flat — skip closed positions
        }
        let avg = dec_to_f64(r.avg_entry_price)?;
        let realized = dec_to_f64(r.realized_pnl)?;
        // Options mark off their own ticker; perp hedge rows mark off spot.
        let mark = if is_option_instrument(&r.instrument_name) {
            broker
                .fetch_ticker(&r.instrument_name)
                .await
                .ok()
                .map(|t| t.mark_price)
        } else {
            broker.fetch_spot_price(&r.underlying).await.ok()
        };
        let unrealized = mark.map(|m| net * (m - avg));
        positions.push(PositionView {
            instrument_name: r.instrument_name,
            underlying: r.underlying,
            net_quantity: net,
            avg_entry_price: avg,
            mark_price: mark,
            realized_pnl: realized,
            unrealized_pnl: unrealized,
        });
    }
    positions.sort_by(|a, b| a.instrument_name.cmp(&b.instrument_name));
    Ok(Json(PositionsResponse { positions }))
}

#[derive(Debug, Serialize)]
pub struct OrderView {
    pub timestamp_ms: i64,
    pub order_id: String,
    pub instrument_name: String,
    pub underlying: String,
    pub side: String,
    pub quantity: f64,
    pub price: f64,
    pub paper: bool,
    pub strategy: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OrdersResponse {
    pub orders: Vec<OrderView>,
}

/// Recent option fills for the caller, newest first.
pub async fn get_orders(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
) -> Result<Json<OrdersResponse>, ApiError> {
    let rows: Vec<OptionOrderRow> =
        read_orders(&state.cassandra, &user.id, 200)
            .await
            .map_err(|e| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("read orders: {e}"),
                )
            })?;

    let mut orders = Vec::with_capacity(rows.len());
    for r in rows {
        orders.push(OrderView {
            timestamp_ms: r.timestamp.0,
            order_id: r.order_id,
            instrument_name: r.instrument_name,
            underlying: r.underlying,
            side: r.side,
            quantity: dec_to_f64(r.quantity)?,
            price: dec_to_f64(r.price)?,
            paper: r.paper,
            strategy: r.strategy.filter(|s| !s.is_empty()),
        });
    }
    Ok(Json(OrdersResponse { orders }))
}

/* --------------------------- risk / hedge / close --------------------------- */

#[derive(Debug, Serialize)]
pub struct PositionRisk {
    pub instrument_name: String,
    pub net_quantity: f64,
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
    pub mark: Option<f64>,
    pub days_to_expiry: f64,
    /// "hold" | "close" | "roll".
    pub exit_action: String,
    pub exit_reason: String,
}

#[derive(Debug, Serialize)]
pub struct HedgeSuggestion {
    pub side: String,
    pub coin: f64,
    pub usd_notional: f64,
    pub contract_usd: f64,
    /// USD notional rounded to the venue's contract size.
    pub usd_rounded: f64,
}

#[derive(Debug, Serialize)]
pub struct RiskResponse {
    pub underlying: String,
    pub spot: f64,
    pub zscore: Option<f64>,
    pub net_delta: f64,
    pub net_gamma: f64,
    pub net_vega: f64,
    pub net_theta: f64,
    pub suggested_hedge: Option<HedgeSuggestion>,
    pub positions: Vec<PositionRisk>,
}

/// Net Greeks across the caller's open positions for `underlying`, a suggested
/// delta hedge, and per-position exit/roll recommendations vs. the live signal.
pub async fn get_risk(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Query(q): Query<UnderlyingQuery>,
) -> Result<Json<RiskResponse>, ApiError> {
    let underlying = normalize_underlying(&q.underlying)?;
    let broker = read_broker(q.venue.as_deref())?;

    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;
    // z-score is advisory here — tolerate a transient history failure.
    let zscore = live_vrp_snapshot(&broker, &underlying)
        .await
        .ok()
        .and_then(|(snap, _)| snap.zscore);
    let instruments = broker
        .fetch_instruments(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit instruments failed: {e}")))?;
    let rows = read_positions(&state.cassandra, &user.id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("read positions: {e}"),
            )
        })?;

    let cfg = ExitConfig::default();
    let now = now_ms();
    let mut greeks: Vec<PositionGreeks> = Vec::new();
    let mut perp_delta = 0.0;
    let mut positions: Vec<PositionRisk> = Vec::new();

    for r in rows {
        let net = dec_to_f64(r.net_quantity)?;
        if net.abs() < 1e-12 || !r.underlying.eq_ignore_ascii_case(&underlying) {
            continue;
        }
        if is_option_instrument(&r.instrument_name) {
            let ticker = broker.fetch_ticker(&r.instrument_name).await.ok();
            let (delta, gamma, vega, theta, mark) = ticker
                .as_ref()
                .map(|t| (t.delta, t.gamma, t.vega, t.theta, Some(t.mark_price)))
                .unwrap_or((0.0, 0.0, 0.0, 0.0, None));
            greeks.push(PositionGreeks {
                net_qty: net,
                delta,
                gamma,
                vega,
                theta,
            });
            let expiry = instruments
                .iter()
                .find(|i| i.instrument_name == r.instrument_name)
                .map(|i| i.expiration_ms);
            let days = expiry
                .map(|e| (e - now) as f64 / 86_400_000.0)
                .unwrap_or(0.0);
            // Unknown expiry → push it far out so we don't false-trigger a roll.
            let expiry_for_eval = expiry.unwrap_or(now + 365 * 86_400_000);
            // Drive the take-profit / stop off entry premium vs the live mark;
            // mark = -1 (None) makes the P&L rules no-op, leaving z/expiry only.
            let avg_entry = dec_to_f64(r.avg_entry_price)?;
            let mark_for_exit = mark.unwrap_or(-1.0);
            let decision = evaluate_position_exit(
                net,
                avg_entry,
                mark_for_exit,
                zscore,
                expiry_for_eval,
                now,
                &cfg,
            );
            positions.push(PositionRisk {
                instrument_name: r.instrument_name,
                net_quantity: net,
                delta,
                gamma,
                vega,
                theta,
                mark,
                days_to_expiry: days,
                exit_action: decision.action.as_str().to_string(),
                exit_reason: decision.reason,
            });
        } else {
            // Perp hedge leg: delta-one, no option Greeks.
            perp_delta += net;
            positions.push(PositionRisk {
                instrument_name: r.instrument_name,
                net_quantity: net,
                delta: 1.0,
                gamma: 0.0,
                vega: 0.0,
                theta: 0.0,
                mark: Some(spot),
                days_to_expiry: 0.0,
                exit_action: "hold".to_string(),
                exit_reason: "perp delta hedge".to_string(),
            });
        }
    }

    let mut net = aggregate_greeks(&greeks);
    net.delta += perp_delta;

    let suggested_hedge = delta_hedge(net.delta, spot, MIN_HEDGE_COIN).map(|h| {
        let contract_usd = perp_contract_usd(&underlying);
        let usd_rounded = (h.usd_notional / contract_usd).round() * contract_usd;
        HedgeSuggestion {
            side: h.side,
            coin: h.coin,
            usd_notional: h.usd_notional,
            contract_usd,
            usd_rounded,
        }
    });

    positions.sort_by(|a, b| a.instrument_name.cmp(&b.instrument_name));
    Ok(Json(RiskResponse {
        underlying,
        spot,
        zscore,
        net_delta: net.delta,
        net_gamma: net.gamma,
        net_vega: net.vega,
        net_theta: net.theta,
        suggested_hedge,
        positions,
    }))
}

#[derive(Debug, Deserialize)]
pub struct RollRequest {
    pub instrument_name: String,
    /// Reopen at the expiry closest to this many days out. Defaults to 30.
    #[serde(default = "default_expiry_days")]
    pub target_expiry_days: u32,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub credential_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct RollResponse {
    pub success: bool,
    pub paper: bool,
    pub closed: LegFill,
    /// `None` if the reopen leg was skipped (no expiry/strike, or risk-blocked).
    pub opened: Option<LegFill>,
    pub message: String,
}

/// Atomic-ish roll: close the position and reopen the same kind/direction at the
/// ATM strike of the target expiry. The close (risk-reducing) is never gated;
/// the reopen IS risk-gated — if it is blocked, the position is left flat
/// (closed) rather than naked, and the response says so.
pub async fn roll_position(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<RollRequest>,
) -> Result<Json<RollResponse>, ApiError> {
    if !is_option_instrument(&req.instrument_name) {
        return Err(bad_request("roll only applies to option positions"));
    }
    let row = read_positions(&state.cassandra, &user.id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("read positions: {e}"),
            )
        })?
        .into_iter()
        .find(|r| r.instrument_name == req.instrument_name)
        .ok_or_else(|| bad_request("no open position for that instrument"))?;
    let net = dec_to_f64(row.net_quantity)?;
    if net.abs() < 1e-12 {
        return Err(bad_request("position is already flat"));
    }
    let kind = if req.instrument_name.ends_with("-C") {
        OptionKind::Call
    } else {
        OptionKind::Put
    };
    let underlying = underlying_of(&req.instrument_name);
    let broker = order_broker(&user.id, req.venue.as_deref(), req.credential_id.as_deref()).await?;
    let live = broker.has_live_credentials();
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;

    // 1) Close the existing position (offsetting market order).
    let close_side = if net > 0.0 { "sell" } else { "buy" };
    let qty = net.abs();
    let closed = fill_leg(
        &broker,
        &req.instrument_name,
        close_side,
        qty,
        "market",
        None,
        live,
    )
    .await
    .map_err(|e| upstream(format!("roll close failed: {e}")))?;
    if closed.filled_amount > 0.0 {
        match record_option_fill(
            &state.cassandra,
            &user.id,
            &closed.instrument_name,
            close_side,
            closed.filled_amount,
            closed.average_price,
            closed.paper,
            &closed.order_id,
            Some("roll_close"),
        )
        .await
        {
            Ok(realized) => {
                book_fill_economics(&state, &user.id, closed.filled_amount, realized, spot).await
            }
            Err(e) => warn!(user_id = %user.id, "failed to persist roll close: {e}"),
        }
    }
    let closed_fill = leg_fill(&closed, "filled");

    // 2) Find the ATM strike of the same kind at the target expiry.
    let instruments = broker
        .fetch_instruments(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit instruments failed: {e}")))?;
    let Some(expiry) = pick_expiry(&instruments, req.target_expiry_days) else {
        return Ok(Json(RollResponse {
            success: true,
            paper: closed.paper,
            closed: closed_fill,
            opened: None,
            message: "Closed — but no future expiry found to reopen.".to_string(),
        }));
    };
    let candidates: Vec<OptionInstrument> = instruments
        .into_iter()
        .filter(|i| i.expiration_ms == expiry && i.kind == kind)
        .collect();
    let Some(atm) = nearest_strike(&candidates, spot) else {
        return Ok(Json(RollResponse {
            success: true,
            paper: closed.paper,
            closed: closed_fill,
            opened: None,
            message: "Closed — but no ATM strike at the target expiry to reopen.".to_string(),
        }));
    };
    let new_instrument = atm.instrument_name.clone();

    // 3) Risk-gate the reopen; if blocked, stay flat (closed) — never naked.
    if let Err((_, reason)) = risk_gate(&state, &user.id, qty, qty * spot).await {
        return Ok(Json(RollResponse {
            success: true,
            paper: closed.paper,
            closed: closed_fill,
            opened: None,
            message: format!("Closed — reopen blocked by risk: {reason}"),
        }));
    }

    // 4) Reopen the same direction at the new strike/expiry.
    let open_side = if net > 0.0 { "buy" } else { "sell" };
    let opened = fill_leg(
        &broker,
        &new_instrument,
        open_side,
        qty,
        "market",
        None,
        live,
    )
    .await
    .map_err(|e| upstream(format!("roll reopen failed: {e}")))?;
    if opened.filled_amount > 0.0 {
        match record_option_fill(
            &state.cassandra,
            &user.id,
            &opened.instrument_name,
            open_side,
            opened.filled_amount,
            opened.average_price,
            opened.paper,
            &opened.order_id,
            Some("roll_open"),
        )
        .await
        {
            Ok(realized) => {
                book_fill_economics(&state, &user.id, opened.filled_amount, realized, spot).await
            }
            Err(e) => warn!(user_id = %user.id, "failed to persist roll open: {e}"),
        }
    }

    info!(user_id = %user.id, from = %req.instrument_name, to = %new_instrument, paper = opened.paper, "rolled option position");
    Ok(Json(RollResponse {
        success: true,
        paper: opened.paper,
        closed: closed_fill,
        opened: Some(leg_fill(&opened, "filled")),
        message: format!("Rolled {} → {}", req.instrument_name, new_instrument),
    }))
}

#[derive(Debug, Deserialize)]
pub struct ClosePositionRequest {
    pub instrument_name: String,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub credential_id: Option<String>,
}

/// Close an open position by routing an offsetting market order for its full
/// net size. Realized PnL is folded in by [`record_option_fill`].
pub async fn close_position(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<ClosePositionRequest>,
) -> Result<Json<PlaceOptionOrderResponse>, ApiError> {
    let row = read_positions(&state.cassandra, &user.id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("read positions: {e}"),
            )
        })?
        .into_iter()
        .find(|r| r.instrument_name == req.instrument_name)
        .ok_or_else(|| bad_request("no open position for that instrument"))?;

    let net = dec_to_f64(row.net_quantity)?;
    if net.abs() < 1e-12 {
        return Err(bad_request("position is already flat"));
    }
    let side = if net > 0.0 { "sell" } else { "buy" };
    let qty = net.abs();

    let broker = order_broker(&user.id, req.venue.as_deref(), req.credential_id.as_deref()).await?;
    let live = broker.has_live_credentials();
    let result = fill_leg(
        &broker,
        &req.instrument_name,
        side,
        qty,
        "market",
        None,
        live,
    )
    .await
    .map_err(|e| upstream(format!("deribit close failed: {e}")))?;

    // Closing is risk-reducing, so it is NOT blocked by the pre-trade gate —
    // but its realized PnL is still booked into daily metrics (feeds max_daily_loss).
    if result.filled_amount > 0.0 {
        match record_option_fill(
            &state.cassandra,
            &user.id,
            &result.instrument_name,
            side,
            result.filled_amount,
            result.average_price,
            result.paper,
            &result.order_id,
            Some("close"),
        )
        .await
        {
            Ok(realized) => {
                if let Ok(spot) = broker
                    .fetch_spot_price(&underlying_of(&req.instrument_name))
                    .await
                {
                    book_fill_economics(&state, &user.id, result.filled_amount, realized, spot)
                        .await;
                }
            }
            Err(e) => warn!(user_id = %user.id, "failed to persist close fill: {e}"),
        }
    }

    info!(user_id = %user.id, instrument = %req.instrument_name, side, paper = result.paper, "closed option position");
    Ok(Json(PlaceOptionOrderResponse {
        success: true,
        paper: result.paper,
        order_id: result.order_id,
        instrument_name: result.instrument_name,
        side: side.to_string(),
        filled_amount: result.filled_amount,
        average_price: result.average_price,
        order_state: result.order_state,
        message: "Position close routed.".to_string(),
    }))
}

#[derive(Debug, Deserialize)]
pub struct HedgeRequest {
    #[serde(default = "default_underlying")]
    pub underlying: String,
    #[serde(default)]
    pub venue: Option<String>,
    #[serde(default)]
    pub credential_id: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct HedgeResponse {
    pub hedged: bool,
    pub paper: bool,
    pub net_delta_before: f64,
    pub side: Option<String>,
    pub coin: f64,
    pub usd_notional: f64,
    pub perp_instrument: Option<String>,
    pub message: String,
}

/// Flatten the caller's net delta for `underlying` by routing a perpetual
/// order. Tracks the hedge as a coin-denominated position so repeated calls
/// converge. NOTE: perp size is rounded to the venue's USD contract size; the
/// internal delta is tracked in coin units (a documented approximation of
/// inverse-perp accounting — validate sizing on testnet before live use).
pub async fn hedge(
    State(state): State<AppState>,
    axum::extract::Extension(user): axum::extract::Extension<UserInfo>,
    Json(req): Json<HedgeRequest>,
) -> Result<Json<HedgeResponse>, ApiError> {
    let underlying = normalize_underlying(&req.underlying)?;
    let broker = order_broker(&user.id, req.venue.as_deref(), req.credential_id.as_deref()).await?;
    let spot = broker
        .fetch_spot_price(&underlying)
        .await
        .map_err(|e| upstream(format!("deribit spot failed: {e}")))?;

    let rows = read_positions(&state.cassandra, &user.id)
        .await
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("read positions: {e}"),
            )
        })?;
    let mut net_delta = 0.0;
    for r in rows {
        let net = dec_to_f64(r.net_quantity)?;
        if net.abs() < 1e-12 || !r.underlying.eq_ignore_ascii_case(&underlying) {
            continue;
        }
        if is_option_instrument(&r.instrument_name) {
            if let Ok(t) = broker.fetch_ticker(&r.instrument_name).await {
                net_delta += net * t.delta;
            }
        } else {
            net_delta += net;
        }
    }

    let Some(h) = delta_hedge(net_delta, spot, MIN_HEDGE_COIN) else {
        return Ok(Json(HedgeResponse {
            hedged: false,
            paper: !broker.has_live_credentials(),
            net_delta_before: net_delta,
            side: None,
            coin: 0.0,
            usd_notional: 0.0,
            perp_instrument: None,
            message: format!(
                "Net delta {net_delta:+.4} within ±{MIN_HEDGE_COIN} dead-band — no hedge needed."
            ),
        }));
    };

    let contract_usd = perp_contract_usd(&underlying);
    let usd = ((h.usd_notional / contract_usd).round() * contract_usd).max(contract_usd);
    let perp = perp_instrument(&underlying);
    let live = broker.has_live_credentials();

    let (order_id, paper, avg_price) = if live {
        let r = broker
            .place_live_order(&perp, &h.side, usd, "market", None)
            .await
            .map_err(|e| upstream(format!("deribit hedge failed: {e}")))?;
        let px = if r.average_price > 0.0 {
            r.average_price
        } else {
            spot
        };
        (r.order_id, false, px)
    } else {
        (format!("paper-hedge-{}", now_ms()), true, spot)
    };

    // Track the hedge in coin units so net delta converges across calls. The
    // perp position stores `price = avg_price` in USD (not coin premium), so its
    // realized PnL from `record_option_fill` is ALREADY in USD — record it into
    // daily metrics directly (do NOT ×spot like the option path does).
    match record_option_fill(
        &state.cassandra,
        &user.id,
        &perp,
        &h.side,
        h.coin,
        avg_price,
        paper,
        &order_id,
        Some("delta_hedge"),
    )
    .await
    {
        Ok(realized_usd) => {
            if let Ok(uid) = Uuid::parse_str(&user.id) {
                let notional = Decimal::from_f64(h.coin * spot).unwrap_or(Decimal::ZERO);
                let risk = RiskService::new(state.cassandra.clone());
                if let Err(e) = risk
                    .record_daily_trade(None, uid, "user", uid, notional, realized_usd)
                    .await
                {
                    warn!(user_id = %user.id, "failed to record hedge daily metrics: {e}");
                }
            }
        }
        Err(e) => warn!(user_id = %user.id, "failed to persist hedge fill: {e}"),
    }

    info!(user_id = %user.id, perp = %perp, side = %h.side, coin = h.coin, paper, "routed delta hedge");
    Ok(Json(HedgeResponse {
        hedged: true,
        paper,
        net_delta_before: net_delta,
        side: Some(h.side),
        coin: h.coin,
        usd_notional: usd,
        perp_instrument: Some(perp),
        message: if paper {
            "Paper delta hedge recorded at spot — set DERIBIT_CLIENT_ID/SECRET for live routing."
                .to_string()
        } else {
            "Delta hedge routed on Deribit perpetual.".to_string()
        },
    }))
}
