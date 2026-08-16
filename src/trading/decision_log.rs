//! Per-evaluation decision journal — every bot "shows its work".
//!
//! The trading engine is order-centric: until this module existed, the only
//! user-visible persistence was an actual BUY/SELL in Postgres `trading_history`.
//! A bot that was holding, warming up, or being gated wrote NOTHING, so it
//! looked dead even while evaluating every candle. That was the root of the
//! "no logs, no indicators, no feedback" complaint.
//!
//! Every branch of `process_signal_for_bot` now records a [`DecisionRecord`]
//! here describing what the engine decided this bar and why. The records land
//! in the Cassandra `bot_decision_log` table (90-day TTL) and surface via
//! `GET /api/bots/{id}/decisions`. Trades still also go to `trading_history`;
//! this is the human-readable activity feed alongside it.

use anyhow::Result;
use rust_decimal::Decimal;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use uuid::Uuid;

use crate::database::CassandraClient;
use crate::database::cassandra_helpers::to_cassandra_decimal;

/// Canonical action codes written to `bot_decision_log.action`. Kept as
/// `&'static str` constants (not an enum) so call sites stay terse and the
/// frontend can switch on the raw string without a shared schema.
pub mod action {
    /// Not enough history yet to evaluate (e.g. warming up a 800-bar trend MA).
    pub const WARMUP: &str = "WARMUP";
    /// Evaluated, decided to do nothing this bar (the normal resting state).
    pub const HOLD: &str = "HOLD";
    /// Trend gate flipped the bot into a full position.
    pub const ENTER: &str = "ENTER";
    /// Trend gate flipped the bot to cash.
    pub const EXIT: &str = "EXIT";
    /// Partial de-risk / re-risk to a target exposure (Balanced Shield).
    pub const REBALANCE: &str = "REBALANCE";
    /// A strategy signal cleared every gate and an order was placed.
    pub const TRADE: &str = "TRADE";
    /// A signal was generated but suppressed (HOLD recommendation, confidence
    /// too low, or the only-best-signal gate said no).
    pub const SUPPRESSED: &str = "SUPPRESSED";
    /// The regime filter classified the market as non-trading — holding cash.
    pub const REGIME_HOLD: &str = "REGIME_HOLD";
    /// The user's volatility / volume filter put the market outside its trading
    /// band — no new entries until it comes back in.
    pub const FILTER_HOLD: &str = "FILTER_HOLD";
    /// No signal could be produced (missing strategy/calculator for the stream).
    pub const NO_SIGNAL: &str = "NO_SIGNAL";
    /// An attempted action (entry/exit/rebalance) failed and will be retried.
    pub const ERROR: &str = "ERROR";
}

/// One row of the decision journal. Required fields (`action`, `reason`,
/// `symbol`, `price`) are set via [`DecisionRecord::new`]; optional context is
/// layered on with the `with_*` builders so each call site only fills in what
/// is relevant to that branch.
#[derive(Debug, Clone)]
pub struct DecisionRecord {
    pub action: &'static str,
    pub reason: String,
    pub symbol: String,
    /// Mark price the decision was made at. `None` for portfolio/pool bots
    /// (e.g. funding-fade) where no single price is meaningful.
    pub price: Option<Decimal>,
    pub recommendation: Option<String>,
    pub confidence: Option<Decimal>,
    pub rsi: Option<Decimal>,
    pub macd: Option<Decimal>,
    pub short_ema: Option<Decimal>,
    pub vwap: Option<Decimal>,
    pub trend_ma: Option<Decimal>,
    pub above_trend: Option<bool>,
}

impl DecisionRecord {
    pub fn new(
        action: &'static str,
        reason: impl Into<String>,
        symbol: impl Into<String>,
        price: Decimal,
    ) -> Self {
        Self {
            action,
            reason: reason.into(),
            symbol: symbol.into(),
            price: Some(price),
            recommendation: None,
            confidence: None,
            rsi: None,
            macd: None,
            short_ema: None,
            vwap: None,
            trend_ma: None,
            above_trend: None,
        }
    }

    /// Construct a priceless event row — for portfolio/pool bots (funding-fade,
    /// cash-and-carry) where no single mark price is meaningful.
    pub fn event(
        action: &'static str,
        reason: impl Into<String>,
        symbol: impl Into<String>,
    ) -> Self {
        Self {
            action,
            reason: reason.into(),
            symbol: symbol.into(),
            price: None,
            recommendation: None,
            confidence: None,
            rsi: None,
            macd: None,
            short_ema: None,
            vwap: None,
            trend_ma: None,
            above_trend: None,
        }
    }

    /// Attach the strategy signal that drove (or was suppressed at) this bar.
    pub fn with_signal(mut self, recommendation: impl Into<String>, confidence: Decimal) -> Self {
        self.recommendation = Some(recommendation.into());
        self.confidence = Some(confidence);
        self
    }

    /// Attach the indicator snapshot computed this bar.
    pub fn with_indicators(
        mut self,
        rsi: Decimal,
        macd: Decimal,
        short_ema: Decimal,
        vwap: Decimal,
    ) -> Self {
        self.rsi = Some(rsi);
        self.macd = Some(macd);
        self.short_ema = Some(short_ema);
        self.vwap = Some(vwap);
        self
    }

    /// Attach trend-gate context (the slow MA and which side of it price is on).
    pub fn with_trend(mut self, trend_ma: Decimal, above_trend: bool) -> Self {
        self.trend_ma = Some(trend_ma);
        self.above_trend = Some(above_trend);
        self
    }
}

/// Persist one decision row. Failures are returned (the engine logs and moves
/// on) — a dropped journal row must never block or fail a trading decision.
pub async fn write_decision(
    cassandra: &CassandraClient,
    bot_id: Uuid,
    rec: &DecisionRecord,
) -> Result<()> {
    let insert_q = r#"
        INSERT INTO bot_decision_log (
            bot_id, timestamp, action, reason, symbol, price,
            recommendation, confidence, rsi, macd, short_ema, vwap,
            trend_ma, above_trend
        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    "#;

    // Optional decimals → Option<CqlDecimal>; `transpose` turns a
    // conversion error into an early return rather than a silent null.
    let opt_dec = |v: &Option<Decimal>| -> Result<Option<_>> {
        v.as_ref().map(to_cassandra_decimal).transpose()
    };

    let timestamp = CqlTimestamp(chrono::Utc::now().timestamp_millis());
    cassandra
        .execute_write(
            insert_q,
            (
                bot_id,
                timestamp,
                rec.action,
                rec.reason.as_str(),
                rec.symbol.as_str(),
                opt_dec(&rec.price)?,
                rec.recommendation.as_deref(),
                opt_dec(&rec.confidence)?,
                opt_dec(&rec.rsi)?,
                opt_dec(&rec.macd)?,
                opt_dec(&rec.short_ema)?,
                opt_dec(&rec.vwap)?,
                opt_dec(&rec.trend_ma)?,
                rec.above_trend,
            ),
            Consistency::One,
        )
        .await
}
