//! Venue-agnostic options market-data abstraction.
//!
//! Defines:
//!   * The wire types ([`OptionInstrument`], [`OptionQuote`], [`OptionTicker`],
//!     [`OptionKind`]) that flow through strategies — none of them carry any
//!     venue-specific identifiers beyond `instrument_name`, which is opaque to
//!     the strategy layer.
//!   * The [`OptionsMarketData`] async trait that every options venue must
//!     implement. Today only Deribit implements it (see
//!     [`crate::brokers::deribit::DeribitBroker`]); adding OKX / Bybit options
//!     later means a new struct + impl, with zero downstream changes.
//!   * Pure helpers ([`nearest_strike`], [`atm_mark_iv`]) that operate on the
//!     venue-agnostic types.
//!
//! Why this lives in `brokers/` and not `data_sources/`: the medium-term plan
//! is that the same per-venue struct (e.g. `DeribitBroker`) will also
//! implement an `OptionsExecution` trait. Co-locating data + execution under
//! one struct matches the spot/futures broker layout in this crate.

use anyhow::Result;
use async_trait::async_trait;
use serde::Deserialize;

/// Call vs put.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OptionKind {
    Call,
    Put,
}

/// Static descriptor for an option contract (no quote data).
#[derive(Debug, Clone)]
pub struct OptionInstrument {
    pub instrument_name: String,
    pub underlying: String,
    pub strike: f64,
    pub expiration_ms: i64,
    pub kind: OptionKind,
}

/// Per-instrument book summary: bid/ask, mark, and mark IV.
///
/// `mark_iv` convention: native units of the underlying venue. Deribit reports
/// in percent (e.g. `65.2` = 65.2% annualised). Convert to decimal via
/// [`crate::trading::vrp::iv_from_deribit_mark_iv`] before comparing to RV.
#[derive(Debug, Clone)]
pub struct OptionQuote {
    pub instrument_name: String,
    pub bid_price: Option<f64>,
    pub ask_price: Option<f64>,
    pub mark_price: Option<f64>,
    pub mark_iv: Option<f64>,
    pub underlying_price: Option<f64>,
}

/// Full ticker for a single option, including server-computed Greeks
/// (Black-Scholes-derived; check the venue's docs for the exact pricing
/// assumptions — Deribit uses spot+forward funding model).
#[derive(Debug, Clone)]
pub struct OptionTicker {
    pub instrument_name: String,
    pub mark_price: f64,
    pub mark_iv: f64,
    pub underlying_price: f64,
    pub delta: f64,
    pub gamma: f64,
    pub vega: f64,
    pub theta: f64,
}

/// Read-only options market data, venue-agnostic.
///
/// Implementations are expected to translate the `underlying: &str` argument
/// ("BTC", "ETH", …) into whatever venue-specific identifier is needed.
#[async_trait]
pub trait OptionsMarketData: Send + Sync {
    /// Active option chain for `underlying` (e.g. `"BTC"`).
    async fn fetch_instruments(&self, underlying: &str) -> Result<Vec<OptionInstrument>>;

    /// Quotes + mark IV for every option on `underlying`, one round-trip.
    async fn fetch_book_summary(&self, underlying: &str) -> Result<Vec<OptionQuote>>;

    /// Current spot index price for `underlying`.
    async fn fetch_spot_price(&self, underlying: &str) -> Result<f64>;

    /// Venue's forward-looking IV index (Deribit's DVOL or equivalent), in
    /// percent. `Ok(None)` if the venue does not publish one.
    async fn fetch_dvol(&self, underlying: &str) -> Result<Option<f64>>;

    /// Detailed ticker for one instrument, including Greeks.
    async fn fetch_ticker(&self, instrument_name: &str) -> Result<OptionTicker>;
}

// ---------- pure helpers (venue-agnostic) ----------

/// Pick the option whose strike is closest to `target_strike`. Caller is
/// responsible for pre-filtering by expiry and call/put.
pub fn nearest_strike<'a>(
    instruments: &'a [OptionInstrument],
    target_strike: f64,
) -> Option<&'a OptionInstrument> {
    instruments
        .iter()
        .filter(|i| i.strike.is_finite() && i.strike > 0.0)
        .min_by(|a, b| {
            (a.strike - target_strike)
                .abs()
                .partial_cmp(&(b.strike - target_strike).abs())
                .unwrap_or(std::cmp::Ordering::Equal)
        })
}

/// ATM mark IV for a given expiry/kind. Picks the strike closest to
/// `underlying_price` and returns its `mark_iv` in the venue's native unit
/// (Deribit: percent). Returns `None` if no matching instrument has a quote
/// with `mark_iv`.
pub fn atm_mark_iv(
    instruments: &[OptionInstrument],
    quotes: &[OptionQuote],
    underlying_price: f64,
    expiration_ms: i64,
    kind: OptionKind,
) -> Option<f64> {
    let filtered: Vec<OptionInstrument> = instruments
        .iter()
        .filter(|i| i.expiration_ms == expiration_ms && i.kind == kind)
        .cloned()
        .collect();
    let atm = nearest_strike(&filtered, underlying_price)?;
    quotes
        .iter()
        .find(|q| q.instrument_name == atm.instrument_name)
        .and_then(|q| q.mark_iv)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn inst(name: &str, strike: f64, expiry: i64, kind: OptionKind) -> OptionInstrument {
        OptionInstrument {
            instrument_name: name.to_string(),
            underlying: "BTC".into(),
            strike,
            expiration_ms: expiry,
            kind,
        }
    }

    fn quote(name: &str, mark_iv: Option<f64>) -> OptionQuote {
        OptionQuote {
            instrument_name: name.to_string(),
            bid_price: None,
            ask_price: None,
            mark_price: None,
            mark_iv,
            underlying_price: None,
        }
    }

    #[test]
    fn nearest_strike_picks_closest() {
        let chain = vec![
            inst("A", 90_000.0, 1, OptionKind::Call),
            inst("B", 100_000.0, 1, OptionKind::Call),
            inst("C", 110_000.0, 1, OptionKind::Call),
        ];
        assert_eq!(nearest_strike(&chain, 101_500.0).unwrap().instrument_name, "B");
        assert_eq!(nearest_strike(&chain, 89_000.0).unwrap().instrument_name, "A");
    }

    #[test]
    fn nearest_strike_handles_empty() {
        let chain: Vec<OptionInstrument> = vec![];
        assert!(nearest_strike(&chain, 100_000.0).is_none());
    }

    #[test]
    fn atm_mark_iv_returns_atm_quote() {
        let chain = vec![
            inst("BTC-X-90000-C", 90_000.0, 1, OptionKind::Call),
            inst("BTC-X-100000-C", 100_000.0, 1, OptionKind::Call),
            inst("BTC-X-110000-C", 110_000.0, 1, OptionKind::Call),
            inst("BTC-Y-100000-C", 100_000.0, 2, OptionKind::Call),
            inst("BTC-X-100000-P", 100_000.0, 1, OptionKind::Put),
        ];
        let quotes = vec![
            quote("BTC-X-90000-C", Some(70.0)),
            quote("BTC-X-100000-C", Some(60.0)),
            quote("BTC-X-110000-C", Some(65.0)),
            quote("BTC-Y-100000-C", Some(55.0)),
            quote("BTC-X-100000-P", Some(58.0)),
        ];
        let iv = atm_mark_iv(&chain, &quotes, 101_000.0, 1, OptionKind::Call).unwrap();
        assert!((iv - 60.0).abs() < 1e-9);
    }

    #[test]
    fn atm_mark_iv_none_when_quote_missing_iv() {
        let chain = vec![inst("X", 100_000.0, 1, OptionKind::Call)];
        let quotes = vec![quote("X", None)];
        assert!(atm_mark_iv(&chain, &quotes, 100_000.0, 1, OptionKind::Call).is_none());
    }

    #[test]
    fn option_kind_deserializes_lowercase() {
        let call: OptionKind = serde_json::from_str("\"call\"").unwrap();
        let put: OptionKind = serde_json::from_str("\"put\"").unwrap();
        assert_eq!(call, OptionKind::Call);
        assert_eq!(put, OptionKind::Put);
    }
}
