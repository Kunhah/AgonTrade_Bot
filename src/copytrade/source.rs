//! Lead-trader source abstraction for **real** copy trading.
//!
//! A `LeadTraderSource` reads public leaderboard / copy-trading data from an
//! exchange: the ranked list of lead traders and a given leader's *current*
//! open positions. The mirror engine diffs successive position snapshots and
//! replays the deltas into a follower's own account.
//!
//! This is "shadow copy": we never ask the exchange to execute on the user's
//! behalf. We read the leader's public positions and re-issue equivalent
//! orders through the user's own Vault credential via the normal broker path.

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Exchanges we can source lead traders from. OKX and Bitget expose usable
/// public lead-trader read APIs today; Bybit/Binance leaderboard trade data is
/// restricted, so their adapters are placeholders that light up if/when their
/// APIs allow.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Hash)]
#[serde(rename_all = "lowercase")]
pub enum Exchange {
    Okx,
    Bitget,
    Bybit,
    Binance,
}

impl Exchange {
    pub fn as_str(self) -> &'static str {
        match self {
            Exchange::Okx => "okx",
            Exchange::Bitget => "bitget",
            Exchange::Bybit => "bybit",
            Exchange::Binance => "binance",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "okx" => Some(Exchange::Okx),
            "bitget" => Some(Exchange::Bitget),
            "bybit" => Some(Exchange::Bybit),
            "binance" => Some(Exchange::Binance),
            _ => None,
        }
    }

    /// The execution broker slug a follower uses to mirror this exchange's
    /// leaders into their own account. We default to executing on the *same*
    /// venue as the leader so contract symbols line up natively.
    pub fn execution_broker_slug(self) -> &'static str {
        match self {
            Exchange::Okx => "okx",
            Exchange::Bitget => "bitget",
            Exchange::Bybit => "bybit",
            Exchange::Binance => "binance_futures",
        }
    }

    pub fn all() -> [Exchange; 4] {
        [Exchange::Okx, Exchange::Bitget, Exchange::Bybit, Exchange::Binance]
    }
}

/// Long/short direction of a leader's position.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PositionSide {
    Long,
    Short,
}

impl PositionSide {
    pub fn as_str(self) -> &'static str {
        match self {
            PositionSide::Long => "long",
            PositionSide::Short => "short",
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "long" | "buy" | "net" => Some(PositionSide::Long),
            "short" | "sell" => Some(PositionSide::Short),
            _ => None,
        }
    }
}

/// A ranked lead trader surfaced by an exchange leaderboard.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeadTrader {
    pub exchange: Exchange,
    /// Exchange-stable identifier for the trader (OKX `uniqueCode`, etc).
    pub uid: String,
    pub display_name: String,
    /// "swap" / "perp" / "spot" — the instrument family the leader trades.
    pub instrument_type: String,
    pub roi_pct: f64,
    pub pnl_usd: f64,
    pub win_rate_pct: f64,
    pub aum_usd: f64,
    pub followers: i64,
    pub trade_days: i64,
    pub max_drawdown_pct: f64,
    pub symbols: Vec<String>,
    pub profile_url: Option<String>,
}

/// A single open position held by a lead trader, normalized across venues.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaderPosition {
    /// Venue-native instrument id (e.g. OKX "BTC-USDT-SWAP").
    pub symbol: String,
    pub side: PositionSide,
    /// Position size in contracts / base units, as reported by the venue.
    pub size: Decimal,
    pub entry_price: Decimal,
    pub mark_price: Decimal,
    pub leverage: Option<u32>,
}

/// Query knobs for the leaderboard.
#[derive(Debug, Clone)]
pub struct LeaderboardFilter {
    /// "SWAP" (perp) by default — copy trading is overwhelmingly perps.
    pub instrument_type: String,
    pub limit: usize,
}

impl Default for LeaderboardFilter {
    fn default() -> Self {
        Self {
            instrument_type: "SWAP".to_string(),
            limit: 50,
        }
    }
}

/// Read-only lead-trader data source for one exchange.
#[async_trait]
pub trait LeadTraderSource: Send + Sync {
    fn exchange(&self) -> Exchange;

    /// Ranked list of lead traders for the given instrument family.
    async fn list_leaders(&self, filter: &LeaderboardFilter) -> anyhow::Result<Vec<LeadTrader>>;

    /// A specific leader's *current* open positions. Used by the mirror engine
    /// to diff against the last snapshot.
    async fn get_leader_positions(&self, uid: &str) -> anyhow::Result<Vec<LeaderPosition>>;
}
