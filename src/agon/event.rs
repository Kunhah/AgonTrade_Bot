//! What the collectors and analysts produce: a [`RiskEvent`] with the
//! [`Evidence`] behind it.
//!
//! An event is a checkable claim ("Exchange X disabled USDT withdrawals on
//! TRC20"), not a mood score. Every piece of evidence names where it came from
//! and when we saw it, so a reader can verify the claim instead of trusting it.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use uuid::Uuid;

/// What happened. Kinds are coarse on purpose: the policy treats them
/// differently only where it matters (scheduled vs. unscheduled events).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    WithdrawalsHalted,
    DepositsHalted,
    ExchangeOutage,
    StablecoinDepeg,
    Exploit,
    Delisting,
    RegulatoryAction,
    InsolvencyRumor,
    /// Scheduled supply event, known in advance.
    TokenUnlock,
    /// Scheduled vote, known in advance.
    GovernanceProposal,
    Other,
}

impl EventKind {
    /// Scheduled events were public before they happened. They can justify
    /// caution about new risk, never a forced exit: the market has had days to
    /// price them.
    pub fn is_scheduled(self) -> bool {
        matches!(self, EventKind::TokenUnlock | EventKind::GovernanceProposal)
    }
}

/// What the event is about. Matching is case-insensitive.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Scope {
    /// Everything on every venue (e.g. a market-wide regulatory action).
    Market,
    /// Everything held or routed through one venue.
    Exchange { exchange: String },
    /// An asset on every venue, as base or quote (a depegged stablecoin hits
    /// every pair quoted in it).
    Asset { asset: String },
    /// One asset on one venue (e.g. a single-network withdrawal halt).
    ExchangeAsset { exchange: String, asset: String },
}

impl Scope {
    /// Whether a position on `exchange` in `base`/`quote` falls under this scope.
    pub fn matches(&self, exchange: &str, base: &str, quote: &str) -> bool {
        let asset_hit = |a: &str| a.eq_ignore_ascii_case(base) || a.eq_ignore_ascii_case(quote);
        match self {
            Scope::Market => true,
            Scope::Exchange { exchange: e } => e.eq_ignore_ascii_case(exchange),
            Scope::Asset { asset } => asset_hit(asset),
            Scope::ExchangeAsset { exchange: e, asset } => {
                e.eq_ignore_ascii_case(exchange) && asset_hit(asset)
            }
        }
    }
}

/// Where a piece of evidence came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SourceKind {
    /// A venue's own machine-readable API (e.g. per-coin withdraw_enabled).
    ExchangeApi,
    /// Prices measured from order books we stream (e.g. a peg at 0.97).
    OrderBook,
    /// On-chain state read from a node or indexer.
    OnChain,
    /// The venue's announcement feed, fetched from its own API or site.
    ExchangeAnnouncement,
    /// The venue's status page (Statuspage JSON and similar).
    StatusPage,
    /// Governance platforms (Snapshot, Tally, Discourse forums).
    Governance,
    /// News outlets via RSS.
    NewsWire,
    /// X, Reddit and similar, including posts by official accounts: an
    /// account can be hijacked, an API endpoint much less easily.
    Social,
}

impl SourceKind {
    /// Hard evidence is a measurement or a first-party channel fetched
    /// directly. It is what may justify touching existing positions on its own.
    pub fn is_hard(self) -> bool {
        matches!(
            self,
            SourceKind::ExchangeApi
                | SourceKind::OrderBook
                | SourceKind::OnChain
                | SourceKind::ExchangeAnnouncement
                | SourceKind::StatusPage
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Evidence {
    pub source: SourceKind,
    /// Independence key: a domain ("coindesk.com"), an account ("@zachxbt")
    /// or an endpoint ("binance:capital/config"). Ten reposts of one account
    /// are one origin.
    pub origin: String,
    pub url: Option<String>,
    /// When the source says it was published, if it says.
    pub published_at: Option<DateTime<Utc>>,
    /// When we first saw it. This, not `published_at`, is the point-in-time
    /// key: a backdated post cannot sneak into an earlier decision.
    pub observed_at: DateTime<Utc>,
    /// One line in plain words: what this source says.
    pub summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RiskEvent {
    pub id: Uuid,
    pub kind: EventKind,
    pub scope: Scope,
    pub evidence: Vec<Evidence>,
}

impl RiskEvent {
    /// Evidence we had seen by `as_of`.
    pub fn evidence_as_of(&self, as_of: DateTime<Utc>) -> impl Iterator<Item = &Evidence> {
        self.evidence.iter().filter(move |e| e.observed_at <= as_of)
    }

    /// Distinct hard origins seen by `as_of`.
    pub fn hard_origins(&self, as_of: DateTime<Utc>) -> usize {
        self.origins(as_of, true)
    }

    /// Distinct soft origins seen by `as_of`.
    pub fn soft_origins(&self, as_of: DateTime<Utc>) -> usize {
        self.origins(as_of, false)
    }

    fn origins(&self, as_of: DateTime<Utc>, hard: bool) -> usize {
        self.evidence_as_of(as_of)
            .filter(|e| e.source.is_hard() == hard)
            .map(|e| e.origin.trim().to_ascii_lowercase())
            .collect::<BTreeSet<_>>()
            .len()
    }

    /// The most recent `observed_at` by `as_of`, if any evidence is on file.
    pub fn latest_observation(&self, as_of: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.evidence_as_of(as_of).map(|e| e.observed_at).max()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn ev(source: SourceKind, origin: &str, observed_at: DateTime<Utc>) -> Evidence {
        Evidence {
            source,
            origin: origin.into(),
            url: None,
            published_at: None,
            observed_at,
            summary: String::new(),
        }
    }

    #[test]
    fn asset_scope_matches_base_or_quote() {
        let s = Scope::Asset { asset: "usde".into() };
        assert!(s.matches("bybit", "BTC", "USDE"));
        assert!(s.matches("okx", "USDE", "USDT"));
        assert!(!s.matches("okx", "BTC", "USDT"));
    }

    #[test]
    fn exchange_asset_scope_needs_both() {
        let s = Scope::ExchangeAsset { exchange: "Binance".into(), asset: "SOL".into() };
        assert!(s.matches("binance", "SOL", "USDT"));
        assert!(!s.matches("bybit", "SOL", "USDT"));
        assert!(!s.matches("binance", "ETH", "USDT"));
    }

    #[test]
    fn reposts_of_one_origin_count_once_and_future_evidence_is_ignored() {
        let t0 = Utc::now();
        let event = RiskEvent {
            id: Uuid::new_v4(),
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::Exchange { exchange: "x".into() },
            evidence: vec![
                ev(SourceKind::Social, "@a", t0),
                ev(SourceKind::Social, "@A ", t0),
                ev(SourceKind::Social, "@b", t0 + Duration::minutes(10)),
                ev(SourceKind::ExchangeApi, "x:capital/config", t0 + Duration::minutes(20)),
            ],
        };
        assert_eq!(event.soft_origins(t0), 1);
        assert_eq!(event.hard_origins(t0), 0);
        assert_eq!(event.soft_origins(t0 + Duration::minutes(10)), 2);
        assert_eq!(event.hard_origins(t0 + Duration::minutes(20)), 1);
    }
}
