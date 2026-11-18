//! Agon risk override layer: levels 1 to 3 at order time.
//!
//! The pre-trade entry gates call [`entry_verdict`] and the sizing paths call
//! [`size_multiplier`]. Both apply only to entries; no exit path calls them, so
//! a position can always be closed.
//!
//! For each active desk proposal, the user's ruling is computed by the same
//! pure [`policy::rule`] the desk and the API use, with the user's own
//! preferences. Until the readiness scorecard unlocks position actions, every
//! user's ceiling is capped at [`Level::BlockEntries`] here, whatever they
//! saved. Shadow-mode users (the default) are never gated; what Agon would have
//! done is logged.
//!
//! The layer is an extra safety net on top of the existing limits. If its
//! store cannot be read, it passes and logs, rather than halting every entry
//! on the platform over a desk outage.

use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use dashmap::DashMap;
use once_cell::sync::Lazy;
use rust_decimal::Decimal;
use tokio::sync::RwLock;
use uuid::Uuid;

use crate::agon::policy::{self, AgonRiskPrefs, Level, Proposal, Ruling};
use crate::agon::store::{self, StoredEvent, StoredProposal};
use crate::agon::scorecard;

const ACTIVE_TTL: Duration = Duration::from_secs(30);
const UNLOCK_TTL: Duration = Duration::from_secs(300);
const PREFS_TTL: Duration = Duration::from_secs(60);

pub type ActiveSet = Arc<Vec<(StoredProposal, StoredEvent)>>;

static ACTIVE: Lazy<RwLock<Option<(Instant, ActiveSet)>>> = Lazy::new(|| RwLock::new(None));
static UNLOCKED: Lazy<RwLock<Option<(Instant, bool)>>> = Lazy::new(|| RwLock::new(None));
static PREFS: Lazy<DashMap<Uuid, (Instant, AgonRiskPrefs)>> = Lazy::new(DashMap::new);

/// Active proposals with their events, cached for [`ACTIVE_TTL`].
pub async fn active_set() -> anyhow::Result<ActiveSet> {
    if let Some((at, set)) = ACTIVE.read().await.as_ref() {
        if at.elapsed() < ACTIVE_TTL {
            return Ok(set.clone());
        }
    }
    let pool = store::shared_pool()?;
    let mut out = Vec::new();
    for p in store::active_proposals(&pool, Utc::now()).await? {
        if let Some(e) = store::load_event(&pool, p.event_id).await? {
            out.push((p, e));
        }
    }
    let set: ActiveSet = Arc::new(out);
    *ACTIVE.write().await = Some((Instant::now(), set.clone()));
    Ok(set)
}

/// Whether levels 4 and 5 are unlocked (operator flag and settled record).
pub async fn position_actions_unlocked() -> bool {
    if let Some((at, v)) = UNLOCKED.read().await.as_ref() {
        if at.elapsed() < UNLOCK_TTL {
            return *v;
        }
    }
    let v = if !scorecard::operator_allows() {
        false
    } else {
        match store::shared_pool() {
            Ok(pool) => store::settled_rows(&pool)
                .await
                .map(|rows| scorecard::build(&rows, true).position_actions_unlocked)
                .unwrap_or(false),
            Err(_) => false,
        }
    };
    *UNLOCKED.write().await = Some((Instant::now(), v));
    v
}

pub async fn user_prefs(user_id: Uuid) -> AgonRiskPrefs {
    if let Some(entry) = PREFS.get(&user_id) {
        if entry.0.elapsed() < PREFS_TTL {
            return entry.1.clone();
        }
    }
    let prefs = match store::shared_pool() {
        Ok(pool) => store::load_prefs(&pool, user_id).await.unwrap_or_default(),
        Err(_) => AgonRiskPrefs::default(),
    };
    PREFS.insert(user_id, (Instant::now(), prefs.clone()));
    prefs
}

/// Drop a user's cached preferences (after they save new ones).
pub fn forget_prefs(user_id: Uuid) {
    PREFS.remove(&user_id);
}

/// The preferences actually in force: the user's, with the ceiling capped at
/// block-entries while position actions are locked.
pub fn effective_prefs(prefs: &AgonRiskPrefs, unlocked: bool) -> AgonRiskPrefs {
    let mut p = prefs.clone();
    if !unlocked {
        p.max_level = p.max_level.min(Level::BlockEntries);
    }
    p
}

/// One ruling per active proposal for a user with these preferences. Evidence
/// is counted as of the proposal's own decision time.
pub fn rulings(active: &[(StoredProposal, StoredEvent)], prefs: &AgonRiskPrefs) -> Vec<Ruling> {
    active
        .iter()
        .map(|(p, e)| {
            let proposal = Proposal {
                event_id: p.event_id,
                level: p.level,
                ttl_minutes: p.ttl_minutes,
                rationale: p.rationale.clone(),
                skeptic_case: p.skeptic_case.clone(),
            };
            let mut r = policy::rule(&proposal, &e.event, prefs, p.decided_at);
            r.expires_at = p.expires_at;
            r
        })
        .collect()
}

/// Venue name from a broker string: `binance_spot` → `binance`.
pub fn exchange_of(broker: &str) -> String {
    let first = broker.split(['_', '-']).next().unwrap_or(broker).to_ascii_lowercase();
    match first.as_str() {
        "huobi" => "htx".into(),
        "gateio" => "gate".into(),
        "okex" => "okx".into(),
        "coinbasepro" => "coinbase".into(),
        _ => first,
    }
}

#[derive(Debug, Clone, PartialEq)]
pub enum AgonVerdict {
    Pass,
    Scale { mult: Decimal, reason: String },
    Block { reason: String },
}

fn title_for(active: &[(StoredProposal, StoredEvent)], event_id: Uuid) -> String {
    active.iter().find(|(_, e)| e.event.id == event_id).map(|(_, e)| e.title.clone()).unwrap_or_default()
}

/// Pure core of the gate, for tests and for the shadow log.
pub fn verdict_for(
    active: &[(StoredProposal, StoredEvent)],
    prefs: &AgonRiskPrefs,
    broker: &str,
    symbol: &str,
    now: chrono::DateTime<Utc>,
) -> AgonVerdict {
    let Some((base, quote)) = crate::brokers::symbols::split_symbol(symbol) else { return AgonVerdict::Pass };
    let exchange = exchange_of(broker);
    let rs = rulings(active, prefs);
    match policy::binding_entry_ruling(&rs, &exchange, &base, &quote, now) {
        None => AgonVerdict::Pass,
        Some((m, r)) if m.is_zero() => AgonVerdict::Block {
            reason: format!("Agon risk desk holds new entries: {} (until {})", title_for(active, r.event_id), r.expires_at.format("%Y-%m-%d %H:%M UTC")),
        },
        Some((m, r)) => AgonVerdict::Scale {
            mult: m,
            reason: format!("Agon risk desk cuts entry size to {}×: {}", m, title_for(active, r.event_id)),
        },
    }
}

pub async fn entry_verdict(user_id: Uuid, broker: &str, symbol: &str) -> AgonVerdict {
    let active = match active_set().await {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!(error = %e, "agon overlay: desk store unreadable; passing");
            return AgonVerdict::Pass;
        }
    };
    if active.is_empty() {
        return AgonVerdict::Pass;
    }
    let prefs = effective_prefs(&user_prefs(user_id).await, position_actions_unlocked().await);
    if !prefs.apply_to_bots {
        return AgonVerdict::Pass;
    }
    let now = Utc::now();
    let verdict = verdict_for(&active, &prefs, broker, symbol, now);
    if prefs.shadow_only && prefs.enabled {
        let live = AgonRiskPrefs { shadow_only: false, ..prefs.clone() };
        let would = verdict_for(&active, &live, broker, symbol, now);
        if would != AgonVerdict::Pass {
            tracing::info!(%user_id, %broker, %symbol, ?would, "agon overlay (shadow): would gate this entry");
        }
    }
    verdict
}

/// Entry-size multiplier in [0, 1]; `1` when nothing applies.
pub async fn size_multiplier(user_id: Uuid, broker: &str, symbol: &str) -> Decimal {
    match entry_verdict(user_id, broker, symbol).await {
        AgonVerdict::Pass => Decimal::ONE,
        AgonVerdict::Scale { mult, .. } => mult,
        AgonVerdict::Block { .. } => Decimal::ZERO,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agon::event::{EventKind, Evidence, RiskEvent, Scope, SourceKind};
    use chrono::Duration as CDuration;

    fn active(level: Level, source: SourceKind) -> Vec<(StoredProposal, StoredEvent)> {
        let now = Utc::now();
        let id = Uuid::new_v4();
        let event = RiskEvent {
            id,
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::Exchange { exchange: "gate".into() },
            evidence: vec![Evidence { source, origin: "o".into(), url: None, published_at: None, observed_at: now - CDuration::minutes(1), summary: String::new() }],
        };
        let p = StoredProposal {
            id: Uuid::new_v4(),
            event_id: id,
            level,
            evidence_level: level,
            ttl_minutes: None,
            rationale: String::new(),
            skeptic_case: None,
            proposer: "rules".into(),
            decided_at: now,
            expires_at: now + CDuration::hours(6),
            settle_symbol: None,
            settle_basis: None,
        };
        vec![(p, StoredEvent { event, title: "Withdrawals halted across gate".into(), first_observed_at: now, resolved_at: None })]
    }

    fn live(max: Level) -> AgonRiskPrefs {
        AgonRiskPrefs { shadow_only: false, max_level: max, ..Default::default() }
    }

    #[test]
    fn blocks_matching_venue_only() {
        let a = active(Level::ReducePositions, SourceKind::ExchangeApi);
        let now = Utc::now() + CDuration::minutes(1);
        assert!(matches!(verdict_for(&a, &live(Level::Flatten), "gateio_spot", "BTCUSDT", now), AgonVerdict::Block { .. }));
        assert_eq!(verdict_for(&a, &live(Level::Flatten), "binance_spot", "BTCUSDT", now), AgonVerdict::Pass);
    }

    #[test]
    fn shadow_default_never_gates() {
        let a = active(Level::BlockEntries, SourceKind::ExchangeApi);
        assert_eq!(verdict_for(&a, &AgonRiskPrefs::default(), "gate", "BTC/USDT", Utc::now()), AgonVerdict::Pass);
    }

    #[test]
    fn cut_size_scales() {
        let a = active(Level::CutSize, SourceKind::ExchangeApi);
        match verdict_for(&a, &live(Level::BlockEntries), "gate", "ETHUSDT", Utc::now()) {
            AgonVerdict::Scale { mult, .. } => assert_eq!(mult, Decimal::new(5, 1)),
            v => panic!("expected scale, got {v:?}"),
        }
    }

    #[test]
    fn lock_caps_user_ceiling() {
        assert_eq!(effective_prefs(&live(Level::Flatten), false).max_level, Level::BlockEntries);
        assert_eq!(effective_prefs(&live(Level::Flatten), true).max_level, Level::Flatten);
        assert_eq!(effective_prefs(&live(Level::CutSize), false).max_level, Level::CutSize);
    }

    #[test]
    fn broker_names_map_to_venues() {
        assert_eq!(exchange_of("binance_futures"), "binance");
        assert_eq!(exchange_of("huobi"), "htx");
        assert_eq!(exchange_of("Kraken"), "kraken");
    }
}
