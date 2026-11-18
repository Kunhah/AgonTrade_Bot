//! The deterministic gate between what the risk-manager model proposes and
//! what the engine does.
//!
//! A [`Proposal`] is the model's request. [`rule`] grants the lowest of four
//! ceilings:
//!
//! 1. **What was asked.** The gate never escalates.
//! 2. **What the evidence supports.** Counted from evidence observed by the
//!    ruling time, by distinct origin:
//!    * one soft origin (a post, an article) → at most [`Level::BlockEntries`]
//!    * three or more independent soft origins, or one hard origin (an
//!      exchange API, an order-book price, on-chain state, the venue's own
//!      announcement or status page) → up to [`Level::Flatten`]
//!    * two soft origins → at most [`Level::BlockEntries`] as well: touching
//!      existing positions on hearsay is how a forged post turns into losses.
//!    * nothing newer than [`STALE_AFTER`] → [`Level::Alert`] only.
//! 3. **What the event kind supports.** Scheduled events (unlocks, votes) were
//!    public in advance and never justify a forced exit: at most
//!    [`Level::BlockEntries`].
//! 4. **What the user opted into** ([`AgonRiskPrefs::max_level`]).
//!
//! Everything here is pure: no I/O, no clock. The caller passes `now`.

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::event::{EventKind, RiskEvent, Scope, SourceKind};

/// How far Agon may go, from mildest to strongest. Each level includes the
/// ones below it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Level {
    /// Tell the user, change nothing.
    Alert = 1,
    /// New entries in scope are sized down by `size_mult`.
    CutSize = 2,
    /// No new entries in scope. Exits are never held.
    BlockEntries = 3,
    /// Close `reduce_fraction` of existing positions in scope.
    ReducePositions = 4,
    /// Close every position in scope.
    Flatten = 5,
}

impl Level {
    pub fn from_number(n: i64) -> Option<Level> {
        match n {
            1 => Some(Level::Alert),
            2 => Some(Level::CutSize),
            3 => Some(Level::BlockEntries),
            4 => Some(Level::ReducePositions),
            5 => Some(Level::Flatten),
            _ => None,
        }
    }

    /// Levels that close part of what the user already holds.
    pub fn touches_open_positions(self) -> bool {
        self >= Level::ReducePositions
    }
}

/// Evidence older than this, as of the ruling, only supports an alert.
pub const STALE_AFTER: Duration = Duration::hours(24);
/// Bounds on how long a granted override lasts before it must be renewed.
pub const MIN_TTL: Duration = Duration::minutes(15);
pub const MAX_TTL: Duration = Duration::hours(24);

/// The user's opt-in. Defaults are deliberately conservative: shadow mode on,
/// nothing beyond blocking new entries. Missing fields in a saved row take
/// their defaults, so adding a field never breaks old preferences.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct AgonRiskPrefs {
    pub enabled: bool,
    /// Record what Agon would do, act on nothing. On by default until the
    /// settlement journal shows the calls are sound.
    pub shadow_only: bool,
    pub max_level: Level,
    /// Multiplier on new-entry size under [`Level::CutSize`], in (0, 1].
    pub size_mult: Decimal,
    /// Fraction of open positions closed under [`Level::ReducePositions`], in (0, 1].
    pub reduce_fraction: Decimal,
    pub default_ttl_minutes: i64,
    /// Event kinds this user does not want Agon to act on (e.g. governance).
    pub ignored_kinds: Vec<EventKind>,
    /// Source kinds this user does not trust. Their evidence is not counted
    /// for this user's rulings, so e.g. ignoring `social` means no ruling of
    /// theirs can ever rest on an X post.
    pub ignored_sources: Vec<SourceKind>,
    /// Apply rulings to the user's trading bots.
    pub apply_to_bots: bool,
    /// Apply rulings to the user's Arbitrage Terminal carry positions.
    pub apply_to_arbitrage: bool,
}

impl Default for AgonRiskPrefs {
    fn default() -> Self {
        Self {
            enabled: true,
            shadow_only: true,
            max_level: Level::BlockEntries,
            size_mult: dec!(0.5),
            reduce_fraction: dec!(0.5),
            default_ttl_minutes: 360,
            ignored_kinds: Vec::new(),
            ignored_sources: Vec::new(),
            apply_to_bots: true,
            apply_to_arbitrage: true,
        }
    }
}

/// What the risk-manager model asks for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Proposal {
    pub event_id: Uuid,
    pub level: Level,
    pub ttl_minutes: Option<i64>,
    pub rationale: String,
    /// The skeptic's strongest case against acting, kept on the record next to
    /// the decision, as the disconfirming case is on the Vision trade plan.
    pub skeptic_case: Option<String>,
}

impl Proposal {
    /// Parses a model's JSON reply leniently. Models write "4", 4, "reduce
    /// positions" or "ReducePositions" for the same thing, and "6h" or "N/A"
    /// for a TTL. A field that can't be read degrades to the safe value
    /// (unknown level → [`Level::Alert`], unreadable TTL → the user's default)
    /// instead of discarding the whole proposal. The same idea as
    /// TradingAgents' optional-float coercion, applied to this schema.
    pub fn from_model_json(event_id: Uuid, raw: &str) -> Result<Proposal, serde_json::Error> {
        let v: serde_json::Value = serde_json::from_str(raw)?;
        let level = parse_level(v.get("level")).unwrap_or(Level::Alert);
        let ttl_minutes = parse_ttl_minutes(v.get("ttl_minutes").or_else(|| v.get("ttl")));
        let text = |k: &str| v.get(k).and_then(|x| x.as_str()).map(str::to_owned);
        Ok(Proposal {
            event_id,
            level,
            ttl_minutes,
            rationale: text("rationale").unwrap_or_default(),
            skeptic_case: text("skeptic_case").filter(|s| !s.trim().is_empty()),
        })
    }
}

fn parse_level(v: Option<&serde_json::Value>) -> Option<Level> {
    let v = v?;
    if let Some(n) = v.as_i64() {
        return Level::from_number(n);
    }
    let s: String = v
        .as_str()?
        .chars()
        .filter(|c| c.is_ascii_alphanumeric())
        .collect::<String>()
        .to_ascii_lowercase();
    if let Ok(n) = s.parse::<i64>() {
        return Level::from_number(n);
    }
    match s.as_str() {
        "alert" => Some(Level::Alert),
        "cutsize" => Some(Level::CutSize),
        "blockentries" => Some(Level::BlockEntries),
        "reducepositions" => Some(Level::ReducePositions),
        "flatten" => Some(Level::Flatten),
        _ => None,
    }
}

fn parse_ttl_minutes(v: Option<&serde_json::Value>) -> Option<i64> {
    let v = v?;
    if let Some(n) = v.as_i64() {
        return Some(n);
    }
    let s = v.as_str()?.trim().to_ascii_lowercase();
    if let Some(h) = s.strip_suffix('h') {
        return h.trim().parse::<i64>().ok().map(|h| h * 60);
    }
    s.trim_end_matches('m').trim().parse::<i64>().ok()
}

/// The gate's answer, written to the journal whether or not it is executed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Ruling {
    pub event_id: Uuid,
    pub scope: Scope,
    pub requested: Level,
    /// `None` when Agon is disabled for this user.
    pub granted: Option<Level>,
    /// False in shadow mode: the ruling is recorded and settled, not applied.
    pub executed: bool,
    pub decided_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub size_mult: Decimal,
    pub reduce_fraction: Decimal,
    /// Every ceiling that lowered the request, in plain words.
    pub reasons: Vec<String>,
}

pub fn rule(proposal: &Proposal, event: &RiskEvent, prefs: &AgonRiskPrefs, now: DateTime<Utc>) -> Ruling {
    let mut reasons = Vec::new();
    let ttl = proposal
        .ttl_minutes
        .map(Duration::minutes)
        .unwrap_or_else(|| Duration::minutes(prefs.default_ttl_minutes))
        .clamp(MIN_TTL, MAX_TTL);

    let mut ruling = Ruling {
        event_id: event.id,
        scope: event.scope.clone(),
        requested: proposal.level,
        granted: None,
        executed: false,
        decided_at: now,
        expires_at: now + ttl,
        size_mult: clamp_unit(prefs.size_mult),
        reduce_fraction: clamp_unit(prefs.reduce_fraction),
        reasons: Vec::new(),
    };

    if !prefs.enabled {
        reasons.push("Agon risk actions are off for this account".into());
        ruling.reasons = reasons;
        return ruling;
    }
    if prefs.ignored_kinds.contains(&event.kind) {
        reasons.push(format!("you chose to ignore {:?} events", event.kind));
        ruling.reasons = reasons;
        return ruling;
    }
    // Count only the evidence this user trusts.
    let filtered;
    let event = if prefs.ignored_sources.is_empty() {
        event
    } else {
        filtered = RiskEvent {
            evidence: event.evidence.iter().filter(|e| !prefs.ignored_sources.contains(&e.source)).cloned().collect(),
            ..event.clone()
        };
        &filtered
    };

    let mut granted = proposal.level;
    let mut cap = |ceiling: Level, why: String, granted: &mut Level| {
        if *granted > ceiling {
            *granted = ceiling;
            reasons.push(why);
        }
    };

    let evidence_ceiling = match event.latest_observation(now) {
        None => (Level::Alert, "no evidence on file at decision time".to_string()),
        Some(t) if now - t > STALE_AFTER => {
            (Level::Alert, "newest evidence is more than 24h old".to_string())
        }
        Some(_) => {
            let hard = event.hard_origins(now);
            let soft = event.soft_origins(now);
            if hard >= 1 || soft >= 3 {
                (Level::Flatten, String::new())
            } else {
                (
                    Level::BlockEntries,
                    format!(
                        "{soft} independent soft source(s) and no hard source: \
                         open positions are only touched on a hard source or 3+ independent ones"
                    ),
                )
            }
        }
    };
    cap(evidence_ceiling.0, evidence_ceiling.1, &mut granted);

    // A delisting concerns specific pairs. One that names no pair (scoped to a
    // whole venue or the market) can only alert: holding or closing every
    // market on a venue for a routine pair review would be wrong.
    if event.kind == EventKind::Delisting && matches!(event.scope, Scope::Exchange { .. } | Scope::Market) {
        cap(Level::Alert, "a delisting that names no pair can only alert".into(), &mut granted);
    }

    if event.kind.is_scheduled() {
        cap(
            Level::BlockEntries,
            "scheduled event: it was public in advance, so no forced exit".into(),
            &mut granted,
        );
    }

    cap(
        prefs.max_level,
        format!("account allows Agon up to {:?}", prefs.max_level),
        &mut granted,
    );

    ruling.granted = Some(granted);
    ruling.executed = !prefs.shadow_only;
    if prefs.shadow_only {
        reasons.push("shadow mode: recorded, not applied".into());
    }
    ruling.reasons = reasons;
    ruling
}

fn clamp_unit(x: Decimal) -> Decimal {
    if x <= Decimal::ZERO {
        // A zero or negative multiplier would turn "cut size" into "block",
        // which is a different, stronger level. Fall back to the default.
        dec!(0.5)
    } else {
        x.min(Decimal::ONE)
    }
}

/// A ruling still in force, as the engine's entry gate and reducer read it.
fn in_force<'a>(
    rulings: &'a [Ruling],
    exchange: &str,
    base: &str,
    quote: &str,
    now: DateTime<Utc>,
) -> Vec<(&'a Ruling, Level)> {
    rulings
        .iter()
        .filter_map(|r| {
            let level = r.granted?;
            (r.executed && now < r.expires_at && r.scope.matches(exchange, base, quote))
                .then_some((r, level))
        })
        .collect()
}

/// Multiplier for a new entry's size on this market: `None` when no ruling
/// applies, `Some(0)` when entries are blocked. Entries only: exits never call
/// this, the same rule as the sentiment gate.
pub fn entry_size_multiplier(
    rulings: &[Ruling],
    exchange: &str,
    base: &str,
    quote: &str,
    now: DateTime<Utc>,
) -> Option<Decimal> {
    binding_entry_ruling(rulings, exchange, base, quote, now).map(|(m, _)| m)
}

/// [`entry_size_multiplier`] together with the ruling that sets it, so the
/// caller can say why.
pub fn binding_entry_ruling<'a>(
    rulings: &'a [Ruling],
    exchange: &str,
    base: &str,
    quote: &str,
    now: DateTime<Utc>,
) -> Option<(Decimal, &'a Ruling)> {
    in_force(rulings, exchange, base, quote, now)
        .into_iter()
        .filter(|(_, level)| *level >= Level::CutSize)
        .map(|(r, level)| (if level >= Level::BlockEntries { Decimal::ZERO } else { r.size_mult }, r))
        .min_by(|a, b| a.0.cmp(&b.0))
}

/// Fraction of an open position on this market that rulings in force require
/// closed, with the ruling that requires it. The executor must apply each
/// ruling once (keyed by `event_id`), and must close both legs of a two-leg
/// arbitrage position together: closing one leg alone creates directional
/// exposure, which is new risk.
pub fn required_reduction<'a>(
    rulings: &'a [Ruling],
    exchange: &str,
    base: &str,
    quote: &str,
    now: DateTime<Utc>,
) -> Option<(Decimal, &'a Ruling)> {
    in_force(rulings, exchange, base, quote, now)
        .into_iter()
        .filter_map(|(r, level)| match level {
            Level::Flatten => Some((Decimal::ONE, r)),
            Level::ReducePositions => Some((r.reduce_fraction, r)),
            _ => None,
        })
        .max_by(|a, b| a.0.cmp(&b.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::agon::event::{EventKind, Evidence, SourceKind};

    fn t0() -> DateTime<Utc> {
        DateTime::parse_from_rfc3339("2026-11-10T12:00:00Z").unwrap().with_timezone(&Utc)
    }

    fn evidence(source: SourceKind, origin: &str, mins_ago: i64) -> Evidence {
        Evidence {
            source,
            origin: origin.into(),
            url: None,
            published_at: None,
            observed_at: t0() - Duration::minutes(mins_ago),
            summary: String::new(),
        }
    }

    fn event(kind: EventKind, evidence: Vec<Evidence>) -> RiskEvent {
        RiskEvent {
            id: Uuid::nil(),
            kind,
            scope: Scope::Exchange { exchange: "bybit".into() },
            evidence,
        }
    }

    fn proposal(level: Level) -> Proposal {
        Proposal { event_id: Uuid::nil(), level, ttl_minutes: None, rationale: String::new(), skeptic_case: None }
    }

    fn live_prefs(max_level: Level) -> AgonRiskPrefs {
        AgonRiskPrefs { shadow_only: false, max_level, ..Default::default() }
    }

    #[test]
    fn one_post_cannot_close_positions() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::Social, "@someone", 5)]);
        let r = rule(&proposal(Level::Flatten), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::BlockEntries));
        assert!(!r.reasons.is_empty());
    }

    #[test]
    fn two_soft_origins_still_cannot_close_positions() {
        let e = event(
            EventKind::InsolvencyRumor,
            vec![evidence(SourceKind::Social, "@a", 5), evidence(SourceKind::NewsWire, "coindesk.com", 3)],
        );
        let r = rule(&proposal(Level::ReducePositions), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::BlockEntries));
    }

    #[test]
    fn a_hard_source_allows_flatten_when_the_user_opted_in() {
        let e = event(
            EventKind::WithdrawalsHalted,
            vec![evidence(SourceKind::ExchangeApi, "bybit:asset/coin/query-info", 2)],
        );
        let r = rule(&proposal(Level::Flatten), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::Flatten));
        assert!(r.executed);
    }

    #[test]
    fn three_independent_soft_origins_allow_reduction() {
        let e = event(
            EventKind::Exploit,
            vec![
                evidence(SourceKind::Social, "@a", 9),
                evidence(SourceKind::Social, "@b", 8),
                evidence(SourceKind::NewsWire, "theblock.co", 1),
            ],
        );
        let r = rule(&proposal(Level::ReducePositions), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::ReducePositions));
    }

    #[test]
    fn evidence_seen_after_the_ruling_does_not_count() {
        let mut later = evidence(SourceKind::ExchangeApi, "bybit:api", 0);
        later.observed_at = t0() + Duration::minutes(1);
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::Social, "@a", 5), later]);
        let r = rule(&proposal(Level::Flatten), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::BlockEntries));
    }

    #[test]
    fn stale_evidence_only_alerts() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::ExchangeApi, "bybit:api", 60 * 25)]);
        let r = rule(&proposal(Level::Flatten), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::Alert));
    }

    #[test]
    fn scheduled_events_never_force_an_exit() {
        let e = event(EventKind::TokenUnlock, vec![evidence(SourceKind::OnChain, "chain", 1)]);
        let r = rule(&proposal(Level::Flatten), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::BlockEntries));
    }

    #[test]
    fn user_ceiling_and_shadow_default_apply() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::ExchangeApi, "bybit:api", 1)]);
        let r = rule(&proposal(Level::Flatten), &e, &AgonRiskPrefs::default(), t0());
        assert_eq!(r.granted, Some(Level::BlockEntries));
        assert!(!r.executed, "default is shadow mode");
    }

    #[test]
    fn never_escalates_beyond_the_request() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::ExchangeApi, "bybit:api", 1)]);
        let r = rule(&proposal(Level::Alert), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::Alert));
    }

    #[test]
    fn disabled_grants_nothing() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::ExchangeApi, "bybit:api", 1)]);
        let prefs = AgonRiskPrefs { enabled: false, ..live_prefs(Level::Flatten) };
        assert_eq!(rule(&proposal(Level::Flatten), &e, &prefs, t0()).granted, None);
    }

    #[test]
    fn ttl_is_clamped() {
        let e = event(EventKind::ExchangeOutage, vec![evidence(SourceKind::StatusPage, "status", 1)]);
        let mut p = proposal(Level::BlockEntries);
        p.ttl_minutes = Some(60 * 24 * 30);
        assert_eq!(rule(&p, &e, &live_prefs(Level::Flatten), t0()).expires_at, t0() + MAX_TTL);
        p.ttl_minutes = Some(1);
        assert_eq!(rule(&p, &e, &live_prefs(Level::Flatten), t0()).expires_at, t0() + MIN_TTL);
    }

    #[test]
    fn entry_gate_and_reducer_read_only_executed_unexpired_matching_rulings() {
        let e = event(EventKind::WithdrawalsHalted, vec![evidence(SourceKind::ExchangeApi, "bybit:api", 1)]);
        let block = rule(&proposal(Level::BlockEntries), &e, &live_prefs(Level::Flatten), t0());
        let reduce = rule(&proposal(Level::ReducePositions), &e, &live_prefs(Level::Flatten), t0());
        let shadow = rule(&proposal(Level::Flatten), &e, &AgonRiskPrefs { max_level: Level::Flatten, ..Default::default() }, t0());
        let rulings = vec![block, reduce.clone(), shadow];
        let now = t0() + Duration::minutes(5);

        assert_eq!(entry_size_multiplier(&rulings, "Bybit", "BTC", "USDT", now), Some(Decimal::ZERO));
        assert_eq!(entry_size_multiplier(&rulings, "okx", "BTC", "USDT", now), None);
        let (frac, by) = required_reduction(&rulings, "bybit", "BTC", "USDT", now).unwrap();
        assert_eq!(frac, dec!(0.5), "the shadow flatten must not apply");
        assert_eq!(by, &reduce);
        assert!(required_reduction(&rulings, "bybit", "BTC", "USDT", t0() + Duration::hours(7)).is_none());
    }

    #[test]
    fn cut_size_uses_the_multiplier() {
        let e = event(EventKind::ExchangeOutage, vec![evidence(SourceKind::StatusPage, "status", 1)]);
        let r = rule(&proposal(Level::CutSize), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(entry_size_multiplier(&[r], "bybit", "ETH", "USDT", t0()), Some(dec!(0.5)));
    }

    #[test]
    fn user_can_ignore_kinds_and_distrust_sources() {
        let e = event(
            EventKind::WithdrawalsHalted,
            vec![evidence(SourceKind::ExchangeApi, "bybit:api", 1), evidence(SourceKind::Social, "@a", 1)],
        );
        let ignore_kind = AgonRiskPrefs { ignored_kinds: vec![EventKind::WithdrawalsHalted], ..live_prefs(Level::Flatten) };
        assert_eq!(rule(&proposal(Level::Flatten), &e, &ignore_kind, t0()).granted, None);

        let no_api = AgonRiskPrefs { ignored_sources: vec![SourceKind::ExchangeApi], ..live_prefs(Level::Flatten) };
        assert_eq!(
            rule(&proposal(Level::Flatten), &e, &no_api, t0()).granted,
            Some(Level::BlockEntries),
            "without the hard source only one soft origin is left"
        );

        let no_social = AgonRiskPrefs { ignored_sources: vec![SourceKind::Social], ..live_prefs(Level::Flatten) };
        let only_social = event(EventKind::InsolvencyRumor, vec![evidence(SourceKind::Social, "@a", 1)]);
        assert_eq!(rule(&proposal(Level::BlockEntries), &only_social, &no_social, t0()).granted, Some(Level::Alert));
    }

    #[test]
    fn venue_wide_delisting_only_alerts() {
        let e = event(EventKind::Delisting, vec![evidence(SourceKind::ExchangeAnnouncement, "bybit:announcements", 1)]);
        let r = rule(&proposal(Level::BlockEntries), &e, &live_prefs(Level::Flatten), t0());
        assert_eq!(r.granted, Some(Level::Alert));
        let mut named = e.clone();
        named.scope = Scope::ExchangeAsset { exchange: "okx".into(), asset: "RVN".into() };
        assert_eq!(rule(&proposal(Level::BlockEntries), &named, &live_prefs(Level::Flatten), t0()).granted, Some(Level::BlockEntries));
    }

    #[test]
    fn old_saved_prefs_still_parse() {
        let p: AgonRiskPrefs = serde_json::from_str(r#"{"enabled":true,"shadow_only":false,"max_level":"cut_size"}"#).unwrap();
        assert_eq!(p.max_level, Level::CutSize);
        assert!(p.apply_to_bots && p.apply_to_arbitrage);
        assert!(p.ignored_sources.is_empty());
    }

    #[test]
    fn model_json_is_parsed_leniently() {
        let id = Uuid::nil();
        let p = Proposal::from_model_json(id, r#"{"level":"Reduce positions","ttl":"6h","rationale":"r"}"#).unwrap();
        assert_eq!(p.level, Level::ReducePositions);
        assert_eq!(p.ttl_minutes, Some(360));
        let p = Proposal::from_model_json(id, r#"{"level":"4","ttl_minutes":"N/A"}"#).unwrap();
        assert_eq!(p.level, Level::ReducePositions);
        assert_eq!(p.ttl_minutes, None);
        let p = Proposal::from_model_json(id, r#"{"level":"sell everything now"}"#).unwrap();
        assert_eq!(p.level, Level::Alert, "unreadable level degrades to the safe value");
        assert!(Proposal::from_model_json(id, "not json").is_err());
    }
}
