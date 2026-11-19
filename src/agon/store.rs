//! Postgres persistence for the desk: events and their evidence, the soft-item
//! queue the classifier drains, proposals, settlements, user preferences, the
//! X poller's cursors and budget, and the reducer's once-per-bot ledger.
//!
//! Tables are created idempotently at startup by [`ensure_schema`], called from
//! `database::initialize_postgres_schema`, matching how the rest of the
//! platform's Postgres schema is managed.

use anyhow::Result;
use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use super::event::{EventKind, Evidence, RiskEvent, Scope, SourceKind};
use super::policy::{AgonRiskPrefs, Level};
use super::settlement::Settlement;

/// The process-wide Postgres pool, resolved the same way `RiskService` does.
pub fn shared_pool() -> Result<PgPool> {
    let url = std::env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| std::env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/agontrade".to_string());
    crate::database::shared_pool(&url)
}

pub async fn ensure_schema(pool: &PgPool) -> Result<()> {
    let statements = [
        r#"CREATE TABLE IF NOT EXISTS agon_events (
            id UUID PRIMARY KEY,
            kind TEXT NOT NULL,
            scope JSONB NOT NULL,
            scope_key TEXT NOT NULL,
            title TEXT NOT NULL,
            first_observed_at TIMESTAMPTZ NOT NULL,
            last_observed_at TIMESTAMPTZ NOT NULL,
            resolved_at TIMESTAMPTZ,
            dirty BOOLEAN NOT NULL DEFAULT TRUE
        )"#,
        "CREATE INDEX IF NOT EXISTS agon_events_open_idx ON agon_events (kind, scope_key, last_observed_at DESC)",
        "CREATE INDEX IF NOT EXISTS agon_events_dirty_idx ON agon_events (dirty) WHERE dirty",
        r#"CREATE TABLE IF NOT EXISTS agon_evidence (
            id BIGSERIAL PRIMARY KEY,
            event_id UUID NOT NULL REFERENCES agon_events(id) ON DELETE CASCADE,
            source TEXT NOT NULL,
            origin TEXT NOT NULL,
            url TEXT,
            published_at TIMESTAMPTZ,
            observed_at TIMESTAMPTZ NOT NULL,
            summary TEXT NOT NULL,
            dedupe_key TEXT NOT NULL UNIQUE
        )"#,
        "CREATE INDEX IF NOT EXISTS agon_evidence_event_idx ON agon_evidence (event_id)",
        r#"CREATE TABLE IF NOT EXISTS agon_soft_items (
            dedupe_key TEXT PRIMARY KEY,
            source TEXT NOT NULL,
            origin TEXT NOT NULL,
            url TEXT,
            text TEXT NOT NULL,
            hint_exchange TEXT,
            published_at TIMESTAMPTZ,
            observed_at TIMESTAMPTZ NOT NULL,
            classified_at TIMESTAMPTZ,
            outcome TEXT
        )"#,
        "CREATE INDEX IF NOT EXISTS agon_soft_items_pending_idx ON agon_soft_items (observed_at) WHERE classified_at IS NULL",
        r#"CREATE TABLE IF NOT EXISTS agon_proposals (
            id UUID PRIMARY KEY,
            event_id UUID NOT NULL REFERENCES agon_events(id) ON DELETE CASCADE,
            level SMALLINT NOT NULL,
            evidence_level SMALLINT NOT NULL,
            ttl_minutes INTEGER,
            rationale TEXT NOT NULL,
            skeptic_case TEXT,
            proposer TEXT NOT NULL,
            decided_at TIMESTAMPTZ NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            settle_symbol TEXT,
            settle_basis TEXT
        )"#,
        "CREATE INDEX IF NOT EXISTS agon_proposals_active_idx ON agon_proposals (expires_at DESC)",
        r#"CREATE TABLE IF NOT EXISTS agon_settlements (
            proposal_id UUID NOT NULL REFERENCES agon_proposals(id) ON DELETE CASCADE,
            horizon_minutes INTEGER NOT NULL,
            entry_price NUMERIC NOT NULL,
            exit_price NUMERIC NOT NULL,
            price_return NUMERIC NOT NULL,
            worst_adverse NUMERIC NOT NULL,
            effect NUMERIC NOT NULL,
            verdict TEXT NOT NULL,
            settled_at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (proposal_id, horizon_minutes)
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_user_prefs (
            user_id UUID PRIMARY KEY,
            prefs JSONB NOT NULL,
            updated_at TIMESTAMPTZ NOT NULL
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_x_accounts (
            handle TEXT PRIMARY KEY,
            x_user_id TEXT,
            since_id TEXT,
            last_polled_at TIMESTAMPTZ,
            not_found BOOLEAN NOT NULL DEFAULT FALSE
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_x_usage (
            month TEXT PRIMARY KEY,
            posts_read BIGINT NOT NULL DEFAULT 0,
            users_read BIGINT NOT NULL DEFAULT 0
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_reductions (
            proposal_id UUID NOT NULL,
            bot_id UUID NOT NULL,
            user_id UUID NOT NULL,
            fraction NUMERIC NOT NULL,
            mode TEXT NOT NULL,
            detail TEXT NOT NULL,
            at TIMESTAMPTZ NOT NULL,
            PRIMARY KEY (proposal_id, bot_id)
        )"#,
    ];
    for sql in statements {
        sqlx::query(sql).execute(pool).await?;
    }
    super::notify::ensure_schema(pool).await?;
    super::llm::ensure_schema(pool).await?;
    super::strategist::ensure_schema(pool).await?;
    super::trader::ensure_schema(pool).await?;
    super::value::ensure_schema(pool).await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Enum <-> text
// ---------------------------------------------------------------------------

pub fn kind_str(kind: EventKind) -> String {
    serde_json::to_value(kind).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default()
}

pub fn parse_kind(s: &str) -> EventKind {
    serde_json::from_value(serde_json::Value::String(s.to_owned())).unwrap_or(EventKind::Other)
}

pub fn source_str(source: SourceKind) -> String {
    serde_json::to_value(source).ok().and_then(|v| v.as_str().map(str::to_owned)).unwrap_or_default()
}

pub fn parse_source(s: &str) -> SourceKind {
    serde_json::from_value(serde_json::Value::String(s.to_owned())).unwrap_or(SourceKind::Social)
}

/// Stable index key for a scope, case-folded.
pub fn scope_key(scope: &Scope) -> String {
    match scope {
        Scope::Market => "market".into(),
        Scope::Exchange { exchange } => format!("exchange:{}", exchange.to_ascii_lowercase()),
        Scope::Asset { asset } => format!("asset:{}", asset.to_ascii_lowercase()),
        Scope::ExchangeAsset { exchange, asset } => {
            format!("exchange_asset:{}:{}", exchange.to_ascii_lowercase(), asset.to_ascii_lowercase())
        }
    }
}

// ---------------------------------------------------------------------------
// Events and evidence
// ---------------------------------------------------------------------------

/// Evidence older than this does not join an open event; it starts a new one.
pub const CLUSTER_WINDOW: Duration = Duration::hours(24);

/// Attach evidence to the open event with the same kind and scope (seen within
/// [`CLUSTER_WINDOW`]), or open a new event. Returns the event id and whether
/// the evidence was new (a repeated `dedupe_key` is ignored).
pub async fn record_evidence(
    pool: &PgPool,
    kind: EventKind,
    scope: &Scope,
    title: &str,
    evidence: &Evidence,
    dedupe_key: &str,
) -> Result<(Uuid, bool)> {
    if let Some(row) = sqlx::query("SELECT event_id FROM agon_evidence WHERE dedupe_key = $1")
        .bind(dedupe_key)
        .fetch_optional(pool)
        .await?
    {
        return Ok((row.get("event_id"), false));
    }

    let key = scope_key(scope);
    let kind_s = kind_str(kind);
    let open = sqlx::query(
        "SELECT id FROM agon_events WHERE kind = $1 AND scope_key = $2 AND resolved_at IS NULL \
         AND last_observed_at > $3 ORDER BY last_observed_at DESC LIMIT 1",
    )
    .bind(&kind_s)
    .bind(&key)
    .bind(evidence.observed_at - CLUSTER_WINDOW)
    .fetch_optional(pool)
    .await?;

    let event_id = match open {
        Some(row) => row.get::<Uuid, _>("id"),
        None => {
            let id = Uuid::new_v4();
            sqlx::query(
                "INSERT INTO agon_events (id, kind, scope, scope_key, title, first_observed_at, last_observed_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $6)",
            )
            .bind(id)
            .bind(&kind_s)
            .bind(serde_json::to_value(scope)?)
            .bind(&key)
            .bind(truncate(title, 300))
            .bind(evidence.observed_at)
            .execute(pool)
            .await?;
            id
        }
    };

    let inserted = sqlx::query(
        "INSERT INTO agon_evidence (event_id, source, origin, url, published_at, observed_at, summary, dedupe_key) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(event_id)
    .bind(source_str(evidence.source))
    .bind(truncate(&evidence.origin, 200))
    .bind(evidence.url.as_deref())
    .bind(evidence.published_at)
    .bind(evidence.observed_at)
    .bind(truncate(&evidence.summary, 1000))
    .bind(dedupe_key)
    .execute(pool)
    .await?
    .rows_affected()
        > 0;

    if inserted {
        sqlx::query(
            "UPDATE agon_events SET last_observed_at = GREATEST(last_observed_at, $2), dirty = TRUE WHERE id = $1",
        )
        .bind(event_id)
        .bind(evidence.observed_at)
        .execute(pool)
        .await?;
    }
    Ok((event_id, inserted))
}

/// Attach evidence to a known event (the classifier matched it from the
/// open-event menu). Returns whether the evidence was new.
pub async fn record_evidence_to_event(pool: &PgPool, event_id: Uuid, evidence: &Evidence, dedupe_key: &str) -> Result<bool> {
    let inserted = sqlx::query(
        "INSERT INTO agon_evidence (event_id, source, origin, url, published_at, observed_at, summary, dedupe_key) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(event_id)
    .bind(source_str(evidence.source))
    .bind(truncate(&evidence.origin, 200))
    .bind(evidence.url.as_deref())
    .bind(evidence.published_at)
    .bind(evidence.observed_at)
    .bind(truncate(&evidence.summary, 1000))
    .bind(dedupe_key)
    .execute(pool)
    .await?
    .rows_affected()
        > 0;
    if inserted {
        sqlx::query("UPDATE agon_events SET last_observed_at = GREATEST(last_observed_at, $2), dirty = TRUE WHERE id = $1")
            .bind(event_id)
            .bind(evidence.observed_at)
            .execute(pool)
            .await?;
    }
    Ok(inserted)
}

/// An unresolved event, as offered to the classifier.
#[derive(Debug, Clone)]
pub struct OpenEvent {
    pub id: Uuid,
    pub kind: EventKind,
    pub scope: Scope,
    pub title: String,
}

pub async fn open_events(pool: &PgPool, since: DateTime<Utc>, limit: i64) -> Result<Vec<OpenEvent>> {
    let rows = sqlx::query(
        "SELECT id, kind, scope, title FROM agon_events WHERE resolved_at IS NULL AND last_observed_at > $1 \
         ORDER BY last_observed_at DESC LIMIT $2",
    )
    .bind(since)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| {
            Some(OpenEvent {
                id: r.get("id"),
                kind: parse_kind(r.get::<String, _>("kind").as_str()),
                scope: serde_json::from_value(r.get("scope")).ok()?,
                title: r.get("title"),
            })
        })
        .collect())
}

/// A past call of the same kind and how it settled at 24h: the desk's own
/// track record, shown to the model so it can calibrate.
#[derive(Debug, Clone)]
pub struct TrackRow {
    pub title: String,
    pub level: Level,
    pub verdict: String,
    pub effect: Decimal,
    pub price_return: Decimal,
}

pub async fn track_record(pool: &PgPool, kind: EventKind, limit: i64) -> Result<Vec<TrackRow>> {
    let rows = sqlx::query(
        "SELECT e.title, p.level, s.verdict, s.effect, s.price_return FROM agon_settlements s \
         JOIN agon_proposals p ON p.id = s.proposal_id JOIN agon_events e ON e.id = p.event_id \
         WHERE e.kind = $1 AND s.horizon_minutes = 1440 ORDER BY p.decided_at DESC LIMIT $2",
    )
    .bind(kind_str(kind))
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| TrackRow {
            title: r.get("title"),
            level: Level::from_number(r.get::<i16, _>("level") as i64).unwrap_or(Level::Alert),
            verdict: r.get("verdict"),
            effect: r.get("effect"),
            price_return: r.get("price_return"),
        })
        .collect())
}

/// Mark the open events of this kind and scope resolved (e.g. withdrawals
/// re-enabled, peg restored). Proposals for a resolved event stop applying.
pub async fn resolve_events(pool: &PgPool, kind: EventKind, scope: &Scope, at: DateTime<Utc>) -> Result<u64> {
    Ok(sqlx::query(
        "UPDATE agon_events SET resolved_at = $3 WHERE kind = $1 AND scope_key = $2 AND resolved_at IS NULL",
    )
    .bind(kind_str(kind))
    .bind(scope_key(scope))
    .bind(at)
    .execute(pool)
    .await?
    .rows_affected())
}

#[derive(Debug, Clone)]
pub struct StoredEvent {
    pub event: RiskEvent,
    pub title: String,
    pub first_observed_at: DateTime<Utc>,
    pub resolved_at: Option<DateTime<Utc>>,
}

pub async fn load_event(pool: &PgPool, id: Uuid) -> Result<Option<StoredEvent>> {
    let Some(row) = sqlx::query(
        "SELECT id, kind, scope, title, first_observed_at, resolved_at FROM agon_events WHERE id = $1",
    )
    .bind(id)
    .fetch_optional(pool)
    .await?
    else {
        return Ok(None);
    };
    let evidence = sqlx::query(
        "SELECT source, origin, url, published_at, observed_at, summary FROM agon_evidence \
         WHERE event_id = $1 ORDER BY observed_at",
    )
    .bind(id)
    .fetch_all(pool)
    .await?
    .into_iter()
    .map(|r| Evidence {
        source: parse_source(r.get::<String, _>("source").as_str()),
        origin: r.get("origin"),
        url: r.get("url"),
        published_at: r.get("published_at"),
        observed_at: r.get("observed_at"),
        summary: r.get("summary"),
    })
    .collect();
    Ok(Some(StoredEvent {
        event: RiskEvent {
            id,
            kind: parse_kind(row.get::<String, _>("kind").as_str()),
            scope: serde_json::from_value(row.get("scope"))?,
            evidence,
        },
        title: row.get("title"),
        first_observed_at: row.get("first_observed_at"),
        resolved_at: row.get("resolved_at"),
    }))
}

/// Events with new evidence since their last proposal. Clears the flag.
pub async fn take_dirty_events(pool: &PgPool, limit: i64) -> Result<Vec<Uuid>> {
    let rows = sqlx::query(
        "UPDATE agon_events SET dirty = FALSE WHERE id IN \
         (SELECT id FROM agon_events WHERE dirty ORDER BY last_observed_at LIMIT $1) RETURNING id",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.get("id")).collect())
}

pub async fn recent_event_ids(pool: &PgPool, since: DateTime<Utc>, limit: i64) -> Result<Vec<Uuid>> {
    let rows = sqlx::query(
        "SELECT id FROM agon_events WHERE last_observed_at > $1 ORDER BY last_observed_at DESC LIMIT $2",
    )
    .bind(since)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|r| r.get("id")).collect())
}

// ---------------------------------------------------------------------------
// Soft-item queue
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct SoftItemRow {
    pub dedupe_key: String,
    pub source: SourceKind,
    pub origin: String,
    pub url: Option<String>,
    pub text: String,
    pub hint_exchange: Option<String>,
    pub published_at: Option<DateTime<Utc>>,
    pub observed_at: DateTime<Utc>,
}

/// Queue an item for the classifier. Returns false when already seen.
pub async fn enqueue_soft_item(pool: &PgPool, item: &SoftItemRow) -> Result<bool> {
    Ok(sqlx::query(
        "INSERT INTO agon_soft_items (dedupe_key, source, origin, url, text, hint_exchange, published_at, observed_at) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT (dedupe_key) DO NOTHING",
    )
    .bind(&item.dedupe_key)
    .bind(source_str(item.source))
    .bind(truncate(&item.origin, 200))
    .bind(item.url.as_deref())
    .bind(truncate(&item.text, 2000))
    .bind(item.hint_exchange.as_deref())
    .bind(item.published_at)
    .bind(item.observed_at)
    .execute(pool)
    .await?
    .rows_affected()
        > 0)
}

pub async fn pending_soft_items(pool: &PgPool, limit: i64) -> Result<Vec<SoftItemRow>> {
    let rows = sqlx::query(
        "SELECT dedupe_key, source, origin, url, text, hint_exchange, published_at, observed_at \
         FROM agon_soft_items WHERE classified_at IS NULL ORDER BY observed_at LIMIT $1",
    )
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| SoftItemRow {
            dedupe_key: r.get("dedupe_key"),
            source: parse_source(r.get::<String, _>("source").as_str()),
            origin: r.get("origin"),
            url: r.get("url"),
            text: r.get("text"),
            hint_exchange: r.get("hint_exchange"),
            published_at: r.get("published_at"),
            observed_at: r.get("observed_at"),
        })
        .collect())
}

pub async fn mark_classified(pool: &PgPool, dedupe_key: &str, outcome: &str) -> Result<()> {
    sqlx::query("UPDATE agon_soft_items SET classified_at = NOW(), outcome = $2 WHERE dedupe_key = $1")
        .bind(dedupe_key)
        .bind(truncate(outcome, 200))
        .execute(pool)
        .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Proposals
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, serde::Serialize)]
pub struct StoredProposal {
    pub id: Uuid,
    pub event_id: Uuid,
    pub level: Level,
    /// The level the evidence alone supports (the gate with every user ceiling
    /// removed). What settlement and the readiness scorecard judge.
    pub evidence_level: Level,
    pub ttl_minutes: Option<i64>,
    pub rationale: String,
    pub skeptic_case: Option<String>,
    pub proposer: String,
    pub decided_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub settle_symbol: Option<String>,
    pub settle_basis: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub async fn insert_proposal(pool: &PgPool, p: &StoredProposal) -> Result<()> {
    sqlx::query(
        "INSERT INTO agon_proposals (id, event_id, level, evidence_level, ttl_minutes, rationale, skeptic_case, \
         proposer, decided_at, expires_at, settle_symbol, settle_basis) \
         VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)",
    )
    .bind(p.id)
    .bind(p.event_id)
    .bind(p.level as i16)
    .bind(p.evidence_level as i16)
    .bind(p.ttl_minutes.map(|m| m as i32))
    .bind(truncate(&p.rationale, 4000))
    .bind(p.skeptic_case.as_deref().map(|s| truncate(s, 4000)))
    .bind(&p.proposer)
    .bind(p.decided_at)
    .bind(p.expires_at)
    .bind(p.settle_symbol.as_deref())
    .bind(p.settle_basis.as_deref())
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn extend_proposal(pool: &PgPool, id: Uuid, expires_at: DateTime<Utc>) -> Result<()> {
    sqlx::query("UPDATE agon_proposals SET expires_at = $2 WHERE id = $1")
        .bind(id)
        .bind(expires_at)
        .execute(pool)
        .await?;
    Ok(())
}

fn proposal_from_row(r: &sqlx::postgres::PgRow) -> StoredProposal {
    let level = |col: &str| Level::from_number(r.get::<i16, _>(col) as i64).unwrap_or(Level::Alert);
    StoredProposal {
        id: r.get("id"),
        event_id: r.get("event_id"),
        level: level("level"),
        evidence_level: level("evidence_level"),
        ttl_minutes: r.get::<Option<i32>, _>("ttl_minutes").map(i64::from),
        rationale: r.get("rationale"),
        skeptic_case: r.get("skeptic_case"),
        proposer: r.get("proposer"),
        decided_at: r.get("decided_at"),
        expires_at: r.get("expires_at"),
        settle_symbol: r.get("settle_symbol"),
        settle_basis: r.get("settle_basis"),
    }
}

const PROPOSAL_COLS: &str = "p.id, p.event_id, p.level, p.evidence_level, p.ttl_minutes, p.rationale, \
    p.skeptic_case, p.proposer, p.decided_at, p.expires_at, p.settle_symbol, p.settle_basis";

/// The latest proposal per event that is unexpired and whose event is not
/// resolved: what the gate and reducer apply.
pub async fn active_proposals(pool: &PgPool, now: DateTime<Utc>) -> Result<Vec<StoredProposal>> {
    let sql = format!(
        "SELECT DISTINCT ON (p.event_id) {PROPOSAL_COLS} FROM agon_proposals p \
         JOIN agon_events e ON e.id = p.event_id \
         WHERE p.expires_at > $1 AND e.resolved_at IS NULL \
         ORDER BY p.event_id, p.decided_at DESC"
    );
    let rows = sqlx::query(&sql).bind(now).fetch_all(pool).await?;
    Ok(rows.iter().map(proposal_from_row).collect())
}

pub async fn proposals_for_event(pool: &PgPool, event_id: Uuid) -> Result<Vec<StoredProposal>> {
    let sql = format!("SELECT {PROPOSAL_COLS} FROM agon_proposals p WHERE p.event_id = $1 ORDER BY p.decided_at");
    let rows = sqlx::query(&sql).bind(event_id).fetch_all(pool).await?;
    Ok(rows.iter().map(proposal_from_row).collect())
}

/// Proposals with a settle symbol that still lack a settlement at `horizon`
/// and whose horizon has passed.
pub async fn proposals_due_for_settlement(
    pool: &PgPool,
    horizon: Duration,
    now: DateTime<Utc>,
    limit: i64,
) -> Result<Vec<StoredProposal>> {
    let sql = format!(
        "SELECT {PROPOSAL_COLS} FROM agon_proposals p \
         WHERE p.settle_symbol IS NOT NULL AND p.decided_at <= $1 AND p.decided_at > $2 \
         AND NOT EXISTS (SELECT 1 FROM agon_settlements s WHERE s.proposal_id = p.id AND s.horizon_minutes = $3) \
         ORDER BY p.decided_at LIMIT $4"
    );
    let rows = sqlx::query(&sql)
        .bind(now - horizon)
        // Klines reach back a bounded distance; older proposals can't be scored.
        .bind(now - horizon - Duration::days(7))
        .bind(horizon.num_minutes() as i32)
        .bind(limit)
        .fetch_all(pool)
        .await?;
    Ok(rows.iter().map(proposal_from_row).collect())
}

pub async fn insert_settlement(pool: &PgPool, proposal_id: Uuid, s: &Settlement) -> Result<()> {
    sqlx::query(
        "INSERT INTO agon_settlements (proposal_id, horizon_minutes, entry_price, exit_price, price_return, \
         worst_adverse, effect, verdict, settled_at) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW()) \
         ON CONFLICT DO NOTHING",
    )
    .bind(proposal_id)
    .bind(s.horizon.num_minutes() as i32)
    .bind(s.entry_price)
    .bind(s.exit_price)
    .bind(s.price_return)
    .bind(s.worst_adverse)
    .bind(s.effect)
    .bind(serde_json::to_value(s.verdict)?.as_str().unwrap_or("no_difference"))
    .execute(pool)
    .await?;
    Ok(())
}

/// One settled row for the scorecard.
#[derive(Debug, Clone)]
pub struct SettledRow {
    pub level: Level,
    pub evidence_level: Level,
    pub horizon_minutes: i64,
    pub effect: Decimal,
    pub verdict: String,
    /// `asset`, `venue_token` or `market_proxy`: what price the call was scored on.
    pub basis: String,
}

pub async fn settled_rows(pool: &PgPool) -> Result<Vec<SettledRow>> {
    let rows = sqlx::query(
        "SELECT p.level, p.evidence_level, s.horizon_minutes, s.effect, s.verdict, \
         COALESCE(p.settle_basis, 'asset') AS basis FROM agon_settlements s JOIN agon_proposals p ON p.id = s.proposal_id",
    )
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| SettledRow {
            level: Level::from_number(r.get::<i16, _>("level") as i64).unwrap_or(Level::Alert),
            evidence_level: Level::from_number(r.get::<i16, _>("evidence_level") as i64).unwrap_or(Level::Alert),
            horizon_minutes: r.get::<i32, _>("horizon_minutes") as i64,
            effect: r.get("effect"),
            verdict: r.get("verdict"),
            basis: r.get("basis"),
        })
        .collect())
}

// ---------------------------------------------------------------------------
// User preferences
// ---------------------------------------------------------------------------

pub async fn load_prefs(pool: &PgPool, user_id: Uuid) -> Result<AgonRiskPrefs> {
    let row = sqlx::query("SELECT prefs FROM agon_user_prefs WHERE user_id = $1")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;
    Ok(row
        .and_then(|r| serde_json::from_value(r.get("prefs")).ok())
        .unwrap_or_default())
}

pub async fn save_prefs(pool: &PgPool, user_id: Uuid, prefs: &AgonRiskPrefs) -> Result<()> {
    sqlx::query(
        "INSERT INTO agon_user_prefs (user_id, prefs, updated_at) VALUES ($1, $2, NOW()) \
         ON CONFLICT (user_id) DO UPDATE SET prefs = EXCLUDED.prefs, updated_at = NOW()",
    )
    .bind(user_id)
    .bind(serde_json::to_value(prefs)?)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// X poller state
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct XAccount {
    pub handle: String,
    pub x_user_id: Option<String>,
    pub since_id: Option<String>,
    pub last_polled_at: Option<DateTime<Utc>>,
    pub not_found: bool,
}

pub async fn sync_x_handles(pool: &PgPool, handles: &[String]) -> Result<()> {
    for h in handles {
        sqlx::query("INSERT INTO agon_x_accounts (handle) VALUES ($1) ON CONFLICT DO NOTHING")
            .bind(h.to_ascii_lowercase())
            .execute(pool)
            .await?;
    }
    Ok(())
}

pub async fn x_accounts(pool: &PgPool) -> Result<Vec<XAccount>> {
    let rows = sqlx::query("SELECT handle, x_user_id, since_id, last_polled_at, not_found FROM agon_x_accounts")
        .fetch_all(pool)
        .await?;
    Ok(rows
        .into_iter()
        .map(|r| XAccount {
            handle: r.get("handle"),
            x_user_id: r.get("x_user_id"),
            since_id: r.get("since_id"),
            last_polled_at: r.get("last_polled_at"),
            not_found: r.get("not_found"),
        })
        .collect())
}

pub async fn set_x_user_id(pool: &PgPool, handle: &str, x_user_id: Option<&str>) -> Result<()> {
    sqlx::query("UPDATE agon_x_accounts SET x_user_id = $2, not_found = $3 WHERE handle = $1")
        .bind(handle)
        .bind(x_user_id)
        .bind(x_user_id.is_none())
        .execute(pool)
        .await?;
    Ok(())
}

pub async fn set_x_cursor(pool: &PgPool, handle: &str, since_id: Option<&str>, polled_at: DateTime<Utc>) -> Result<()> {
    sqlx::query(
        "UPDATE agon_x_accounts SET since_id = COALESCE($2, since_id), last_polled_at = $3 WHERE handle = $1",
    )
    .bind(handle)
    .bind(since_id)
    .bind(polled_at)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn x_usage(pool: &PgPool, month: &str) -> Result<(i64, i64)> {
    let row = sqlx::query("SELECT posts_read, users_read FROM agon_x_usage WHERE month = $1")
        .bind(month)
        .fetch_optional(pool)
        .await?;
    Ok(row.map(|r| (r.get("posts_read"), r.get("users_read"))).unwrap_or((0, 0)))
}

pub async fn add_x_usage(pool: &PgPool, month: &str, posts: i64, users: i64) -> Result<()> {
    sqlx::query(
        "INSERT INTO agon_x_usage (month, posts_read, users_read) VALUES ($1, $2, $3) \
         ON CONFLICT (month) DO UPDATE SET posts_read = agon_x_usage.posts_read + $2, \
         users_read = agon_x_usage.users_read + $3",
    )
    .bind(month)
    .bind(posts)
    .bind(users)
    .execute(pool)
    .await?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Reducer ledger
// ---------------------------------------------------------------------------

/// Claim the (proposal, bot) pair. Returns false when it was already handled,
/// which is what makes each reduction happen at most once.
pub async fn claim_reduction(
    pool: &PgPool,
    proposal_id: Uuid,
    bot_id: Uuid,
    user_id: Uuid,
    fraction: Decimal,
    mode: &str,
    detail: &str,
) -> Result<bool> {
    Ok(sqlx::query(
        "INSERT INTO agon_reductions (proposal_id, bot_id, user_id, fraction, mode, detail, at) \
         VALUES ($1, $2, $3, $4, $5, $6, NOW()) ON CONFLICT DO NOTHING",
    )
    .bind(proposal_id)
    .bind(bot_id)
    .bind(user_id)
    .bind(fraction)
    .bind(mode)
    .bind(truncate(detail, 1000))
    .execute(pool)
    .await?
    .rows_affected()
        > 0)
}

pub async fn update_reduction(pool: &PgPool, proposal_id: Uuid, bot_id: Uuid, mode: &str, detail: &str) -> Result<()> {
    sqlx::query("UPDATE agon_reductions SET mode = $3, detail = $4 WHERE proposal_id = $1 AND bot_id = $2")
        .bind(proposal_id)
        .bind(bot_id)
        .bind(mode)
        .bind(truncate(detail, 1000))
        .execute(pool)
        .await?;
    Ok(())
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct ReductionRow {
    pub proposal_id: Uuid,
    pub bot_id: Uuid,
    pub fraction: Decimal,
    pub mode: String,
    pub detail: String,
    pub at: DateTime<Utc>,
    pub title: String,
}

pub async fn reductions_for_user(pool: &PgPool, user_id: Uuid, limit: i64) -> Result<Vec<ReductionRow>> {
    let rows = sqlx::query(
        "SELECT r.proposal_id, r.bot_id, r.fraction, r.mode, r.detail, r.at, COALESCE(e.title, '') AS title \
         FROM agon_reductions r LEFT JOIN agon_proposals p ON p.id = r.proposal_id \
         LEFT JOIN agon_events e ON e.id = p.event_id WHERE r.user_id = $1 ORDER BY r.at DESC LIMIT $2",
    )
    .bind(user_id)
    .bind(limit)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|r| ReductionRow {
            proposal_id: r.get("proposal_id"),
            bot_id: r.get("bot_id"),
            fraction: r.get("fraction"),
            mode: r.get("mode"),
            detail: r.get("detail"),
            at: r.get("at"),
            title: r.get("title"),
        })
        .collect())
}

fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        return s.to_owned();
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    s[..end].to_owned()
}
