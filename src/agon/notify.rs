//! Level 1, "tell the user": alert delivery, and the per-user rulings table
//! other services read.
//!
//! **Alerts.** A user may choose one channel: a Discord or Slack incoming
//! webhook, or a Telegram bot of their own (`<bot token>|<chat id>`). The
//! target is encrypted at rest with the platform's master key and only ever
//! sent to the matching provider's host, so a saved URL cannot point the
//! server at an internal address. Each (user, proposal) is alerted once. By
//! default a user is alerted only about events that touch a venue or asset
//! one of their bots trades, or the whole market; they can widen that to
//! every event.
//!
//! **Published rulings.** Each pass writes the rulings in force for every user
//! who has Agon live (not shadow) to `agon_user_rulings`. The Arbitrage
//! service, a separate container on the same Postgres, reads that table to
//! hold new carry positions and to unwind both legs of existing ones, so it
//! never has to re-implement the policy.

use std::collections::{HashMap, HashSet};

use anyhow::{anyhow, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use super::event::Scope;
use super::policy::{Level, Ruling};
use super::store;
use crate::risk::agon_overlay;
use crate::workers::WorkerContext;

pub async fn ensure_schema(pool: &PgPool) -> Result<()> {
    for sql in [
        r#"CREATE TABLE IF NOT EXISTS agon_user_alerts (
            user_id UUID PRIMARY KEY,
            channel TEXT NOT NULL,
            target_encrypted TEXT NOT NULL,
            scope TEXT NOT NULL DEFAULT 'my_markets',
            min_level SMALLINT NOT NULL DEFAULT 1,
            updated_at TIMESTAMPTZ NOT NULL
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_alerts_sent (
            user_id UUID NOT NULL,
            proposal_id UUID NOT NULL,
            sent_at TIMESTAMPTZ NOT NULL,
            outcome TEXT NOT NULL,
            PRIMARY KEY (user_id, proposal_id)
        )"#,
        r#"CREATE TABLE IF NOT EXISTS agon_user_rulings (
            user_id UUID NOT NULL,
            event_id UUID NOT NULL,
            exchange TEXT,
            asset TEXT,
            level SMALLINT NOT NULL,
            reduce_fraction NUMERIC NOT NULL,
            expires_at TIMESTAMPTZ NOT NULL,
            title TEXT NOT NULL,
            PRIMARY KEY (user_id, event_id)
        )"#,
        "CREATE INDEX IF NOT EXISTS agon_user_rulings_user_idx ON agon_user_rulings (user_id, expires_at)",
    ] {
        sqlx::query(sql).execute(pool).await?;
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Channel {
    Discord,
    Slack,
    Telegram,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum AlertScope {
    /// Venues and assets the user's bots trade, plus market-wide events.
    #[default]
    MyMarkets,
    All,
}

impl AlertScope {
    fn as_str(self) -> &'static str {
        match self {
            AlertScope::MyMarkets => "my_markets",
            AlertScope::All => "all",
        }
    }
    fn parse(s: &str) -> AlertScope {
        if s == "all" { AlertScope::All } else { AlertScope::MyMarkets }
    }
}

/// Check a target before it is stored. Returns the normalised target.
pub fn validate_target(channel: Channel, target: &str) -> Result<String, &'static str> {
    let t = target.trim();
    match channel {
        Channel::Discord => {
            if t.starts_with("https://discord.com/api/webhooks/") || t.starts_with("https://discordapp.com/api/webhooks/") {
                Ok(t.to_string())
            } else {
                Err("a Discord webhook URL starts with https://discord.com/api/webhooks/")
            }
        }
        Channel::Slack => {
            if t.starts_with("https://hooks.slack.com/services/") {
                Ok(t.to_string())
            } else {
                Err("a Slack webhook URL starts with https://hooks.slack.com/services/")
            }
        }
        Channel::Telegram => {
            let (token, chat) = t.split_once('|').ok_or("Telegram target is <bot token>|<chat id>")?;
            let (id, secret) = token.trim().split_once(':').ok_or("Telegram bot token looks like 123456:ABC...")?;
            let ok_token = !id.is_empty()
                && id.chars().all(|c| c.is_ascii_digit())
                && secret.len() >= 20
                && secret.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-');
            let chat = chat.trim();
            let ok_chat = !chat.is_empty() && (chat.trim_start_matches('-').chars().all(|c| c.is_ascii_digit()) || chat.starts_with('@'));
            if ok_token && ok_chat {
                Ok(format!("{}|{}", token.trim(), chat))
            } else {
                Err("Telegram target is <bot token>|<chat id>")
            }
        }
    }
}

/// Show only the provider and the last few characters of a saved target.
pub fn mask(channel: Channel, target: &str) -> String {
    let tail: String = target.chars().rev().take(4).collect::<Vec<_>>().into_iter().rev().collect();
    format!("{channel:?} …{tail}")
}

fn master_key() -> String {
    std::env::var("MASTER_ENCRYPTION_KEY")
        .or_else(|_| std::env::var("ENCRYPTION_MASTER_KEY"))
        .unwrap_or_else(|_| "default_master_key_change_in_production".to_string())
}

#[derive(Debug, Clone)]
pub struct AlertConfig {
    pub user_id: Uuid,
    pub channel: Channel,
    pub target: String,
    pub scope: AlertScope,
    pub min_level: Level,
}

pub async fn save_alert(pool: &PgPool, user_id: Uuid, channel: Channel, target: &str, scope: AlertScope, min_level: Level) -> Result<()> {
    let enc = crate::security::crypto::encrypt_api_key(target, &master_key())?;
    sqlx::query(
        "INSERT INTO agon_user_alerts (user_id, channel, target_encrypted, scope, min_level, updated_at) \
         VALUES ($1, $2, $3, $4, $5, NOW()) ON CONFLICT (user_id) DO UPDATE SET channel = EXCLUDED.channel, \
         target_encrypted = EXCLUDED.target_encrypted, scope = EXCLUDED.scope, min_level = EXCLUDED.min_level, updated_at = NOW()",
    )
    .bind(user_id)
    .bind(serde_json::to_value(channel)?.as_str().unwrap_or("discord"))
    .bind(enc)
    .bind(scope.as_str())
    .bind(min_level as i16)
    .execute(pool)
    .await?;
    Ok(())
}

pub async fn delete_alert(pool: &PgPool, user_id: Uuid) -> Result<()> {
    sqlx::query("DELETE FROM agon_user_alerts WHERE user_id = $1").bind(user_id).execute(pool).await?;
    Ok(())
}

fn row_to_config(r: &sqlx::postgres::PgRow) -> Option<AlertConfig> {
    let channel: Channel = serde_json::from_value(serde_json::Value::String(r.get("channel"))).ok()?;
    let target = crate::security::crypto::decrypt_api_key(&r.get::<String, _>("target_encrypted"), &master_key()).ok()?;
    Some(AlertConfig {
        user_id: r.get("user_id"),
        channel,
        target,
        scope: AlertScope::parse(&r.get::<String, _>("scope")),
        min_level: Level::from_number(r.get::<i16, _>("min_level") as i64).unwrap_or(Level::Alert),
    })
}

pub async fn load_alert(pool: &PgPool, user_id: Uuid) -> Result<Option<AlertConfig>> {
    let row = sqlx::query("SELECT user_id, channel, target_encrypted, scope, min_level FROM agon_user_alerts WHERE user_id = $1")
        .bind(user_id)
        .fetch_optional(pool)
        .await?;
    Ok(row.as_ref().and_then(row_to_config))
}

async fn all_alerts(pool: &PgPool) -> Result<Vec<AlertConfig>> {
    let rows = sqlx::query("SELECT user_id, channel, target_encrypted, scope, min_level FROM agon_user_alerts")
        .fetch_all(pool)
        .await?;
    Ok(rows.iter().filter_map(row_to_config).collect())
}

/// Post one message to a channel. Only the provider's own host is contacted.
pub async fn send(channel: Channel, target: &str, text: &str) -> Result<()> {
    let client = &super::collectors::HTTP;
    let resp = match channel {
        Channel::Discord => client.post(target).json(&json!({"content": text.chars().take(1900).collect::<String>()})).send().await?,
        Channel::Slack => client.post(target).json(&json!({"text": text})).send().await?,
        Channel::Telegram => {
            let (token, chat) = target.split_once('|').ok_or_else(|| anyhow!("bad telegram target"))?;
            client
                .post(format!("https://api.telegram.org/bot{token}/sendMessage"))
                .json(&json!({"chat_id": chat, "text": text, "disable_web_page_preview": true}))
                .send()
                .await?
        }
    };
    if !resp.status().is_success() {
        return Err(anyhow!("{channel:?} answered HTTP {}", resp.status()));
    }
    Ok(())
}

fn level_words(l: Level) -> &'static str {
    match l {
        Level::Alert => "alert only",
        Level::CutSize => "new entries made smaller",
        Level::BlockEntries => "new entries held",
        Level::ReducePositions => "part of open positions closed",
        Level::Flatten => "open positions closed",
    }
}

pub fn render(title: &str, scope: &Scope, ruling: &Ruling, rationale: &str, sources: &[String]) -> String {
    let granted = ruling.granted.unwrap_or(Level::Alert);
    let applied = if ruling.executed { "applied to your account" } else { "shadow mode: recorded, not applied" };
    let scope_txt = match scope {
        Scope::Market => "whole market".to_string(),
        Scope::Exchange { exchange } => exchange.clone(),
        Scope::Asset { asset } => asset.clone(),
        Scope::ExchangeAsset { exchange, asset } => format!("{asset} on {exchange}"),
    };
    let mut out = format!(
        "Agon risk desk: {title}\nScope: {scope_txt}\nFor you: {} ({applied}), until {}\n",
        level_words(granted),
        ruling.expires_at.format("%Y-%m-%d %H:%M UTC")
    );
    if !rationale.is_empty() {
        out.push_str(&format!("Why: {}\n", rationale.chars().take(400).collect::<String>()));
    }
    if !sources.is_empty() {
        out.push_str(&format!("Sources: {}\n", sources.join(", ")));
    }
    if matches!(scope, Scope::Exchange { .. }) && granted >= Level::BlockEntries {
        out.push_str("Your API keys are trade-only: Agon cannot withdraw. If you hold funds on this venue, consider withdrawing them yourself.\n");
    }
    out
}

/// The venues and assets a user's active bots touch.
fn user_markets(ctx_bots: &[crate::database::BotState]) -> HashMap<Uuid, (HashSet<String>, HashSet<String>)> {
    let mut out: HashMap<Uuid, (HashSet<String>, HashSet<String>)> = HashMap::new();
    for b in ctx_bots.iter().filter(|b| b.is_active) {
        let entry = out.entry(b.user_id).or_default();
        entry.0.insert(agon_overlay::exchange_of(&b.broker));
        if let Some((base, quote)) = crate::brokers::symbols::split_symbol(&b.symbol) {
            entry.1.insert(base);
            entry.1.insert(quote);
        }
    }
    out
}

fn touches(scope: &Scope, venues: &HashSet<String>, assets: &HashSet<String>) -> bool {
    match scope {
        Scope::Market => true,
        Scope::Exchange { exchange } => venues.contains(&exchange.to_ascii_lowercase()),
        Scope::Asset { asset } => assets.contains(&asset.to_ascii_uppercase()),
        Scope::ExchangeAsset { exchange, asset } => {
            venues.contains(&exchange.to_ascii_lowercase()) && assets.contains(&asset.to_ascii_uppercase())
        }
    }
}

/// Send each user at most one alert per proposal.
pub async fn dispatch(ctx: &WorkerContext, pool: &PgPool) -> Result<usize> {
    let configs = all_alerts(pool).await?;
    if configs.is_empty() {
        return Ok(0);
    }
    let active = agon_overlay::active_set().await?;
    if active.is_empty() {
        return Ok(0);
    }
    let unlocked = agon_overlay::position_actions_unlocked().await;
    let bots = ctx.bot_cache.get_active_bots().await.unwrap_or_default();
    let markets = user_markets(&bots);
    let empty = (HashSet::new(), HashSet::new());
    let mut sent = 0;
    for cfg in configs {
        let prefs = agon_overlay::effective_prefs(&agon_overlay::user_prefs(cfg.user_id).await, unlocked);
        if !prefs.enabled {
            continue;
        }
        let (venues, assets) = markets.get(&cfg.user_id).unwrap_or(&empty);
        for ((p, e), r) in active.iter().zip(agon_overlay::rulings(&active, &prefs)) {
            let Some(level) = r.granted else { continue };
            if level < cfg.min_level {
                continue;
            }
            if cfg.scope == AlertScope::MyMarkets && !touches(&e.event.scope, venues, assets) {
                continue;
            }
            let claimed = sqlx::query(
                "INSERT INTO agon_alerts_sent (user_id, proposal_id, sent_at, outcome) VALUES ($1, $2, NOW(), 'pending') ON CONFLICT DO NOTHING",
            )
            .bind(cfg.user_id)
            .bind(p.id)
            .execute(pool)
            .await?
            .rows_affected()
                > 0;
            if !claimed {
                continue;
            }
            let sources: Vec<String> = e.event.evidence.iter().filter_map(|x| x.url.clone()).take(3).collect();
            let text = render(&e.title, &e.event.scope, &r, &p.rationale, &sources);
            let outcome = match send(cfg.channel, &cfg.target, &text).await {
                Ok(()) => {
                    sent += 1;
                    "sent".to_string()
                }
                Err(err) => format!("failed: {err}"),
            };
            sqlx::query("UPDATE agon_alerts_sent SET outcome = $3 WHERE user_id = $1 AND proposal_id = $2")
                .bind(cfg.user_id)
                .bind(p.id)
                .bind(outcome)
                .execute(pool)
                .await?;
        }
    }
    Ok(sent)
}

/// Rewrite `agon_user_rulings` for every user with Agon live and applied to
/// arbitrage. Shadow-mode users get no rows, so other services never act for
/// them.
pub async fn publish_user_rulings(pool: &PgPool, now: DateTime<Utc>) -> Result<usize> {
    let active = agon_overlay::active_set().await?;
    let unlocked = agon_overlay::position_actions_unlocked().await;
    let users: Vec<Uuid> = sqlx::query("SELECT user_id FROM agon_user_prefs")
        .fetch_all(pool)
        .await?
        .into_iter()
        .map(|r| r.get("user_id"))
        .collect();
    let mut rows = Vec::new();
    for user_id in users {
        let prefs = agon_overlay::effective_prefs(&store::load_prefs(pool, user_id).await?, unlocked);
        if !prefs.enabled || prefs.shadow_only || !prefs.apply_to_arbitrage {
            continue;
        }
        for ((_, e), r) in active.iter().zip(agon_overlay::rulings(&active, &prefs)) {
            let Some(level) = r.granted.filter(|l| *l >= Level::CutSize) else { continue };
            if !r.executed || r.expires_at <= now {
                continue;
            }
            let (exchange, asset) = match &e.event.scope {
                Scope::Market => (None, None),
                Scope::Exchange { exchange } => (Some(exchange.to_ascii_lowercase()), None),
                Scope::Asset { asset } => (None, Some(asset.to_ascii_uppercase())),
                Scope::ExchangeAsset { exchange, asset } => (Some(exchange.to_ascii_lowercase()), Some(asset.to_ascii_uppercase())),
            };
            rows.push((user_id, e.event.id, exchange, asset, level, r.reduce_fraction, r.expires_at, e.title.clone()));
        }
    }
    let mut tx = pool.begin().await?;
    sqlx::query("DELETE FROM agon_user_rulings").execute(&mut *tx).await?;
    for (user_id, event_id, exchange, asset, level, frac, expires_at, title) in &rows {
        sqlx::query(
            "INSERT INTO agon_user_rulings (user_id, event_id, exchange, asset, level, reduce_fraction, expires_at, title) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8) ON CONFLICT DO NOTHING",
        )
        .bind(user_id)
        .bind(event_id)
        .bind(exchange.as_deref())
        .bind(asset.as_deref())
        .bind(*level as i16)
        .bind(*frac)
        .bind(expires_at)
        .bind(title)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(rows.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal::Decimal;

    #[test]
    fn targets_are_restricted_to_provider_hosts() {
        assert!(validate_target(Channel::Discord, "https://discord.com/api/webhooks/1/abc").is_ok());
        assert!(validate_target(Channel::Discord, "http://169.254.169.254/latest").is_err());
        assert!(validate_target(Channel::Slack, "https://hooks.slack.com/services/T/B/x").is_ok());
        assert!(validate_target(Channel::Slack, "https://evil.example/hooks.slack.com/services/").is_err());
        assert_eq!(
            validate_target(Channel::Telegram, " 123456:ABCdefGHIjklMNOpqrSTUvwx | -100123 ").unwrap(),
            "123456:ABCdefGHIjklMNOpqrSTUvwx|-100123"
        );
        assert!(validate_target(Channel::Telegram, "123456:short|1").is_err());
        assert!(validate_target(Channel::Telegram, "x:ABCdefGHIjklMNOpqrSTUvwx|1").is_err());
    }

    #[test]
    fn mask_hides_the_secret() {
        let m = mask(Channel::Discord, "https://discord.com/api/webhooks/1/secretpart");
        assert!(!m.contains("secret"));
        assert!(m.ends_with("part"));
    }

    #[test]
    fn my_markets_matching() {
        let venues: HashSet<String> = ["gate".to_string()].into();
        let assets: HashSet<String> = ["BTC".to_string(), "USDT".to_string()].into();
        assert!(touches(&Scope::Exchange { exchange: "Gate".into() }, &venues, &assets));
        assert!(touches(&Scope::Asset { asset: "usdt".into() }, &venues, &assets));
        assert!(!touches(&Scope::Exchange { exchange: "okx".into() }, &venues, &assets));
        assert!(touches(&Scope::Market, &venues, &assets));
    }

    #[test]
    fn venue_alert_reminds_that_agon_cannot_withdraw() {
        let r = Ruling {
            event_id: Uuid::nil(),
            scope: Scope::Exchange { exchange: "gate".into() },
            requested: Level::BlockEntries,
            granted: Some(Level::BlockEntries),
            executed: false,
            decided_at: Utc::now(),
            expires_at: Utc::now(),
            size_mult: Decimal::ONE,
            reduce_fraction: Decimal::ONE,
            reasons: vec![],
        };
        let text = render("Withdrawals halted across gate", &r.scope, &r, "", &[]);
        assert!(text.contains("cannot withdraw"));
        assert!(text.contains("shadow mode"));
    }
}
