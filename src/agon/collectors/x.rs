//! X (Twitter) timelines of a curated account list, on a hard monthly budget.
//!
//! Pay-per-use pricing charges per post returned, so the cost is driven by how
//! many accounts are followed and how much they post, not by how often they
//! are polled. Three controls keep it at the lean budget:
//!
//! * **Curated accounts only**, from `config/agon_x_accounts.txt` (or
//!   `AGON_X_ACCOUNTS_FILE`). No keyword search.
//! * **Retweets and replies excluded**, and a small first page per account so
//!   adding an account does not backfill its history.
//! * **A monthly cap** (`AGON_X_MONTHLY_POST_BUDGET`, default 60,000 posts,
//!   about $300 at $0.005 per post). Polling pauses for the rest of the month
//!   when the cap is reached, and skips passes while spending runs ahead of a
//!   straight-line pace for the month.
//!
//! Needs `X_BEARER_TOKEN`; without it the collector does nothing.
//! Posts are untrusted text: they only reach the model as quoted data, and
//! social evidence alone can never touch open positions (see `policy`).

use chrono::{DateTime, Datelike, Duration, TimeZone, Utc};
use serde_json::Value;
use sqlx::PgPool;

use super::{looks_risky, HTTP};
use crate::agon::event::SourceKind;
use crate::agon::store::{self, SoftItemRow};

const DEFAULT_ACCOUNTS: &str = include_str!("../../../config/agon_x_accounts.txt");
const API: &str = "https://api.x.com/2";

pub fn token() -> Option<String> {
    std::env::var("X_BEARER_TOKEN").ok().filter(|t| !t.trim().is_empty())
}

pub fn monthly_budget() -> i64 {
    std::env::var("AGON_X_MONTHLY_POST_BUDGET").ok().and_then(|v| v.parse().ok()).filter(|v| *v > 0).unwrap_or(60_000)
}

fn poll_every() -> Duration {
    Duration::minutes(std::env::var("AGON_X_POLL_MINUTES").ok().and_then(|v| v.parse().ok()).filter(|v| *v >= 2).unwrap_or(10))
}

/// Handles from the account file: one per line, `#` comments, `@` optional.
pub fn parse_accounts(text: &str) -> Vec<String> {
    let mut out: Vec<String> = text
        .lines()
        .map(|l| l.split('#').next().unwrap_or("").trim().trim_start_matches('@').to_ascii_lowercase())
        .filter(|h| !h.is_empty() && h.chars().all(|c| c.is_ascii_alphanumeric() || c == '_'))
        .collect();
    out.sort();
    out.dedup();
    out
}

pub fn accounts() -> Vec<String> {
    let text = std::env::var("AGON_X_ACCOUNTS_FILE")
        .ok()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .unwrap_or_else(|| DEFAULT_ACCOUNTS.to_string());
    parse_accounts(&text)
}

pub fn month_key(now: DateTime<Utc>) -> String {
    format!("{:04}-{:02}", now.year(), now.month())
}

/// Fraction of the calendar month elapsed at `now`, in (0, 1].
pub fn month_elapsed(now: DateTime<Utc>) -> f64 {
    let start = Utc.with_ymd_and_hms(now.year(), now.month(), 1, 0, 0, 0).single().unwrap_or(now);
    let (ny, nm) = if now.month() == 12 { (now.year() + 1, 1) } else { (now.year(), now.month() + 1) };
    let end = Utc.with_ymd_and_hms(ny, nm, 1, 0, 0, 0).single().unwrap_or(now + Duration::days(30));
    let total = (end - start).num_seconds().max(1) as f64;
    ((now - start).num_seconds() as f64 / total).clamp(1.0 / total, 1.0)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Pace {
    Go,
    /// Spending is ahead of the straight-line pace; skip this pass.
    AheadOfPace,
    /// Monthly cap reached; stop until next month.
    Exhausted,
}

/// A 20% allowance over straight-line pace, plus a small floor so the first
/// hours of a month are not starved.
pub fn pace(used: i64, budget: i64, elapsed: f64) -> Pace {
    if used >= budget {
        return Pace::Exhausted;
    }
    let allowed = (budget as f64 * elapsed * 1.2).max(budget as f64 * 0.02);
    if used as f64 > allowed { Pace::AheadOfPace } else { Pace::Go }
}

pub fn parse_timeline(body: &Value, handle: &str, now: DateTime<Utc>) -> (Vec<SoftItemRow>, i64, Option<String>) {
    let count = body["meta"]["result_count"].as_i64().unwrap_or(0);
    let newest = body["meta"]["newest_id"].as_str().map(str::to_owned);
    let items = body["data"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|t| {
            let id = t["id"].as_str()?;
            let text = t["text"].as_str()?;
            Some(SoftItemRow {
                dedupe_key: format!("x:{id}"),
                source: SourceKind::Social,
                origin: format!("@{handle}"),
                url: Some(format!("https://x.com/{handle}/status/{id}")),
                text: text.to_string(),
                hint_exchange: None,
                published_at: t["created_at"].as_str().and_then(|s| DateTime::parse_from_rfc3339(s).ok()).map(|d| d.with_timezone(&Utc)),
                observed_at: now,
            })
        })
        .collect();
    (items, count, newest)
}

async fn get(url: &str, token: &str) -> Result<Value, String> {
    let resp = HTTP.get(url).bearer_auth(token).send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let body: Value = resp.json().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}: {}", body["title"].as_str().or(body["detail"].as_str()).unwrap_or("")));
    }
    Ok(body)
}

async fn resolve_ids(pool: &PgPool, token: &str, handles: &[String], month: &str) -> anyhow::Result<()> {
    for chunk in handles.chunks(100) {
        let url = format!("{API}/users/by?usernames={}", chunk.join(","));
        let body = get(&url, token).await.map_err(anyhow::Error::msg)?;
        let found: Vec<(String, String)> = body["data"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|u| Some((u["username"].as_str()?.to_ascii_lowercase(), u["id"].as_str()?.to_string())))
            .collect();
        store::add_x_usage(pool, month, 0, found.len() as i64).await?;
        for h in chunk {
            let id = found.iter().find(|(u, _)| u == h).map(|(_, id)| id.as_str());
            if id.is_none() {
                tracing::warn!(handle = %h, "agon: X account not found; check config/agon_x_accounts.txt");
            }
            store::set_x_user_id(pool, h, id).await?;
        }
    }
    Ok(())
}

pub async fn poll(pool: &PgPool, now: DateTime<Utc>) -> Vec<SoftItemRow> {
    let Some(token) = token() else { return Vec::new() };
    match poll_inner(pool, &token, now).await {
        Ok(items) => items,
        Err(e) => {
            tracing::warn!(error = %e, "agon: X poll failed");
            Vec::new()
        }
    }
}

async fn poll_inner(pool: &PgPool, token: &str, now: DateTime<Utc>) -> anyhow::Result<Vec<SoftItemRow>> {
    let month = month_key(now);
    let budget = monthly_budget();
    let (used, _) = store::x_usage(pool, &month).await?;
    match pace(used, budget, month_elapsed(now)) {
        Pace::Go => {}
        Pace::AheadOfPace => {
            tracing::debug!(used, budget, "agon: X spending ahead of pace; skipping pass");
            return Ok(Vec::new());
        }
        Pace::Exhausted => {
            tracing::info!(used, budget, "agon: X monthly post budget reached; paused until next month");
            return Ok(Vec::new());
        }
    }

    store::sync_x_handles(pool, &accounts()).await?;
    let wanted = accounts();
    let accts: Vec<_> = store::x_accounts(pool).await?.into_iter().filter(|a| wanted.contains(&a.handle)).collect();
    let unresolved: Vec<String> = accts.iter().filter(|a| a.x_user_id.is_none() && !a.not_found).map(|a| a.handle.clone()).collect();
    if !unresolved.is_empty() {
        resolve_ids(pool, token, &unresolved, &month).await?;
    }

    let mut out = Vec::new();
    let mut spent = used;
    for a in store::x_accounts(pool).await? {
        if !wanted.contains(&a.handle) || a.not_found {
            continue;
        }
        let Some(id) = a.x_user_id.as_deref() else { continue };
        if a.last_polled_at.map(|t| now - t < poll_every()).unwrap_or(false) {
            continue;
        }
        if spent >= budget {
            break;
        }
        let max = if a.since_id.is_some() { 20 } else { 5 };
        let mut url = format!("{API}/users/{id}/tweets?max_results={max}&exclude=retweets,replies&tweet.fields=created_at");
        if let Some(since) = &a.since_id {
            url.push_str(&format!("&since_id={since}"));
        }
        match get(&url, token).await {
            Ok(body) => {
                let (items, count, newest) = parse_timeline(&body, &a.handle, now);
                spent += count;
                store::add_x_usage(pool, &month, count, 0).await?;
                store::set_x_cursor(pool, &a.handle, newest.as_deref(), now).await?;
                out.extend(items.into_iter().filter(|i| looks_risky(&i.text)));
            }
            Err(e) => {
                tracing::debug!(handle = %a.handle, error = %e, "agon: X timeline fetch failed");
                store::set_x_cursor(pool, &a.handle, None, now).await?;
            }
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn account_file_is_parsed_and_deduped() {
        let h = parse_accounts("# security\n@ZachXBT\nzachxbt  # dup\n\nbad handle!\nPeckShieldAlert\n");
        assert_eq!(h, vec!["peckshieldalert", "zachxbt"]);
        assert!(!parse_accounts(DEFAULT_ACCOUNTS).is_empty());
    }

    #[test]
    fn pacing() {
        assert_eq!(pace(60_000, 60_000, 0.5), Pace::Exhausted);
        assert_eq!(pace(10_000, 60_000, 0.5), Pace::Go);
        assert_eq!(pace(40_000, 60_000, 0.5), Pace::AheadOfPace);
        assert_eq!(pace(1_000, 60_000, 0.001), Pace::Go, "early-month floor");
    }

    #[test]
    fn month_fraction() {
        let mid = Utc.with_ymd_and_hms(2026, 11, 16, 0, 0, 0).unwrap();
        assert!((month_elapsed(mid) - 0.5).abs() < 0.01);
        assert_eq!(month_key(mid), "2026-11");
    }

    #[test]
    fn timeline_parse() {
        let body = json!({"data":[{"id":"1","text":"Exchange X paused withdrawals","created_at":"2026-11-10T10:00:00.000Z"}],
                          "meta":{"result_count":1,"newest_id":"1"}});
        let (items, n, newest) = parse_timeline(&body, "someone", Utc::now());
        assert_eq!((n, newest.as_deref()), (1, Some("1")));
        assert_eq!(items[0].origin, "@someone");
        assert_eq!(items[0].url.as_deref(), Some("https://x.com/someone/status/1"));
    }
}
