//! Governance proposals: Snapshot (no key) and Tally (free key).
//!
//! Proposal titles go to the classifier like any other soft text. Most votes
//! are routine; the ones that matter here are emergency actions, parameter
//! changes on collateral, pauses, migrations and treasury moves. Scheduled
//! events can never force an exit (see `policy`), so this source can at most
//! hold new entries.
//!
//! Tally's GraphQL shape is used as documented (`proposals(input:)` with
//! `organizationId`), but it has not been exercised against the live API in
//! this repository: it needs `TALLY_API_KEY`. Failures are logged and skipped.

use chrono::{DateTime, Duration, TimeZone, Utc};
use serde_json::{json, Value};

use super::{looks_risky, HTTP};
use crate::agon::event::SourceKind;
use crate::agon::store::SoftItemRow;

/// `AGON_SNAPSHOT_SPACES` (comma-separated) overrides.
pub const DEFAULT_SPACES: &[&str] = &[
    "aave.eth",
    "uniswapgovernance.eth",
    "arbitrumfoundation.eth",
    "opcollective.eth",
    "lido-snapshot.eth",
    "ens.eth",
    "gmx.eth",
    "curve.eth",
];

fn spaces() -> Vec<String> {
    std::env::var("AGON_SNAPSHOT_SPACES")
        .ok()
        .map(|v| v.split(',').map(|s| s.trim().to_string()).filter(|s| !s.is_empty()).collect())
        .filter(|v: &Vec<String>| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_SPACES.iter().map(|s| s.to_string()).collect())
}

pub fn parse_snapshot(body: &Value, now: DateTime<Utc>) -> Vec<SoftItemRow> {
    body["data"]["proposals"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let id = p["id"].as_str()?;
            let title = p["title"].as_str()?;
            let space = p["space"]["id"].as_str().unwrap_or("");
            Some(SoftItemRow {
                dedupe_key: format!("snapshot:{id}"),
                source: SourceKind::Governance,
                origin: format!("snapshot:{space}"),
                url: p["link"].as_str().map(str::to_owned),
                text: format!("[{space}] {title}"),
                hint_exchange: None,
                published_at: p["created"].as_i64().and_then(|s| Utc.timestamp_opt(s, 0).single()),
                observed_at: now,
            })
        })
        .collect()
}

async fn poll_snapshot(now: DateTime<Utc>) -> Result<Vec<SoftItemRow>, String> {
    let since = (now - Duration::hours(48)).timestamp();
    let query = "query($spaces: [String], $since: Int) { proposals(first: 50, \
        where: {space_in: $spaces, created_gt: $since}, orderBy: \"created\", orderDirection: desc) \
        { id title created link space { id } } }";
    let body: Value = HTTP
        .post("https://hub.snapshot.org/graphql")
        .json(&json!({"query": query, "variables": {"spaces": spaces(), "since": since}}))
        .send()
        .await
        .map_err(|e| e.to_string())?
        .json()
        .await
        .map_err(|e| e.to_string())?;
    Ok(parse_snapshot(&body, now))
}

pub fn parse_tally(body: &Value, now: DateTime<Utc>) -> Vec<SoftItemRow> {
    body["data"]["proposals"]["nodes"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|p| {
            let id = p["id"].as_str()?;
            let title = p["metadata"]["title"].as_str()?;
            let org = p["organization"]["name"].as_str().unwrap_or("tally");
            Some(SoftItemRow {
                dedupe_key: format!("tally:{id}"),
                source: SourceKind::Governance,
                origin: format!("tally:{}", org.to_ascii_lowercase()),
                url: None,
                text: format!("[{org}] {title}"),
                hint_exchange: None,
                published_at: p["createdAt"].as_str().and_then(|s| DateTime::parse_from_rfc3339(s).ok()).map(|d| d.with_timezone(&Utc)),
                observed_at: now,
            })
        })
        .collect()
}

async fn poll_tally(now: DateTime<Utc>, key: &str, orgs: &[String]) -> Result<Vec<SoftItemRow>, String> {
    let query = "query($input: ProposalsInput!) { proposals(input: $input) { nodes { ... on Proposal \
        { id createdAt metadata { title } organization { name } } } } }";
    let mut out = Vec::new();
    for org in orgs {
        let body: Value = HTTP
            .post("https://api.tally.xyz/query")
            .header("Api-Key", key)
            .json(&json!({"query": query, "variables": {"input": {"filters": {"organizationId": org}, "page": {"limit": 10}}}}))
            .send()
            .await
            .map_err(|e| e.to_string())?
            .json()
            .await
            .map_err(|e| e.to_string())?;
        out.extend(parse_tally(&body, now).into_iter().filter(|i| i.published_at.map(|t| now - t < Duration::hours(48)).unwrap_or(true)));
    }
    Ok(out)
}

pub async fn poll(now: DateTime<Utc>) -> Vec<SoftItemRow> {
    let mut out = Vec::new();
    match poll_snapshot(now).await {
        Ok(items) => out.extend(items),
        Err(e) => tracing::debug!(error = %e, "agon: Snapshot fetch failed"),
    }
    if let Ok(key) = std::env::var("TALLY_API_KEY") {
        let orgs: Vec<String> = std::env::var("AGON_TALLY_ORGS")
            .unwrap_or_default()
            .split(',')
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !orgs.is_empty() {
            match poll_tally(now, &key, &orgs).await {
                Ok(items) => out.extend(items),
                Err(e) => tracing::debug!(error = %e, "agon: Tally fetch failed"),
            }
        }
    }
    out.retain(|i| looks_risky(&i.text));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_snapshot_proposals() {
        let body = json!({"data":{"proposals":[{"id":"0xabc","title":"Emergency pause of the USDe market","created":1789742751,
            "link":"https://snapshot.box/#/s:aave.eth/proposal/0xabc","space":{"id":"aave.eth"}}]}});
        let items = parse_snapshot(&body, Utc::now());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].origin, "snapshot:aave.eth");
        assert!(items[0].text.starts_with("[aave.eth]"));
        assert!(looks_risky(&items[0].text));
    }

    #[test]
    fn parses_tally_nodes() {
        let body = json!({"data":{"proposals":{"nodes":[{"id":"1","createdAt":"2026-11-10T00:00:00Z",
            "metadata":{"title":"Pause bridge"},"organization":{"name":"Arbitrum"}}]}}});
        let items = parse_tally(&body, Utc::now());
        assert_eq!(items[0].origin, "tally:arbitrum");
    }
}
