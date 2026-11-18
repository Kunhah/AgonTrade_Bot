//! Exchange status pages (Atlassian Statuspage `summary.json`).
//!
//! Only the page-level indicator is used: `major` or `critical` is an outage.
//! `minor` is not reported; some venues sit at `minor` for days with routine
//! per-network delays, and treating that as an event would train users to
//! ignore the desk. When the indicator returns to `none` or `minor`, open
//! outage events for the venue are resolved.

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::{get_json, Observation};
use crate::agon::event::{EventKind, Evidence, Scope, SourceKind};

/// `AGON_STATUS_PAGES` overrides as `name=url,name=url`.
pub const DEFAULT_PAGES: &[(&str, &str)] = &[
    ("kraken", "https://status.kraken.com/api/v2/summary.json"),
    ("coinbase", "https://status.coinbase.com/api/v2/summary.json"),
];

pub fn pages() -> Vec<(String, String)> {
    std::env::var("AGON_STATUS_PAGES")
        .ok()
        .map(|v| {
            v.split(',')
                .filter_map(|pair| pair.split_once('='))
                .map(|(n, u)| (n.trim().to_ascii_lowercase(), u.trim().to_string()))
                .collect::<Vec<_>>()
        })
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| DEFAULT_PAGES.iter().map(|(n, u)| (n.to_string(), u.to_string())).collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PageReading {
    pub indicator: String,
    pub description: String,
    /// Unresolved incidents: (name, impact, shortlink).
    pub incidents: Vec<(String, String, Option<String>)>,
}

pub fn parse_summary(body: &Value) -> Option<PageReading> {
    let indicator = body["status"]["indicator"].as_str()?.to_string();
    let description = body["status"]["description"].as_str().unwrap_or("").to_string();
    let incidents = body["incidents"]
        .as_array()
        .map(|list| {
            list.iter()
                .filter(|i| i["status"].as_str() != Some("resolved"))
                .map(|i| {
                    (
                        i["name"].as_str().unwrap_or("").to_string(),
                        i["impact"].as_str().unwrap_or("").to_string(),
                        i["shortlink"].as_str().map(str::to_owned),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    Some(PageReading { indicator, description, incidents })
}

pub fn is_outage(indicator: &str) -> bool {
    matches!(indicator, "major" | "critical")
}

pub fn observe(exchange: &str, url: &str, reading: &PageReading, now: DateTime<Utc>) -> Observation {
    let scope = Scope::Exchange { exchange: exchange.to_string() };
    if !is_outage(&reading.indicator) {
        return Observation::Cleared { kind: EventKind::ExchangeOutage, scope };
    }
    let worst = reading
        .incidents
        .iter()
        .find(|(_, impact, _)| is_outage(impact))
        .or_else(|| reading.incidents.first());
    let detail = worst.map(|(name, _, _)| name.as_str()).unwrap_or(reading.description.as_str());
    Observation::Seen {
        kind: EventKind::ExchangeOutage,
        scope,
        title: format!("{exchange} status page: {}", reading.description),
        evidence: Evidence {
            source: SourceKind::StatusPage,
            origin: format!("{exchange}:statuspage"),
            url: worst.and_then(|(_, _, link)| link.clone()).or_else(|| Some(url.to_string())),
            published_at: None,
            observed_at: now,
            summary: format!("{exchange} status is {} ({detail})", reading.indicator),
        },
        dedupe_key: format!("status:{exchange}:{}:{}", reading.indicator, now.timestamp() / 900),
    }
}

pub async fn poll(now: DateTime<Utc>) -> Vec<Observation> {
    let mut out = Vec::new();
    for (exchange, url) in pages() {
        match get_json(&url).await {
            Ok(body) => {
                if let Some(reading) = parse_summary(&body) {
                    out.push(observe(&exchange, &url, &reading, now));
                }
            }
            Err(e) => tracing::debug!(%exchange, error = %e, "agon: status page fetch failed"),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn body(indicator: &str) -> Value {
        json!({"status":{"indicator":indicator,"description":"Partially Degraded Service"},
               "incidents":[{"name":"Deposit and Withdrawal Delays","impact":"minor","status":"investigating","shortlink":"https://stspg.io/x"},
                            {"name":"Old","impact":"critical","status":"resolved","shortlink":null}]})
    }

    #[test]
    fn minor_clears_and_major_is_seen() {
        let minor = parse_summary(&body("minor")).unwrap();
        assert_eq!(minor.incidents.len(), 1, "resolved incidents are dropped");
        assert!(matches!(observe("kraken", "u", &minor, Utc::now()), Observation::Cleared { .. }));
        let major = parse_summary(&body("major")).unwrap();
        match observe("kraken", "u", &major, Utc::now()) {
            Observation::Seen { evidence, .. } => {
                assert_eq!(evidence.source, SourceKind::StatusPage);
                assert_eq!(evidence.url.as_deref(), Some("https://stspg.io/x"));
            }
            _ => panic!("expected an outage observation"),
        }
    }
}
