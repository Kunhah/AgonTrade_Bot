//! Exchange announcement feeds from the venues' own public APIs (OKX, Bybit).
//!
//! These are first-party, so evidence from them counts as hard
//! ([`SourceKind::ExchangeAnnouncement`]). They are still text, so they go
//! through the classifier to decide what (if anything) they announce. Feeds
//! full of promotions and listings are filtered by category and by
//! [`super::looks_risky`] before any model sees them.

use chrono::{DateTime, TimeZone, Utc};
use serde_json::Value;

use super::{get_json, looks_risky};
use crate::agon::event::SourceKind;
use crate::agon::store::SoftItemRow;

const OKX_URL: &str = "https://www.okx.com/api/v5/support/announcements";
const BYBIT_URL: &str = "https://api.bybit.com/v5/announcements/index?locale=en-US&limit=50";

/// OKX categories that can carry risk news. Listings, earn and events are skipped.
const OKX_TYPES: &[&str] = &["announcements-delistings", "announcements-trading-updates", "announcements-others", "announcements-deposit-withdrawal-suspension-resumption"];
/// Bybit categories that can carry risk news.
const BYBIT_TYPES: &[&str] = &["delistings", "maintenance_updates", "latest_bybit_news"];

fn ms(v: &Value) -> Option<DateTime<Utc>> {
    let n = match v {
        Value::Number(n) => n.as_i64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }?;
    Utc.timestamp_millis_opt(n).single()
}

pub fn parse_okx(body: &Value, now: DateTime<Utc>) -> Vec<SoftItemRow> {
    body["data"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|page| page["details"].as_array().into_iter().flatten())
        .filter(|a| a["annType"].as_str().map(|t| OKX_TYPES.contains(&t)).unwrap_or(false))
        .filter_map(|a| {
            let title = a["title"].as_str()?.to_string();
            let url = a["url"].as_str()?.to_string();
            Some(SoftItemRow {
                dedupe_key: format!("ann:okx:{url}"),
                source: SourceKind::ExchangeAnnouncement,
                origin: "okx:announcements".into(),
                url: Some(url),
                text: title,
                hint_exchange: Some("okx".into()),
                published_at: ms(&a["pTime"]),
                observed_at: now,
            })
        })
        .collect()
}

pub fn parse_bybit(body: &Value, now: DateTime<Utc>) -> Vec<SoftItemRow> {
    body["result"]["list"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|a| a["type"]["key"].as_str().map(|t| BYBIT_TYPES.contains(&t)).unwrap_or(false))
        .filter_map(|a| {
            let title = a["title"].as_str()?.to_string();
            let url = a["url"].as_str()?.to_string();
            let desc = a["description"].as_str().unwrap_or("");
            Some(SoftItemRow {
                dedupe_key: format!("ann:bybit:{url}"),
                source: SourceKind::ExchangeAnnouncement,
                origin: "bybit:announcements".into(),
                url: Some(url),
                text: if desc.is_empty() || desc == title { title } else { format!("{title}. {desc}") },
                hint_exchange: Some("bybit".into()),
                published_at: ms(&a["publishTime"]),
                observed_at: now,
            })
        })
        .collect()
}

pub async fn poll(now: DateTime<Utc>) -> Vec<SoftItemRow> {
    let mut out = Vec::new();
    match get_json(OKX_URL).await {
        Ok(b) => out.extend(parse_okx(&b, now)),
        Err(e) => tracing::debug!(error = %e, "agon: OKX announcements fetch failed"),
    }
    match get_json(BYBIT_URL).await {
        Ok(b) => out.extend(parse_bybit(&b, now)),
        Err(e) => tracing::debug!(error = %e, "agon: Bybit announcements fetch failed"),
    }
    out.retain(|i| looks_risky(&i.text));
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn keeps_only_risk_categories() {
        let okx = json!({"code":"0","data":[{"details":[
            {"annType":"announcements-new-listings","title":"OKX to list X","url":"https://okx.com/a","pTime":"1794290415827"},
            {"annType":"announcements-delistings","title":"OKX to delist ABC","url":"https://okx.com/b","pTime":"1794290415827"}]}]});
        let items = parse_okx(&okx, Utc::now());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].text, "OKX to delist ABC");
        assert!(items[0].published_at.is_some());

        let bybit = json!({"result":{"list":[
            {"title":"Black Friday","description":"promo","type":{"key":"latest_activities"},"url":"https://b/1","publishTime":1793788515000i64},
            {"title":"Delisting of XYZ","description":"Delisting of XYZ","type":{"key":"delistings"},"url":"https://b/2","publishTime":1793788515000i64}]}});
        let items = parse_bybit(&bybit, Utc::now());
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].text, "Delisting of XYZ");
        assert_eq!(items[0].hint_exchange.as_deref(), Some("bybit"));
    }
}
