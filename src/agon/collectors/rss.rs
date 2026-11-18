//! News headlines, reusing the platform's public RSS feeds
//! ([`crate::market::news`]). Only risk-shaped headlines are queued.

use chrono::{DateTime, TimeZone, Utc};

use super::{looks_risky, origin_of};
use crate::agon::event::SourceKind;
use crate::agon::store::SoftItemRow;
use crate::market::news::NewsItem;

pub fn to_items(items: &[NewsItem], now: DateTime<Utc>) -> Vec<SoftItemRow> {
    items
        .iter()
        .filter(|n| looks_risky(&n.title))
        .map(|n| {
            let origin = if n.link.contains("://") { origin_of(&n.link) } else { n.source.to_ascii_lowercase() };
            SoftItemRow {
                dedupe_key: format!("rss:{}", n.link),
                source: SourceKind::NewsWire,
                origin,
                url: Some(n.link.clone()),
                text: match &n.summary {
                    Some(s) if !s.is_empty() => format!("{}. {}", n.title, s.chars().take(400).collect::<String>()),
                    _ => n.title.clone(),
                },
                hint_exchange: None,
                published_at: n.published_ms.and_then(|ms| Utc.timestamp_millis_opt(ms).single()),
                observed_at: now,
            }
        })
        .collect()
}

pub async fn poll(now: DateTime<Utc>) -> Vec<SoftItemRow> {
    let feed = crate::market::news::feed(None, 60).await;
    to_items(&feed.items, now)
}
