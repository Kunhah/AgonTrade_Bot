//! Collectors: no LLM, no paid API except X.
//!
//! Each collector returns two kinds of output:
//!
//! * [`Observation`]: already structured and from a hard source (an exchange
//!   API, a status page, an order-book price). It goes straight into the
//!   event store; no model reads it.
//! * [`SoftItem`](super::store::SoftItemRow): text (a headline, a post, an
//!   announcement, a proposal title) that the classifier must read before it
//!   can become evidence. Soft items pass [`looks_risky`] first, so the model
//!   only sees text that mentions something risk-shaped.

pub mod announcements;
pub mod governance;
pub mod peg;
pub mod rss;
pub mod status_pages;
pub mod withdrawals;
pub mod x;

use once_cell::sync::Lazy;
use std::time::Duration;

use super::event::{EventKind, Evidence, Scope};

pub(crate) static HTTP: Lazy<reqwest::Client> = Lazy::new(|| {
    reqwest::Client::builder()
        .timeout(Duration::from_secs(15))
        .user_agent("AgonTrade/1.0 (risk-desk; read-only)")
        .build()
        .unwrap_or_default()
});

pub(crate) async fn get_json(url: &str) -> Result<serde_json::Value, String> {
    let resp = HTTP.get(url).send().await.map_err(|e| format!("{url}: {e}"))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(format!("{url}: HTTP {status}"));
    }
    resp.json().await.map_err(|e| format!("{url}: not JSON: {e}"))
}

/// A structured, hard-sourced finding.
#[derive(Debug, Clone)]
pub enum Observation {
    /// Evidence for an event.
    Seen {
        kind: EventKind,
        scope: Scope,
        title: String,
        evidence: Evidence,
        dedupe_key: String,
    },
    /// The condition behind open events of this kind and scope has cleared.
    Cleared { kind: EventKind, scope: Scope },
}

/// Cheap pre-filter for soft text. Risk-shaped words only; a headline about a
/// listing or a promotion never costs a model call.
pub fn looks_risky(text: &str) -> bool {
    const TERMS: &[&str] = &[
        "hack", "exploit", "drain", "stolen", "breach", "attack", "vulnerab", "halt", "suspend",
        "paus", "freez", "frozen", "withdraw", "deposit", "insolv", "bankrupt", "depeg", "de-peg",
        "peg", "delist", "lawsuit", " sue ", " sues ", " sued ", " sec ", "cftc", " doj ", "seiz", "sanction", " ban ",
        "banned", "outage", "downtime", "incident", "maintenance", "liquidat", "collapse",
        "emergency", "investigat", "arrest", "fraud", "rug", "unlock", "migration", "shutdown",
        "shut down", "wind down", "restrict", "license", "regulat",
    ];
    let lower = format!(" {} ", text.to_ascii_lowercase().replace(|c: char| !c.is_ascii_alphanumeric() && c != '-', " "));
    TERMS.iter().any(|t| lower.contains(t))
}

/// Origin key for a URL: its host without `www.`.
pub fn origin_of(url: &str) -> String {
    url.split("://")
        .nth(1)
        .unwrap_or(url)
        .split('/')
        .next()
        .unwrap_or("")
        .trim_start_matches("www.")
        .to_ascii_lowercase()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefilter_keeps_risk_text_and_drops_promotions() {
        assert!(looks_risky("Exchange X pauses withdrawals after suspected exploit"));
        assert!(looks_risky("USDe briefly loses its peg"));
        assert!(!looks_risky("OKX to list USDC trading pairs for Tokenized Stocks"));
        assert!(!looks_risky("Spend with Bybit Card this November"));
        assert!(!looks_risky("Stock issuers hold the key to tokenization"));
        assert!(looks_risky("SEC sues exchange over unregistered offering"));
    }

    #[test]
    fn origin_strips_scheme_and_www() {
        assert_eq!(origin_of("https://www.CoinDesk.com/x/y"), "coindesk.com");
        assert_eq!(origin_of("https://stspg.io/abc"), "stspg.io");
    }
}

/// Live smoke test against the real public endpoints. Not run by default:
/// `cargo test --lib agon::collectors::live -- --ignored --nocapture`.
#[cfg(test)]
mod live {
    use super::*;
    use chrono::Utc;

    #[tokio::test]
    #[ignore]
    async fn collectors_reach_their_sources() {
        let now = Utc::now();
        let pegs = peg::poll(now).await;
        println!("peg observations: {}", pegs.len());
        for o in &pegs {
            if let Observation::Seen { evidence, .. } = o {
                println!("  DEPEG {}", evidence.summary);
            }
        }
        let status = status_pages::poll(now).await;
        println!("status pages read: {}", status.len());
        assert!(!status.is_empty(), "no status page answered");

        let mut wd = withdrawals::WithdrawalMonitor::default();
        assert!(wd.poll(now).await.is_empty(), "first pass is baseline only");
        println!("withdrawal transitions on second pass: {}", wd.poll(now).await.len());

        let ann = announcements::poll(now).await;
        println!("risk-shaped announcements: {}", ann.len());
        for a in ann.iter().take(5) {
            println!("  {} | {}", a.origin, a.text);
        }
        let news = rss::poll(now).await;
        println!("risk-shaped headlines: {}", news.len());
        for n in news.iter().take(5) {
            println!("  {} | {}", n.origin, n.text.chars().take(100).collect::<String>());
        }
        let gov = governance::poll(now).await;
        println!("risk-shaped governance items (48h): {}", gov.len());
    }
}
