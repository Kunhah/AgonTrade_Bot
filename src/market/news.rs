//! Headline aggregation, relevance matching and tone scoring.
//!
//! The competing photo readers advertise "AI news analysis" that "surfaces
//! market-moving news" and assigns an impact. This does all of that, with the
//! part they leave out: **the tone score's accuracy is measured and published
//! with every response.**
//!
//! # The tone score
//!
//! `market::sentiment` scores the wording of each headline. It is a financial
//! lexicon with phrase-first matching, negation, hedging and a directional
//! context rule, and it **abstains** rather than guessing — see that module for
//! how "Bitcoin crashes through resistance" is scored bullish while "Bitcoin
//! crashes to a six-month low" is scored bearish.
//!
//! Three things travel with every score and none of them are optional:
//!
//! * **The terms that fired**, with their weights and what modified them, so a
//!   reader can take the number apart instead of trusting it.
//! * **`unclear` as a real outcome.** The classifier declines to call a large
//!   minority of headlines on text it has not seen. That is the honest coverage
//!   of a lexicon on real prose, and hiding it behind a forced call would be
//!   the failure this design exists to avoid.
//! * **Measured accuracy**, on a corpus written before the lexicon was tuned,
//!   with the in-sample figure published beside it so the gap is visible. The
//!   numbers are not repeated in this comment: they come from
//!   `sentiment::published_accuracy`, and prose that restates a measured figure
//!   drifts from it the first time the measurement moves.
//!
//! What the score is **not** is a prediction. It reads the wording of a
//! headline; it does not know whether the market had priced the news in before
//! the headline was written. Those are different questions and the response
//! says so.
//!
//! # No API keys
//!
//! Every feed here is a public RSS endpoint. Nothing in this module needs a
//! credential, so nothing about it can break when one expires.

use futures::stream::{self, StreamExt};
use serde::{Deserialize, Serialize};

use super::cache::Ttl;
use super::sentiment::{self, Accuracy, FeedTone, Scored};
use super::sources::fetch_public;
use super::{Coverage, VenueFailure, now_ms};

/// Public feeds, all RSS or Atom, none requiring a key.
const FEEDS: &[(&str, &str)] = &[
    ("CoinDesk", "https://www.coindesk.com/arc/outboundfeeds/rss/"),
    ("Cointelegraph", "https://cointelegraph.com/rss"),
    ("Decrypt", "https://decrypt.co/feed"),
    ("Bitcoin Magazine", "https://bitcoinmagazine.com/feed"),
    ("CryptoSlate", "https://cryptoslate.com/feed/"),
    ("The Defiant", "https://thedefiant.io/api/feed"),
];

/// Most items returned in one call.
const MAX_ITEMS: usize = 60;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsItem {
    pub title: String,
    pub link: String,
    pub source: String,
    pub published_ms: Option<i64>,
    /// Terms from the query that appear in the headline.
    pub matched_terms: Vec<String>,
    /// 0–100. A count of matched terms weighted by whether they appeared in
    /// the title. It measures string overlap, not importance.
    pub relevance: f64,
    pub summary: Option<String>,
    /// The tone of the headline's wording, with every term that produced it.
    /// `None` only before scoring; every item returned by [`feed`] has one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sentiment: Option<Scored>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct NewsFeed {
    pub query: Option<String>,
    pub generated_at_ms: i64,
    pub items: Vec<NewsItem>,
    pub sources: Vec<String>,
    /// Tone across the returned headlines, including how many the classifier
    /// declined to call and whether the confident ones agreed with each other.
    pub tone: FeedTone,
    /// The classifier's measured accuracy, attached to every response.
    ///
    /// Not a link to a doc and not a footnote: a tone label rendered without
    /// its error rate is the thing this feature was originally not built to
    /// avoid becoming, and shipping the number beside the label is what makes
    /// building it defensible.
    pub tone_accuracy: Accuracy,
    /// The in-sample figure, published beside the holdout so the gap is visible.
    pub tone_accuracy_in_sample: Accuracy,
    pub coverage: Coverage,
    pub caveat: String,
}

/// The caveat, with the classifier's measured numbers interpolated.
///
/// Generated rather than written out, because prose that restates a measured
/// figure drifts from it the first time the measurement moves — and a stale
/// accuracy claim next to a live one is worse than no claim. The numbers here
/// come from the same function the API publishes.
fn news_caveat() -> String {
    let accuracy = sentiment::published_accuracy();
    let coverage = accuracy.coverage * 100.0;
    let precision = accuracy.precision_when_confident * 100.0;
    // "One call in N" is the figure a reader can actually hold on to.
    let miss_rate = (1.0 - accuracy.precision_when_confident).max(f32::EPSILON);
    let one_in = (1.0 / miss_rate).round() as u32;
    format!(
        "Headlines from public feeds, matched to your asset by the words in them. \
The tone score reads the wording of the headline and nothing else: it does not know whether the market had already priced the news in, and it is not a forecast. \
It is a lexicon, not a trained model — on a corpus it had never seen it commits to {coverage:.0}% of headlines and gets {precision:.0}% of those right, which means roughly one confident call in {one_in} points the wrong way. \
Every score lists the terms that produced it, and `unclear` is a real answer rather than a failure. \
Relevance is string overlap — it says a headline mentions the asset, not that the asset moved because of it."
    )
}

/// Fetch and merge the feeds, optionally filtered to one asset.
///
/// `symbol` is matched by its base asset and its common name, so `BTCUSDT`
/// matches "Bitcoin" and "BTC" but not every headline containing "USDT".
pub async fn feed(symbol: Option<&str>, limit: usize) -> NewsFeed {
    let limit = limit.clamp(1, MAX_ITEMS);
    let terms = symbol.map(search_terms).unwrap_or_default();
    let mut coverage = Coverage::default();

    // Owned strings, not the `&'static str` pair from the table: an async
    // block that borrows from its closure argument fails axum's handler bounds
    // with an error that points at the route rather than at this line.
    let feeds: Vec<(String, String)> = FEEDS
        .iter()
        .map(|(name, url)| ((*name).to_string(), (*url).to_string()))
        .collect();
    let fetched: Vec<(String, Result<String, String>)> = stream::iter(feeds)
        .map(|(name, url)| async move {
            let body = fetch_public(&url, Ttl::Reference).await;
            (name, body)
        })
        .buffer_unordered(4)
        .collect()
        .await;

    let mut items: Vec<NewsItem> = Vec::new();
    let mut sources: Vec<String> = Vec::new();
    for (name, result) in fetched {
        match result {
            Ok(body) => {
                items.extend(parse_feed(&body, &name));
                coverage.venues_ok.push(name.clone());
                sources.push(name);
            }
            Err(reason) => coverage.venues_failed.push(VenueFailure { venue: name, reason }),
        }
    }

    for item in &mut items {
        let (matched, relevance) = score(&item.title, item.summary.as_deref(), &terms);
        item.matched_terms = matched;
        item.relevance = relevance;
        // Scored from the title only. A summary is often a syndicated first
        // paragraph carrying unrelated context, and mixing it in moves the
        // score for reasons a reader looking at the headline cannot see.
        item.sentiment = Some(sentiment::score(&item.title));
    }
    if !terms.is_empty() {
        items.retain(|item| !item.matched_terms.is_empty());
    }

    // De-duplicate on the headline: several of these outlets syndicate the
    // same wire story, and three copies of it looks like three events.
    items.sort_by(|left, right| {
        right
            .relevance
            .total_cmp(&left.relevance)
            .then(right.published_ms.unwrap_or(0).cmp(&left.published_ms.unwrap_or(0)))
    });
    items.dedup_by(|left, right| normalise(&left.title) == normalise(&right.title));
    items.truncate(limit);

    // Aggregated after truncation, so the summary describes the headlines the
    // caller was actually shown rather than a wider set they cannot see.
    let scores: Vec<Scored> = items.iter().filter_map(|item| item.sentiment.clone()).collect();
    let tone = sentiment::feed_tone(&scores);

    coverage.summarise();
    NewsFeed {
        query: symbol.map(str::to_string),
        generated_at_ms: now_ms(),
        items,
        sources,
        tone,
        tone_accuracy: sentiment::published_accuracy(),
        tone_accuracy_in_sample: sentiment::tuning_accuracy(),
        coverage,
        caveat: news_caveat(),
    }
}

/// Search terms for an exchange symbol: the base asset, plus its common name
/// where we know it.
pub fn search_terms(symbol: &str) -> Vec<String> {
    let upper = symbol.trim().to_uppercase();
    let base = ["USDT", "USDC", "USD", "BUSD", "PERP"]
        .into_iter()
        .fold(upper.clone(), |value, quote| value.strip_suffix(quote).map(str::to_string).unwrap_or(value));
    let base = base.trim_end_matches('-').to_string();
    if base.is_empty() {
        return Vec::new();
    }

    // Ticker-to-name for the assets that have a name people write instead of
    // the ticker. An unlisted asset still matches on its ticker, which is the
    // correct fallback rather than matching nothing.
    const NAMES: &[(&str, &str)] = &[
        ("BTC", "bitcoin"),
        ("ETH", "ethereum"),
        ("SOL", "solana"),
        ("XRP", "ripple"),
        ("ADA", "cardano"),
        ("DOGE", "dogecoin"),
        ("AVAX", "avalanche"),
        ("DOT", "polkadot"),
        ("MATIC", "polygon"),
        ("POL", "polygon"),
        ("LINK", "chainlink"),
        ("LTC", "litecoin"),
        ("BCH", "bitcoin cash"),
        ("ATOM", "cosmos"),
        ("NEAR", "near protocol"),
        ("APT", "aptos"),
        ("ARB", "arbitrum"),
        ("OP", "optimism"),
        ("SUI", "sui"),
        ("TON", "toncoin"),
        ("TRX", "tron"),
        ("BNB", "binance coin"),
        ("UNI", "uniswap"),
        ("AAVE", "aave"),
        ("SHIB", "shiba inu"),
        ("PEPE", "pepe"),
    ];

    let mut terms = vec![base.to_lowercase()];
    if let Some((_, name)) = NAMES.iter().find(|(ticker, _)| *ticker == base) {
        terms.push((*name).to_string());
    }
    terms
}

/// Match terms against a headline, returning what matched and a 0–100 score.
///
/// Whole-word matching, deliberately: substring matching makes "OP" match
/// "operations", "open" and "options", which is most of a crypto newswire.
fn score(title: &str, summary: Option<&str>, terms: &[String]) -> (Vec<String>, f64) {
    if terms.is_empty() {
        return (Vec::new(), 0.0);
    }
    let title_words = words(title);
    let summary_words = summary.map(words).unwrap_or_default();

    let mut matched = Vec::new();
    let mut points: f64 = 0.0;
    for term in terms {
        let term_words: Vec<&str> = term.split_whitespace().collect();
        let in_title = contains_phrase(&title_words, &term_words);
        let in_summary = contains_phrase(&summary_words, &term_words);
        if in_title || in_summary {
            matched.push(term.clone());
            // A headline mention is much stronger evidence than a body one.
            points += if in_title { 60.0 } else { 20.0 };
        }
    }
    (matched, points.min(100.0))
}

fn words(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|word| !word.is_empty())
        .map(str::to_string)
        .collect()
}

fn contains_phrase(haystack: &[String], phrase: &[&str]) -> bool {
    if phrase.is_empty() || haystack.len() < phrase.len() {
        return false;
    }
    haystack
        .windows(phrase.len())
        .any(|window| window.iter().zip(phrase.iter()).all(|(word, wanted)| word == wanted))
}

fn normalise(title: &str) -> String {
    words(title).join(" ")
}

// ---------------------------------------------------------------------------
// Feed parsing
// ---------------------------------------------------------------------------

/// Extract items from an RSS 2.0 or Atom document.
///
/// Hand-rolled rather than pulling in an XML crate: the subset needed is one
/// repeated element with three or four child tags, and every feed here is
/// machine-generated and well-formed. The parser is deliberately forgiving —
/// a malformed item is skipped, never guessed at.
pub fn parse_feed(body: &str, source: &str) -> Vec<NewsItem> {
    let mut items = Vec::new();
    for (open, close) in [("<item", "</item>"), ("<entry", "</entry>")] {
        let mut cursor = 0;
        while let Some(start) = body[cursor..].find(open) {
            let absolute = cursor + start;
            let Some(end) = body[absolute..].find(close) else { break };
            let block = &body[absolute..absolute + end];
            cursor = absolute + end + close.len();

            let Some(title) = tag_text(block, "title") else { continue };
            let title = clean(&title);
            if title.is_empty() {
                continue;
            }
            let link = tag_text(block, "link")
                .map(|value| clean(&value))
                .filter(|value| value.starts_with("http"))
                .or_else(|| attribute(block, "link", "href"))
                .unwrap_or_default();
            let summary = tag_text(block, "description")
                .or_else(|| tag_text(block, "summary"))
                .map(|value| clean(&value))
                .filter(|value| !value.is_empty());
            let published_ms = tag_text(block, "pubDate")
                .or_else(|| tag_text(block, "published"))
                .or_else(|| tag_text(block, "updated"))
                .and_then(|value| parse_time(&clean(&value)));

            items.push(NewsItem {
                title,
                link,
                source: source.to_string(),
                published_ms,
                matched_terms: Vec::new(),
                relevance: 0.0,
                summary,
                sentiment: None,
            });
            if items.len() >= MAX_ITEMS {
                return items;
            }
        }
        if !items.is_empty() {
            break;
        }
    }
    items
}

fn tag_text(block: &str, tag: &str) -> Option<String> {
    let open = format!("<{tag}");
    let close = format!("</{tag}>");
    let start = block.find(&open)?;
    // Skip past the rest of the opening tag, attributes included.
    let content_start = start + block[start..].find('>')? + 1;
    let end = block[content_start..].find(&close)? + content_start;
    Some(block[content_start..end].to_string())
}

fn attribute(block: &str, tag: &str, attribute: &str) -> Option<String> {
    let open = format!("<{tag}");
    let start = block.find(&open)?;
    let tag_end = start + block[start..].find('>')?;
    let segment = &block[start..tag_end];
    let key = format!("{attribute}=\"");
    let value_start = segment.find(&key)? + key.len();
    let value_end = segment[value_start..].find('"')? + value_start;
    Some(segment[value_start..value_end].to_string())
}

/// Strip CDATA wrappers, tags and entities, and collapse whitespace.
fn clean(raw: &str) -> String {
    let mut text = raw.trim().to_string();
    if let Some(inner) = text.strip_prefix("<![CDATA[") {
        text = inner.strip_suffix("]]>").unwrap_or(inner).to_string();
    }
    // Strip, decode, strip again. Feeds carry markup two ways — literally, and
    // entity-encoded inside a description — and often both in one document, so
    // a single pass in either order leaves tags in the output.
    let stripped = strip_tags(&text);
    let decoded = stripped
        .replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&apos;", "'")
        .replace("&nbsp;", " ");
    strip_tags(&decoded).split_whitespace().collect::<Vec<_>>().join(" ")
}

fn strip_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut inside_tag = false;
    for character in text.chars() {
        match character {
            '<' => inside_tag = true,
            '>' if inside_tag => inside_tag = false,
            _ if !inside_tag => out.push(character),
            _ => {}
        }
    }
    out
}

/// Parse RFC 2822 (RSS) and RFC 3339 (Atom) timestamps.
///
/// A feed with an unparseable date yields `None` rather than "now": stamping
/// an item with the fetch time makes every old article look like breaking
/// news, which is exactly backwards.
fn parse_time(raw: &str) -> Option<i64> {
    use chrono::{DateTime, Utc};
    if let Ok(parsed) = DateTime::parse_from_rfc2822(raw) {
        return Some(parsed.with_timezone(&Utc).timestamp_millis());
    }
    if let Ok(parsed) = DateTime::parse_from_rfc3339(raw) {
        return Some(parsed.with_timezone(&Utc).timestamp_millis());
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    const RSS: &str = r#"<?xml version="1.0"?><rss version="2.0"><channel>
<title>Example</title>
<item>
  <title><![CDATA[Bitcoin ETF inflows hit a record]]></title>
  <link>https://example.test/a</link>
  <description>&lt;p&gt;Spot funds took in $1bn.&lt;/p&gt;</description>
  <pubDate>Tue, 12 Aug 2025 09:30:00 +0000</pubDate>
</item>
<item>
  <title>Solana outage resolved</title>
  <link>https://example.test/b</link>
  <description>Validators restarted the chain.</description>
  <pubDate>Wed, 13 Aug 2025 11:00:00 +0000</pubDate>
</item>
</channel></rss>"#;

    const ATOM: &str = r#"<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom">
<entry>
  <title>Ethereum upgrade ships</title>
  <link rel="alternate" href="https://example.test/c"/>
  <summary>The upgrade activated on mainnet.</summary>
  <updated>2025-08-14T12:00:00Z</updated>
</entry>
</feed>"#;

    #[test]
    fn rss_items_parse_with_cdata_and_entities_resolved() {
        let items = parse_feed(RSS, "Example");
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].title, "Bitcoin ETF inflows hit a record");
        assert_eq!(items[0].link, "https://example.test/a");
        assert_eq!(items[0].summary.as_deref(), Some("Spot funds took in $1bn."));
        assert!(items[0].published_ms.is_some());
    }

    #[test]
    fn atom_entries_parse_including_the_link_attribute() {
        let items = parse_feed(ATOM, "Example");
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].title, "Ethereum upgrade ships");
        assert_eq!(items[0].link, "https://example.test/c");
        assert!(items[0].published_ms.is_some());
    }

    /// An unparseable date must not become the fetch time — that would make
    /// every stale article look like it just broke.
    #[test]
    fn an_unparseable_date_is_none_not_now() {
        assert_eq!(parse_time("some time last week"), None);
        assert!(parse_time("Tue, 12 Aug 2025 09:30:00 +0000").is_some());
        assert!(parse_time("2025-08-14T12:00:00Z").is_some());
    }

    #[test]
    fn symbols_expand_to_ticker_and_common_name() {
        assert_eq!(search_terms("BTCUSDT"), vec!["btc".to_string(), "bitcoin".to_string()]);
        assert_eq!(search_terms("SOLUSDT"), vec!["sol".to_string(), "solana".to_string()]);
        // Unknown assets still match on their ticker.
        assert_eq!(search_terms("WIFUSDT"), vec!["wif".to_string()]);
    }

    /// Substring matching turns "OP" into a match for "operations", "open" and
    /// "options", which is most of a crypto newswire. Matching is whole-word.
    #[test]
    fn matching_is_whole_word_not_substring() {
        let terms = search_terms("OPUSDT");
        let (matched, _) = score("Exchange operations resume after outage", None, &terms);
        assert!(matched.is_empty(), "matched {matched:?} on a substring");
        let (matched, points) = score("OP token unlock scheduled", None, &terms);
        assert_eq!(matched, vec!["op".to_string()]);
        assert!(points >= 60.0);
    }

    #[test]
    fn a_title_match_outranks_a_body_match() {
        let terms = search_terms("BTCUSDT");
        let (_, title_points) = score("Bitcoin rallies", None, &terms);
        let (_, body_points) = score("Markets rally", Some("Bitcoin led the move"), &terms);
        assert!(title_points > body_points, "{title_points} vs {body_points}");
    }

    #[test]
    fn multi_word_names_match_as_a_phrase() {
        let terms = search_terms("BCHUSDT");
        assert!(terms.contains(&"bitcoin cash".to_string()));
        let (matched, _) = score("Bitcoin Cash halving approaches", None, &terms);
        assert!(matched.contains(&"bitcoin cash".to_string()));
        // "Bitcoin" alone must not match the phrase "bitcoin cash".
        let (matched, _) = score("Bitcoin rallies hard", None, &["bitcoin cash".to_string()]);
        assert!(matched.is_empty());
    }

    #[test]
    fn markup_is_stripped_from_descriptions() {
        assert_eq!(clean("<p>Hello <b>world</b></p>"), "Hello world");
        assert_eq!(clean("<![CDATA[Plain text]]>"), "Plain text");
        assert_eq!(clean("a &amp; b   c"), "a & b c");
        // Entity-encoded markup, which is how RSS descriptions usually carry it.
        assert_eq!(clean("&lt;p&gt;Spot funds took in $1bn.&lt;/p&gt;"), "Spot funds took in $1bn.");
    }

    /// The feed summary must describe the headlines returned, and must report
    /// abstentions rather than folding them into a neutral average.
    #[test]
    fn the_feed_tone_counts_abstentions_separately() {
        let scores = vec![
            sentiment::score("SEC approves spot Bitcoin ETF"),
            sentiment::score("Record inflows into digital asset funds"),
            sentiment::score("Conference scheduled for Tuesday in Singapore"),
        ];
        let tone = sentiment::feed_tone(&scores);
        assert_eq!(tone.headlines_scored, 3);
        assert_eq!(tone.positive, 2);
        assert_eq!(tone.unclear, 1);
        assert!((tone.abstention_pct - 33.3).abs() < 1.0, "{}", tone.abstention_pct);
        assert_eq!(tone.tone, sentiment::Tone::Positive);
    }

    /// The caveat must carry the classifier's real numbers, not a copy of them
    /// that was true when somebody typed it.
    #[test]
    fn the_caveat_quotes_the_measured_accuracy() {
        let accuracy = sentiment::published_accuracy();
        let caveat = news_caveat();
        assert!(
            caveat.contains(&format!("{:.0}% of headlines", accuracy.coverage * 100.0)),
            "{caveat}"
        );
        assert!(
            caveat.contains(&format!("{:.0}% of those right", accuracy.precision_when_confident * 100.0)),
            "{caveat}"
        );
    }

    /// Parsed items start unscored; `feed` is what attaches a score. Anything
    /// that renders an item must handle `None` rather than assuming one.
    #[test]
    fn parsed_items_carry_no_score_until_the_feed_attaches_one() {
        let items = parse_feed(RSS, "Example");
        assert!(items.iter().all(|item| item.sentiment.is_none()));
    }

    #[test]
    fn syndicated_duplicates_collapse_on_the_normalised_headline() {
        assert_eq!(normalise("Bitcoin ETF Inflows Hit A Record!"), normalise("bitcoin etf inflows hit a record"));
        assert_ne!(normalise("Bitcoin rallies"), normalise("Ethereum rallies"));
    }
}
