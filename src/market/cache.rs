//! A small TTL cache in front of the public venue endpoints.
//!
//! Every analytics screen in the app fans out to the same handful of upstream
//! calls — an RSI heatmap over 200 symbols is 200 kline requests, and three
//! users opening it at once is 600. Public endpoints are rate-limited by IP,
//! so without a cache the third user gets a ban rather than a heatmap.
//!
//! Deliberately not a general-purpose cache: entries are keyed by the exact
//! upstream request, the TTL is chosen per endpoint class by how fast the
//! underlying value actually moves, and there is no invalidation API. Market
//! data is append-only in practice, so the only correct invalidation is time.

use std::sync::Arc;
use std::time::{Duration, Instant};

use dashmap::DashMap;
use once_cell::sync::Lazy;

/// How long a cached body stays usable, by what it holds.
///
/// These are chosen against the cadence of the data, not against a guess at
/// load: funding settles every eight hours, so a 60-second cache on it is
/// pure waste, while a depth snapshot is stale in seconds and caching it for
/// a minute would be a lie.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// Order-book snapshots, recent trades. Seconds.
    Realtime,
    /// Klines, tickers, open interest. Tens of seconds.
    Fast,
    /// Funding history, long/short ratios, OI history. Minutes.
    Slow,
    /// Symbol lists, exchange info, news. Tens of minutes.
    Reference,
}

impl Ttl {
    pub fn duration(self) -> Duration {
        match self {
            Ttl::Realtime => Duration::from_secs(5),
            Ttl::Fast => Duration::from_secs(30),
            Ttl::Slow => Duration::from_secs(300),
            Ttl::Reference => Duration::from_secs(1_800),
        }
    }
}

struct CachedBody {
    body: Arc<str>,
    stored_at: Instant,
    ttl: Duration,
}

/// Bounded so a pathological caller cannot grow the map without limit. When
/// the cap is reached the whole map is dropped rather than evicted one entry
/// at a time: this is a latency cache, not a store, and a rare full flush is
/// cheaper than maintaining an LRU on the hot path.
const MAX_ENTRIES: usize = 4_096;

static CACHE: Lazy<DashMap<String, CachedBody>> = Lazy::new(DashMap::new);

/// Return a fresh cached body, if there is one.
pub fn get(key: &str) -> Option<Arc<str>> {
    let entry = CACHE.get(key)?;
    if entry.stored_at.elapsed() <= entry.ttl {
        return Some(Arc::clone(&entry.body));
    }
    drop(entry);
    CACHE.remove(key);
    None
}

/// Store a body under a key.
pub fn put(key: &str, body: &str, ttl: Ttl) {
    if CACHE.len() >= MAX_ENTRIES {
        CACHE.clear();
    }
    CACHE.insert(
        key.to_string(),
        CachedBody { body: Arc::from(body), stored_at: Instant::now(), ttl: ttl.duration() },
    );
}

/// Number of live entries. Exposed for the diagnostics endpoint.
pub fn len() -> usize {
    CACHE.len()
}

/// Drop everything. Used by tests and by the admin diagnostics path.
pub fn clear() {
    CACHE.clear();
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    /// The cache is process-global, so tests that call `clear()` would
    /// otherwise race each other under the default parallel test runner and
    /// fail intermittently — which is worse than not testing it.
    static SERIALISE: Mutex<()> = Mutex::new(());

    #[test]
    fn a_stored_body_comes_back() {
        let _guard = SERIALISE.lock().unwrap_or_else(|error| error.into_inner());
        clear();
        put("k1", "{\"a\":1}", Ttl::Fast);
        assert_eq!(get("k1").as_deref(), Some("{\"a\":1}"));
        assert_eq!(get("missing"), None);
        clear();
    }

    #[test]
    fn ttls_are_ordered_by_how_fast_the_data_moves() {
        assert!(Ttl::Realtime.duration() < Ttl::Fast.duration());
        assert!(Ttl::Fast.duration() < Ttl::Slow.duration());
        assert!(Ttl::Slow.duration() < Ttl::Reference.duration());
    }

    #[test]
    fn the_map_is_bounded() {
        let _guard = SERIALISE.lock().unwrap_or_else(|error| error.into_inner());
        clear();
        for index in 0..MAX_ENTRIES + 20 {
            put(&format!("key-{index}"), "x", Ttl::Fast);
        }
        assert!(len() <= MAX_ENTRIES, "cache grew to {}", len());
        clear();
    }
}
