//! Bybit L2 order-book + trade collector — the SECOND venue, for cross-venue
//! confirmation of any microstructure result found on Binance.
//!
//! Why now, before the first venue has proved anything: L2 data cannot be
//! backfilled. If a candidate clears the 90-day gate on Binance and we only
//! then start collecting Bybit, confirming it costs another 90 days. Starting
//! both clocks together costs nothing but disk.
//!
//! It writes through `research::l2_store`, the same code that distills the
//! Binance capture, under a separate venue root:
//!
//! ```text
//! {data_dir}/bybit/{SYM}/trades/{SYM}-aggtrade-YYYY-MM-DD.csv
//! {data_dir}/bybit/{SYM}/orderbook/{SYM}-bookticker-YYYY-MM-DD.csv
//! {data_dir}/bybit/{SYM}/microstructure/{SYM}-l2feat-YYYY-MM-DD.csv
//! ```
//!
//! Sharing the distiller is the point: two hand-written definitions of "OFI"
//! would compare implementations as much as they compare markets. The Binance
//! paths are untouched, so nothing downstream of them changes.
//!
//! Streams (Bybit v5 public linear, `wss://stream.bybit.com/v5/public/linear`):
//!   * `publicTrade.{SYM}`  — every trade. Bybit reports the TAKER side in `S`,
//!     so `S == "Sell"` is Binance's `is_buyer_maker == true`.
//!   * `orderbook.1.{SYM}`  — best bid/ask + sizes, sampled every `--sample-ms`.
//!     Depth-1 deltas may carry only one side, so the last known level for the
//!     other side is retained.
//!
//! Bybit closes idle sockets, so this pings every 20s. Read-only: no key, no
//! order placement.
//!
//! Usage:
//!   bybit_l2_collector [SYMBOL ...] [--data-dir PATH] [--retain-days 30]
//!                      [--sample-ms 100]

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::Utc;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use epochalquant::research::l2_store::{DayWriter, L2Store};

const WS_URL: &str = "wss://stream.bybit.com/v5/public/linear";
const PING_SECS: u64 = 20;

/// Latest best bid/ask for one symbol. Kept as strings so the WS hot path does
/// no parsing; the sampler flushes them verbatim.
#[derive(Clone, Default)]
struct BookTick {
    bid: String,
    bid_qty: String,
    ask: String,
    ask_qty: String,
}

type BookMap = Arc<Mutex<HashMap<String, BookTick>>>;

/// Runtime sized from the container's CPU quota — see `utils::runtime`.
/// Collectors run under a 0.20-CPU limit, where the default one-worker-per-host-
/// core pool is almost entirely overhead.
fn main() -> Result<()> {
    epochalquant::utils::runtime::build()?.block_on(run())
}

async fn run() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut data_dir = "/app/past_data".to_string();
    let mut retain_days: i64 = 30;
    let mut sample_ms: u64 = 100;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => data_dir = args.next().context("--data-dir needs a value")?,
            "--retain-days" => {
                retain_days = args
                    .next()
                    .context("--retain-days needs a value")?
                    .parse()
                    .context("--retain-days must be an integer")?
            }
            "--sample-ms" => {
                sample_ms = args
                    .next()
                    .context("--sample-ms needs a value")?
                    .parse()
                    .context("--sample-ms must be an integer")?
            }
            other => symbols.push(other.to_uppercase()),
        }
    }
    if symbols.is_empty() {
        symbols = vec!["BTCUSDT".to_string()];
    }
    let sample_ms = sample_ms.max(20);

    // Venue-scoped root so Bybit can never overwrite the Binance capture that
    // the existing 90-day gate test reads.
    let store = L2Store::new(Path::new(&data_dir).join("bybit"));
    println!(
        "bybit_l2_collector — symbols={symbols:?}, root={}, sample={sample_ms}ms, retain={retain_days}d\n  \
         publicTrade  -> {{sym}}/trades/{{sym}}-aggtrade-YYYY-MM-DD.csv (full)\n  \
         orderbook.1  -> {{sym}}/orderbook/{{sym}}-bookticker-YYYY-MM-DD.csv (sampled)\n  \
         distilled    -> {{sym}}/microstructure/{{sym}}-l2feat-YYYY-MM-DD.csv (per-minute, kept forever)",
        store.root().display()
    );

    let books: BookMap = Arc::new(Mutex::new(HashMap::new()));

    let stream_task = {
        let (syms, store, books) = (symbols.clone(), store.clone(), books.clone());
        tokio::spawn(async move { market_stream_loop(syms, store, books).await })
    };
    let sampler_task = {
        let (syms, store, books) = (symbols.clone(), store.clone(), books.clone());
        tokio::spawn(async move { sampler_loop(syms, store, books, sample_ms).await })
    };
    let janitor_task = {
        let (syms, store) = (symbols.clone(), store.clone());
        tokio::spawn(async move { janitor_loop(syms, store, retain_days).await })
    };

    tokio::select! {
        _ = stream_task => eprintln!("bybit market stream loop exited unexpectedly"),
        _ = sampler_task => eprintln!("bybit sampler loop exited unexpectedly"),
        _ = janitor_task => eprintln!("bybit janitor loop exited unexpectedly"),
    }
    Err(anyhow!("a collector loop terminated; supervisor should restart"))
}

async fn market_stream_loop(symbols: Vec<String>, store: L2Store, books: BookMap) {
    let mut backoff = 1u64;
    let mut trades = DayWriter::trades();
    loop {
        match run_market_stream(&symbols, &store, &books, &mut trades).await {
            Ok(()) => {
                eprintln!("bybit stream closed; reconnecting");
                backoff = 1;
            }
            Err(e) => {
                eprintln!("bybit stream error: {e:#}; reconnecting in {backoff}s");
                tokio::time::sleep(Duration::from_secs(backoff)).await;
                backoff = (backoff * 2).min(60);
                continue;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run_market_stream(
    symbols: &[String],
    store: &L2Store,
    books: &BookMap,
    trades: &mut DayWriter,
) -> Result<()> {
    let (ws, _) = connect_async(WS_URL).await.context("bybit ws connect failed")?;
    let (mut write, mut read) = ws.split();
    let args: Vec<String> = symbols
        .iter()
        .flat_map(|s| [format!("\"publicTrade.{s}\""), format!("\"orderbook.1.{s}\"")])
        .collect();
    let sub = format!(r#"{{"op":"subscribe","args":[{}]}}"#, args.join(","));
    write.send(Message::Text(sub.into())).await.context("bybit ws subscribe failed")?;
    println!("bybit ws connected + subscribed ({} symbols, {} topics)", symbols.len(), args.len());

    // Bybit drops sockets that go quiet, and a silently dead socket is exactly
    // the failure that produces an empty research day.
    let mut ping = tokio::time::interval(Duration::from_secs(PING_SECS));
    ping.tick().await;
    let (mut seen, mut zero_streak) = (0u64, 0u8);
    let mut hb = tokio::time::interval(Duration::from_secs(60));
    hb.tick().await;

    loop {
        tokio::select! {
            _ = ping.tick() => {
                write.send(Message::Text(r#"{"op":"ping"}"#.into())).await.context("bybit ping failed")?;
            }
            _ = hb.tick() => {
                println!("bybit heartbeat: {seen} messages in the last 60s");
                if seen == 0 {
                    zero_streak += 1;
                    eprintln!(
                        "bybit WARNING: subscribed but received ZERO messages for {zero_streak} consecutive minute(s)"
                    );
                    if zero_streak >= 5 {
                        return Err(anyhow!("bybit stream delivered no messages for 5 minutes"));
                    }
                } else {
                    zero_streak = 0;
                }
                seen = 0;
            }
            msg = read.next() => {
                let Some(msg) = msg else { return Ok(()) };
                match msg.context("bybit ws read error")? {
                    Message::Text(text) => {
                        seen += 1;
                        handle_market_msg(&text, store, books, trades).await;
                    }
                    Message::Ping(p) => write.send(Message::Pong(p)).await.context("bybit pong failed")?,
                    Message::Close(_) => return Ok(()),
                    _ => {}
                }
            }
        }
    }
}

async fn handle_market_msg(text: &str, store: &L2Store, books: &BookMap, trades: &mut DayWriter) {
    let Ok(v) = serde_json::from_str::<Value>(text) else { return };
    let Some(topic) = v.get("topic").and_then(|t| t.as_str()) else { return }; // sub ack / pong
    if let Some(sym) = topic.strip_prefix("publicTrade.") {
        let Some(rows) = v.get("data").and_then(|d| d.as_array()) else { return };
        for row in rows {
            let (Some(ts), Some(price), Some(qty), Some(side)) = (
                row.get("T").and_then(|x| x.as_i64()),
                row.get("p").and_then(|x| x.as_str()),
                row.get("v").and_then(|x| x.as_str()),
                row.get("S").and_then(|x| x.as_str()),
            ) else {
                continue;
            };
            // Bybit `S` is the TAKER side. Translate to Binance's convention so
            // the shared distiller computes OFI identically for both venues:
            // taker sold => the buyer was the maker => is_buyer_maker = true.
            let is_buyer_maker = side.eq_ignore_ascii_case("Sell");
            trades.write(store, sym, &format!("{ts},{price},{qty},{is_buyer_maker}\n"));
        }
    } else if let Some(sym) = topic.strip_prefix("orderbook.1.") {
        let Some(data) = v.get("data") else { return };
        let level = |key: &str| -> Option<(String, String)> {
            let entry = data.get(key)?.as_array()?.first()?.as_array()?;
            Some((entry.first()?.as_str()?.to_string(), entry.get(1)?.as_str()?.to_string()))
        };
        let (bid, ask) = (level("b"), level("a"));
        if bid.is_none() && ask.is_none() {
            return;
        }
        let mut map = books.lock().await;
        // A depth-1 delta can touch one side only; keep the other side's last
        // known level rather than emitting a half-empty book.
        let tick = map.entry(sym.to_string()).or_default();
        if let Some((p, q)) = bid {
            tick.bid = p;
            tick.bid_qty = q;
        }
        if let Some((p, q)) = ask {
            tick.ask = p;
            tick.ask_qty = q;
        }
    }
}

async fn sampler_loop(symbols: Vec<String>, store: L2Store, books: BookMap, sample_ms: u64) {
    let mut bt = DayWriter::orderbook();
    let mut tick = tokio::time::interval(Duration::from_millis(sample_ms));
    loop {
        tick.tick().await;
        let now = Utc::now().timestamp_millis();
        let snapshot: Vec<(String, BookTick)> = {
            let map = books.lock().await;
            symbols.iter().filter_map(|s| map.get(s).map(|b| (s.clone(), b.clone()))).collect()
        };
        for (sym, b) in snapshot {
            // Both sides must be known: a one-sided book has no mid or spread,
            // and the distiller would discard it anyway.
            if b.bid.is_empty() || b.ask.is_empty() {
                continue;
            }
            bt.write(
                &store,
                &sym,
                &format!("{now},{},{},{},{}\n", b.bid, b.bid_qty, b.ask, b.ask_qty),
            );
        }
    }
}

async fn janitor_loop(symbols: Vec<String>, store: L2Store, retain_days: i64) {
    tokio::time::sleep(Duration::from_secs(30)).await;
    loop {
        for sym in &symbols {
            if let Err(e) = store.run_janitor_for_symbol(sym, retain_days) {
                eprintln!("bybit janitor {sym}: {e:#}");
            }
        }
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The one venue-specific correctness risk: getting the taker side backwards
    /// would invert OFI on Bybit only, and a cross-venue comparison would then
    /// silently measure the bug.
    #[tokio::test]
    async fn taker_side_maps_to_binance_is_buyer_maker() {
        let dir = std::env::temp_dir().join(format!("bybit-side-{}", std::process::id()));
        let store = L2Store::new(&dir);
        let books: BookMap = Arc::new(Mutex::new(HashMap::new()));
        let mut trades = DayWriter::trades();
        let msg = r#"{"topic":"publicTrade.BTCUSDT","data":[
            {"T":1000,"p":"100.5","v":"2","S":"Buy"},
            {"T":2000,"p":"100.5","v":"1","S":"Sell"}]}"#;
        handle_market_msg(msg, &store, &books, &mut trades).await;

        let date = epochalquant::research::l2_store::today_str();
        let raw = std::fs::read_to_string(store.raw_path("BTCUSDT", "trades", "aggtrade", &date))
            .expect("trade file");
        let lines: Vec<&str> = raw.lines().collect();
        assert_eq!(lines[1], "1000,100.5,2,false"); // taker BUY  -> aggressive buy
        assert_eq!(lines[2], "2000,100.5,1,true"); // taker SELL -> aggressive sell

        // And it distills to the same +1/3 OFI the Binance path produces.
        store.distill_day("BTCUSDT", &date).unwrap();
        let feat = std::fs::read_to_string(store.feat_path("BTCUSDT", &date)).unwrap();
        let cols: Vec<&str> = feat.lines().nth(1).unwrap().split(',').collect();
        assert!((cols[8].parse::<f64>().unwrap() - 1.0 / 3.0).abs() < 1e-9);

        std::fs::remove_dir_all(&dir).ok();
    }

    /// A depth-1 delta carrying only one side must not blank the other.
    #[tokio::test]
    async fn one_sided_delta_retains_the_other_side() {
        let store = L2Store::new(std::env::temp_dir().join("bybit-book-unused"));
        let books: BookMap = Arc::new(Mutex::new(HashMap::new()));
        let mut trades = DayWriter::trades();
        let snapshot = r#"{"topic":"orderbook.1.BTCUSDT","data":{"b":[["100","5"]],"a":[["101","7"]]}}"#;
        handle_market_msg(snapshot, &store, &books, &mut trades).await;
        let delta = r#"{"topic":"orderbook.1.BTCUSDT","data":{"b":[["100.5","3"]],"a":[]}}"#;
        handle_market_msg(delta, &store, &books, &mut trades).await;

        let map = books.lock().await;
        let tick = map.get("BTCUSDT").expect("book");
        assert_eq!((tick.bid.as_str(), tick.bid_qty.as_str()), ("100.5", "3"));
        assert_eq!((tick.ask.as_str(), tick.ask_qty.as_str()), ("101", "7"));
    }
}
