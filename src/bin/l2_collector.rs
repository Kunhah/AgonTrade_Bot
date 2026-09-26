//! L2 order-book + trade collector — the data we need to test MAKER-side
//! strategies (earn the spread instead of paying it), the one path that could
//! turn our real-but-sub-cost signals (OFI, basis momentum) into an actual edge.
//!
//! We have no order-book or trade-print history, so — like the OI/liquidation
//! collector — the only free path is to start capturing it live NOW. Unlike that
//! one, microstructure is HIGH-FREQUENCY: a single day is millions of events, so
//! a few weeks of ticks is already statistically powerful.
//!
//! Streams (Binance USDT-perp, `wss://fstream.binance.com/ws`):
//!   * `<sym>@aggTrade`   — every trade (price, qty, taker side). Captured in
//!     FULL: it is what fills and true order flow depend on, and cannot be
//!     downsampled without destroying the signal.
//!   * `<sym>@bookTicker` — best bid/ask + sizes. SAMPLED every `--sample-ms`
//!     (default 100ms): spread / microprice / top imbalance at a resolution far
//!     finer than any signal we'd act on, at ~1/50th the volume of the raw stream.
//!
//! Storage / retention (so disk stays bounded — see L2_ORDERBOOK_COLLECTOR_SCOPE.md):
//!   * Raw ticks are written to daily, uncompressed CSV (crash-safe appends):
//!       {data_dir}/{sym}/trades/{sym}-aggtrade-YYYY-MM-DD.csv      ts,price,qty,is_buyer_maker
//!       {data_dir}/{sym}/orderbook/{sym}-bookticker-YYYY-MM-DD.csv ts,bid,bid_qty,ask,ask_qty
//!   * A daily janitor, for each COMPLETED past day: (1) DISTILLS the raw into
//!     compact per-minute features kept FOREVER
//!       {data_dir}/{sym}/microstructure/{sym}-l2feat-YYYY-MM-DD.csv
//!     (2) gzips the raw day file, (3) deletes raw `.csv.gz` older than
//!     `--retain-days` (default 30). So the irreplaceable research conclusions
//!     (the per-minute features) live forever for ~tens of MB/year, while the
//!     heavy raw ticks self-expire — Tier-1 steady-state ~3 GB.
//!
//! Run under a supervisor / container (uptime is the point). NOTE: some sandboxes
//! throttle `fstream.binance.com`; this validates + deploys but accumulates data
//! in prod.
//!
//! Usage:
//!   cargo run --release --bin l2_collector --target-dir target-local -- \
//!       [SYMBOL ...] [--data-dir PATH] [--retain-days 30] [--sample-ms 100]

use std::collections::HashMap;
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
use epochalquant::research::HistoricalRunnerConfig;

const WS_URL: &str = "wss://fstream.binance.com/ws";

/// Latest best-bid/ask snapshot for one symbol (kept as strings to avoid parsing
/// in the WS hot path; the 100ms sampler flushes them verbatim).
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
    let mut data_dir: Option<String> = None;
    let mut retain_days: i64 = 30;
    let mut sample_ms: u64 = 100;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => data_dir = Some(args.next().context("--data-dir needs a value")?),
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

    let data_dir = match data_dir {
        Some(d) => d,
        None => {
            let base_config_path = format!(
                "{}/config/historical_test_config.full.json",
                env!("CARGO_MANIFEST_DIR")
            );
            HistoricalRunnerConfig::from_path(&base_config_path)
                .map(|c| c.data_dir)
                .unwrap_or_else(|_| format!("{}/past_data", env!("CARGO_MANIFEST_DIR")))
        }
    };

    println!(
        "l2_collector — symbols={symbols:?}, data_dir={data_dir}, sample={sample_ms}ms, retain={retain_days}d\n  \
         aggTrade   -> {{sym}}/trades/{{sym}}-aggtrade-YYYY-MM-DD.csv (full)\n  \
         bookTicker -> {{sym}}/orderbook/{{sym}}-bookticker-YYYY-MM-DD.csv (sampled)\n  \
         distilled  -> {{sym}}/microstructure/{{sym}}-l2feat-YYYY-MM-DD.csv (per-minute, kept forever)"
    );

    // Binance keeps the historical root (`{data_dir}/{SYM}/...`) it has always
    // written; the Bybit collector namespaces itself under `{data_dir}/bybit/`.
    let store = L2Store::new(&data_dir);
    let books: BookMap = Arc::new(Mutex::new(HashMap::new()));

    let stream_books = books.clone();
    let stream_syms = symbols.clone();
    let stream_store = store.clone();
    let stream_task = tokio::spawn(async move {
        market_stream_loop(stream_syms, stream_store, stream_books).await;
    });

    let sampler_books = books.clone();
    let sampler_syms = symbols.clone();
    let sampler_store = store.clone();
    let sampler_task = tokio::spawn(async move {
        sampler_loop(sampler_syms, sampler_store, sampler_books, sample_ms).await;
    });

    let jan_syms = symbols.clone();
    let jan_store = store.clone();
    let janitor_task = tokio::spawn(async move {
        janitor_loop(jan_syms, jan_store, retain_days).await;
    });

    tokio::select! {
        _ = stream_task => eprintln!("market stream loop exited unexpectedly"),
        _ = sampler_task => eprintln!("sampler loop exited unexpectedly"),
        _ = janitor_task => eprintln!("janitor loop exited unexpectedly"),
    }
    Err(anyhow!("a collector loop terminated; supervisor should restart"))
}

// ── Market WS stream (aggTrade full + bookTicker into shared map) ──────────────

async fn market_stream_loop(symbols: Vec<String>, store: L2Store, books: BookMap) {
    let mut backoff = 1u64;
    let mut agg = DayWriter::trades();
    loop {
        match run_market_stream(&symbols, &store, &books, &mut agg).await {
            Ok(()) => {
                eprintln!("market stream closed; reconnecting");
                backoff = 1;
            }
            Err(e) => {
                eprintln!("market stream error: {e:#}; reconnecting in {backoff}s");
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
    agg: &mut DayWriter,
) -> Result<()> {
    let (ws, _) = connect_async(WS_URL).await.context("l2 ws connect failed")?;
    let (mut write, mut read) = ws.split();
    let params: Vec<String> = symbols
        .iter()
        .flat_map(|s| {
            let low = s.to_lowercase();
            [format!("\"{low}@aggTrade\""), format!("\"{low}@bookTicker\"")]
        })
        .collect();
    let sub = format!(r#"{{"method":"SUBSCRIBE","params":[{}],"id":1}}"#, params.join(","));
    write.send(Message::Text(sub.into())).await.context("l2 ws subscribe failed")?;
    println!("l2 ws connected + subscribed ({} symbols, {} streams)", symbols.len(), params.len());

    while let Some(msg) = read.next().await {
        match msg.context("ws read error")? {
            Message::Text(text) => handle_market_msg(&text, store, books, agg).await,
            Message::Ping(p) => write.send(Message::Pong(p)).await.context("ws pong failed")?,
            Message::Close(_) => return Ok(()),
            _ => {}
        }
    }
    Ok(())
}

async fn handle_market_msg(text: &str, store: &L2Store, books: &BookMap, agg: &mut DayWriter) {
    if std::env::var("L2_DEBUG").is_ok() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        static N: AtomicUsize = AtomicUsize::new(0);
        let c = N.fetch_add(1, Ordering::Relaxed);
        if c < 40 {
            eprintln!("DBG#{c} {}", &text[..text.len().min(150)]);
        }
    }
    let Ok(v) = serde_json::from_str::<Value>(text) else { return };
    match v.get("e").and_then(|e| e.as_str()) {
        Some("aggTrade") => {
            // {e,E,a,s,p,q,f,l,T,m}: m = isBuyerMaker (true => aggressor was a SELLER).
            let (Some(sym), Some(t), Some(p), Some(q), Some(m)) = (
                v.get("s").and_then(|x| x.as_str()),
                v.get("T").and_then(|x| x.as_i64()),
                v.get("p").and_then(|x| x.as_str()),
                v.get("q").and_then(|x| x.as_str()),
                v.get("m").and_then(|x| x.as_bool()),
            ) else {
                return;
            };
            agg.write(store, sym, &format!("{t},{p},{q},{m}\n"));
        }
        Some("bookTicker") => {
            // {e,u,s,b,B,a,A,T,E}: best bid/ask + sizes. Update shared latest.
            let (Some(sym), Some(b), Some(bq), Some(a), Some(aq)) = (
                v.get("s").and_then(|x| x.as_str()),
                v.get("b").and_then(|x| x.as_str()),
                v.get("B").and_then(|x| x.as_str()),
                v.get("a").and_then(|x| x.as_str()),
                v.get("A").and_then(|x| x.as_str()),
            ) else {
                return;
            };
            let mut map = books.lock().await;
            map.insert(
                sym.to_string(),
                BookTick {
                    bid: b.to_string(),
                    bid_qty: bq.to_string(),
                    ask: a.to_string(),
                    ask_qty: aq.to_string(),
                },
            );
        }
        _ => {} // subscribe ack / other
    }
}

// ── 100ms book sampler ─────────────────────────────────────────────────────────

async fn sampler_loop(symbols: Vec<String>, store: L2Store, books: BookMap, sample_ms: u64) {
    let mut bt = DayWriter::orderbook();
    let mut tick = tokio::time::interval(Duration::from_millis(sample_ms));
    loop {
        tick.tick().await;
        let now = Utc::now().timestamp_millis();
        let snapshot: Vec<(String, BookTick)> = {
            let map = books.lock().await;
            symbols
                .iter()
                .filter_map(|s| map.get(s).map(|b| (s.clone(), b.clone())))
                .collect()
        };
        for (sym, b) in snapshot {
            if b.bid.is_empty() {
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

// ── Janitor: distill -> gzip -> expire ──────────────────────────────────────────

async fn janitor_loop(symbols: Vec<String>, store: L2Store, retain_days: i64) {
    // Run shortly after start (process any backlog) then hourly.
    tokio::time::sleep(Duration::from_secs(30)).await;
    loop {
        for sym in &symbols {
            if let Err(e) = store.run_janitor_for_symbol(sym, retain_days) {
                eprintln!("janitor {sym}: {e:#}");
            }
        }
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}
