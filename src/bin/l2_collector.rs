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
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use chrono::{NaiveDate, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::Mutex;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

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

#[tokio::main]
async fn main() -> Result<()> {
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

    let books: BookMap = Arc::new(Mutex::new(HashMap::new()));

    let stream_books = books.clone();
    let stream_syms = symbols.clone();
    let stream_dir = data_dir.clone();
    let stream_task = tokio::spawn(async move {
        market_stream_loop(stream_syms, stream_dir, stream_books).await;
    });

    let sampler_books = books.clone();
    let sampler_syms = symbols.clone();
    let sampler_dir = data_dir.clone();
    let sampler_task = tokio::spawn(async move {
        sampler_loop(sampler_syms, sampler_dir, sampler_books, sample_ms).await;
    });

    let jan_syms = symbols.clone();
    let jan_dir = data_dir.clone();
    let janitor_task = tokio::spawn(async move {
        janitor_loop(jan_syms, jan_dir, retain_days).await;
    });

    tokio::select! {
        _ = stream_task => eprintln!("market stream loop exited unexpectedly"),
        _ = sampler_task => eprintln!("sampler loop exited unexpectedly"),
        _ = janitor_task => eprintln!("janitor loop exited unexpectedly"),
    }
    Err(anyhow!("a collector loop terminated; supervisor should restart"))
}

// ── Paths ────────────────────────────────────────────────────────────────────

fn today_str() -> String {
    Utc::now().format("%Y-%m-%d").to_string()
}

fn raw_path(data_dir: &str, sym: &str, subdir: &str, prefix: &str, date: &str) -> PathBuf {
    Path::new(data_dir)
        .join(sym)
        .join(subdir)
        .join(format!("{sym}-{prefix}-{date}.csv"))
}

fn feat_path(data_dir: &str, sym: &str, date: &str) -> PathBuf {
    Path::new(data_dir)
        .join(sym)
        .join("microstructure")
        .join(format!("{sym}-l2feat-{date}.csv"))
}

// ── Append writer: one open file handle per (symbol, stream), rolled by day ────

/// Caches one append handle per logical stream, reopening on UTC-day rollover.
/// `write_all` per line goes straight to the OS (durable across a process crash);
/// past-day handles are dropped on rollover so the janitor can gzip/remove them.
struct DayWriter {
    subdir: &'static str,
    prefix: &'static str,
    header: &'static str,
    // sym -> (date, file)
    open: HashMap<String, (String, File)>,
}

impl DayWriter {
    fn new(subdir: &'static str, prefix: &'static str, header: &'static str) -> Self {
        DayWriter { subdir, prefix, header, open: HashMap::new() }
    }

    fn write(&mut self, data_dir: &str, sym: &str, line: &str) {
        let date = today_str();
        let needs_open = match self.open.get(sym) {
            Some((d, _)) => d != &date,
            None => true,
        };
        if needs_open {
            let path = raw_path(data_dir, sym, self.subdir, self.prefix, &date);
            if let Some(parent) = path.parent() {
                let _ = fs::create_dir_all(parent);
            }
            let is_new = !path.exists();
            match OpenOptions::new().create(true).append(true).open(&path) {
                Ok(mut f) => {
                    if is_new {
                        let _ = f.write_all(self.header.as_bytes());
                    }
                    self.open.insert(sym.to_string(), (date, f));
                }
                Err(e) => {
                    eprintln!("l2: open {} failed: {e:#}", path.display());
                    return;
                }
            }
        }
        if let Some((_, f)) = self.open.get_mut(sym) {
            if let Err(e) = f.write_all(line.as_bytes()) {
                eprintln!("l2: append {sym}/{} failed: {e:#}", self.prefix);
                self.open.remove(sym); // force reopen next time
            }
        }
    }
}

// ── Market WS stream (aggTrade full + bookTicker into shared map) ──────────────

async fn market_stream_loop(symbols: Vec<String>, data_dir: String, books: BookMap) {
    let mut backoff = 1u64;
    let mut agg = DayWriter::new("trades", "aggtrade", "ts,price,qty,is_buyer_maker\n");
    loop {
        match run_market_stream(&symbols, &data_dir, &books, &mut agg).await {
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
    data_dir: &str,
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
            Message::Text(text) => handle_market_msg(&text, data_dir, books, agg).await,
            Message::Ping(p) => write.send(Message::Pong(p)).await.context("ws pong failed")?,
            Message::Close(_) => return Ok(()),
            _ => {}
        }
    }
    Ok(())
}

async fn handle_market_msg(text: &str, data_dir: &str, books: &BookMap, agg: &mut DayWriter) {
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
            agg.write(data_dir, sym, &format!("{t},{p},{q},{m}\n"));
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

async fn sampler_loop(symbols: Vec<String>, data_dir: String, books: BookMap, sample_ms: u64) {
    let mut bt = DayWriter::new("orderbook", "bookticker", "ts,bid,bid_qty,ask,ask_qty\n");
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
                &data_dir,
                &sym,
                &format!("{now},{},{},{},{}\n", b.bid, b.bid_qty, b.ask, b.ask_qty),
            );
        }
    }
}

// ── Janitor: distill -> gzip -> expire ──────────────────────────────────────────

async fn janitor_loop(symbols: Vec<String>, data_dir: String, retain_days: i64) {
    // Run shortly after start (process any backlog) then hourly.
    tokio::time::sleep(Duration::from_secs(30)).await;
    loop {
        for sym in &symbols {
            if let Err(e) = run_janitor_for_symbol(&data_dir, sym, retain_days) {
                eprintln!("janitor {sym}: {e:#}");
            }
        }
        tokio::time::sleep(Duration::from_secs(3600)).await;
    }
}

fn date_from_name(name: &str) -> Option<NaiveDate> {
    // "{sym}-{prefix}-YYYY-MM-DD.csv[.gz]" -> the trailing 10 chars of the stem.
    let stem = name.strip_suffix(".gz").unwrap_or(name);
    let stem = stem.strip_suffix(".csv")?;
    if stem.len() < 10 {
        return None;
    }
    NaiveDate::parse_from_str(&stem[stem.len() - 10..], "%Y-%m-%d").ok()
}

fn run_janitor_for_symbol(data_dir: &str, sym: &str, retain_days: i64) -> Result<()> {
    let today = Utc::now().date_naive();
    let trades_dir = Path::new(data_dir).join(sym).join("trades");
    let book_dir = Path::new(data_dir).join(sym).join("orderbook");

    // 1) Distill + gzip every COMPLETED (date < today) raw .csv.
    for dir in [&trades_dir, &book_dir] {
        if !dir.exists() {
            continue;
        }
        for entry in fs::read_dir(dir)?.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("csv") {
                continue; // already .gz, or not a data file
            }
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
            let Some(date) = date_from_name(name) else { continue };
            if date >= today {
                continue; // current (still-appending) day — leave it
            }
            let dstr = date.format("%Y-%m-%d").to_string();
            // Distill once per day (idempotent: only the first completed file triggers it).
            let feat = feat_path(data_dir, sym, &dstr);
            if !feat.exists() {
                if let Err(e) = distill_day(data_dir, sym, &dstr) {
                    eprintln!("distill {sym} {dstr}: {e:#}");
                }
            }
            if let Err(e) = gzip_and_remove(&path) {
                eprintln!("gzip {}: {e:#}", path.display());
            }
        }
    }

    // 2) Expire raw .csv.gz older than retain_days (distilled features are kept forever).
    for dir in [&trades_dir, &book_dir] {
        if !dir.exists() {
            continue;
        }
        for entry in fs::read_dir(dir)?.flatten() {
            let path = entry.path();
            let Some(name) = path.file_name().and_then(|n| n.to_str()) else { continue };
            if !name.ends_with(".csv.gz") {
                continue;
            }
            if let Some(date) = date_from_name(name) {
                if (today - date).num_days() > retain_days {
                    if let Err(e) = fs::remove_file(&path) {
                        eprintln!("expire {}: {e:#}", path.display());
                    }
                }
            }
        }
    }
    Ok(())
}

fn gzip_and_remove(src: &Path) -> Result<()> {
    let raw = fs::read(src).with_context(|| format!("read {}", src.display()))?;
    let dst = PathBuf::from(format!("{}.gz", src.display()));
    let f = File::create(&dst).with_context(|| format!("create {}", dst.display()))?;
    let mut enc = GzEncoder::new(f, Compression::default());
    enc.write_all(&raw).context("gzip write")?;
    enc.finish().context("gzip finish")?;
    fs::remove_file(src).with_context(|| format!("remove {}", src.display()))?;
    Ok(())
}

/// Roll a completed day's raw aggTrade + bookTicker into compact per-minute
/// features (kept forever). This is the irreplaceable research asset; the raw
/// ticks behind it self-expire. Generous feature set so we rarely need the raw.
fn distill_day(data_dir: &str, sym: &str, date: &str) -> Result<()> {
    // minute_ms -> book aggregates: (sum_spread_bps, sum_mid, sum_imbalance, count)
    let mut book: HashMap<i64, (f64, f64, f64, u64)> = HashMap::new();
    let bt_path = raw_path(data_dir, sym, "orderbook", "bookticker", date);
    if let Ok(file) = File::open(&bt_path) {
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            let c: Vec<&str> = line.split(',').collect();
            if c.len() < 5 {
                continue;
            }
            let (Ok(ts), Ok(bid), Ok(bq), Ok(ask), Ok(aq)) = (
                c[0].parse::<i64>(),
                c[1].parse::<f64>(),
                c[2].parse::<f64>(),
                c[3].parse::<f64>(),
                c[4].parse::<f64>(),
            ) else {
                continue;
            };
            let mid = 0.5 * (bid + ask);
            if mid <= 0.0 || ask < bid {
                continue;
            }
            let spread_bps = (ask - bid) / mid * 1e4;
            let imb = if bq + aq > 0.0 { bq / (bq + aq) } else { 0.5 };
            let e = book.entry(ts - ts.rem_euclid(60_000)).or_insert((0.0, 0.0, 0.0, 0));
            e.0 += spread_bps;
            e.1 += mid;
            e.2 += imb;
            e.3 += 1;
        }
    }

    // minute_ms -> trade aggregates: (buy_vol, sell_vol, sum_px_qty, trades)
    let mut trade: HashMap<i64, (f64, f64, f64, u64)> = HashMap::new();
    let agg_path = raw_path(data_dir, sym, "trades", "aggtrade", date);
    if let Ok(file) = File::open(&agg_path) {
        for line in BufReader::new(file).lines().map_while(Result::ok) {
            let c: Vec<&str> = line.split(',').collect();
            if c.len() < 4 {
                continue;
            }
            let (Ok(ts), Ok(p), Ok(q)) =
                (c[0].parse::<i64>(), c[1].parse::<f64>(), c[2].parse::<f64>())
            else {
                continue;
            };
            let is_buyer_maker = c[3].trim() == "true"; // aggressor was a SELLER
            let e = trade.entry(ts - ts.rem_euclid(60_000)).or_insert((0.0, 0.0, 0.0, 0));
            if is_buyer_maker {
                e.1 += q; // aggressive sell
            } else {
                e.0 += q; // aggressive buy
            }
            e.2 += p * q;
            e.3 += 1;
        }
    }

    if book.is_empty() && trade.is_empty() {
        return Ok(()); // nothing to distill (no data that day)
    }

    let mut minutes: Vec<i64> = book.keys().chain(trade.keys()).copied().collect();
    minutes.sort_unstable();
    minutes.dedup();

    let out = feat_path(data_dir, sym, date);
    if let Some(parent) = out.parent() {
        fs::create_dir_all(parent)?;
    }
    let mut f = File::create(&out).with_context(|| format!("create {}", out.display()))?;
    f.write_all(b"minute_ms,mid,spread_bps,top_imbalance,bt_count,trades,buy_vol,sell_vol,ofi,vwap\n")?;
    for m in minutes {
        let (mid, spread_bps, imb, btc) = match book.get(&m) {
            Some((ss, sm, si, n)) if *n > 0 => {
                (sm / *n as f64, ss / *n as f64, si / *n as f64, *n)
            }
            _ => (f64::NAN, f64::NAN, f64::NAN, 0),
        };
        let (buy, sell, vwap, tn) = match trade.get(&m) {
            Some((bv, sv, pq, n)) if *n > 0 => {
                let tot = bv + sv;
                let vwap = if tot > 0.0 { pq / tot } else { f64::NAN };
                (*bv, *sv, vwap, *n)
            }
            _ => (0.0, 0.0, f64::NAN, 0),
        };
        let ofi = if buy + sell > 0.0 { (buy - sell) / (buy + sell) } else { f64::NAN };
        let fnum = |x: f64| if x.is_finite() { format!("{x}") } else { String::new() };
        f.write_all(
            format!(
                "{m},{},{},{},{btc},{tn},{buy},{sell},{},{}\n",
                fnum(mid),
                fnum(spread_bps),
                fnum(imb),
                fnum(ofi),
                fnum(vwap),
            )
            .as_bytes(),
        )?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn date_from_name_parses_raw_and_gz() {
        assert_eq!(
            date_from_name("BTCUSDT-aggtrade-2026-06-27.csv.gz"),
            NaiveDate::from_ymd_opt(2026, 6, 27)
        );
        assert_eq!(
            date_from_name("BTCUSDT-bookticker-2026-06-27.csv"),
            NaiveDate::from_ymd_opt(2026, 6, 27)
        );
        assert_eq!(date_from_name("not-a-data-file.txt"), None);
    }

    #[test]
    fn distill_aggregates_book_and_trades_per_minute() {
        let dir = std::env::temp_dir().join(format!("l2test-{}", std::process::id()));
        let data_dir = dir.to_str().unwrap().to_string();
        let sym = "TESTUSDT";
        let date = "2026-06-27";
        // Seed bookticker raw: two snapshots in minute 0 (ts 0 and 30000).
        let bt = raw_path(&data_dir, sym, "orderbook", "bookticker", date);
        fs::create_dir_all(bt.parent().unwrap()).unwrap();
        fs::write(
            &bt,
            "ts,bid,bid_qty,ask,ask_qty\n0,100,10,101,10\n30000,100,30,101,10\n",
        )
        .unwrap();
        // Seed aggtrade raw: an aggressive buy (m=false, q=2) and sell (m=true, q=1).
        let ag = raw_path(&data_dir, sym, "trades", "aggtrade", date);
        fs::create_dir_all(ag.parent().unwrap()).unwrap();
        fs::write(&ag, "ts,price,qty,is_buyer_maker\n1000,100.5,2,false\n2000,100.5,1,true\n").unwrap();

        distill_day(&data_dir, sym, date).unwrap();

        let feat = feat_path(&data_dir, sym, date);
        let text = fs::read_to_string(&feat).unwrap();
        let row = text.lines().nth(1).expect("a data row"); // skip header
        // minute_ms,mid,spread_bps,top_imbalance,bt_count,trades,buy_vol,sell_vol,ofi,vwap
        let c: Vec<&str> = row.split(',').collect();
        assert_eq!(c[0], "0"); // minute bucket
        assert!((c[1].parse::<f64>().unwrap() - 100.5).abs() < 1e-9); // mid
        assert!((c[3].parse::<f64>().unwrap() - 0.625).abs() < 1e-9); // (0.5 + 0.75)/2 imbalance
        assert_eq!(c[4], "2"); // bt_count
        assert_eq!(c[5], "2"); // trades
        assert!((c[6].parse::<f64>().unwrap() - 2.0).abs() < 1e-9); // buy_vol
        assert!((c[7].parse::<f64>().unwrap() - 1.0).abs() < 1e-9); // sell_vol
        assert!((c[8].parse::<f64>().unwrap() - 1.0 / 3.0).abs() < 1e-9); // ofi=(2-1)/3

        fs::remove_dir_all(&dir).ok();
    }
}
