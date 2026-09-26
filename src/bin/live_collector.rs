//! Forward collector for the two data axes that are NOT obtainable free over a
//! multi-year backtest window — open interest and liquidations — so we can
//! accumulate a genuine out-of-sample dataset and screen it in a few months.
//!
//! WHY THIS EXISTS: Bybit's OI endpoint only serves ~4.5 months and Binance's
//! only ~30 days; historical force-order (liquidation) data is unobtainable free
//! at all (Binance forbids collecting it). The only free path to a multi-year
//! OI/liquidation dataset is to start capturing it live NOW. Liquidations are the
//! time-critical half: they arrive on a WebSocket and are gone forever if we are
//! not connected, whereas OI can always be re-pulled for the recent window.
//!
//! What it does, forever, for each symbol:
//!   1. OI poll — GET Binance `/fapi/v1/openInterest` every `--oi-interval-secs`
//!      (default 3600 = hourly), append `timeMs,openInterest` to
//!      `{data_dir}/{symbol}/open_interest/{symbol}-oi-live.csv`. Kept SEPARATE
//!      from the Bybit daily `{symbol}-oi.csv` backfill so the hourly forward
//!      cadence doesn't corrupt the daily-change z-score; merge/aggregate at
//!      screen time.
//!   2. Liquidation stream — subscribe to Binance futures `!forceOrder@arr`
//!      (all-market force orders), filter to our symbols, append
//!      `timeMs,side,price,qty,notional` to
//!      `{data_dir}/{symbol}/liquidations/{symbol}-liq.csv`. `side=SELL` is a
//!      LONG liquidation (forced sell), `side=BUY` a short liquidation. Auto
//!      reconnects with backoff; replies to WS pings.
//!
//! Both writers are append-only; restarts are safe (duplicate OI timestamps are
//! de-duplicated at read time by `align_open_interest`). Run it under a process
//! supervisor / container so it survives reboots — uptime is the whole point.
//!
//! Usage:
//!   cargo run --release --bin live_collector --target-dir target-local -- \
//!       [SYMBOL ...] [--data-dir PATH] [--oi-interval-secs 3600]
//!
//! Defaults: BTCUSDT ETHUSDT, data_dir from the historical config, hourly OI.

use std::collections::HashSet;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use futures_util::{SinkExt, StreamExt};
use reqwest::Client;
use serde_json::Value;
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message;

use epochalquant::research::HistoricalRunnerConfig;

const OI_URL: &str = "https://fapi.binance.com/fapi/v1/openInterest";
const OI_MAX_ATTEMPTS: u8 = 4;
// Connect to the bare `/ws` endpoint and send an explicit SUBSCRIBE frame rather
// than embedding the stream in the path (`/ws/!forceOrder@arr`). The explicit
// method is the canonical, most reliable form — in testing it was the variant
// that actually delivered force-order frames.
const LIQ_WS_URL: &str = "wss://fstream.binance.com/ws";
const LIQ_STREAM: &str = "!forceOrder@arr";

/// Runtime sized from the container's CPU quota — see `utils::runtime`.
/// Collectors run under a 0.20-CPU limit, where the default one-worker-per-host-
/// core pool is almost entirely overhead.
fn main() -> Result<()> {
    epochalquant::utils::runtime::build()?.block_on(run())
}

async fn run() -> Result<()> {
    let mut symbols: Vec<String> = Vec::new();
    let mut data_dir: Option<String> = None;
    let mut oi_interval_secs: u64 = 3600;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => data_dir = Some(args.next().context("--data-dir needs a value")?),
            "--oi-interval-secs" => {
                oi_interval_secs = args
                    .next()
                    .context("--oi-interval-secs needs a value")?
                    .parse()
                    .context("--oi-interval-secs must be an integer")?
            }
            other => symbols.push(other.to_uppercase()),
        }
    }
    if symbols.is_empty() {
        symbols = ["BTCUSDT", "ETHUSDT"].iter().map(|s| s.to_string()).collect();
    }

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
        "live_collector — symbols={symbols:?}, data_dir={data_dir}, oi every {oi_interval_secs}s\n  \
         OI  -> {{symbol}}/open_interest/{{symbol}}-oi-live.csv\n  \
         LIQ -> {{symbol}}/liquidations/{{symbol}}-liq.csv (WS, never-miss while connected)"
    );

    // Pre-create the per-symbol output dirs + CSV headers so the files exist from
    // the first tick and a tailing operator can see them immediately.
    for sym in &symbols {
        ensure_csv(&oi_live_path(&data_dir, sym), "timeMs,openInterest\n")?;
        ensure_csv(
            &liq_path(&data_dir, sym),
            "timeMs,side,price,qty,notional\n",
        )?;
    }

    let oi_symbols = symbols.clone();
    let oi_dir = data_dir.clone();
    let oi_task = tokio::spawn(async move {
        oi_poll_loop(oi_symbols, oi_dir, oi_interval_secs).await;
    });

    let liq_symbols: HashSet<String> = symbols.iter().cloned().collect();
    let liq_dir = data_dir.clone();
    let liq_task = tokio::spawn(async move {
        liquidation_stream_loop(liq_symbols, liq_dir).await;
    });

    // Either task exiting is unexpected (both loop forever); surface it and stop.
    tokio::select! {
        _ = oi_task => eprintln!("oi poll loop exited unexpectedly"),
        _ = liq_task => eprintln!("liquidation stream loop exited unexpectedly"),
    }
    Err(anyhow!("a collector loop terminated; supervisor should restart"))
}

fn oi_live_path(data_dir: &str, symbol: &str) -> PathBuf {
    Path::new(data_dir)
        .join(symbol)
        .join("open_interest")
        .join(format!("{symbol}-oi-live.csv"))
}

fn liq_path(data_dir: &str, symbol: &str) -> PathBuf {
    Path::new(data_dir)
        .join(symbol)
        .join("liquidations")
        .join(format!("{symbol}-liq.csv"))
}

/// Create the parent dir and write `header` only if the file does not yet exist.
fn ensure_csv(path: &Path, header: &str) -> Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).with_context(|| format!("creating {}", parent.display()))?;
    }
    if !path.exists() {
        fs::write(path, header).with_context(|| format!("writing header to {}", path.display()))?;
    }
    Ok(())
}

fn append_line(path: &Path, line: &str) -> Result<()> {
    let mut f = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .with_context(|| format!("opening {} for append", path.display()))?;
    f.write_all(line.as_bytes())
        .with_context(|| format!("appending to {}", path.display()))?;
    Ok(())
}

/// Poll current open interest for each symbol on a fixed interval, forever.
async fn oi_poll_loop(symbols: Vec<String>, data_dir: String, interval_secs: u64) {
    let client = Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .timeout(Duration::from_secs(15))
        .user_agent("epochalquant-bot/live-collector")
        .build()
        .expect("build reqwest client");
    let interval = Duration::from_secs(interval_secs.max(60));
    loop {
        for sym in &symbols {
            match fetch_oi_with_retry(&client, sym).await {
                Ok((time_ms, oi)) => {
                    let line = format!("{time_ms},{oi}\n");
                    if let Err(e) = append_line(&oi_live_path(&data_dir, sym), &line) {
                        eprintln!("oi append failed for {sym}: {e:#}");
                    } else {
                        println!("oi snapshot written for {sym}: {time_ms}");
                    }
                }
                Err(e) => eprintln!("oi fetch failed for {sym}: {e:#}"),
            }
        }
        tokio::time::sleep(interval).await;
    }
}

/// A transient CDN or route failure must not create a full interval-sized hole
/// in the forward dataset. Retry a small, bounded number of times before the
/// next scheduled poll, using a fresh request each time.
async fn fetch_oi_with_retry(client: &Client, symbol: &str) -> Result<(i64, f64)> {
    let mut last_error = None;
    for attempt in 1..=OI_MAX_ATTEMPTS {
        match fetch_oi(client, symbol).await {
            Ok(point) => return Ok(point),
            Err(error) => {
                eprintln!(
                    "oi fetch attempt {attempt}/{OI_MAX_ATTEMPTS} failed for {symbol}: {error:#}"
                );
                last_error = Some(error);
                if attempt < OI_MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(2_u64.pow((attempt - 1) as u32))).await;
                }
            }
        }
    }
    Err(last_error.expect("at least one OI attempt"))
}

async fn fetch_oi(client: &Client, symbol: &str) -> Result<(i64, f64)> {
    let resp = client
        .get(OI_URL)
        .query(&[("symbol", symbol)])
        .send()
        .await
        .context("oi request failed")?;
    if !resp.status().is_success() {
        return Err(anyhow!("oi non-2xx: {}", resp.status()));
    }
    let v: Value = resp.json().await.context("oi parse failed")?;
    let oi = v
        .get("openInterest")
        .and_then(|x| x.as_str())
        .and_then(|s| s.parse::<f64>().ok())
        .ok_or_else(|| anyhow!("oi response missing openInterest"))?;
    // Binance returns the snapshot `time` in ms; fall back to nothing if absent.
    let time_ms = v
        .get("time")
        .and_then(|x| x.as_i64())
        .ok_or_else(|| anyhow!("oi response missing time"))?;
    Ok((time_ms, oi))
}

/// Hold the all-market force-order WS open forever, appending every liquidation
/// for one of our symbols. Reconnects with capped backoff on any drop/error.
async fn liquidation_stream_loop(symbols: HashSet<String>, data_dir: String) {
    let mut backoff_secs = 1u64;
    loop {
        match run_liquidation_stream(&symbols, &data_dir).await {
            Ok(()) => {
                // Clean close (rare) — reconnect promptly.
                eprintln!("liquidation stream closed; reconnecting");
                backoff_secs = 1;
            }
            Err(e) => {
                eprintln!("liquidation stream error: {e:#}; reconnecting in {backoff_secs}s");
                tokio::time::sleep(Duration::from_secs(backoff_secs)).await;
                backoff_secs = (backoff_secs * 2).min(60);
                continue;
            }
        }
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

async fn run_liquidation_stream(symbols: &HashSet<String>, data_dir: &str) -> Result<()> {
    let (ws, _) = connect_async(LIQ_WS_URL)
        .await
        .context("liquidation ws connect failed")?;
    let (mut write, mut read) = ws.split();
    let sub = format!(
        r#"{{"method":"SUBSCRIBE","params":["{LIQ_STREAM}"],"id":1}}"#
    );
    write
        .send(Message::Text(sub.into()))
        .await
        .context("liquidation ws subscribe failed")?;
    println!("liquidation ws connected + subscribed ({} symbols watched)", symbols.len());

    // Heartbeat so an operator can tell "working" from "silently broken" from the
    // logs — the exact ambiguity that left this writing header-only with no clue
    // why. Every 60s: how many all-market force-orders the stream delivered, and
    // how many matched our watched symbols. Sustained zero delivery means either
    // the route or the subscription path is unhealthy, so reconnect and expose
    // that condition rather than silently retaining header-only files.
    let (mut received, mut written, mut zero_heartbeat_streak) = (0u64, 0u64, 0u8);
    let mut hb = tokio::time::interval(Duration::from_secs(60));
    hb.tick().await; // drop the immediate first tick
    loop {
        tokio::select! {
            _ = hb.tick() => {
                println!(
                    "liq heartbeat: {received} all-market force-orders seen, {written} written for watched symbols (last 60s)"
                );
                if received == 0 {
                    zero_heartbeat_streak += 1;
                    eprintln!(
                        "liq WARNING: connected but received ZERO frames for {zero_heartbeat_streak} consecutive minute(s); \
                         the upstream route or subscription is not delivering data"
                    );
                    if zero_heartbeat_streak >= 5 {
                        return Err(anyhow!("liquidation stream delivered no frames for 5 minutes"));
                    }
                } else {
                    zero_heartbeat_streak = 0;
                }
                received = 0;
                written = 0;
            }
            msg = read.next() => {
                let Some(msg) = msg else { return Ok(()) };
                match msg.context("ws read error")? {
                    Message::Text(text) => {
                        received += 1;
                        if let Some((sym, line)) = parse_force_order(&text, symbols) {
                            written += 1;
                            if let Err(e) = append_line(&liq_path(data_dir, &sym), &line) {
                                eprintln!("liq append failed for {sym}: {e:#}");
                            }
                        }
                    }
                    Message::Ping(payload) => {
                        write.send(Message::Pong(payload)).await.context("ws pong failed")?;
                    }
                    Message::Close(_) => return Ok(()),
                    _ => {}
                }
            }
        }
    }
}

/// Parse a Binance `forceOrder` message; return `(symbol, csv_line)` if it's for
/// a watched symbol, else `None`. Line: `timeMs,side,price,qty,notional`.
fn parse_force_order(text: &str, symbols: &HashSet<String>) -> Option<(String, String)> {
    let v: Value = serde_json::from_str(text).ok()?;
    let o = v.get("o")?;
    let sym = o.get("s")?.as_str()?.to_string();
    if !symbols.contains(&sym) {
        return None;
    }
    let side = o.get("S")?.as_str()?; // SELL = long liquidation, BUY = short liquidation
    let price = o.get("ap").and_then(|x| x.as_str()).or_else(|| o.get("p").and_then(|x| x.as_str()))?;
    let qty = o.get("q")?.as_str()?;
    let time_ms = o.get("T").and_then(|x| x.as_i64()).or_else(|| v.get("E").and_then(|x| x.as_i64()))?;
    let p: f64 = price.parse().ok()?;
    let q: f64 = qty.parse().ok()?;
    let notional = p * q;
    let line = format!("{time_ms},{side},{p},{q},{notional}\n");
    Some((sym, line))
}
