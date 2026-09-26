//! Public Deribit options-surface collector for forward research.
//!
//! Each snapshot stores a compact, causal feature set instead of an expensive
//! full option-chain archive: DVOL, spot, nearest usable expiry, ATM call IV,
//! ATM put IV, and put-minus-call skew. It never places orders and needs no key.
//!
//! Usage: options_surface_collector [--data-dir PATH] [--interval-secs N]

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::Utc;
use epochalquant::brokers::options::{OptionInstrument, OptionKind, OptionQuote, OptionsMarketData};
use epochalquant::brokers::DeribitBroker;

const DEFAULT_DATA_DIR: &str = "/app/past_data";
const DEFAULT_INTERVAL_SECS: u64 = 300;
const MIN_EXPIRY_AHEAD_MS: i64 = 6 * 60 * 60 * 1000;
const MAX_ATTEMPTS: u8 = 3;

/// Runtime sized from the container's CPU quota — see `utils::runtime`.
/// Collectors run under a 0.20-CPU limit, where the default one-worker-per-host-
/// core pool is almost entirely overhead.
fn main() -> Result<()> {
    epochalquant::utils::runtime::build()?.block_on(run())
}

async fn run() -> Result<()> {
    let mut data_dir = DEFAULT_DATA_DIR.to_string();
    let mut interval_secs = DEFAULT_INTERVAL_SECS;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--data-dir" => data_dir = args.next().context("--data-dir needs a value")?,
            "--interval-secs" => {
                interval_secs = args
                    .next()
                    .context("--interval-secs needs a value")?
                    .parse()
                    .context("--interval-secs must be an integer")?
            }
            other => anyhow::bail!("unknown argument: {other}"),
        }
    }
    let interval_secs = interval_secs.max(60);
    println!(
        "options_surface_collector — Deribit public snapshots, BTC/ETH, every {interval_secs}s -> {data_dir}/{{BTC,ETH}}USDT/options_surface"
    );

    let broker = DeribitBroker::new();
    loop {
        for underlying in ["BTC", "ETH"] {
            if let Err(error) = collect_with_retry(&broker, &data_dir, underlying).await {
                eprintln!("options surface {underlying} failed: {error:#}");
            }
        }
        tokio::time::sleep(Duration::from_secs(interval_secs)).await;
    }
}

async fn collect_with_retry(broker: &DeribitBroker, data_dir: &str, underlying: &str) -> Result<()> {
    let mut last_error = None;
    for attempt in 1..=MAX_ATTEMPTS {
        match collect_one(broker, data_dir, underlying).await {
            Ok(()) => return Ok(()),
            Err(error) => {
                eprintln!("options surface {underlying} attempt {attempt}/{MAX_ATTEMPTS} failed: {error:#}");
                last_error = Some(error);
                if attempt < MAX_ATTEMPTS {
                    tokio::time::sleep(Duration::from_secs(2_u64.pow((attempt - 1) as u32))).await;
                }
            }
        }
    }
    Err(last_error.expect("at least one options-surface attempt"))
}

async fn collect_one(broker: &DeribitBroker, data_dir: &str, underlying: &str) -> Result<()> {
    let now_ms = Utc::now().timestamp_millis();
    let (spot, dvol, chain, quotes) = tokio::try_join!(
        broker.fetch_spot_price(underlying),
        broker.fetch_dvol(underlying),
        broker.fetch_instruments(underlying),
        broker.fetch_book_summary(underlying),
    )?;
    let min_expiry = now_ms + MIN_EXPIRY_AHEAD_MS;
    let expiry_ms = chain
        .iter()
        .filter(|instrument| instrument.expiration_ms > min_expiry)
        .map(|instrument| instrument.expiration_ms)
        .min()
        .context("no usable non-expired option expiry")?;
    let atm_call_iv = atm_iv(&chain, &quotes, expiry_ms, spot, OptionKind::Call)
        .context("no front-expiry ATM call IV")?;
    let atm_put_iv = atm_iv(&chain, &quotes, expiry_ms, spot, OptionKind::Put)
        .context("no front-expiry ATM put IV")?;
    let dvol_pct = dvol.context("Deribit did not return DVOL")?;
    append_snapshot(
        data_dir,
        underlying,
        now_ms,
        dvol_pct,
        spot,
        expiry_ms,
        atm_call_iv,
        atm_put_iv,
    )?;
    println!(
        "options surface written {underlying}: dvol={:.2} spot={:.2} skew={:.2}pp",
        dvol_pct, spot, atm_put_iv - atm_call_iv
    );
    Ok(())
}

fn atm_iv(
    chain: &[OptionInstrument],
    quotes: &[OptionQuote],
    expiry_ms: i64,
    spot: f64,
    kind: OptionKind,
) -> Option<f64> {
    chain
        .iter()
        .filter(|instrument| instrument.expiration_ms == expiry_ms && instrument.kind == kind)
        .filter_map(|instrument| {
            let iv = quotes
                .iter()
                .find(|quote| quote.instrument_name == instrument.instrument_name)?
                .mark_iv?;
            Some(((instrument.strike - spot).abs(), iv))
        })
        .min_by(|left, right| left.0.total_cmp(&right.0))
        .map(|(_, iv)| iv)
}

#[allow(clippy::too_many_arguments)]
fn append_snapshot(
    data_dir: &str,
    underlying: &str,
    time_ms: i64,
    dvol_pct: f64,
    spot: f64,
    expiry_ms: i64,
    atm_call_iv_pct: f64,
    atm_put_iv_pct: f64,
) -> Result<()> {
    let path = Path::new(data_dir)
        .join(format!("{underlying}USDT"))
        .join("options_surface")
        .join(format!("{underlying}-deribit-surface.csv"));
    let parent = path.parent().context("options surface path has no parent")?;
    fs::create_dir_all(parent)?;
    let new_file = !path.exists();
    let mut file = OpenOptions::new().create(true).append(true).open(&path)?;
    if new_file {
        file.write_all(b"time_ms,dvol_pct,spot,expiry_ms,atm_call_iv_pct,atm_put_iv_pct,put_call_skew_pct\n")?;
    }
    writeln!(
        file,
        "{time_ms},{dvol_pct:.6},{spot:.6},{expiry_ms},{atm_call_iv_pct:.6},{atm_put_iv_pct:.6},{:.6}",
        atm_put_iv_pct - atm_call_iv_pct,
    )?;
    Ok(())
}
