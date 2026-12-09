//! Download monthly spot klines from Binance public data into
//! `{agontrade_PAST_DATA_DIR:-past_data}/{symbol}/5m/{symbol}-5m-{month}.csv`.
//!
//! Idempotent: months already on disk are skipped. A month that fails (e.g. a
//! 404 for a coin that wasn't listed yet) is reported and skipped, and the exit
//! status stays 0 so the container entrypoint still starts the API.
//!
//! Usage:
//!   download_past_data              # core symbols, 2022-01 to 2026-04
//!   download_past_data --alts       # additional liquid alts, 2022-01 to 2026-03
//!   download_past_data SYMBOL ...   # chosen symbols, 2022-01 to 2026-04

use std::fs::{self, File};
use std::io::{self, Cursor};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result};

const BASE_URL: &str = "https://data.binance.vision/data/spot/monthly/klines";
const INTERVAL: &str = "5m";

const CORE_SYMBOLS: &[&str] = &[
    "BTCUSDT", "DOGEUSDT", "ETHUSDT", "SOLUSDT", "ADAUSDT", "BNBUSDT", "LINKUSDT", "XRPUSDT",
    "ATAUSDT", "DOTUSDT", "LTCUSDT", "AVAXUSDT",
];

/// Full-history coins first, then newer listings (~2023+) with fewer months.
const ALT_SYMBOLS: &[&str] = &[
    "TRXUSDT", "NEARUSDT", "ATOMUSDT", "FILUSDT", "UNIUSDT", "ETCUSDT", "XLMUSDT", "INJUSDT",
    "AAVEUSDT", "ALGOUSDT", "SANDUSDT", "MANAUSDT", "GALAUSDT", "RUNEUSDT", "ICPUSDT", "HBARUSDT",
    "VETUSDT", "FETUSDT", "APTUSDT", "ARBUSDT", "OPUSDT", "SUIUSDT", "TIAUSDT",
];

/// `YYYY-MM` from 2022-01 through `last` inclusive.
fn months_through(last: (u32, u32)) -> Vec<String> {
    (2022..=last.0)
        .flat_map(|y| (1..=12).map(move |m| (y, m)))
        .take_while(|&ym| ym <= last)
        .map(|(y, m)| format!("{y:04}-{m:02}"))
        .collect()
}

/// Extract every file in the archive into `dir`. Each file is written under a
/// temporary name first, so an interrupted run can't leave a truncated CSV that
/// later runs would skip as already present.
fn extract(bytes: &[u8], dir: &Path) -> Result<()> {
    let mut archive = zip::ZipArchive::new(Cursor::new(bytes))?;
    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        if entry.is_dir() {
            continue;
        }
        // `enclosed_name` rejects paths that would escape `dir`.
        let name = entry
            .enclosed_name()
            .context("unsafe path in archive")?
            .to_owned();
        let target = dir.join(name);
        let partial = target.with_extension("part");
        io::copy(&mut entry, &mut File::create(&partial)?)?;
        fs::rename(&partial, &target)?;
    }
    Ok(())
}

async fn fetch(client: &reqwest::Client, url: &str) -> reqwest::Result<Vec<u8>> {
    let response = client.get(url).send().await?.error_for_status()?;
    Ok(response.bytes().await?.to_vec())
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let owned = |list: &[&str]| list.iter().map(ToString::to_string).collect::<Vec<_>>();
    let (symbols, last_month) = match args.as_slice() {
        [] => (owned(CORE_SYMBOLS), (2026, 4)),
        [flag] if flag == "--alts" => (owned(ALT_SYMBOLS), (2026, 3)),
        list => {
            anyhow::ensure!(
                list.iter().all(|s| s.chars().all(|c| c.is_ascii_alphanumeric())),
                "usage: download_past_data [--alts | SYMBOL ...]"
            );
            (list.iter().map(|s| s.to_uppercase()).collect(), (2026, 4))
        }
    };

    let root = PathBuf::from(
        std::env::var("agontrade_PAST_DATA_DIR").unwrap_or_else(|_| "past_data".into()),
    );
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(30))
        .read_timeout(Duration::from_secs(30))
        .build()?;
    let months = months_through(last_month);

    for symbol in &symbols {
        let dir = root.join(symbol).join(INTERVAL);
        fs::create_dir_all(&dir).with_context(|| format!("creating {}", dir.display()))?;

        for month in &months {
            let stem = format!("{symbol}-{INTERVAL}-{month}");
            if dir.join(format!("{stem}.csv")).exists() {
                println!("skip {stem}: already exists");
                continue;
            }
            let url = format!("{BASE_URL}/{symbol}/{INTERVAL}/{stem}.zip");
            match fetch(&client, &url).await {
                Ok(bytes) => match extract(&bytes, &dir) {
                    Ok(()) => println!("ok   {stem}"),
                    Err(e) => eprintln!("fail {stem}: {e:#}"),
                },
                Err(e) => eprintln!("fail {stem}: {e}"),
            }
        }
        println!("done {symbol}");
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn month_range_matches_the_old_lists() {
        let months = months_through((2026, 4));
        assert_eq!(months.len(), 52);
        assert_eq!(months.first().map(String::as_str), Some("2022-01"));
        assert_eq!(months.last().map(String::as_str), Some("2026-04"));
        assert_eq!(months_through((2026, 3)).len(), 51);
    }
}
