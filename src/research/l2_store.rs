//! Shared on-disk store for live L2 microstructure capture.
//!
//! Extracted from `bin/l2_collector.rs` so a second venue writes a *byte
//! identical* feature format instead of a near-copy that can drift. Cross-venue
//! confirmation is only meaningful if both sides are distilled by the same code:
//! two independent implementations of "OFI" would compare implementations as
//! much as markets.
//!
//! Layout, rooted at a per-venue directory:
//!
//! ```text
//! {root}/{SYM}/trades/{SYM}-aggtrade-YYYY-MM-DD.csv       ts,price,qty,is_buyer_maker
//! {root}/{SYM}/orderbook/{SYM}-bookticker-YYYY-MM-DD.csv  ts,bid,bid_qty,ask,ask_qty
//! {root}/{SYM}/microstructure/{SYM}-l2feat-YYYY-MM-DD.csv (per-minute, permanent)
//! ```
//!
//! Raw ticks self-expire; the distilled per-minute features are kept forever.
//! `is_buyer_maker` follows Binance's convention (true => the aggressor was a
//! SELLER); other venues must translate to it so the distiller stays venue
//! agnostic.

use std::collections::HashMap;
use std::fs::{self, File, OpenOptions};
use std::io::{BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use chrono::{NaiveDate, Utc};
use flate2::write::GzEncoder;
use flate2::Compression;

pub const TRADE_HEADER: &str = "ts,price,qty,is_buyer_maker\n";
pub const BOOK_HEADER: &str = "ts,bid,bid_qty,ask,ask_qty\n";
pub const FEATURE_HEADER: &str =
    "minute_ms,mid,spread_bps,top_imbalance,bt_count,trades,buy_vol,sell_vol,ofi,vwap\n";

pub fn today_str() -> String {
    Utc::now().format("%Y-%m-%d").to_string()
}

/// "{sym}-{prefix}-YYYY-MM-DD.csv[.gz]" -> the trailing 10 chars of the stem.
pub fn date_from_name(name: &str) -> Option<NaiveDate> {
    let stem = name.strip_suffix(".gz").unwrap_or(name);
    let stem = stem.strip_suffix(".csv")?;
    if stem.len() < 10 {
        return None;
    }
    NaiveDate::parse_from_str(&stem[stem.len() - 10..], "%Y-%m-%d").ok()
}

/// A venue-rooted capture directory. Two venues on the same shared volume get
/// separate roots, so neither can overwrite the other's day files.
#[derive(Clone)]
pub struct L2Store {
    root: PathBuf,
}

impl L2Store {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        L2Store { root: root.into() }
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn raw_path(&self, sym: &str, subdir: &str, prefix: &str, date: &str) -> PathBuf {
        self.root.join(sym).join(subdir).join(format!("{sym}-{prefix}-{date}.csv"))
    }

    pub fn feat_path(&self, sym: &str, date: &str) -> PathBuf {
        self.root
            .join(sym)
            .join("microstructure")
            .join(format!("{sym}-l2feat-{date}.csv"))
    }

    /// Distill + gzip every COMPLETED day, then expire raw archives past
    /// `retain_days`. Idempotent: a day is distilled only if its feature file is
    /// missing, so re-running never rewrites settled research data.
    pub fn run_janitor_for_symbol(&self, sym: &str, retain_days: i64) -> Result<()> {
        let today = Utc::now().date_naive();
        let trades_dir = self.root.join(sym).join("trades");
        let book_dir = self.root.join(sym).join("orderbook");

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
                if !self.feat_path(sym, &dstr).exists() {
                    if let Err(e) = self.distill_day(sym, &dstr) {
                        eprintln!("distill {sym} {dstr}: {e:#}");
                    }
                }
                if let Err(e) = gzip_and_remove(&path) {
                    eprintln!("gzip {}: {e:#}", path.display());
                }
            }
        }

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

    /// Roll a completed day's raw trades + book samples into per-minute features
    /// (kept forever). This is the irreplaceable research asset; the raw ticks
    /// behind it self-expire.
    pub fn distill_day(&self, sym: &str, date: &str) -> Result<()> {
        // minute_ms -> (sum_spread_bps, sum_mid, sum_imbalance, count)
        let mut book: HashMap<i64, (f64, f64, f64, u64)> = HashMap::new();
        if let Ok(file) = File::open(self.raw_path(sym, "orderbook", "bookticker", date)) {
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

        // minute_ms -> (buy_vol, sell_vol, sum_px_qty, trades)
        let mut trade: HashMap<i64, (f64, f64, f64, u64)> = HashMap::new();
        if let Ok(file) = File::open(self.raw_path(sym, "trades", "aggtrade", date)) {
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

        let out = self.feat_path(sym, date);
        if let Some(parent) = out.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut f = File::create(&out).with_context(|| format!("create {}", out.display()))?;
        f.write_all(FEATURE_HEADER.as_bytes())?;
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

/// Caches one append handle per logical stream, reopening on UTC-day rollover.
/// `write_all` per line goes straight to the OS (durable across a process
/// crash); past-day handles are dropped on rollover so the janitor can gzip them.
pub struct DayWriter {
    subdir: &'static str,
    prefix: &'static str,
    header: &'static str,
    // sym -> (date, file)
    open: HashMap<String, (String, File)>,
}

impl DayWriter {
    pub fn new(subdir: &'static str, prefix: &'static str, header: &'static str) -> Self {
        DayWriter { subdir, prefix, header, open: HashMap::new() }
    }

    pub fn trades() -> Self {
        DayWriter::new("trades", "aggtrade", TRADE_HEADER)
    }

    pub fn orderbook() -> Self {
        DayWriter::new("orderbook", "bookticker", BOOK_HEADER)
    }

    pub fn write(&mut self, store: &L2Store, sym: &str, line: &str) {
        let date = today_str();
        let needs_open = match self.open.get(sym) {
            Some((d, _)) => d != &date,
            None => true,
        };
        if needs_open {
            let path = store.raw_path(sym, self.subdir, self.prefix, &date);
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
        let dir = std::env::temp_dir().join(format!("l2store-{}", std::process::id()));
        let store = L2Store::new(&dir);
        let sym = "TESTUSDT";
        let date = "2026-06-27";
        // Two book snapshots in minute 0 (ts 0 and 30000).
        let bt = store.raw_path(sym, "orderbook", "bookticker", date);
        fs::create_dir_all(bt.parent().unwrap()).unwrap();
        fs::write(&bt, "ts,bid,bid_qty,ask,ask_qty\n0,100,10,101,10\n30000,100,30,101,10\n")
            .unwrap();
        // An aggressive buy (m=false, q=2) and an aggressive sell (m=true, q=1).
        let ag = store.raw_path(sym, "trades", "aggtrade", date);
        fs::create_dir_all(ag.parent().unwrap()).unwrap();
        fs::write(&ag, "ts,price,qty,is_buyer_maker\n1000,100.5,2,false\n2000,100.5,1,true\n")
            .unwrap();

        store.distill_day(sym, date).unwrap();

        let text = fs::read_to_string(store.feat_path(sym, date)).unwrap();
        let row = text.lines().nth(1).expect("a data row"); // skip header
        let c: Vec<&str> = row.split(',').collect();
        assert_eq!(c[0], "0"); // minute bucket
        assert!((c[1].parse::<f64>().unwrap() - 100.5).abs() < 1e-9); // mid
        assert!((c[3].parse::<f64>().unwrap() - 0.625).abs() < 1e-9); // (0.5 + 0.75)/2
        assert_eq!(c[4], "2"); // bt_count
        assert_eq!(c[5], "2"); // trades
        assert!((c[6].parse::<f64>().unwrap() - 2.0).abs() < 1e-9); // buy_vol
        assert!((c[7].parse::<f64>().unwrap() - 1.0).abs() < 1e-9); // sell_vol
        assert!((c[8].parse::<f64>().unwrap() - 1.0 / 3.0).abs() < 1e-9); // ofi=(2-1)/3

        fs::remove_dir_all(&dir).ok();
    }

    #[test]
    fn venues_with_separate_roots_do_not_collide() {
        let base = std::env::temp_dir().join(format!("l2venue-{}", std::process::id()));
        let binance = L2Store::new(&base);
        let bybit = L2Store::new(base.join("bybit"));
        let a = binance.raw_path("BTCUSDT", "trades", "aggtrade", "2026-06-27");
        let b = bybit.raw_path("BTCUSDT", "trades", "aggtrade", "2026-06-27");
        assert_ne!(a, b);
        assert!(b.starts_with(base.join("bybit")));
        fs::remove_dir_all(&base).ok();
    }
}
