//! Stablecoin peg monitor, from order-book prices.
//!
//! USDT and USDC are priced in real dollars from Kraken's USD books. Every
//! other watched stablecoin is priced against USDT on Binance and Bybit (the
//! median of the venues that list it) and converted to dollars with Kraken's
//! USDT/USD, so a USDT wobble is not misread as every other coin depegging.
//!
//! A deviation at or beyond the threshold (default 1%, `AGON_PEG_THRESHOLD`)
//! is an observation. The event clears only once the price is back within half
//! the threshold, so a coin hovering at the line does not open and close an
//! event every pass.

use std::collections::HashMap;

use chrono::{DateTime, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde_json::Value;

use super::{get_json, Observation};
use crate::agon::event::{EventKind, Evidence, Scope, SourceKind};
use crate::agon::policy::Level;

pub const WATCHED: &[&str] = &["USDC", "FDUSD", "USDE", "DAI", "USDS", "PYUSD", "TUSD", "USD1", "RLUSD"];

pub fn threshold() -> f64 {
    std::env::var("AGON_PEG_THRESHOLD")
        .ok()
        .and_then(|v| v.parse::<f64>().ok())
        .filter(|v| *v > 0.0 && *v < 0.5)
        .unwrap_or(0.01)
}

/// The level a deviation alone suggests. Applied by the rules desk; the
/// policy gate and the user's ceiling still bound it.
pub fn suggested_level(deviation: f64) -> Level {
    let d = deviation.abs();
    if d >= 0.10 {
        Level::Flatten
    } else if d >= 0.03 {
        Level::ReducePositions
    } else {
        Level::BlockEntries
    }
}

fn number(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.parse().ok(),
        _ => None,
    }
    .filter(|x: &f64| x.is_finite() && *x > 0.0)
}

/// Kraken `Ticker` reply → (USDT/USD, USDC/USD) last prices.
pub fn parse_kraken(body: &Value) -> (Option<f64>, Option<f64>) {
    let last = |key: &str| body["result"][key]["c"].get(0).and_then(number);
    (last("USDTZUSD").or_else(|| last("USDTUSD")), last("USDCUSD"))
}

/// Binance `ticker/price` (all symbols) → price per `XUSDT` symbol.
pub fn parse_binance(body: &Value) -> HashMap<String, f64> {
    body.as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|r| Some((r["symbol"].as_str()?.to_string(), number(&r["price"])?)))
                .collect()
        })
        .unwrap_or_default()
}

/// Bybit `market/tickers?category=spot` → price per symbol.
pub fn parse_bybit(body: &Value) -> HashMap<String, f64> {
    body["result"]["list"]
        .as_array()
        .map(|rows| {
            rows.iter()
                .filter_map(|r| Some((r["symbol"].as_str()?.to_string(), number(&r["lastPrice"])?)))
                .collect()
        })
        .unwrap_or_default()
}

fn median(mut xs: Vec<f64>) -> Option<f64> {
    if xs.is_empty() {
        return None;
    }
    xs.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = xs.len();
    Some(if n % 2 == 1 { xs[n / 2] } else { (xs[n / 2 - 1] + xs[n / 2]) / 2.0 })
}

/// Dollar price per watched coin. USDC prefers Kraken's direct USD book.
pub fn usd_prices(
    usdt_usd: Option<f64>,
    usdc_usd: Option<f64>,
    venues: &[HashMap<String, f64>],
) -> Vec<(String, f64, Vec<&'static str>)> {
    let mut out = Vec::new();
    if let Some(p) = usdt_usd {
        out.push(("USDT".to_string(), p, vec!["kraken"]));
    }
    let Some(usdt) = usdt_usd else { return out };
    let names = ["binance", "bybit"];
    for coin in WATCHED {
        if *coin == "USDC" {
            if let Some(p) = usdc_usd {
                out.push(("USDC".to_string(), p, vec!["kraken"]));
                continue;
            }
        }
        let symbol = format!("{coin}USDT");
        let quotes: Vec<(f64, &'static str)> = venues
            .iter()
            .zip(names)
            .filter_map(|(m, name)| m.get(&symbol).map(|p| (*p, name)))
            .collect();
        if let Some(m) = median(quotes.iter().map(|(p, _)| *p).collect()) {
            out.push((coin.to_string(), m * usdt, quotes.iter().map(|(_, n)| *n).collect()));
        }
    }
    out
}

pub fn observe(coin: &str, usd: f64, venues: &[&str], now: DateTime<Utc>, threshold: f64) -> Option<Observation> {
    let deviation = usd - 1.0;
    let scope = Scope::Asset { asset: coin.to_string() };
    if deviation.abs() < threshold / 2.0 {
        return Some(Observation::Cleared { kind: EventKind::StablecoinDepeg, scope });
    }
    if deviation.abs() < threshold {
        return None;
    }
    let pct = deviation * 100.0;
    Some(Observation::Seen {
        kind: EventKind::StablecoinDepeg,
        scope,
        title: format!("{coin} off its dollar peg"),
        evidence: Evidence {
            source: SourceKind::OrderBook,
            origin: format!("orderbook:{}", venues.join("+")),
            url: None,
            published_at: None,
            observed_at: now,
            summary: format!(
                "{coin} at ${:.4} ({pct:+.2}%) from {} order books; level suggested {:?}",
                usd,
                venues.join(", "),
                suggested_level(deviation)
            ),
        },
        dedupe_key: format!("peg:{coin}:{}", now.timestamp() / 600),
    })
}

/// The deviation recorded in a peg evidence summary, for the rules desk.
pub fn deviation_from_summary(summary: &str) -> Option<f64> {
    let start = summary.find('(')? + 1;
    let end = summary[start..].find('%')? + start;
    summary[start..end].trim().parse::<f64>().ok().map(|p| p / 100.0)
}

pub async fn poll(now: DateTime<Utc>) -> Vec<Observation> {
    let kraken = get_json("https://api.kraken.com/0/public/Ticker?pair=USDTUSD,USDCUSD").await;
    let (usdt, usdc) = kraken.as_ref().map(parse_kraken).unwrap_or((None, None));
    let binance = get_json("https://api.binance.com/api/v3/ticker/price").await.map(|b| parse_binance(&b));
    let bybit = get_json("https://api.bybit.com/v5/market/tickers?category=spot").await.map(|b| parse_bybit(&b));
    if usdt.is_none() {
        tracing::debug!("agon: peg monitor has no USDT/USD reference this pass; skipping");
        return Vec::new();
    }
    let venues = [binance.unwrap_or_default(), bybit.unwrap_or_default()];
    let t = threshold();
    usd_prices(usdt, usdc, &venues)
        .into_iter()
        .filter_map(|(coin, usd, src)| observe(&coin, usd, &src, now, t))
        .collect()
}

/// Price for settlement records.
pub fn decimal(x: f64) -> Option<Decimal> {
    Decimal::from_f64(x)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_kraken_and_venues() {
        let k = json!({"error":[],"result":{"USDCUSD":{"c":["0.99970000","24.9"]},"USDTZUSD":{"c":["0.99874000","520.9"]}}});
        assert_eq!(parse_kraken(&k), (Some(0.99874), Some(0.9997)));
        let b = json!([{"symbol":"FDUSDUSDT","price":"0.99720000"},{"symbol":"BTCUSDT","price":"1"}]);
        assert_eq!(parse_binance(&b).get("FDUSDUSDT"), Some(&0.9972));
        let y = json!({"result":{"list":[{"symbol":"USDEUSDT","lastPrice":"0.97"}]}});
        assert_eq!(parse_bybit(&y).get("USDEUSDT"), Some(&0.97));
    }

    #[test]
    fn converts_through_usdt_and_takes_the_median() {
        let binance: HashMap<_, _> = [("USDEUSDT".to_string(), 0.96)].into();
        let bybit: HashMap<_, _> = [("USDEUSDT".to_string(), 0.98)].into();
        let prices = usd_prices(Some(0.999), Some(1.0), &[binance, bybit]);
        let usde = prices.iter().find(|(c, _, _)| c == "USDE").unwrap();
        assert!((usde.1 - 0.97 * 0.999).abs() < 1e-9);
        assert_eq!(usde.2, vec!["binance", "bybit"]);
        assert!(prices.iter().any(|(c, p, _)| c == "USDC" && *p == 1.0));
    }

    #[test]
    fn thresholds_and_hysteresis() {
        let now = Utc::now();
        assert!(matches!(observe("USDE", 0.996, &["bybit"], now, 0.01), Some(Observation::Cleared { .. })));
        assert!(observe("USDE", 0.992, &["bybit"], now, 0.01).is_none(), "between half and full threshold: no change");
        match observe("USDE", 0.95, &["bybit"], now, 0.01) {
            Some(Observation::Seen { evidence, .. }) => {
                let d = deviation_from_summary(&evidence.summary).unwrap();
                assert!((d + 0.05).abs() < 1e-9);
            }
            _ => panic!("expected a depeg observation"),
        }
    }

    #[test]
    fn levels_scale_with_deviation() {
        assert_eq!(suggested_level(-0.015), Level::BlockEntries);
        assert_eq!(suggested_level(-0.05), Level::ReducePositions);
        assert_eq!(suggested_level(0.12), Level::Flatten);
    }
}
