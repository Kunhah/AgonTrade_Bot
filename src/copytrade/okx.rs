//! OKX lead-trader source.
//!
//! Uses OKX's public copy-trading v5 endpoints (no API key required for
//! discovery / public positions):
//!   - `GET /api/v5/copytrading/public-lead-traders`
//!   - `GET /api/v5/copytrading/public-current-subpositions`
//!
//! Parsing is intentionally defensive (every field optional, string→number
//! best-effort) because OKX occasionally adds/renames response fields. Confirm
//! exact field names against a live response when promoting past simulation.

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::Value;
use std::str::FromStr;

use super::source::{
    Exchange, LeadTrader, LeaderPosition, LeaderboardFilter, LeadTraderSource, PositionSide,
};

const OKX_BASE: &str = "https://www.okx.com";

pub struct OkxCopySource {
    client: reqwest::Client,
    base_url: String,
}

impl OkxCopySource {
    pub fn new(client: reqwest::Client) -> Self {
        let base_url =
            std::env::var("OKX_COPY_BASE_URL").unwrap_or_else(|_| OKX_BASE.to_string());
        Self { client, base_url }
    }
}

fn f64_field(v: &Value, key: &str) -> f64 {
    v.get(key)
        .and_then(|x| x.as_str())
        .and_then(|s| s.trim().parse::<f64>().ok())
        .or_else(|| v.get(key).and_then(|x| x.as_f64()))
        .unwrap_or(0.0)
}

fn i64_field(v: &Value, key: &str) -> i64 {
    v.get(key)
        .and_then(|x| x.as_str())
        .and_then(|s| s.trim().parse::<i64>().ok())
        .or_else(|| v.get(key).and_then(|x| x.as_i64()))
        .unwrap_or(0)
}

fn str_field(v: &Value, key: &str) -> String {
    v.get(key)
        .and_then(|x| x.as_str())
        .unwrap_or("")
        .to_string()
}

fn dec_field(v: &Value, key: &str) -> Decimal {
    v.get(key)
        .and_then(|x| x.as_str())
        .and_then(|s| Decimal::from_str(s.trim()).ok())
        .unwrap_or(Decimal::ZERO)
}

#[async_trait]
impl LeadTraderSource for OkxCopySource {
    fn exchange(&self) -> Exchange {
        Exchange::Okx
    }

    async fn list_leaders(&self, filter: &LeaderboardFilter) -> anyhow::Result<Vec<LeadTrader>> {
        let url = format!(
            "{}/api/v5/copytrading/public-lead-traders?instType={}",
            self.base_url, filter.instrument_type
        );
        let resp = self.client.get(&url).send().await?;
        let body: Value = resp.json().await?;

        if body.get("code").and_then(|c| c.as_str()) != Some("0") {
            anyhow::bail!(
                "OKX public-lead-traders error: {}",
                body.get("msg").and_then(|m| m.as_str()).unwrap_or("unknown")
            );
        }

        // data: [ { ranks: [ {leader}, ... ] } ]
        let ranks = body
            .get("data")
            .and_then(|d| d.as_array())
            .and_then(|arr| arr.first())
            .and_then(|first| first.get("ranks"))
            .and_then(|r| r.as_array())
            .cloned()
            .unwrap_or_default();

        let mut out = Vec::with_capacity(ranks.len().min(filter.limit));
        for entry in ranks.into_iter().take(filter.limit) {
            let uid = str_field(&entry, "uniqueCode");
            if uid.is_empty() {
                continue;
            }
            // OKX win/pnl ratios are fractions (0.65 == 65%).
            let win_ratio = f64_field(&entry, "winRatio") * 100.0;
            let pnl_ratio = f64_field(&entry, "pnlRatio") * 100.0;
            let port_link = str_field(&entry, "portLink");
            // `traderInsts` is the list of instruments the leader trades, e.g.
            // ["BTC-USDT-SWAP"] (confirmed against the live response).
            let symbols = entry
                .get("traderInsts")
                .and_then(|v| v.as_array())
                .map(|arr| {
                    arr.iter()
                        .filter_map(|x| x.as_str().map(|s| s.to_string()))
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            out.push(LeadTrader {
                exchange: Exchange::Okx,
                uid,
                display_name: {
                    let n = str_field(&entry, "nickName");
                    if n.is_empty() { "OKX lead trader".to_string() } else { n }
                },
                instrument_type: filter.instrument_type.to_lowercase(),
                roi_pct: pnl_ratio,
                pnl_usd: f64_field(&entry, "pnl"),
                win_rate_pct: win_ratio,
                aum_usd: f64_field(&entry, "aum"),
                followers: i64_field(&entry, "copyTraderNum"),
                trade_days: i64_field(&entry, "leadDays"),
                // Not exposed on the ranking endpoint; left 0 (unknown).
                max_drawdown_pct: 0.0,
                symbols,
                profile_url: if port_link.is_empty() { None } else { Some(port_link) },
            });
        }
        Ok(out)
    }

    async fn get_leader_positions(&self, uid: &str) -> anyhow::Result<Vec<LeaderPosition>> {
        let url = format!(
            "{}/api/v5/copytrading/public-current-subpositions?instType=SWAP&uniqueCode={}",
            self.base_url, uid
        );
        let resp = self.client.get(&url).send().await?;
        let body: Value = resp.json().await?;

        if body.get("code").and_then(|c| c.as_str()) != Some("0") {
            anyhow::bail!(
                "OKX public-current-subpositions error: {}",
                body.get("msg").and_then(|m| m.as_str()).unwrap_or("unknown")
            );
        }

        let rows = body
            .get("data")
            .and_then(|d| d.as_array())
            .cloned()
            .unwrap_or_default();

        // OKX returns ONE row per sub-position lot, so a leader can have several
        // rows for the same instId (and even opposing sides in hedge mode). Net
        // them into a single position per symbol: sum signed sizes, size-weight
        // the entry price, and carry mark/leverage from the lots.
        use std::collections::BTreeMap;
        struct Agg {
            signed: Decimal,
            entry_notional: Decimal,
            size_sum: Decimal,
            mark: Decimal,
            leverage: Option<u32>,
        }
        let mut by_symbol: BTreeMap<String, Agg> = BTreeMap::new();
        for row in rows {
            let symbol = str_field(&row, "instId");
            if symbol.is_empty() {
                continue;
            }
            let side = PositionSide::parse(&str_field(&row, "posSide"))
                .unwrap_or(PositionSide::Long);
            let size = dec_field(&row, "subPos");
            if size.is_zero() {
                continue;
            }
            let entry = dec_field(&row, "openAvgPx");
            let mark = dec_field(&row, "markPx");
            let lev = {
                let l = i64_field(&row, "lever");
                if l > 0 { Some(l as u32) } else { None }
            };
            let signed = if matches!(side, PositionSide::Short) { -size } else { size };
            let agg = by_symbol.entry(symbol).or_insert(Agg {
                signed: Decimal::ZERO,
                entry_notional: Decimal::ZERO,
                size_sum: Decimal::ZERO,
                mark,
                leverage: lev,
            });
            agg.signed += signed;
            agg.entry_notional += entry * size;
            agg.size_sum += size;
            if mark > Decimal::ZERO {
                agg.mark = mark;
            }
            if agg.leverage.is_none() {
                agg.leverage = lev;
            }
        }

        let mut out = Vec::with_capacity(by_symbol.len());
        for (symbol, agg) in by_symbol {
            if agg.signed.is_zero() {
                continue; // net flat — nothing to mirror
            }
            let side = if agg.signed.is_sign_positive() {
                PositionSide::Long
            } else {
                PositionSide::Short
            };
            let entry_price = if agg.size_sum > Decimal::ZERO {
                agg.entry_notional / agg.size_sum
            } else {
                Decimal::ZERO
            };
            out.push(LeaderPosition {
                symbol,
                side,
                size: agg.signed.abs(),
                entry_price,
                mark_price: agg.mark,
                leverage: agg.leverage,
            });
        }
        Ok(out)
    }
}
