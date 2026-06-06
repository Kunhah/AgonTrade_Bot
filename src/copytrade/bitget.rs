//! Bitget lead-trader source.
//!
//! Honest caveat: unlike OKX, Bitget's elite-trader *discovery* ranking is not
//! cleanly public — several copy endpoints sit under `/api/v2/copy/*` and may
//! require an API key or the broker role. This adapter targets Bitget's copy
//! endpoints with the same normalized shape as OKX, and **degrades gracefully**:
//! on any non-success response it logs and returns an empty list so the
//! ingestion worker keeps running for the exchanges that do work.
//!
//! Endpoint URLs are overridable via env so they can be corrected without a
//! code change:
//!   - `BITGET_COPY_TRADERS_URL`    (ranked lead traders)
//!   - `BITGET_COPY_POSITIONS_URL`  (a leader's current positions; `{uid}` is substituted)

use async_trait::async_trait;
use rust_decimal::Decimal;
use serde_json::Value;
use std::str::FromStr;

use super::source::{
    Exchange, LeadTrader, LeaderPosition, LeaderboardFilter, LeadTraderSource, PositionSide,
};

const BITGET_BASE: &str = "https://api.bitget.com";

pub struct BitgetCopySource {
    client: reqwest::Client,
    traders_url: String,
    positions_url_tmpl: String,
}

impl BitgetCopySource {
    pub fn new(client: reqwest::Client) -> Self {
        let base = std::env::var("BITGET_COPY_BASE_URL").unwrap_or_else(|_| BITGET_BASE.to_string());
        let traders_url = std::env::var("BITGET_COPY_TRADERS_URL").unwrap_or_else(|_| {
            format!("{base}/api/v2/copy/mix-trader/lead-traders")
        });
        let positions_url_tmpl = std::env::var("BITGET_COPY_POSITIONS_URL").unwrap_or_else(|_| {
            format!("{base}/api/v2/copy/mix-trader/lead-position?traderId={{uid}}")
        });
        Self {
            client,
            traders_url,
            positions_url_tmpl,
        }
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

fn str_field(v: &Value, keys: &[&str]) -> String {
    for k in keys {
        if let Some(s) = v.get(*k).and_then(|x| x.as_str()) {
            if !s.is_empty() {
                return s.to_string();
            }
        }
    }
    String::new()
}

fn dec_field(v: &Value, keys: &[&str]) -> Decimal {
    for k in keys {
        if let Some(s) = v.get(*k).and_then(|x| x.as_str()) {
            if let Ok(d) = Decimal::from_str(s.trim()) {
                return d;
            }
        }
    }
    Decimal::ZERO
}

/// Bitget wraps payloads as `{ code: "00000", data: {...} | [...] }`.
fn bitget_data(body: &Value) -> Option<&Value> {
    let ok = body.get("code").and_then(|c| c.as_str()) == Some("00000");
    if ok { body.get("data") } else { None }
}

/// Bitget list payloads are sometimes `data` directly, sometimes `data.list`.
fn as_list(data: &Value) -> Vec<Value> {
    if let Some(arr) = data.as_array() {
        return arr.clone();
    }
    if let Some(arr) = data.get("list").and_then(|l| l.as_array()) {
        return arr.clone();
    }
    Vec::new()
}

#[async_trait]
impl LeadTraderSource for BitgetCopySource {
    fn exchange(&self) -> Exchange {
        Exchange::Bitget
    }

    async fn list_leaders(&self, filter: &LeaderboardFilter) -> anyhow::Result<Vec<LeadTrader>> {
        let resp = match self.client.get(&self.traders_url).send().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, url = %self.traders_url, "Bitget lead-traders request failed; returning empty");
                return Ok(Vec::new());
            }
        };
        let body: Value = match resp.json().await {
            Ok(b) => b,
            Err(e) => {
                tracing::warn!(error = %e, "Bitget lead-traders: non-JSON response; returning empty");
                return Ok(Vec::new());
            }
        };
        let Some(data) = bitget_data(&body) else {
            tracing::warn!(
                msg = body.get("msg").and_then(|m| m.as_str()).unwrap_or("unknown"),
                "Bitget lead-traders: API did not return success (discovery may require an API key); returning empty"
            );
            return Ok(Vec::new());
        };

        let rows = as_list(data);
        let mut out = Vec::with_capacity(rows.len().min(filter.limit));
        for entry in rows.into_iter().take(filter.limit) {
            let uid = str_field(&entry, &["traderId", "traderUserId", "userId", "uid"]);
            if uid.is_empty() {
                continue;
            }
            out.push(LeadTrader {
                exchange: Exchange::Bitget,
                uid,
                display_name: {
                    let n = str_field(&entry, &["nickName", "traderName", "name"]);
                    if n.is_empty() { "Bitget lead trader".to_string() } else { n }
                },
                instrument_type: filter.instrument_type.to_lowercase(),
                roi_pct: f64_field(&entry, "totalRoi") * if entry.get("totalRoi").is_some() { 100.0 } else { 1.0 },
                pnl_usd: f64_field(&entry, "totalPnl"),
                win_rate_pct: f64_field(&entry, "winRate") * 100.0,
                aum_usd: f64_field(&entry, "aum"),
                followers: i64_field(&entry, "followerCount"),
                trade_days: i64_field(&entry, "tradeDays"),
                max_drawdown_pct: f64_field(&entry, "maxDrawdown") * 100.0,
                symbols: Vec::new(),
                profile_url: None,
            });
        }
        Ok(out)
    }

    async fn get_leader_positions(&self, uid: &str) -> anyhow::Result<Vec<LeaderPosition>> {
        let url = self.positions_url_tmpl.replace("{uid}", uid);
        let resp = match self.client.get(&url).send().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!(error = %e, "Bitget lead-position request failed; returning empty");
                return Ok(Vec::new());
            }
        };
        let body: Value = match resp.json().await {
            Ok(b) => b,
            Err(_) => return Ok(Vec::new()),
        };
        let Some(data) = bitget_data(&body) else {
            return Ok(Vec::new());
        };

        let rows = as_list(data);
        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let symbol = str_field(&row, &["symbol", "instId"]);
            if symbol.is_empty() {
                continue;
            }
            let side = PositionSide::parse(&str_field(&row, &["holdSide", "posSide", "side"]))
                .unwrap_or(PositionSide::Long);
            let size = dec_field(&row, &["openDelegateSize", "total", "size", "subPos"]);
            if size.is_zero() {
                continue;
            }
            let leverage = {
                let l = i64_field(&row, "leverage");
                if l > 0 { Some(l as u32) } else { None }
            };
            out.push(LeaderPosition {
                symbol,
                side,
                size,
                entry_price: dec_field(&row, &["openPriceAvg", "averageOpenPrice", "openAvgPx"]),
                mark_price: dec_field(&row, &["markPrice", "markPx"]),
                leverage,
            });
        }
        Ok(out)
    }
}
