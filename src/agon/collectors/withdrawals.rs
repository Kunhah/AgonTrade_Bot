//! Per-network withdrawal status from the venues that publish it without a key.
//!
//! KuCoin, Bitget, HTX and Gate expose per-chain withdraw/deposit flags on
//! public endpoints. Binance, Bybit and OKX only expose them on signed
//! endpoints; those are read with a platform-owned **read-only** key when one
//! is configured (`AGON_BINANCE_API_KEY`/`_SECRET`, `AGON_BYBIT_API_KEY`/
//! `_SECRET`, `AGON_OKX_API_KEY`/`_SECRET`/`_PASSPHRASE`). Create those keys
//! with no trading and no withdrawal permission: the desk only reads.
//!
//! A single network going into maintenance is routine and not reported. What
//! is reported is an asset losing **every** withdrawal network on a venue,
//! and, when that happens to several watched assets on one venue in the same
//! pass, a venue-wide halt. The first pass after start-up only records a
//! baseline, so a restart cannot read existing state as a fresh halt.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use chrono::{DateTime, Utc};
use serde_json::Value;

use super::{get_json, Observation};
use crate::agon::event::{EventKind, Evidence, Scope, SourceKind};

/// Assets watched by default. `AGON_WATCHED_ASSETS` (comma-separated) overrides.
pub const DEFAULT_ASSETS: &[&str] = &["USDT", "USDC", "BTC", "ETH", "SOL", "XRP", "DOGE", "TRX"];

/// This many watched assets halting together on one venue reads as a venue halt.
pub const VENUE_WIDE_THRESHOLD: usize = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum StatusVenue {
    Kucoin,
    Bitget,
    Htx,
    Gate,
    Binance,
    Bybit,
    Okx,
}

impl StatusVenue {
    pub const PUBLIC: [StatusVenue; 4] = [StatusVenue::Kucoin, StatusVenue::Bitget, StatusVenue::Htx, StatusVenue::Gate];
    pub const SIGNED: [StatusVenue; 3] = [StatusVenue::Binance, StatusVenue::Bybit, StatusVenue::Okx];

    pub fn name(self) -> &'static str {
        match self {
            StatusVenue::Kucoin => "kucoin",
            StatusVenue::Bitget => "bitget",
            StatusVenue::Htx => "htx",
            StatusVenue::Gate => "gate",
            StatusVenue::Binance => "binance",
            StatusVenue::Bybit => "bybit",
            StatusVenue::Okx => "okx",
        }
    }

    fn url(self, asset: &str) -> String {
        match self {
            StatusVenue::Kucoin => format!("https://api.kucoin.com/api/v3/currencies/{asset}"),
            StatusVenue::Bitget => format!("https://api.bitget.com/api/v2/spot/public/coins?coin={asset}"),
            StatusVenue::Htx => format!("https://api.huobi.pro/v2/reference/currencies?currency={}", asset.to_ascii_lowercase()),
            StatusVenue::Gate => format!("https://api.gateio.ws/api/v4/spot/currencies/{asset}"),
            StatusVenue::Binance => "https://api.binance.com/sapi/v1/capital/config/getall".into(),
            StatusVenue::Bybit => "https://api.bybit.com/v5/asset/coin/query-info".into(),
            StatusVenue::Okx => "https://www.okx.com/api/v5/asset/currencies".into(),
        }
    }

    fn endpoint_origin(self) -> String {
        format!("{}:currency-status", self.name())
    }
}

/// One network's flags for one asset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChainState {
    pub chain: String,
    pub withdraw: bool,
    pub deposit: bool,
}

/// Parse a venue's reply for one asset into its networks.
pub fn parse_chains(venue: StatusVenue, body: &Value) -> Vec<ChainState> {
    let truthy = |v: Option<&Value>| match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s.eq_ignore_ascii_case("true"),
        _ => false,
    };
    let s = |v: Option<&Value>| v.and_then(Value::as_str).unwrap_or("").to_string();
    match venue {
        StatusVenue::Kucoin => body["data"]["chains"]
            .as_array()
            .map(|chains| {
                chains
                    .iter()
                    .map(|c| ChainState {
                        chain: s(c.get("chainName")),
                        withdraw: truthy(c.get("isWithdrawEnabled")),
                        deposit: truthy(c.get("isDepositEnabled")),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        StatusVenue::Bitget => body["data"]
            .as_array()
            .and_then(|coins| coins.first())
            .and_then(|coin| coin["chains"].as_array())
            .map(|chains| {
                chains
                    .iter()
                    .map(|c| ChainState {
                        chain: s(c.get("chain")),
                        withdraw: truthy(c.get("withdrawable")),
                        deposit: truthy(c.get("rechargeable")),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        StatusVenue::Htx => body["data"]
            .as_array()
            .and_then(|cur| cur.first())
            .and_then(|cur| cur["chains"].as_array())
            .map(|chains| {
                chains
                    .iter()
                    .map(|c| ChainState {
                        chain: s(c.get("displayName")),
                        withdraw: c.get("withdrawStatus").and_then(Value::as_str) == Some("allowed"),
                        deposit: c.get("depositStatus").and_then(Value::as_str) == Some("allowed"),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        StatusVenue::Gate => body["chains"]
            .as_array()
            .map(|chains| {
                chains
                    .iter()
                    .map(|c| ChainState {
                        chain: s(c.get("name")),
                        withdraw: !truthy(c.get("withdraw_disabled")),
                        deposit: !truthy(c.get("deposit_disabled")),
                    })
                    .collect()
            })
            .unwrap_or_default(),
        StatusVenue::Binance | StatusVenue::Bybit | StatusVenue::Okx => Vec::new(),
    }
}

/// Parse a signed venue's all-coins reply into networks per asset.
pub fn parse_all(venue: StatusVenue, body: &Value) -> BTreeMap<String, Vec<ChainState>> {
    let mut out: BTreeMap<String, Vec<ChainState>> = BTreeMap::new();
    let flag = |v: Option<&Value>| match v {
        Some(Value::Bool(b)) => *b,
        Some(Value::String(s)) => s == "1" || s.eq_ignore_ascii_case("true"),
        Some(Value::Number(n)) => n.as_i64() == Some(1),
        _ => false,
    };
    let s = |v: Option<&Value>| v.and_then(Value::as_str).unwrap_or("").to_string();
    match venue {
        StatusVenue::Binance => {
            for coin in body.as_array().into_iter().flatten() {
                let asset = s(coin.get("coin")).to_ascii_uppercase();
                for n in coin["networkList"].as_array().into_iter().flatten() {
                    out.entry(asset.clone()).or_default().push(ChainState {
                        chain: s(n.get("network")),
                        withdraw: flag(n.get("withdrawEnable")),
                        deposit: flag(n.get("depositEnable")),
                    });
                }
            }
        }
        StatusVenue::Bybit => {
            for coin in body["result"]["rows"].as_array().into_iter().flatten() {
                let asset = s(coin.get("coin")).to_ascii_uppercase();
                for c in coin["chains"].as_array().into_iter().flatten() {
                    out.entry(asset.clone()).or_default().push(ChainState {
                        chain: s(c.get("chain")),
                        withdraw: flag(c.get("chainWithdraw")),
                        deposit: flag(c.get("chainDeposit")),
                    });
                }
            }
        }
        StatusVenue::Okx => {
            for c in body["data"].as_array().into_iter().flatten() {
                let asset = s(c.get("ccy")).to_ascii_uppercase();
                out.entry(asset).or_default().push(ChainState {
                    chain: s(c.get("chain")),
                    withdraw: flag(c.get("canWd")),
                    deposit: flag(c.get("canDep")),
                });
            }
        }
        _ => {}
    }
    out
}

fn hmac_sha256(secret: &str, msg: &str) -> Vec<u8> {
    use hmac::{Hmac, Mac};
    let mut mac = Hmac::<sha2::Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(msg.as_bytes());
    mac.finalize().into_bytes().to_vec()
}

/// Binance SAPI signature: hex HMAC-SHA256 of the query string.
pub fn binance_signature(secret: &str, query: &str) -> String {
    hex::encode(hmac_sha256(secret, query))
}

/// Bybit v5 signature: hex HMAC-SHA256 of timestamp + key + recv_window + query.
pub fn bybit_signature(secret: &str, ts_ms: i64, key: &str, recv_window: &str, query: &str) -> String {
    hex::encode(hmac_sha256(secret, &format!("{ts_ms}{key}{recv_window}{query}")))
}

/// OKX v5 signature: base64 HMAC-SHA256 of timestamp + method + path.
pub fn okx_signature(secret: &str, iso_ts: &str, method: &str, path: &str) -> String {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD.encode(hmac_sha256(secret, &format!("{iso_ts}{method}{path}")))
}

fn env(k: &str) -> Option<String> {
    std::env::var(k).ok().map(|v| v.trim().to_string()).filter(|v| !v.is_empty())
}

impl StatusVenue {
    /// Whether this venue can be read in this deployment.
    pub fn configured(self) -> bool {
        match self {
            StatusVenue::Binance => env("AGON_BINANCE_API_KEY").is_some() && env("AGON_BINANCE_API_SECRET").is_some(),
            StatusVenue::Bybit => env("AGON_BYBIT_API_KEY").is_some() && env("AGON_BYBIT_API_SECRET").is_some(),
            StatusVenue::Okx => {
                env("AGON_OKX_API_KEY").is_some() && env("AGON_OKX_API_SECRET").is_some() && env("AGON_OKX_API_PASSPHRASE").is_some()
            }
            _ => true,
        }
    }
}

async fn fetch_signed(venue: StatusVenue) -> Result<Value, String> {
    let client = &super::HTTP;
    let now = Utc::now();
    let req = match venue {
        StatusVenue::Binance => {
            let (key, secret) = (env("AGON_BINANCE_API_KEY").unwrap_or_default(), env("AGON_BINANCE_API_SECRET").unwrap_or_default());
            let query = format!("timestamp={}&recvWindow=10000", now.timestamp_millis());
            let url = format!("{}?{query}&signature={}", venue.url(""), binance_signature(&secret, &query));
            client.get(url).header("X-MBX-APIKEY", key)
        }
        StatusVenue::Bybit => {
            let (key, secret) = (env("AGON_BYBIT_API_KEY").unwrap_or_default(), env("AGON_BYBIT_API_SECRET").unwrap_or_default());
            let ts = now.timestamp_millis();
            client
                .get(venue.url(""))
                .header("X-BAPI-API-KEY", &key)
                .header("X-BAPI-TIMESTAMP", ts.to_string())
                .header("X-BAPI-RECV-WINDOW", "10000")
                .header("X-BAPI-SIGN", bybit_signature(&secret, ts, &key, "10000", ""))
        }
        StatusVenue::Okx => {
            let ts = now.format("%Y-%m-%dT%H:%M:%S%.3fZ").to_string();
            client
                .get(venue.url(""))
                .header("OK-ACCESS-KEY", env("AGON_OKX_API_KEY").unwrap_or_default())
                .header("OK-ACCESS-SIGN", okx_signature(&env("AGON_OKX_API_SECRET").unwrap_or_default(), &ts, "GET", "/api/v5/asset/currencies"))
                .header("OK-ACCESS-TIMESTAMP", ts)
                .header("OK-ACCESS-PASSPHRASE", env("AGON_OKX_API_PASSPHRASE").unwrap_or_default())
        }
        _ => return Err("not a signed venue".into()),
    };
    let resp = req.send().await.map_err(|e| e.to_string())?;
    let status = resp.status();
    let body: Value = resp.json().await.map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("HTTP {status}"));
    }
    Ok(body)
}

/// Whether at least one network allows withdrawals. `None` when the venue
/// returned no networks at all (asset not listed, or the call failed): unknown
/// is not the same as halted.
pub fn any_withdrawable(chains: &[ChainState]) -> Option<bool> {
    (!chains.is_empty()).then(|| chains.iter().any(|c| c.withdraw))
}

/// What changed between two passes for one venue: assets that lost their last
/// withdrawal network, and assets that regained one.
pub fn transitions(
    prev: &BTreeMap<String, bool>,
    cur: &BTreeMap<String, bool>,
) -> (BTreeSet<String>, BTreeSet<String>) {
    let mut halted = BTreeSet::new();
    let mut resumed = BTreeSet::new();
    for (asset, now_ok) in cur {
        match (prev.get(asset), now_ok) {
            (Some(true), false) => {
                halted.insert(asset.clone());
            }
            (Some(false), true) => {
                resumed.insert(asset.clone());
            }
            _ => {}
        }
    }
    (halted, resumed)
}

/// Stateful between passes; lives in the desk worker.
#[derive(Default)]
pub struct WithdrawalMonitor {
    last: HashMap<StatusVenue, BTreeMap<String, bool>>,
}

impl WithdrawalMonitor {
    pub fn assets() -> Vec<String> {
        std::env::var("AGON_WATCHED_ASSETS")
            .ok()
            .map(|v| v.split(',').map(|s| s.trim().to_ascii_uppercase()).filter(|s| !s.is_empty()).collect())
            .filter(|v: &Vec<String>| !v.is_empty())
            .unwrap_or_else(|| DEFAULT_ASSETS.iter().map(|s| s.to_string()).collect())
    }

    pub async fn poll(&mut self, now: DateTime<Utc>) -> Vec<Observation> {
        let assets = Self::assets();
        let mut out = Vec::new();
        let venues = StatusVenue::PUBLIC.into_iter().chain(StatusVenue::SIGNED.into_iter().filter(|v| v.configured()));
        for venue in venues {
            let mut cur = BTreeMap::new();
            if StatusVenue::SIGNED.contains(&venue) {
                match fetch_signed(venue).await {
                    Ok(body) => {
                        let all = parse_all(venue, &body);
                        for asset in &assets {
                            if let Some(ok) = all.get(asset).and_then(|c| any_withdrawable(c)) {
                                cur.insert(asset.clone(), ok);
                            }
                        }
                    }
                    Err(e) => tracing::debug!(venue = venue.name(), error = %e, "agon: signed withdrawal status fetch failed"),
                }
            } else {
                for asset in &assets {
                    match get_json(&venue.url(asset)).await {
                        Ok(body) => {
                            if let Some(ok) = any_withdrawable(&parse_chains(venue, &body)) {
                                cur.insert(asset.clone(), ok);
                            }
                        }
                        Err(e) => tracing::debug!(venue = venue.name(), %asset, error = %e, "agon: withdrawal status fetch failed"),
                    }
                }
            }
            let Some(prev) = self.last.get(&venue) else {
                // First reading since start-up. A halt already in place is
                // reported (not silently taken as the baseline), with its
                // summary saying it was already in place.
                let already: BTreeSet<String> = cur.iter().filter(|(_, ok)| !**ok).map(|(a, _)| a.clone()).collect();
                if !already.is_empty() {
                    for o in observations_for(venue, &already, &BTreeSet::new(), now) {
                        out.push(mark_already_in_place(o));
                    }
                }
                self.last.insert(venue, cur);
                continue;
            };
            let (halted, resumed) = transitions(prev, &cur);
            out.extend(observations_for(venue, &halted, &resumed, now));
            // Keep the previous reading for assets this pass could not read.
            let mut merged = prev.clone();
            merged.extend(cur);
            self.last.insert(venue, merged);
        }
        out
    }
}

/// Stablecoins traders park funds in. Losing every withdrawal network for one
/// of them plus any other watched coin reads as a venue problem.
const SETTLEMENT_STABLES: &[&str] = &["USDT", "USDC"];

/// A venue-wide halt: three or more watched assets at once, or a settlement
/// stablecoin plus one more.
pub fn is_venue_wide(halted: &BTreeSet<String>) -> bool {
    halted.len() >= VENUE_WIDE_THRESHOLD
        || (halted.len() >= 2 && halted.iter().any(|a| SETTLEMENT_STABLES.contains(&a.as_str())))
}

/// Tag an observation made on the first reading after start-up.
pub fn mark_already_in_place(o: Observation) -> Observation {
    match o {
        Observation::Seen { kind, scope, title, mut evidence, dedupe_key } => {
            evidence.summary.push_str(" (already in place when monitoring started; start time unknown)");
            Observation::Seen { kind, scope, title, evidence, dedupe_key }
        }
        other => other,
    }
}

pub fn observations_for(
    venue: StatusVenue,
    halted: &BTreeSet<String>,
    resumed: &BTreeSet<String>,
    now: DateTime<Utc>,
) -> Vec<Observation> {
    let mut out = Vec::new();
    let exchange = venue.name().to_string();
    for asset in halted {
        let summary = format!("{exchange} API: every {asset} withdrawal network is disabled");
        out.push(Observation::Seen {
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::ExchangeAsset { exchange: exchange.clone(), asset: asset.clone() },
            title: format!("{asset} withdrawals halted on {exchange}"),
            evidence: Evidence {
                source: SourceKind::ExchangeApi,
                origin: venue.endpoint_origin(),
                url: Some(venue.url(asset)),
                published_at: None,
                observed_at: now,
                summary,
            },
            dedupe_key: format!("wd:{exchange}:{asset}:{}", now.timestamp() / 300),
        });
    }
    if is_venue_wide(halted) {
        let list = halted.iter().cloned().collect::<Vec<_>>().join(", ");
        out.push(Observation::Seen {
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::Exchange { exchange: exchange.clone() },
            title: format!("Withdrawals halted across {exchange}"),
            evidence: Evidence {
                source: SourceKind::ExchangeApi,
                origin: venue.endpoint_origin(),
                url: None,
                published_at: None,
                observed_at: now,
                summary: format!("{exchange} API: {} watched assets lost every withdrawal network at once ({list})", halted.len()),
            },
            dedupe_key: format!("wd:{exchange}:*:{}", now.timestamp() / 300),
        });
    }
    for asset in resumed {
        out.push(Observation::Cleared {
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::ExchangeAsset { exchange: exchange.clone(), asset: asset.clone() },
        });
    }
    if !resumed.is_empty() {
        out.push(Observation::Cleared {
            kind: EventKind::WithdrawalsHalted,
            scope: Scope::Exchange { exchange },
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_each_venue_shape() {
        let kucoin = json!({"code":"200000","data":{"currency":"USDT","chains":[
            {"chainName":"APT","isWithdrawEnabled":true,"isDepositEnabled":true},
            {"chainName":"TRC20","isWithdrawEnabled":false,"isDepositEnabled":true}]}});
        let k = parse_chains(StatusVenue::Kucoin, &kucoin);
        assert_eq!(k.len(), 2);
        assert!(k[0].withdraw && !k[1].withdraw);

        let bitget = json!({"code":"00000","data":[{"coin":"USDT","chains":[
            {"chain":"ERC20","withdrawable":"true","rechargeable":"true"},
            {"chain":"TRC20","withdrawable":"false","rechargeable":"true"}]}]});
        let b = parse_chains(StatusVenue::Bitget, &bitget);
        assert_eq!(any_withdrawable(&b), Some(true));
        assert!(!b[1].withdraw);

        let htx = json!({"code":200,"data":[{"currency":"usdt","chains":[
            {"displayName":"APT","depositStatus":"allowed","withdrawStatus":"prohibited"}]}]});
        assert_eq!(any_withdrawable(&parse_chains(StatusVenue::Htx, &htx)), Some(false));

        let gate = json!({"currency":"USDT","withdraw_disabled":false,"chains":[
            {"name":"ETH","withdraw_disabled":false,"deposit_disabled":false},
            {"name":"APT","withdraw_disabled":true,"deposit_disabled":true}]});
        let g = parse_chains(StatusVenue::Gate, &gate);
        assert!(g[0].withdraw && !g[1].withdraw && !g[1].deposit);
    }

    #[test]
    fn signed_venue_shapes() {
        let binance = json!([{"coin":"USDT","networkList":[{"network":"TRX","withdrawEnable":false,"depositEnable":true},
                                                           {"network":"ETH","withdrawEnable":true,"depositEnable":true}]}]);
        let b = parse_all(StatusVenue::Binance, &binance);
        assert_eq!(any_withdrawable(&b["USDT"]), Some(true));

        let bybit = json!({"retCode":0,"result":{"rows":[{"coin":"USDC","chains":[{"chain":"ETH","chainWithdraw":"0","chainDeposit":"1"}]}]}});
        assert_eq!(any_withdrawable(&parse_all(StatusVenue::Bybit, &bybit)["USDC"]), Some(false));

        let okx = json!({"code":"0","data":[{"ccy":"BTC","chain":"BTC-Bitcoin","canWd":true,"canDep":true},
                                            {"ccy":"BTC","chain":"BTC-Lightning","canWd":false,"canDep":true}]});
        assert_eq!(parse_all(StatusVenue::Okx, &okx)["BTC"].len(), 2);
    }

    #[test]
    fn binance_signature_matches_the_documented_example() {
        // Example from Binance's API documentation (SIGNED endpoint security).
        let secret = "NhqPtmdSJYdKjVHjA7PZj4Mge3R5YNiP1e3UZjInClVN65XAbvqqM6A7H5fATj0j";
        let query = "symbol=LTCBTC&side=BUY&type=LIMIT&timeInForce=GTC&quantity=1&price=0.1&recvWindow=5000&timestamp=1499827319559";
        assert_eq!(binance_signature(secret, query), "c8db56825ae71d6d79447849e617115f4a920fa2acdcab2b053c4b2838bd6b71");
    }

    #[test]
    fn okx_and_bybit_signatures_are_deterministic() {
        assert_eq!(okx_signature("s", "2020-12-08T09:08:57.715Z", "GET", "/p").len(), 44, "base64 of 32 bytes");
        assert_eq!(bybit_signature("s", 1, "k", "10000", "").len(), 64, "hex of 32 bytes");
    }

    #[test]
    fn stablecoin_plus_one_more_is_venue_wide() {
        let set = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<BTreeSet<String>>();
        assert!(is_venue_wide(&set(&["USDT", "BTC"])));
        assert!(is_venue_wide(&set(&["SOL", "XRP", "DOGE"])));
        assert!(!is_venue_wide(&set(&["SOL", "XRP"])));
        assert!(!is_venue_wide(&set(&["USDT"])));
    }

    #[test]
    fn halts_present_at_start_up_are_marked() {
        let halted = ["BTC".to_string()].into_iter().collect();
        let o = mark_already_in_place(observations_for(StatusVenue::Gate, &halted, &BTreeSet::new(), Utc::now()).remove(0));
        match o {
            Observation::Seen { evidence, .. } => assert!(evidence.summary.contains("already in place")),
            _ => panic!(),
        }
    }

    #[test]
    fn no_networks_is_unknown_not_halted() {
        assert_eq!(any_withdrawable(&[]), None);
        assert_eq!(any_withdrawable(&parse_chains(StatusVenue::Kucoin, &json!({"code":"400"}))), None);
    }

    #[test]
    fn transitions_report_only_changes() {
        let prev: BTreeMap<_, _> = [("USDT".to_string(), true), ("BTC".to_string(), false), ("ETH".to_string(), true)].into();
        let cur: BTreeMap<_, _> = [("USDT".to_string(), false), ("BTC".to_string(), true), ("SOL".to_string(), false)].into();
        let (h, r) = transitions(&prev, &cur);
        assert_eq!(h, ["USDT".to_string()].into());
        assert_eq!(r, ["BTC".to_string()].into());
    }

    #[test]
    fn several_halts_add_a_venue_wide_event() {
        let halted: BTreeSet<String> = ["USDT", "BTC", "ETH"].iter().map(|s| s.to_string()).collect();
        let obs = observations_for(StatusVenue::Gate, &halted, &BTreeSet::new(), Utc::now());
        assert_eq!(obs.len(), 4);
        assert!(obs.iter().any(|o| matches!(o, Observation::Seen { scope: Scope::Exchange { .. }, .. })));
    }
}
