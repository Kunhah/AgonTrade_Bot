//! Coingecko onchain API client.
//!
//! Three access modes, chosen from the environment:
//! - `COINGECKO_PRO_API_KEY`  → pro-api.coingecko.com (Analyst plan and above: megafilter, history since 2021)
//! - `COINGECKO_DEMO_API_KEY` → api.coingecko.com (Demo plan: last 180 days of OHLCV, no megafilter)
//! - neither                  → api.geckoterminal.com public API (same data shape as Demo, keyless)
//!
//! Every response is cached on disk under `cache/`, keyed by the request URL (the key is
//! sent in a header, never in the URL, so it never reaches the cache or logs).

use anyhow::{anyhow, bail, Context, Result};
use serde_json::Value;
use std::path::PathBuf;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
pub enum Plan {
    Public,
    Demo,
    Pro,
}

pub struct Client {
    http: reqwest::Client,
    plan: Plan,
    key: Option<String>,
    cache_dir: PathBuf,
    min_gap: Duration,
    last: Mutex<Instant>,
    pub refresh: bool,
}

/// One pool from the cohort universe.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct PoolMeta {
    pub address: String,
    pub name: String,
    pub dex: String,
    pub created_at: String,
    pub base_token: String,
    #[serde(default)]
    pub base_token_address: String,
    pub reserve_usd_now: Option<f64>,
}

/// Hourly or daily candle: unix seconds, open, high, low, close, volume (USD).
pub type Candle = [f64; 6];

impl Client {
    pub fn from_env(cache_dir: PathBuf) -> Result<Self> {
        let pro = std::env::var("COINGECKO_PRO_API_KEY").ok().filter(|s| !s.is_empty());
        let demo = std::env::var("COINGECKO_DEMO_API_KEY").ok().filter(|s| !s.is_empty());
        let (plan, key, gap_ms) = match (pro, demo) {
            (Some(k), _) => (Plan::Pro, Some(k), 130),   // 500 calls/min on Analyst
            (None, Some(k)) => (Plan::Demo, Some(k), 2100), // 30 calls/min
            (None, None) => (Plan::Public, None, 2100),
        };
        std::fs::create_dir_all(&cache_dir)?;
        Ok(Self {
            http: reqwest::Client::builder()
                .user_agent("agontrade-graveyard/0.1")
                .timeout(Duration::from_secs(30))
                .build()?,
            plan,
            key,
            cache_dir,
            min_gap: Duration::from_millis(gap_ms),
            last: Mutex::new(Instant::now() - Duration::from_secs(10)),
            refresh: false,
        })
    }

    pub fn plan(&self) -> Plan {
        self.plan
    }

    fn base(&self) -> &'static str {
        match self.plan {
            Plan::Pro => "https://pro-api.coingecko.com/api/v3/onchain",
            Plan::Demo => "https://api.coingecko.com/api/v3/onchain",
            Plan::Public => "https://api.geckoterminal.com/api/v2",
        }
    }

    fn cache_path(&self, url: &str) -> PathBuf {
        // FNV-1a: stable across Rust versions, which DefaultHasher is not.
        let mut h: u64 = 0xcbf29ce484222325;
        for b in url.bytes() {
            h ^= b as u64;
            h = h.wrapping_mul(0x100000001b3);
        }
        self.cache_dir.join(format!("{h:016x}.json"))
    }

    /// GET `path` (relative to the onchain base). `Ok(None)` means the API said the data is
    /// outside what this plan may see (401/403 history limit) or not found (404).
    pub async fn get(&self, path: &str) -> Result<Option<Value>> {
        let url = format!("{}{}", self.base(), path);
        let cp = self.cache_path(&url);
        if !self.refresh {
            if let Ok(bytes) = tokio::fs::read(&cp).await {
                if let Ok(v) = serde_json::from_slice::<Value>(&bytes) {
                    return Ok(if v.is_null() { None } else { Some(v) });
                }
            }
        }
        let mut attempt = 0;
        loop {
            {
                let mut last = self.last.lock().await;
                let wait = self.min_gap.saturating_sub(last.elapsed());
                tokio::time::sleep(wait).await;
                *last = Instant::now();
            }
            let mut req = self.http.get(&url);
            req = match (self.plan, &self.key) {
                (Plan::Pro, Some(k)) => req.header("x-cg-pro-api-key", k),
                (Plan::Demo, Some(k)) => req.header("x-cg-demo-api-key", k),
                _ => req,
            };
            // Network errors (timeouts, dropped connections) are retried like 429s.
            let resp = match req.send().await {
                Ok(r) => r,
                Err(e) if attempt < 5 => {
                    attempt += 1;
                    eprintln!("  network error on {path}, retrying ({e})");
                    tokio::time::sleep(Duration::from_secs(3 * attempt)).await;
                    continue;
                }
                Err(e) => return Err(e).with_context(|| format!("GET {path}")),
            };
            let status = resp.status().as_u16();
            match status {
                200 => {
                    let v: Value = match resp.json().await {
                        Ok(v) => v,
                        Err(e) if attempt < 5 => {
                            attempt += 1;
                            eprintln!("  incomplete response on {path}, retrying ({e})");
                            tokio::time::sleep(Duration::from_secs(3 * attempt)).await;
                            continue;
                        }
                        Err(e) => return Err(e).with_context(|| format!("GET {path}")),
                    };
                    tokio::fs::write(&cp, serde_json::to_vec(&v)?).await?;
                    return Ok(Some(v));
                }
                401 | 403 | 404 => {
                    let body = resp.text().await.unwrap_or_default();
                    if status == 401 && body.contains("API key") && !body.contains("180 days") {
                        bail!("Coingecko rejected the API key or this endpoint needs a paid plan ({path}): {}", trim(&body));
                    }
                    // History beyond the plan's window, or an unknown pool: cache the miss.
                    tokio::fs::write(&cp, b"null").await?;
                    return Ok(None);
                }
                429 | 500..=599 if attempt < 5 => {
                    attempt += 1;
                    tokio::time::sleep(Duration::from_secs(5 * attempt)).await;
                }
                _ => {
                    let body = resp.text().await.unwrap_or_default();
                    bail!("Coingecko {status} on {path}: {}", trim(&body));
                }
            }
        }
    }

    /// Pools on Solana created between `age_hours_min` and `age_hours_max` ago, dead or alive.
    /// Needs the Analyst plan (megafilter). No volume or liquidity filter is applied on purpose:
    /// filtering on today's activity would re-introduce survivorship bias.
    pub async fn cohort(&self, age_hours_min: u32, age_hours_max: u32, max_pools: usize) -> Result<Vec<PoolMeta>> {
        if self.plan != Plan::Pro {
            bail!(
                "Building a cohort of past pools needs Coingecko's megafilter (Analyst plan). \
                 Set COINGECKO_PRO_API_KEY, or run `study --pools` with a file of pool addresses."
            );
        }
        let mut out = Vec::new();
        let mut page = 1;
        while out.len() < max_pools {
            let path = format!(
                "/pools/megafilter?networks=solana&sort=pool_created_at_desc&include=base_token,dex\
                 &pool_created_hour_min={age_hours_min}&pool_created_hour_max={age_hours_max}&page={page}"
            );
            let Some(v) = self.get(&path).await? else { break };
            let pools = parse_pools(&v);
            if pools.is_empty() {
                break;
            }
            out.extend(pools);
            page += 1;
        }
        out.truncate(max_pools);
        Ok(out)
    }

    pub async fn pool(&self, address: &str) -> Result<Option<PoolMeta>> {
        let v = self.get(&format!("/networks/solana/pools/{address}?include=base_token,dex")).await?;
        Ok(v.and_then(|v| {
            let d = v.get("data")?.clone();
            parse_pools(&serde_json::json!({ "data": [d] })).into_iter().next()
        }))
    }

    /// Top pool where the token is the base side (the API sorts by liquidity and volume by
    /// default; pools quoting the token, like MEME / SOL for SOL, are skipped).
    pub async fn top_pool_for_token(&self, mint: &str) -> Result<Option<PoolMeta>> {
        let v = self.get(&format!("/networks/solana/tokens/{mint}/pools?include=base_token,dex&page=1")).await?;
        Ok(v.map(|v| parse_pools(&v)).and_then(|p| p.into_iter().find(|p| p.base_token_address == mint)))
    }

    /// Full candle history of a pool in USD, oldest first, paging back with `before_timestamp`
    /// until the API has nothing older (or the plan's history window ends).
    pub async fn ohlcv(&self, pool: &str, timeframe: &str, until: Option<i64>) -> Result<Vec<Candle>> {
        let mut all: Vec<Candle> = Vec::new();
        let mut before = until;
        for _ in 0..200 {
            let mut path = format!("/networks/solana/pools/{pool}/ohlcv/{timeframe}?aggregate=1&limit=1000&currency=usd");
            if let Some(b) = before {
                path.push_str(&format!("&before_timestamp={b}"));
            }
            let Some(v) = self.get(&path).await? else { break };
            let list = v
                .pointer("/data/attributes/ohlcv_list")
                .and_then(|l| l.as_array())
                .ok_or_else(|| anyhow!("unexpected OHLCV response for {pool}"))?;
            let mut batch: Vec<Candle> = list
                .iter()
                .filter_map(|c| {
                    let a = c.as_array()?;
                    let mut k = [0.0; 6];
                    for (i, x) in a.iter().take(6).enumerate() {
                        k[i] = x.as_f64()?;
                    }
                    Some(k)
                })
                .collect();
            if batch.is_empty() {
                break;
            }
            let oldest = batch.iter().map(|c| c[0] as i64).min().unwrap();
            let n = batch.len();
            all.append(&mut batch);
            if n < 1000 {
                break;
            }
            before = Some(oldest - 1);
        }
        all.sort_by(|a, b| a[0].partial_cmp(&b[0]).unwrap());
        all.dedup_by(|a, b| a[0] == b[0]);
        Ok(all)
    }
}

fn parse_pools(v: &Value) -> Vec<PoolMeta> {
    let empty = vec![];
    let included = v.get("included").and_then(|i| i.as_array()).unwrap_or(&empty);
    let symbol_of = |id: &str| -> Option<String> {
        included
            .iter()
            .find(|i| i.get("id").and_then(|x| x.as_str()) == Some(id))
            .and_then(|i| i.pointer("/attributes/symbol").and_then(|s| s.as_str()).map(String::from))
    };
    v.get("data")
        .and_then(|d| d.as_array())
        .unwrap_or(&empty)
        .iter()
        .filter_map(|p| {
            let a = p.get("attributes")?;
            let base_id = p.pointer("/relationships/base_token/data/id").and_then(|x| x.as_str()).unwrap_or("");
            Some(PoolMeta {
                address: a.get("address")?.as_str()?.to_string(),
                name: a.get("name").and_then(|x| x.as_str()).unwrap_or("?").to_string(),
                dex: p.pointer("/relationships/dex/data/id").and_then(|x| x.as_str()).unwrap_or("?").to_string(),
                created_at: a.get("pool_created_at").and_then(|x| x.as_str()).unwrap_or("").to_string(),
                base_token_address: base_id.trim_start_matches("solana_").to_string(),
                base_token: symbol_of(base_id).unwrap_or_else(|| base_id.trim_start_matches("solana_").to_string()),
                reserve_usd_now: a.get("reserve_in_usd").and_then(|x| x.as_str()).and_then(|s| s.parse().ok()),
            })
        })
        .collect()
}

fn trim(s: &str) -> String {
    s.chars().take(300).collect()
}
