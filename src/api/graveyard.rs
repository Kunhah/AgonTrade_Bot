//! Graveyard Test endpoints (read-only, public). See src/graveyard and docs/GRAVEYARD_TEST.md.
//!
//! * `GET /api/graveyard/report`           the latest cohort report written by `graveyard study`
//! * `GET /api/graveyard/token/{mint}`     rules + per-token gate for one Solana token
//! * `GET /api/graveyard/wallet/{owner}`   the same for every token a wallet holds
//!
//! Token and wallet checks call Coingecko (rate-limited by plan), so answers are cached for
//! ten minutes and at most two checks run at once; extra requests get 429.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use axum::{
    extract::Path,
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use once_cell::sync::Lazy;
use serde_json::{json, Value};
use tokio::sync::Semaphore;

use crate::graveyard::{self, coingecko::Client, wallet};

const CACHE_TTL: Duration = Duration::from_secs(600);

static CLIENT: Lazy<Option<Client>> = Lazy::new(|| match Client::from_env(graveyard::cache_dir()) {
    Ok(c) => Some(c),
    Err(e) => {
        tracing::error!("graveyard: Coingecko client unavailable: {e:#}");
        None
    }
});
static SLOTS: Lazy<Semaphore> = Lazy::new(|| Semaphore::new(2));
static CACHE: Lazy<Mutex<HashMap<String, (Instant, Value)>>> = Lazy::new(|| Mutex::new(HashMap::new()));

type ApiError = (StatusCode, Json<Value>);

fn err(status: StatusCode, msg: impl Into<String>) -> ApiError {
    (status, Json(json!({ "error": msg.into() })))
}

pub async fn get_report() -> Response {
    match tokio::fs::read(graveyard::report_path()).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, "application/json")], bytes).into_response(),
        Err(_) => err(StatusCode::NOT_FOUND, "No Graveyard Test report yet").into_response(),
    }
}

pub async fn get_token(Path(mint): Path<String>) -> Result<Json<Value>, ApiError> {
    if !wallet::is_pubkey(&mint) {
        return Err(err(StatusCode::BAD_REQUEST, "Not a Solana address"));
    }
    cached(format!("token:{mint}"), async move {
        let client = CLIENT.as_ref().ok_or_else(|| anyhow::anyhow!("Coingecko client unavailable"))?;
        let t = wallet::check_token(client, &mint, 0.0, &graveyard::default_config()).await?;
        Ok(serde_json::to_value(t)?)
    })
    .await
}

pub async fn get_wallet(Path(owner): Path<String>) -> Result<Json<Value>, ApiError> {
    if !wallet::is_pubkey(&owner) {
        return Err(err(StatusCode::BAD_REQUEST, "Not a Solana address"));
    }
    cached(format!("wallet:{owner}"), async move {
        let client = CLIENT.as_ref().ok_or_else(|| anyhow::anyhow!("Coingecko client unavailable"))?;
        let rep = wallet::check_wallet(client, &graveyard::rpc_url(), &owner, &graveyard::default_config()).await?;
        Ok(serde_json::to_value(rep)?)
    })
    .await
}

async fn cached<F>(key: String, work: F) -> Result<Json<Value>, ApiError>
where
    F: std::future::Future<Output = anyhow::Result<Value>>,
{
    if let Some((at, hit)) = CACHE.lock().ok().and_then(|c| c.get(&key).cloned()) {
        if at.elapsed() < CACHE_TTL {
            return Ok(Json(hit));
        }
    }
    let _slot = SLOTS
        .try_acquire()
        .map_err(|_| err(StatusCode::TOO_MANY_REQUESTS, "Busy checking other wallets, try again in a minute"))?;
    match work.await {
        Ok(v) => {
            if let Ok(mut c) = CACHE.lock() {
                c.retain(|_, (at, _)| at.elapsed() < CACHE_TTL);
                if c.len() < 500 {
                    c.insert(key, (Instant::now(), v.clone()));
                }
            }
            Ok(Json(v))
        }
        Err(e) => {
            tracing::warn!("graveyard check failed: {e:#}");
            Err(err(StatusCode::BAD_GATEWAY, "Could not fetch the data for this check"))
        }
    }
}

/// Run the cohort study on a list of pools and write the report (local demo
/// only: registered by `graveyard serve`, not by the bot's public API, since
/// one run makes many Coingecko calls). Body: `{"pools": "addr\naddr..."}`;
/// empty uses `GRAVEYARD_POOLS` or config/graveyard_test_pools.txt. One run
/// at a time; returns the new report.
pub async fn run_study(body: Option<Json<Value>>) -> Result<Json<Value>, ApiError> {
    static RUNNING: Lazy<tokio::sync::Mutex<()>> = Lazy::new(|| tokio::sync::Mutex::new(()));
    let _guard = RUNNING
        .try_lock()
        .map_err(|_| err(StatusCode::TOO_MANY_REQUESTS, "A study is already running, wait for it to finish"))?;
    let text = body
        .as_ref()
        .and_then(|b| b.get("pools"))
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let addrs: Vec<String> = text
        .split(|c: char| c.is_whitespace() || c == ',')
        .map(str::trim)
        .filter(|a| !a.is_empty())
        .map(String::from)
        .collect();
    if let Some(bad) = addrs.iter().find(|a| !wallet::is_pubkey(a)) {
        return Err(err(StatusCode::BAD_REQUEST, format!("Not a Solana pool address: {bad}")));
    }
    if addrs.len() > 60 {
        return Err(err(StatusCode::BAD_REQUEST, "At most 60 pools per run"));
    }
    let list = if addrs.is_empty() {
        std::path::PathBuf::from(
            graveyard::env_nonempty("GRAVEYARD_POOLS").unwrap_or_else(|| "config/graveyard_test_pools.txt".into()),
        )
    } else {
        let path = graveyard::cache_dir().join("study-pools.txt");
        std::fs::create_dir_all(graveyard::cache_dir()).ok();
        std::fs::write(&path, addrs.join("\n"))
            .map_err(|e| err(StatusCode::INTERNAL_SERVER_ERROR, format!("could not save the pool list: {e}")))?;
        path
    };
    let client = CLIENT.as_ref().ok_or_else(|| err(StatusCode::SERVICE_UNAVAILABLE, "Coingecko client unavailable"))?;
    let cfg = graveyard::default_config();
    let run = async {
        let metas = graveyard::read_pools(client, &list).await?;
        let data = graveyard::study::load(client, metas, &cfg).await?;
        let rep = graveyard::study::analyze(&data, &cfg, graveyard::source_label(client));
        graveyard::write_json(&graveyard::report_path(), &rep)?;
        anyhow::Ok(serde_json::to_value(&rep)?)
    };
    match run.await {
        Ok(v) => Ok(Json(v)),
        Err(e) => {
            tracing::warn!("graveyard study failed: {e:#}");
            Err(err(StatusCode::BAD_GATEWAY, format!("The study could not run: {e}")))
        }
    }
}
