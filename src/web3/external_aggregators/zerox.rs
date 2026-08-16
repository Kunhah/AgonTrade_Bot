//! 0x AllowanceHolder swap client (v2 API).
//!
//! 0x is the secondary aggregator, queried in parallel with 1inch. The v2
//! API uses one shared host (`api.0x.org`) and selects the chain via a
//! `0x-chain-id` header — the per-chain subdomains used by v1 are gone.
//!
//! We use the `/swap/allowance-holder/quote` endpoint, which returns a
//! `transaction.to` (the AllowanceHolder router that pulls tokens via
//! `transferFrom` after we approve it) and ready-to-execute `data`. That
//! shape maps cleanly onto our `DEX::Aggregator` step.

use anyhow::{Context, Result};
use async_trait::async_trait;
use ethers::types::{Address, Bytes, U256};
use serde::Deserialize;
use std::env;
use std::str::FromStr;
use std::time::Duration;

use crate::web3::external_aggregators::{
    ExternalAggregator, ExternalQuote, ExternalQuoteRequest, apply_slippage, build_aggregator_step,
};

const VENDOR: &str = "0x";
const BASE_URL: &str = "https://api.0x.org";

pub struct ZeroXClient {
    http: reqwest::Client,
    api_key: Option<String>,
}

impl ZeroXClient {
    pub fn from_env() -> Self {
        let api_key = env::var("ZEROX_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client builds");
        Self { http, api_key }
    }
}

#[async_trait]
impl ExternalAggregator for ZeroXClient {
    fn vendor(&self) -> &'static str {
        VENDOR
    }

    fn supports_chain(&self, chain_id: u64) -> bool {
        // 0x v2 covers our target chains except Avalanche (which they
        // dropped in mid-2024). Returning false here keeps us off a doomed
        // HTTP call.
        matches!(chain_id, 1 | 10 | 56 | 137 | 8453 | 42161)
    }

    async fn quote(&self, req: &ExternalQuoteRequest) -> Result<Option<ExternalQuote>> {
        if !self.supports_chain(req.chain_id) {
            return Ok(None);
        }
        let Some(api_key) = &self.api_key else {
            // No API key configured — 0x v2 requires one.
            return Ok(None);
        };

        let url = format!("{BASE_URL}/swap/allowance-holder/quote");

        let request = self
            .http
            .get(&url)
            .header("0x-api-key", api_key.clone())
            .header("0x-version", "v2")
            .header(reqwest::header::ACCEPT, "application/json")
            .query(&[
                ("chainId", req.chain_id.to_string()),
                ("sellToken", format!("{:?}", req.token_in)),
                ("buyToken", format!("{:?}", req.token_out)),
                ("sellAmount", req.amount_in.to_string()),
                ("taker", format!("{:?}", req.from_address)),
                ("slippageBps", req.slippage_bps.to_string()),
            ]);

        let resp = request
            .send()
            .await
            .with_context(|| format!("0x quote request to {url}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();

        if !status.is_success() {
            tracing::debug!(
                vendor = VENDOR,
                status = %status,
                body = %text,
                chain_id = req.chain_id,
                "0x returned non-success"
            );
            return Ok(None);
        }

        let parsed: QuoteResponse = serde_json::from_str(&text)
            .with_context(|| format!("parsing 0x quote response: {text}"))?;

        // 0x sometimes returns a successful body with `liquidityAvailable: false`
        // when no fillable route exists. Treat that as Ok(None).
        if !parsed.liquidity_available {
            return Ok(None);
        }

        let Some(tx) = parsed.transaction else {
            // Quote-only response without an executable tx; we need calldata.
            return Ok(None);
        };

        let router = Address::from_str(tx.to.trim())
            .with_context(|| format!("invalid 0x router address {}", tx.to))?;
        let calldata = Bytes::from(
            hex::decode(tx.data.trim_start_matches("0x"))
                .with_context(|| format!("invalid hex in 0x tx.data {}", tx.data))?,
        );
        let buy_amount = U256::from_dec_str(&parsed.buy_amount)
            .with_context(|| format!("invalid 0x buyAmount {}", parsed.buy_amount))?;

        let min_out = parsed
            .min_buy_amount
            .as_deref()
            .and_then(|s| U256::from_dec_str(s).ok())
            .unwrap_or_else(|| apply_slippage(buy_amount, req.slippage_bps));

        // 0x exposes gas via `transaction.gas` (decimal string).
        let gas_estimate = tx
            .gas
            .as_deref()
            .and_then(|s| U256::from_dec_str(s).ok())
            .unwrap_or_else(|| U256::from(350_000));

        let swap_step = build_aggregator_step(req.token_in, req.token_out, router, min_out, calldata);

        Ok(Some(ExternalQuote {
            vendor: VENDOR,
            swap_step,
            expected_output: buy_amount,
            gas_estimate,
        }))
    }
}

#[derive(Debug, Deserialize)]
struct QuoteResponse {
    #[serde(rename = "liquidityAvailable", default)]
    liquidity_available: bool,
    #[serde(rename = "buyAmount")]
    buy_amount: String,
    /// 0x v2 returns `minBuyAmount` reflecting the slippage we asked for; if
    /// it's missing for some reason we recompute it ourselves.
    #[serde(rename = "minBuyAmount", default)]
    min_buy_amount: Option<String>,
    transaction: Option<QuoteTransaction>,
}

#[derive(Debug, Deserialize)]
struct QuoteTransaction {
    to: String,
    data: String,
    #[serde(default)]
    gas: Option<String>,
}
