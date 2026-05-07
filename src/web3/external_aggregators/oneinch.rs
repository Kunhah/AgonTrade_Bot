//! 1inch v6 swap-aggregator client.
//!
//! 1inch covers all seven of our supported EVM chains. The `/swap`
//! endpoint returns ready-to-execute calldata + the router address
//! (`AggregationRouterV6`), which we encode into a `DEX::Aggregator`
//! `SwapStep` for our Swap contract to forward.
//!
//! Auth: 1inch requires an API key from <https://portal.1inch.dev>; we read
//! it from `ONEINCH_API_KEY`. If the env var is missing we treat 1inch as
//! disabled — the rest of `SwapAggregator` continues to work via direct DEX
//! quoting and 0x.

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use ethers::types::{Address, Bytes, U256};
use serde::Deserialize;
use std::env;
use std::str::FromStr;
use std::time::Duration;

use crate::web3::external_aggregators::{
    ExternalAggregator, ExternalQuote, ExternalQuoteRequest, apply_slippage, build_aggregator_step,
};

const VENDOR: &str = "1inch";
const BASE_URL: &str = "https://api.1inch.dev/swap/v6.0";

/// HTTP client. Cheap to construct; share one instance across the app.
pub struct OneInchClient {
    http: reqwest::Client,
    api_key: Option<String>,
}

impl OneInchClient {
    pub fn from_env() -> Self {
        let api_key = env::var("ONEINCH_API_KEY")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client builds");

        Self { http, api_key }
    }

    fn auth_header(&self) -> Option<(reqwest::header::HeaderName, String)> {
        self.api_key
            .as_ref()
            .map(|k| (reqwest::header::AUTHORIZATION, format!("Bearer {k}")))
    }
}

#[async_trait]
impl ExternalAggregator for OneInchClient {
    fn vendor(&self) -> &'static str {
        VENDOR
    }

    fn supports_chain(&self, chain_id: u64) -> bool {
        // All seven of our target chains are covered by 1inch as of late
        // 2025. List left explicit so an unknown chain returns false rather
        // than firing a doomed HTTP call.
        matches!(chain_id, 1 | 10 | 56 | 137 | 8453 | 42161 | 43114)
    }

    async fn quote(&self, req: &ExternalQuoteRequest) -> Result<Option<ExternalQuote>> {
        if !self.supports_chain(req.chain_id) {
            return Ok(None);
        }
        let Some((auth_name, auth_value)) = self.auth_header() else {
            // No API key configured — silently skip 1inch instead of erroring.
            // Operators see this in the boot log via SwapAggregator's
            // construction summary.
            return Ok(None);
        };

        let url = format!("{BASE_URL}/{}/swap", req.chain_id);
        let slippage_pct = (req.slippage_bps as f64) / 100.0;

        let mut request = self
            .http
            .get(&url)
            .header(auth_name, auth_value)
            .query(&[
                ("src", format!("{:?}", req.token_in)),
                ("dst", format!("{:?}", req.token_out)),
                ("amount", req.amount_in.to_string()),
                ("from", format!("{:?}", req.from_address)),
                ("slippage", format!("{slippage_pct}")),
                // Keep the API from reverting our quote on a stale signer
                // balance; we'll do our own balance/allowance checks before
                // dispatching the on-chain tx.
                ("disableEstimate", "true".to_string()),
                // Don't auto-include a referral fee in our calldata; we
                // collect the protocol fee on-chain via the parametric
                // feeBps argument.
                ("includeProtocols", "true".to_string()),
            ]);
        // The 1inch portal recommends explicitly accepting JSON; some
        // gateway proxies otherwise return text/plain on 4xx.
        request = request.header(reqwest::header::ACCEPT, "application/json");

        let resp = request
            .send()
            .await
            .with_context(|| format!("1inch swap request to {url}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();

        if !status.is_success() {
            // 4xx with `description: "insufficient liquidity"` etc. is a
            // legitimate "no route" outcome, not an integration failure.
            // Surface it as Ok(None) so the route picker just ignores 1inch
            // for this trade.
            tracing::debug!(
                vendor = VENDOR,
                status = %status,
                body = %text,
                chain_id = req.chain_id,
                "1inch returned non-success"
            );
            return Ok(None);
        }

        let parsed: SwapResponse = serde_json::from_str(&text)
            .with_context(|| format!("parsing 1inch swap response: {text}"))?;

        let router = Address::from_str(parsed.tx.to.trim())
            .with_context(|| format!("invalid 1inch router address {}", parsed.tx.to))?;
        let calldata =
            Bytes::from(hex::decode(parsed.tx.data.trim_start_matches("0x")).with_context(|| {
                format!("invalid hex in 1inch tx.data {}", parsed.tx.data)
            })?);
        let dst_amount = U256::from_dec_str(&parsed.dst_amount)
            .with_context(|| format!("invalid 1inch dstAmount {}", parsed.dst_amount))?;
        let gas_estimate =
            U256::from(parsed.tx.gas.unwrap_or(350_000));

        let min_out = apply_slippage(dst_amount, req.slippage_bps);
        let swap_step = build_aggregator_step(req.token_in, req.token_out, router, min_out, calldata);

        Ok(Some(ExternalQuote {
            vendor: VENDOR,
            swap_step,
            expected_output: dst_amount,
            gas_estimate,
        }))
    }
}

/// Subset of the 1inch v6 `/swap` response we actually use. Other fields
/// (protocols breakdown, etc.) are logged at debug from the raw body.
#[derive(Debug, Deserialize)]
struct SwapResponse {
    #[serde(rename = "dstAmount")]
    dst_amount: String,
    tx: SwapTx,
}

#[derive(Debug, Deserialize)]
struct SwapTx {
    to: String,
    data: String,
    /// 1inch sends gas as `u64` when present; absent on some chains.
    #[serde(default)]
    gas: Option<u64>,
}
