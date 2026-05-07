//! Solana `Chain` implementation.
//!
//! Today this implements `quote()` against Jupiter v6 and read-only
//! `balance()` against the Solana JSON-RPC. `execute()` is a deliberate
//! `unimplemented` stub — full execution flows through the
//! `epochal_swap` Anchor program (see
//! `EpochalQuant_Frontend/solana_program/`), which CPIs Jupiter and
//! collects our protocol fee on-chain. Wiring the Anchor instruction
//! encoder is follow-up work; until then, the API layer can serve quote
//! responses and surface a clear "execute not yet supported" error.
//!
//! Intentionally avoids pulling in `solana-sdk` / `solana-client`:
//!   * Both crates have a heavy dep tree that has historically clashed
//!     with `ethers` on `curve25519-dalek` and `serde` versions in this
//!     repo. We can revisit when the Anchor integration lands.
//!   * For quote + balance we only need string-shaped addresses and JSON
//!     responses, which `reqwest` handles fine.

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde::Deserialize;
use std::env;
use std::time::Duration;

use crate::web3::chains::{
    Chain, ChainKind, ExecuteRequest, Quote, QuoteRequest, QuoteStep, Receipt,
};

const JUPITER_QUOTE_URL: &str = "https://quote-api.jup.ag/v6/quote";

pub struct SolanaChain {
    name: String,
    rpc_url: String,
    http: reqwest::Client,
    /// Pre-resolved Anchor program id (`epochal_swap`). Used when the
    /// future execute() path lands.
    #[allow(dead_code)]
    program_id: String,
    /// Optional Jupiter-platform-fee-account PDA. Even when full execution
    /// flows through our Anchor program, surfacing the platform fee
    /// account in quotes (with the on-chain 2.55%-cap fee) gives the
    /// Anchor flow a sensible fallback.
    #[allow(dead_code)]
    platform_fee_account: Option<String>,
}

impl SolanaChain {
    pub fn from_env() -> Result<Self> {
        let rpc_url = env::var("SOLANA_RPC_HTTP")
            .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());
        let program_id = env::var("EPOCHAL_SWAP_PROGRAM_ID")
            .unwrap_or_else(|_| "EpochSWaP1111111111111111111111111111111111".to_string());
        let platform_fee_account = env::var("JUPITER_PLATFORM_FEE_ACCOUNT").ok();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .context("building reqwest client for SolanaChain")?;
        Ok(Self {
            name: "solana".to_string(),
            rpc_url,
            http,
            program_id,
            platform_fee_account,
        })
    }

    /// Solana JSON-RPC `getTokenAccountBalance` against the user's
    /// Associated Token Account. The Anchor program's vault token
    /// accounts have predictable derivations (see
    /// `solana_program/programs/epochal_swap/src/state.rs::seeds`); we
    /// query whichever account the caller hands us so this works for
    /// both wallet ATAs and program-owned vault accounts.
    async fn rpc_get_token_account_balance(&self, token_account: &str) -> Result<String> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [token_account]
        });
        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("Solana RPC POST to {}", self.rpc_url))?;
        let parsed: RpcResponse<TokenAccountBalanceValue> = resp.json().await?;
        if let Some(err) = parsed.error {
            return Err(anyhow!("Solana RPC error {}: {}", err.code, err.message));
        }
        let val = parsed
            .result
            .ok_or_else(|| anyhow!("Solana RPC missing result"))?;
        Ok(val.value.amount)
    }
}

#[async_trait]
impl Chain for SolanaChain {
    fn kind(&self) -> ChainKind {
        ChainKind::Solana
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn quote(&self, req: &QuoteRequest) -> Result<Quote> {
        // Jupiter v6 GET /quote — input/output mints by base58, amount in
        // base units, slippage in bps. We pass through the caller's
        // requested slippage; the platformFeeBps field is left empty here
        // because the platform fee is collected by our Anchor program from
        // the realized output, not by Jupiter itself.
        let resp = self
            .http
            .get(JUPITER_QUOTE_URL)
            .header(reqwest::header::ACCEPT, "application/json")
            .query(&[
                ("inputMint", req.from_token.clone()),
                ("outputMint", req.to_token.clone()),
                ("amount", req.amount_in.clone()),
                ("slippageBps", req.slippage_bps.to_string()),
                // `swapMode=ExactIn` matches what we present in the API
                // layer; explicit so a future Jupiter default change
                // doesn't surprise us.
                ("swapMode", "ExactIn".to_string()),
            ])
            .send()
            .await
            .with_context(|| format!("Jupiter quote request to {JUPITER_QUOTE_URL}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "Jupiter quote returned {}: {}",
                status,
                text.chars().take(200).collect::<String>()
            ));
        }

        let parsed: JupiterQuoteResponse = serde_json::from_str(&text)
            .with_context(|| format!("parsing Jupiter quote response: {text}"))?;

        let route: Vec<QuoteStep> = parsed
            .route_plan
            .iter()
            .map(|leg| QuoteStep {
                dex: leg.swap_info.label.clone(),
                pool: leg.swap_info.amm_key.clone(),
                token_in: leg.swap_info.input_mint.clone(),
                token_out: leg.swap_info.output_mint.clone(),
                percentage: leg.percent.unwrap_or(100),
            })
            .collect();

        Ok(Quote {
            amount_out: parsed.out_amount.clone(),
            min_amount_out: parsed.other_amount_threshold.clone(),
            // The chain-agnostic Chain trait reserves fee_bps for the
            // resolved-tier value the API layer passes back through
            // ExecuteRequest; quote-time fee is 0.
            fee_bps: 0,
            fee_amount: "0".to_string(),
            price_impact: parsed
                .price_impact_pct
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0),
            route,
            // Round-trip the full Jupiter response so a future execute()
            // implementation can pull `routePlan` and call Jupiter's
            // /swap-instructions endpoint without re-quoting.
            raw: serde_json::json!({
                "kind": "solana",
                "jupiter_quote": serde_json::from_str::<serde_json::Value>(&text).unwrap_or_default(),
            }),
        })
    }

    async fn execute(&self, _req: &ExecuteRequest) -> Result<Receipt> {
        // Real execution rides on the `epochal_swap` Anchor program at
        // EpochalQuant_Frontend/solana_program/. The flow is:
        //   1. POST Jupiter /swap-instructions with the original quote.
        //   2. Extract `swapInstruction` (program id + accounts + data).
        //   3. Build our `swap_via_jupiter(amount_in, min_amount_out,
        //      fee_bps, jupiter_swap_data)` instruction with the Jupiter
        //      accounts as `remaining_accounts`.
        //   4. Sign with the bot operator's ed25519 keypair and submit.
        //
        // Step (3) requires the Anchor instruction encoder; pulling in
        // `anchor-client` or computing the 8-byte global discriminator
        // ourselves is a follow-up. For now, surface a clear error so
        // the API layer can downgrade to "Solana quote only" mode.
        Err(anyhow!(
            "Solana execute() not yet wired to epochal_swap Anchor program; deploy the program from EpochalQuant_Frontend/solana_program/ and integrate the instruction encoder"
        ))
    }

    async fn balance(&self, token: &str, _owner: &str) -> Result<String> {
        // For Solana the API caller already resolves (mint, owner) to the
        // associated token account address. Our `Chain::balance` signature
        // takes the token account directly, matching how we call the EVM
        // path with addresses.
        self.rpc_get_token_account_balance(token).await
    }

    async fn allowance(&self, _token: &str, _owner: &str) -> Result<String> {
        // Solana has no allowance model; SPL token approvals are per-account
        // and the bot's Anchor program reads from program-owned accounts
        // anyway. Surface u64::MAX so callers don't gate execution on
        // allowance.
        Ok(u64::MAX.to_string())
    }
}

/* ----------------------- Jupiter response types ----------------------- */

#[derive(Debug, Deserialize)]
struct JupiterQuoteResponse {
    #[serde(rename = "outAmount")]
    out_amount: String,
    #[serde(rename = "otherAmountThreshold")]
    other_amount_threshold: String,
    #[serde(rename = "priceImpactPct")]
    price_impact_pct: Option<String>,
    #[serde(rename = "routePlan", default)]
    route_plan: Vec<JupiterRouteLeg>,
}

#[derive(Debug, Deserialize)]
struct JupiterRouteLeg {
    #[serde(rename = "swapInfo")]
    swap_info: JupiterSwapInfo,
    /// Percentage of the input traversing this leg (Jupiter splits across
    /// pools when it's better economics).
    percent: Option<u8>,
}

#[derive(Debug, Deserialize)]
struct JupiterSwapInfo {
    label: String,
    #[serde(rename = "ammKey")]
    amm_key: String,
    #[serde(rename = "inputMint")]
    input_mint: String,
    #[serde(rename = "outputMint")]
    output_mint: String,
}

/* --------------------------- RPC envelope --------------------------- */

#[derive(Debug, Deserialize)]
struct RpcResponse<T> {
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Debug, Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

#[derive(Debug, Deserialize)]
struct TokenAccountBalanceValue {
    value: TokenAmount,
}

#[derive(Debug, Deserialize)]
struct TokenAmount {
    /// Raw base-unit balance string. Jupiter / Solana quote endpoints take
    /// the same string-shaped representation, so we round-trip without
    /// converting to u64 here (which would lose precision for very large
    /// balances).
    amount: String,
}
