//! Cross-chain abstraction.
//!
//! `Chain` is the trait every supported network implements (EVM today,
//! Solana in PR3). It hides chain-specific signer/RPC/contract details
//! behind a uniform `quote` / `execute` / `balance` / `allowance` surface so
//! the API layer (`api/evm_swaps.rs`, `api/solana_swaps.rs`) and the broker
//! factory don't need to know whether a request lands on Polygon or Solana.
//!
//! The registry reads `REFERRAL_ALLOWED_CHAINS` at startup and instantiates
//! one `Chain` per allowed name, keyed by its lowercase chain name. Adding a
//! new EVM chain is config-only; adding a non-EVM family is a new `Chain`
//! impl plus a registry branch.

pub mod evm;
pub mod jito;
pub mod signer;
pub mod solana;

pub use evm::EvmChain;
pub use jito::JitoSubmitter;
pub use signer::{EvmSigner, Signer, SolanaSigner};
pub use solana::SolanaChain;

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use std::collections::HashMap;
use std::env;
use std::sync::Arc;
use tokio::sync::OnceCell;

/// Chain identifier. EVM chains carry their numeric chain id; Solana is a
/// single-variant tag because we only target mainnet-beta in this repo.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ChainKind {
    Evm(u64),
    Solana,
}

impl ChainKind {
    pub fn is_evm(&self) -> bool {
        matches!(self, ChainKind::Evm(_))
    }
}

/// Quote request: chain-agnostic so the API layer can speak the same shape
/// regardless of EVM vs Solana. Addresses are passed as strings so callers
/// don't need to know the chain's native address type at the boundary.
#[derive(Debug, Clone)]
pub struct QuoteRequest {
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub slippage_bps: u16,
    pub user_address: String,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Quote {
    pub amount_out: String,
    pub min_amount_out: String,
    pub fee_bps: u16,
    pub fee_amount: String,
    pub price_impact: f64,
    pub route: Vec<QuoteStep>,
    /// Opaque payload that the same chain impl needs to execute the quote
    /// (e.g. encoded swap-step calldata for EVM, Jupiter `swapResponse` for
    /// Solana). Callers should round-trip this through `ExecuteRequest.raw`
    /// without inspecting it.
    pub raw: serde_json::Value,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct QuoteStep {
    pub dex: String,
    pub pool: String,
    pub token_in: String,
    pub token_out: String,
    pub percentage: u8,
}

#[derive(Debug, Clone)]
pub struct ExecuteRequest {
    pub from_token: String,
    pub to_token: String,
    pub amount_in: String,
    pub min_amount_out: String,
    pub user_address: String,
    /// Per-user volume fee in basis points (charged on trade notional),
    /// resolved off-chain via `api::billing_tiers::volume_fee_bps_for_tier`.
    /// The chain impl passes this along to its on-chain contract / aggregator
    /// program.
    pub fee_bps: u16,
    /// Opaque payload from `Quote.raw`.
    pub raw: serde_json::Value,
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct Receipt {
    pub tx_hash: String,
    pub amount_in: String,
    pub amount_out: String,
    pub gas_used: String,
    pub fee_charged: String,
    pub status: ReceiptStatus,
}

/// Wallet-ready unsigned transaction parameters. Returned by
/// `Chain::build_unsigned_tx` for use cases where the user (not the
/// server) signs and broadcasts via their own wallet. All values are
/// strings in the shape EIP-1193 wallets expect: `to`/`data` as
/// 0x-hex, `value`/`gas_limit` as decimal (no prefix) so the API layer
/// can format them however the client needs.
#[derive(Debug, Clone, serde::Serialize)]
pub struct UnsignedTx {
    pub to: String,
    pub data: String,
    pub value: String,
    pub gas_limit: String,
    pub chain_id: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum ReceiptStatus {
    Pending,
    Confirmed,
    Failed,
}

#[async_trait]
pub trait Chain: Send + Sync {
    fn kind(&self) -> ChainKind;

    /// Lowercase canonical name (e.g. "polygon", "solana"). Stable across
    /// restarts because it's also the registry key.
    fn name(&self) -> &str;

    /// Get a swap quote. Implementations should populate `Quote.raw` with
    /// whatever they need to execute the same trade.
    async fn quote(&self, req: &QuoteRequest) -> Result<Quote>;

    /// Execute a previously-issued quote. The `raw` field round-trips back
    /// through `ExecuteRequest.raw`.
    async fn execute(&self, req: &ExecuteRequest) -> Result<Receipt>;

    /// Token balance for `owner`, in base units (string for chain-agnostic
    /// transport).
    async fn balance(&self, token: &str, owner: &str) -> Result<String>;

    /// Token allowance to the chain's swap router. Returns `u128::MAX` for
    /// chains without an allowance model (Solana).
    async fn allowance(&self, token: &str, owner: &str) -> Result<String>;

    /// Encode the same swap that `execute` would run, but return the
    /// wallet-ready unsigned tx params instead of submitting. Lets a
    /// browser wallet sign and broadcast the trade itself (fully
    /// non-custodial path). Solana doesn't expose this because the
    /// Solana path already builds unsigned transactions through
    /// `api/solana_user_actions.rs`; the default impl errors so the
    /// API layer can return a meaningful 4xx.
    async fn build_unsigned_tx(&self, _req: &ExecuteRequest) -> Result<UnsignedTx> {
        Err(anyhow!("build_unsigned_tx not supported on this chain"))
    }

    /// Look up the on-chain status of a wallet-broadcast tx and return
    /// a receipt. Used when the client signed + broadcast via its own
    /// wallet (e.g. MetaMask via `eth_sendTransaction`) and just needs
    /// the bot to record + confirm the trade. Default impl errors for
    /// chains that don't have a meaningful "look up someone else's tx"
    /// step.
    async fn track_broadcast(&self, _tx_hash: &str, _amount_in: &str) -> Result<Receipt> {
        Err(anyhow!("track_broadcast not supported on this chain"))
    }

    /// Build an ERC-20 `approve(spender, amount)` transaction the user's
    /// wallet can sign. `spender` is the chain's swap router contract;
    /// `amount` is a decimal string (use "max" for `U256::MAX`). Solana
    /// has no allowance model — that path is gated to EVM only.
    async fn build_approve_tx(&self, _token: &str, _amount: &str) -> Result<UnsignedTx> {
        Err(anyhow!("build_approve_tx not supported on this chain"))
    }
}

/// Registry of every active chain, built from environment variables.
///
/// Reads `REFERRAL_ALLOWED_CHAINS` (comma-separated, lowercase) at startup
/// and constructs each `Chain`. Names that fail to construct (missing env,
/// bad address, ...) are logged and skipped so a single misconfigured chain
/// doesn't block the others.
pub struct ChainRegistry {
    chains: HashMap<String, Arc<dyn Chain>>,
}

impl ChainRegistry {
    pub async fn from_env() -> Result<Self> {
        let allowed = env::var("REFERRAL_ALLOWED_CHAINS")
            .unwrap_or_else(|_| "polygon".to_string());

        let mut chains: HashMap<String, Arc<dyn Chain>> = HashMap::new();

        for raw in allowed.split(',') {
            let name = raw.trim().to_ascii_lowercase();
            if name.is_empty() {
                continue;
            }
            match Self::build_chain(&name).await {
                Ok(chain) => {
                    chains.insert(name.clone(), chain);
                }
                Err(e) => {
                    tracing::warn!(
                        chain = %name,
                        error = %e,
                        "skipping chain in registry due to construction error"
                    );
                }
            }
        }

        if chains.is_empty() {
            return Err(anyhow!(
                "ChainRegistry built no chains; check REFERRAL_ALLOWED_CHAINS and per-chain env vars"
            ));
        }

        Ok(Self { chains })
    }

    /// Construct a single chain by name.
    async fn build_chain(name: &str) -> Result<Arc<dyn Chain>> {
        match name {
            "solana" => {
                let chain = SolanaChain::from_env()
                    .context("failed to build SolanaChain")?;
                Ok(Arc::new(chain))
            }
            // Anything else is treated as an EVM chain name; EvmChain reads
            // its config from the same `REFERRAL_*__<NAME>` env vars the
            // legacy `chain_config` module already documents.
            evm_name => {
                let chain = EvmChain::from_env(evm_name)
                    .await
                    .with_context(|| format!("failed to build EvmChain '{evm_name}'"))?;
                Ok(Arc::new(chain))
            }
        }
    }

    pub fn get(&self, name: &str) -> Option<Arc<dyn Chain>> {
        self.chains.get(&name.to_ascii_lowercase()).cloned()
    }

    pub fn names(&self) -> Vec<String> {
        let mut v: Vec<String> = self.chains.keys().cloned().collect();
        v.sort();
        v
    }

    /// Process-wide singleton, lazily built on first access. Safe to call
    /// from async contexts; subsequent calls return the same `Arc`. The
    /// async-init pattern (rather than `once_cell`) is required because
    /// `ChainRegistry::from_env` does network IO during EVM RPC discovery.
    pub async fn global() -> Result<Arc<ChainRegistry>> {
        static REGISTRY: OnceCell<Arc<ChainRegistry>> = OnceCell::const_new();
        REGISTRY
            .get_or_try_init(|| async {
                let r = ChainRegistry::from_env().await?;
                Ok::<_, anyhow::Error>(Arc::new(r))
            })
            .await
            .cloned()
    }
}
