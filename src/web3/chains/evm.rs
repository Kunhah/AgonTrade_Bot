//! EVM `Chain` implementation.
//!
//! Wraps the existing `SwapContract` + `SwapAggregator` so the cross-chain
//! API doesn't have to know about ethers-rs. Construction is env-driven via
//! `ChainOnChainConfig::load`, which reads the `REFERRAL_*__<CHAIN>` and
//! `ALLOWANCE_*__<CHAIN>` variables already documented in the bot's `.env`.
//!
//! Internal flow:
//!   * `quote()` calls `SwapAggregator::find_optimal_route` to pick the best
//!     route across our direct-DEX + bridge-token candidates (PR2-C will
//!     fold 1inch / 0x in alongside).
//!   * `execute()` reconstructs the swap from the encoded route in
//!     `Quote.raw` and calls `SwapContract::single_swap` with the per-user
//!     `fee_bps`.

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use ethers::types::{Address, U256};
use rust_decimal::{Decimal, prelude::FromStr as _};
use std::str::FromStr;
use std::sync::Arc;

use crate::web3::chain_config::ChainOnChainConfig;
use crate::web3::chains::{
    Chain, ChainKind, ExecuteRequest, Quote, QuoteRequest, QuoteStep, Receipt, ReceiptStatus,
    UnsignedTx,
};
use crate::web3::chains::signer::EvmSigner;
use crate::web3::types::{Swap, SwapStep};
use crate::web3::{SwapAggregator, SwapContract};

/// EVM chain implementation. One instance per chain (Polygon, Ethereum, ...).
pub struct EvmChain {
    name: String,
    chain_id: u64,
    signer: EvmSigner,
    swap_contract: Arc<SwapContract>,
    aggregator: SwapAggregator,
    /// Config kept around so we can resolve token addresses (USDT, USDC, ...)
    /// when callers pass symbols rather than hex addresses.
    config: ChainOnChainConfig,
}

impl EvmChain {
    /// Build from env. Reads `REFERRAL_CHAIN_ID__<NAME>`, `REFERRAL_RPC_HTTP__<NAME>`,
    /// `REFERRAL_OWNER_PRIVATE_KEY__<NAME>`, `ALLOWANCE_SPENDER_ADDRESS__<NAME>`,
    /// `ALLOWANCE_TOKENS__<NAME>` and the optional `REFERRAL_PRIVATE_RPC_HTTP__<NAME>` /
    /// `ONCHAIN_*__<NAME>` overrides.
    pub async fn from_env(name: &str) -> Result<Self> {
        let config = ChainOnChainConfig::load(name)
            .with_context(|| format!("loading chain config for {name}"))?;
        let chain_id = config.config.chain_id;
        let signer = EvmSigner::from_private_key(&config.owner_private_key, chain_id)
            .with_context(|| format!("constructing EvmSigner for {name}"))?;
        let swap_contract = Arc::new(
            SwapContract::new(config.config.clone(), &config.owner_private_key)
                .await
                .with_context(|| format!("constructing SwapContract for {name}"))?,
        );
        let rpc_endpoint = config
            .config
            .private_rpc_url
            .clone()
            .unwrap_or_else(|| config.config.rpc_url.clone());
        let aggregator = SwapAggregator::new(false, chain_id, rpc_endpoint);

        Ok(Self {
            name: name.to_ascii_lowercase(),
            chain_id,
            signer,
            swap_contract,
            aggregator,
            config,
        })
    }

    /// Resolve a "0x..." or symbol string to an `Address`. Symbols are
    /// matched case-insensitively against the chain's `ALLOWANCE_TOKENS`
    /// table; bare hex strings are parsed directly.
    fn resolve_token(&self, raw: &str) -> Result<Address> {
        let trimmed = raw.trim();
        if let Some(stripped) = trimmed.strip_prefix("0x").or(Some(trimmed)) {
            if stripped.len() == 40 && stripped.chars().all(|c| c.is_ascii_hexdigit()) {
                return Address::from_str(trimmed).map_err(|e| anyhow!("invalid token address {trimmed}: {e}"));
            }
        }
        let map = self.config.token_map();
        let token = map
            .get(&trimmed.to_ascii_uppercase())
            .ok_or_else(|| anyhow!("token {trimmed} not configured on {}", self.name))?;
        Address::from_str(token.address.trim())
            .map_err(|e| anyhow!("invalid configured address for {}: {}", token.symbol, e))
    }

    fn parse_amount(raw: &str) -> Result<U256> {
        U256::from_dec_str(raw.trim()).map_err(|e| anyhow!("invalid amount {raw}: {e}"))
    }

    fn parse_address(raw: &str) -> Result<Address> {
        Address::from_str(raw.trim()).map_err(|e| anyhow!("invalid address {raw}: {e}"))
    }
}

#[async_trait]
impl Chain for EvmChain {
    fn kind(&self) -> ChainKind {
        ChainKind::Evm(self.chain_id)
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn quote(&self, req: &QuoteRequest) -> Result<Quote> {
        let token_in = self.resolve_token(&req.from_token)?;
        let token_out = self.resolve_token(&req.to_token)?;
        let amount_in = Self::parse_amount(&req.amount_in)?;
        let max_slippage = Decimal::from_str(&format!("0.{:04}", req.slippage_bps))
            .unwrap_or_else(|_| Decimal::new(req.slippage_bps as i64, 4));

        let route = self
            .aggregator
            .find_optimal_route(token_in, token_out, amount_in, max_slippage)
            .await?;

        let steps_for_raw: Vec<serde_json::Value> = route
            .steps
            .iter()
            .map(|s| {
                serde_json::json!({
                    "token_in": format!("{:?}", s.token_in),
                    "token_out": format!("{:?}", s.token_out),
                    "dex": format!("{:?}", s.dex),
                    "data_hex": format!("0x{}", hex::encode(&s.data)),
                })
            })
            .collect();

        let route_view: Vec<QuoteStep> = route
            .steps
            .iter()
            .map(|s| QuoteStep {
                dex: format!("{:?}", s.dex),
                pool: String::new(),
                token_in: format!("{:?}", s.token_in),
                token_out: format!("{:?}", s.token_out),
                percentage: 100,
            })
            .collect();

        // The contract enforces its own minAmountOut via SwapStep.data, so
        // surface the same value here for consistency.
        let min_amount_out = route.expected_output;

        Ok(Quote {
            amount_out: route.expected_output.to_string(),
            min_amount_out: min_amount_out.to_string(),
            // The Chain trait keeps fee_bps neutral at quote time; the
            // caller resolves the user's tier and passes the resulting bps
            // back in `ExecuteRequest`. Returning 0 here means "we haven't
            // applied a fee to the displayed output".
            fee_bps: 0,
            fee_amount: "0".to_string(),
            price_impact: 0.0,
            route: route_view,
            raw: serde_json::json!({
                "kind": "evm",
                "chain_id": self.chain_id,
                "steps": steps_for_raw,
                "amount_in": amount_in.to_string(),
            }),
        })
    }

    async fn execute(&self, req: &ExecuteRequest) -> Result<Receipt> {
        let swap = self.swap_from_raw(req)?;

        let result = self
            .swap_contract
            .single_swap(swap, req.fee_bps)
            .await
            .with_context(|| format!("single_swap on {}", self.name))?;

        Ok(Receipt {
            tx_hash: result.transaction_hash,
            amount_in: result.amount_in.to_string(),
            amount_out: result.amount_out.to_string(),
            gas_used: result.gas_used.to_string(),
            // The on-chain fee is paid out of the contract's post-swap
            // balance, not deducted from amount_out, so we don't have a
            // reliable post-hoc figure here. Surface 0 and rely on the
            // contract's PerformanceFeeSettled event for accounting.
            fee_charged: "0".to_string(),
            status: if result.success { ReceiptStatus::Confirmed } else { ReceiptStatus::Failed },
        })
    }

    async fn balance(&self, token: &str, owner: &str) -> Result<String> {
        let token_addr = self.resolve_token(token)?;
        let owner_addr = Self::parse_address(owner)?;
        let bal = self.swap_contract.get_token_balance(token_addr, owner_addr).await?;
        Ok(bal.to_string())
    }

    async fn allowance(&self, token: &str, owner: &str) -> Result<String> {
        let token_addr = self.resolve_token(token)?;
        let owner_addr = Self::parse_address(owner)?;
        let allowance = self
            .swap_contract
            .check_allowance(token_addr, owner_addr)
            .await?;
        Ok(allowance.to_string())
    }

    async fn build_unsigned_tx(&self, req: &ExecuteRequest) -> Result<UnsignedTx> {
        let swap = self.swap_from_raw(req)?;
        let user = swap.sender;
        let (to, data, gas_limit) = self
            .swap_contract
            .encode_batch_swap_calldata(vec![swap], vec![req.fee_bps], user)
            .await
            .with_context(|| format!("encode_batch_swap_calldata on {}", self.name))?;

        Ok(UnsignedTx {
            to: format!("{to:?}"),
            data: format!("0x{}", hex::encode(&data)),
            value: "0".to_string(),
            gas_limit: gas_limit.to_string(),
            chain_id: self.chain_id,
        })
    }

    async fn build_approve_tx(&self, token: &str, amount: &str) -> Result<UnsignedTx> {
        use ethers::abi::{Token as AbiToken, encode};

        let token_addr = self.resolve_token(token)?;
        let spender = self.config.config.swap_contract_address;
        let amount_u256 = if amount.trim().eq_ignore_ascii_case("max") {
            U256::MAX
        } else {
            U256::from_dec_str(amount.trim())
                .map_err(|e| anyhow!("invalid approve amount {amount}: {e}"))?
        };

        // ERC-20 approve(address,uint256) selector is the first 4 bytes
        // of keccak256("approve(address,uint256)") — a fixed value, so
        // we hard-code it rather than re-hashing on every request.
        let selector: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];
        let encoded = encode(&[
            AbiToken::Address(spender),
            AbiToken::Uint(amount_u256),
        ]);
        let mut calldata = Vec::with_capacity(4 + encoded.len());
        calldata.extend_from_slice(&selector);
        calldata.extend_from_slice(&encoded);

        Ok(UnsignedTx {
            to: format!("{token_addr:?}"),
            data: format!("0x{}", hex::encode(&calldata)),
            value: "0".to_string(),
            // ERC-20 approve is bounded in practice; 80k is the standard
            // safe upper bound (USDT is the costliest at ~55k on mainnet).
            gas_limit: "80000".to_string(),
            chain_id: self.chain_id,
        })
    }

    async fn track_broadcast(&self, tx_hash: &str, amount_in: &str) -> Result<Receipt> {
        let trimmed = tx_hash.trim_start_matches("0x");
        let hash_bytes = hex::decode(trimmed)
            .with_context(|| format!("invalid tx hash hex {tx_hash}"))?;
        if hash_bytes.len() != 32 {
            return Err(anyhow!(
                "tx hash must be 32 bytes, got {} on {}",
                hash_bytes.len(),
                self.name
            ));
        }
        let mut h = [0u8; 32];
        h.copy_from_slice(&hash_bytes);
        let h256 = ethers::types::H256(h);

        // Wallet-broadcast trades land asynchronously; we surface the
        // current observed status rather than blocking until confirmed.
        // Callers that want the final receipt can re-poll later.
        let (status, gas_used) = match self.swap_contract.wait_for_tx(h256).await {
            Ok((true, gas)) => (ReceiptStatus::Confirmed, gas.to_string()),
            Ok((false, gas)) => (ReceiptStatus::Failed, gas.to_string()),
            Err(_) => (ReceiptStatus::Pending, "0".to_string()),
        };

        Ok(Receipt {
            tx_hash: format!("0x{}", hex::encode(h)),
            amount_in: amount_in.to_string(),
            // Wallet-signed flow: we don't observe the post-swap balance
            // delta here. Surface 0 and let the contract's
            // PerformanceFeeSettled event drive accounting downstream.
            amount_out: "0".to_string(),
            gas_used,
            fee_charged: "0".to_string(),
            status,
        })
    }
}

impl EvmChain {
    /// Reconstruct the `Swap` struct from a cached `Quote.raw` payload.
    /// Shared by `execute` (server-signed) and `build_unsigned_tx`
    /// (wallet-signed) so both paths agree on what's being routed.
    fn swap_from_raw(&self, req: &ExecuteRequest) -> Result<Swap> {
        let raw = &req.raw;
        if raw.get("kind").and_then(|v| v.as_str()) != Some("evm") {
            return Err(anyhow!(
                "ExecuteRequest.raw is not an EVM quote (got kind={:?})",
                raw.get("kind")
            ));
        }
        let raw_steps = raw
            .get("steps")
            .and_then(|v| v.as_array())
            .ok_or_else(|| anyhow!("ExecuteRequest.raw missing steps[]"))?;
        let amount_in = Self::parse_amount(&req.amount_in)?;
        let user = Self::parse_address(&req.user_address)?;

        let mut swap_steps: Vec<SwapStep> = Vec::with_capacity(raw_steps.len());
        for step in raw_steps {
            let token_in = step
                .get("token_in")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("step missing token_in"))?;
            let token_out = step
                .get("token_out")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("step missing token_out"))?;
            let dex_name = step
                .get("dex")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("step missing dex"))?;
            let data_hex = step
                .get("data_hex")
                .and_then(|v| v.as_str())
                .ok_or_else(|| anyhow!("step missing data_hex"))?;

            swap_steps.push(SwapStep {
                token_in: Self::parse_address(token_in)?,
                token_out: Self::parse_address(token_out)?,
                dex: parse_dex(dex_name)?,
                data: hex::decode(data_hex.trim_start_matches("0x"))
                    .with_context(|| format!("invalid hex in step data {data_hex}"))?,
            });
        }

        Ok(Swap {
            sender: user,
            swap_steps,
            amount: amount_in,
        })
    }
}

fn parse_dex(raw: &str) -> Result<crate::web3::types::DEX> {
    use crate::web3::types::DEX;
    Ok(match raw {
        "UniswapV2" => DEX::UniswapV2,
        "UniswapV3" => DEX::UniswapV3,
        "SushiSwap" => DEX::SushiSwap,
        "QuickSwap" => DEX::QuickSwap,
        "PancakeSwap" => DEX::PancakeSwap,
        "Curve" => DEX::Curve,
        "Balancer" => DEX::Balancer,
        "Aggregator" => DEX::Aggregator,
        other => return Err(anyhow!("unknown DEX variant {other}")),
    })
}
