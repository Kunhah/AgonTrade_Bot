use anyhow::Result;
use ethers::abi::{decode, ParamType, Token};
use ethers::prelude::*;
use ethers::abi::Abi;
use ethers::types::{Address, U256};
use std::sync::Arc;

use crate::web3::types::{Swap, SwapResult, OnChainConfig};

/// Interface for interacting with the Swap.sol smart contract
pub struct SwapContract {
    contract: Contract<SignerMiddleware<Provider<Http>, LocalWallet>>,
    config: OnChainConfig,
}

impl SwapContract {
    /// Create a new SwapContract instance
    pub async fn new(
        config: OnChainConfig,
        private_key: &str,
    ) -> Result<Self> {
        // Select a private RPC endpoint if configured, otherwise fallback to the default public RPC.
        let rpc_endpoint = config.private_rpc_url.as_ref().unwrap_or(&config.rpc_url);
        let rpc_endpoint = if rpc_endpoint.starts_with("ws://") {
            rpc_endpoint.replacen("ws://", "http://", 1)
        } else if rpc_endpoint.starts_with("wss://") {
            rpc_endpoint.replacen("wss://", "https://", 1)
        } else {
            rpc_endpoint.to_string()
        };

        // Connect to HTTP JSON-RPC provider
        let provider = Provider::<Http>::try_from(rpc_endpoint.as_str())?;
        let chain_id = config.chain_id;
        
        // Create wallet from private key
        let wallet: LocalWallet = private_key.parse::<LocalWallet>()?
            .with_chain_id(chain_id);
        
        // Create signer middleware
        let client = SignerMiddleware::new(provider, wallet);
        let client = Arc::new(client);
        
        // Load contract ABI (simplified version matching Swap.sol interface)
        let abi = Self::get_swap_contract_abi();
        
        // Create contract instance
        let contract = Contract::new(config.swap_contract_address, abi, client);
        
        Ok(SwapContract {
            contract,
            config,
        })
    }
    
    /// Execute a batch swap on-chain
    ///
    /// `fee_bps_per_swap` must have the same length as `swaps`. Each entry is
    /// the per-user performance-fee in basis points resolved off-chain via
    /// `api::billing_tiers::performance_fee_bps_for_tier`. Values above the
    /// contract's `MAX_FEE_BPS` (2000 = 20%) will revert on-chain.
    pub async fn batch_swap(&self, swaps: Vec<Swap>, fee_bps_per_swap: Vec<u16>) -> Result<SwapResult> {
        if swaps.len() != fee_bps_per_swap.len() {
            return Err(anyhow::anyhow!(
                "fee_bps_per_swap length {} does not match swaps length {}",
                fee_bps_per_swap.len(),
                swaps.len(),
            ));
        }

        let total_amount_in = swaps
            .iter()
            .fold(U256::zero(), |acc, swap| acc.saturating_add(swap.amount));

        let balance_checks: Vec<Option<(Address, Address, U256)>> = futures_util::future::join_all(
            swaps
                .iter()
                .map(|swap| async move {
                    let final_step = swap.swap_steps.last()?;
                    let min_amount_out = Self::decode_min_amount_out(&final_step.data).ok()?;
                    let balance_before = self
                        .get_token_balance(final_step.token_out, swap.sender)
                        .await
                        .ok()?;
                    Some((final_step.token_out, swap.sender, balance_before.min(U256::MAX.saturating_sub(min_amount_out))))
                }),
        )
        .await;

        // Convert Rust types to contract types
        // PayTypes.Swap tuple order in Solidity is: (swapSteps, sender, amount)
        let swap_structs: Vec<(Vec<(Address, Address, u8, Bytes)>, Address, U256)> = swaps
            .iter()
            .cloned()
            .map(|swap| {
                let steps: Vec<(Address, Address, u8, Bytes)> = swap.swap_steps
                    .into_iter()
                    .map(|step| (
                        step.token_in,
                        step.token_out,
                        step.dex.into(),
                        Bytes::from(step.data),
                    ))
                    .collect();
                (steps, swap.sender, swap.amount)
            })
            .collect();

        let fee_bps_args: Vec<u16> = fee_bps_per_swap.clone();

        // Estimate gas
        let gas_estimate = self.contract
            .method::<_, ()>("BatchSwap", (swap_structs.clone(), fee_bps_args.clone()))?
            .estimate_gas()
            .await?;

        // Execute the transaction
        let pending_tx = self.contract
            .method::<_, ()>("BatchSwap", (swap_structs, fee_bps_args))?
            .gas(gas_estimate + 50_000) // Add buffer
            .gas_price(self.config.max_gas_price);

        let tx = pending_tx.send().await?;

        // Wait for confirmation
        let receipt = tx.await?.ok_or_else(|| {
            anyhow::anyhow!("Transaction failed - no receipt")
        })?;

        let mut total_amount_out = U256::zero();
        for (swap, balance_check) in swaps.iter().zip(balance_checks.iter()) {
            let Some((token_out, recipient, balance_before)) = balance_check else {
                continue;
            };
            let final_step = swap
                .swap_steps
                .last()
                .ok_or_else(|| anyhow::anyhow!("Swap has no execution steps"))?;
            let min_amount_out = Self::decode_min_amount_out(&final_step.data)?;
            let balance_after = self.get_token_balance(*token_out, *recipient).await?;
            let realized_amount_out = balance_after.saturating_sub(*balance_before);

            if realized_amount_out < min_amount_out {
                return Err(anyhow::anyhow!(
                    "swap realized {} output tokens, below minimum {}",
                    realized_amount_out,
                    min_amount_out
                ));
            }
            total_amount_out = total_amount_out.saturating_add(realized_amount_out);
        }
        
        Ok(SwapResult {
            success: receipt.status == Some(1.into()),
            transaction_hash: format!("{:?}", receipt.transaction_hash),
            amount_in: total_amount_in,
            amount_out: total_amount_out,
            gas_used: receipt.gas_used.unwrap_or_default(),
            error: None,
        })
    }
    
    /// Execute a single swap on-chain at the specified fee bps.
    pub async fn single_swap(&self, swap: Swap, fee_bps: u16) -> Result<SwapResult> {
        self.batch_swap(vec![swap], vec![fee_bps]).await
    }

    /// ABI-encode a `BatchSwap` call without submitting.
    ///
    /// Returns `(contract_address, calldata, gas_estimate)`. Used by the
    /// `/api/evm/build-tx` endpoint so a browser wallet can sign and
    /// broadcast the swap itself — fully non-custodial path that the
    /// server-signed `batch_swap` doesn't expose.
    ///
    /// The gas estimate is best-effort: it asks the RPC to estimate from
    /// the user's address, which only succeeds if they've already approved
    /// the swap contract for the relevant ERC-20s. If estimation fails we
    /// fall back to a fixed 350k buffer rather than erroring — the wallet
    /// will re-estimate on its end before showing the user.
    pub async fn encode_batch_swap_calldata(
        &self,
        swaps: Vec<Swap>,
        fee_bps_per_swap: Vec<u16>,
        from: Address,
    ) -> Result<(Address, Bytes, U256)> {
        if swaps.len() != fee_bps_per_swap.len() {
            return Err(anyhow::anyhow!(
                "fee_bps_per_swap length {} does not match swaps length {}",
                fee_bps_per_swap.len(),
                swaps.len(),
            ));
        }

        let swap_structs: Vec<(Vec<(Address, Address, u8, Bytes)>, Address, U256)> = swaps
            .into_iter()
            .map(|swap| {
                let steps: Vec<(Address, Address, u8, Bytes)> = swap
                    .swap_steps
                    .into_iter()
                    .map(|step| (
                        step.token_in,
                        step.token_out,
                        step.dex.into(),
                        Bytes::from(step.data),
                    ))
                    .collect();
                (steps, swap.sender, swap.amount)
            })
            .collect();

        let call = self
            .contract
            .method::<_, ()>("BatchSwap", (swap_structs, fee_bps_per_swap))?;

        let calldata = call
            .tx
            .data()
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("ethers ContractCall produced no calldata"))?;

        let to = self.config.swap_contract_address;

        // Try to estimate gas from the user's address. Falls back to a
        // safe default if the user hasn't approved tokens yet (eth_estimateGas
        // will revert in that case).
        let gas_estimate = match call.from(from).estimate_gas().await {
            Ok(g) => g + U256::from(50_000u64),
            Err(_) => U256::from(350_000u64),
        };

        Ok((to, calldata, gas_estimate))
    }

    /// Wait for a wallet-broadcast tx to confirm and return its receipt
    /// in `(success, gas_used)` form. Used by `/api/evm/swap` when the
    /// client passes a `broadcast_tx_hash` (wallet-signed flow). 60-second
    /// poll cap is enforced by the underlying provider.
    pub async fn wait_for_tx(&self, tx_hash: H256) -> Result<(bool, U256)> {
        let client = self.contract.client();
        let receipt = client
            .get_transaction_receipt(tx_hash)
            .await?
            .ok_or_else(|| anyhow::anyhow!("tx {tx_hash:?} not yet mined"))?;
        let success = receipt.status == Some(1.into());
        let gas_used = receipt.gas_used.unwrap_or_default();
        Ok((success, gas_used))
    }
    
    /// Get the current gas price
    pub async fn get_gas_price(&self) -> Result<U256> {
        Ok(self.contract.client().get_gas_price().await?)
    }
    
    /// Check token allowance for the swap contract
    pub async fn check_allowance(&self, token: Address, owner: Address) -> Result<U256> {
        let erc20_abi = Self::get_erc20_abi();
        let token_contract = Contract::new(token, erc20_abi, self.contract.client());
        
        let allowance: U256 = token_contract
            .method("allowance", (owner, self.config.swap_contract_address))?
            .call()
            .await?;
        
        Ok(allowance)
    }
    
    /// Get token balance
    pub async fn get_token_balance(&self, token: Address, owner: Address) -> Result<U256> {
        let erc20_abi = Self::get_erc20_abi();
        let token_contract = Contract::new(token, erc20_abi, self.contract.client());
        
        let balance: U256 = token_contract
            .method("balanceOf", (owner,))?
            .call()
            .await?;
        
        Ok(balance)
    }
    
    /// Simplified ABI for the Swap contract (matching key functions from Swap.sol)
    ///
    /// PR2-A added a second `feeBpsPerSwap` array argument to `BatchSwap`; the
    /// caller resolves the fee for each user from the inverted tier ladder
    /// and passes one entry per swap. The contract enforces `len(swaps) ==
    /// len(feeBpsPerSwap)` and a 2000-bps cap.
    fn get_swap_contract_abi() -> Abi {
        serde_json::from_str(r#"
        [
            {
                "type": "function",
                "name": "BatchSwap",
                "inputs": [
                    {
                        "name": "swaps",
                        "type": "tuple[]",
                        "components": [
                            {
                                "name": "swapSteps",
                                "type": "tuple[]",
                                "components": [
                                    {"name": "tokenIn", "type": "address"},
                                    {"name": "tokenOut", "type": "address"},
                                    {"name": "dex", "type": "uint8"},
                                    {"name": "data", "type": "bytes"}
                                ]
                            },
                            {"name": "sender", "type": "address"},
                            {"name": "amount", "type": "uint256"}
                        ]
                    },
                    {
                        "name": "feeBpsPerSwap",
                        "type": "uint16[]"
                    }
                ],
                "outputs": [],
                "stateMutability": "nonpayable"
            }
        ]
        "#).expect("Invalid ABI")
    }
    
    /// Standard ERC20 ABI for token interactions
    fn get_erc20_abi() -> Abi {
        serde_json::from_str(r#"
        [
            {
                "type": "function",
                "name": "balanceOf",
                "inputs": [{"name": "owner", "type": "address"}],
                "outputs": [{"name": "", "type": "uint256"}],
                "stateMutability": "view"
            },
            {
                "type": "function",
                "name": "allowance",
                "inputs": [
                    {"name": "owner", "type": "address"},
                    {"name": "spender", "type": "address"}
                ],
                "outputs": [{"name": "", "type": "uint256"}],
                "stateMutability": "view"
            }
        ]
        "#).expect("Invalid ERC20 ABI")
    }

    fn decode_min_amount_out(data: &[u8]) -> Result<U256> {
        let decoded = decode(&[ParamType::Uint(256)], data)?;
        match decoded.first() {
            Some(Token::Uint(value)) => Ok(*value),
            _ => Err(anyhow::anyhow!("swap step data missing minAmountOut")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::SwapContract;
    use ethers::abi::ParamType;
    use ethers::abi::encode;
    use ethers::abi::Token;
    use ethers::types::U256;

    #[test]
    fn batch_swap_abi_matches_paytypes_swap_layout() {
        let abi = SwapContract::get_swap_contract_abi();
        let batch_swap = abi.function("BatchSwap").expect("BatchSwap function should exist");
        assert_eq!(batch_swap.inputs.len(), 2, "BatchSwap should have swaps + feeBpsPerSwap");

        let swaps_type = &batch_swap.inputs[0].kind;
        let ParamType::Array(swap_item_type) = swaps_type else {
            panic!("BatchSwap input must be an array of Swap structs");
        };

        let ParamType::Tuple(swap_components) = swap_item_type.as_ref() else {
            panic!("Swap item must be a tuple");
        };
        assert_eq!(swap_components.len(), 3, "Swap must have 3 components");

        // PayTypes.Swap order must be: swapSteps, sender, amount
        let ParamType::Array(step_item_type) = &swap_components[0] else {
            panic!("Swap[0] must be swapSteps[]");
        };
        let ParamType::Tuple(step_components) = step_item_type.as_ref() else {
            panic!("swapSteps item must be a tuple");
        };
        assert_eq!(step_components.len(), 4, "SwapStep must have 4 components");
        assert!(matches!(step_components[0], ParamType::Address), "SwapStep.tokenIn must be address");
        assert!(matches!(step_components[1], ParamType::Address), "SwapStep.tokenOut must be address");
        assert!(matches!(step_components[2], ParamType::Uint(8)), "SwapStep.dex must be uint8");
        assert!(matches!(step_components[3], ParamType::Bytes), "SwapStep.data must be bytes");

        assert!(matches!(swap_components[1], ParamType::Address), "Swap.sender must be address");
        assert!(matches!(swap_components[2], ParamType::Uint(256)), "Swap.amount must be uint256");

        // Second arg: per-swap fee bps array.
        let ParamType::Array(fee_bps_item) = &batch_swap.inputs[1].kind else {
            panic!("BatchSwap input #2 must be uint16[]");
        };
        assert!(matches!(**fee_bps_item, ParamType::Uint(16)), "feeBpsPerSwap entries must be uint16");
    }

    #[test]
    fn swap_step_data_decodes_min_amount_out() {
        let encoded = encode(&[Token::Uint(U256::from(123_456u64))]);
        let decoded = SwapContract::decode_min_amount_out(&encoded).expect("decode min out");
        assert_eq!(decoded, U256::from(123_456u64));
    }
}
