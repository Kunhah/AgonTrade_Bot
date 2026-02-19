use anyhow::Result;
use ethers::prelude::*;
use ethers::abi::Abi;
use ethers::types::{Address, U256};
use std::sync::Arc;

use crate::web3::types::{Swap, SwapResult, OnChainConfig};

/// Interface for interacting with the Swap.sol smart contract
pub struct SwapContract {
    contract: Contract<SignerMiddleware<Provider<Ws>, LocalWallet>>,
    config: OnChainConfig,
}

impl SwapContract {
    /// Create a new SwapContract instance
    pub async fn new(
        config: OnChainConfig,
        private_key: &str,
    ) -> Result<Self> {
        // Connect to WebSocket provider
        let provider = Provider::<Ws>::connect(&config.rpc_url).await?;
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
    pub async fn batch_swap(&self, swaps: Vec<Swap>) -> Result<SwapResult> {
        // Convert Rust types to contract types
        // PayTypes.Swap tuple order in Solidity is: (swapSteps, sender, amount)
        let swap_structs: Vec<(Vec<(Address, Address, u8, Bytes)>, Address, U256)> = swaps
            .into_iter()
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
        
        // Estimate gas
        let gas_estimate = self.contract
            .method::<_, ()>("BatchSwap", (swap_structs.clone(),))?
            .estimate_gas()
            .await?;
        
        // Execute the transaction
        let pending_tx = self.contract
            .method::<_, ()>("BatchSwap", (swap_structs,))?
            .gas(gas_estimate + 50_000) // Add buffer
            .gas_price(self.config.max_gas_price);
        
        let tx = pending_tx.send().await?;
        
        // Wait for confirmation
        let receipt = tx.await?.ok_or_else(|| {
            anyhow::anyhow!("Transaction failed - no receipt")
        })?;
        
        Ok(SwapResult {
            success: receipt.status == Some(1.into()),
            transaction_hash: format!("{:?}", receipt.transaction_hash),
            amount_in: U256::zero(), // Would need to parse from logs
            amount_out: U256::zero(), // Would need to parse from logs
            gas_used: receipt.gas_used.unwrap_or_default(),
            error: None,
        })
    }
    
    /// Execute a single swap on-chain
    pub async fn single_swap(&self, swap: Swap) -> Result<SwapResult> {
        self.batch_swap(vec![swap]).await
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
}

#[cfg(test)]
mod tests {
    use super::SwapContract;
    use ethers::abi::ParamType;

    #[test]
    fn batch_swap_abi_matches_paytypes_swap_layout() {
        let abi = SwapContract::get_swap_contract_abi();
        let batch_swap = abi.function("BatchSwap").expect("BatchSwap function should exist");
        assert_eq!(batch_swap.inputs.len(), 1, "BatchSwap should have one input");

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
    }
}
