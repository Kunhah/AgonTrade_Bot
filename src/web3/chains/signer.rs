//! Cross-chain signer abstraction.
//!
//! EVM and Solana use different curves (secp256k1 vs ed25519), so the
//! existing `LocalWallet` (ethers) cannot front for both. `Signer` is the
//! minimal contract: callers ask the signer for the address that will
//! appear as `msg.sender` / `feePayer`, and the chain impls keep the
//! actual key material hidden inside their concrete signer types.
//!
//! In PR2 only the EVM impl is fleshed out. The Solana ed25519 signer
//! arrives in PR3 alongside the Anchor program.

use anyhow::{Context, Result};
use ethers::signers::{LocalWallet, Signer as EthersSigner};
use ethers::types::Address;

/// Marker trait for any chain's signing primitive. Concrete impls expose
/// chain-specific accessors (`evm_wallet()`, `solana_keypair()`, ...) on
/// the type itself; this trait just lets us hold them in a uniform
/// `Box<dyn Signer>` when constructing chains.
pub trait Signer: Send + Sync {
    /// Human-readable address as it appears on the wire (hex for EVM,
    /// base58 for Solana). Used for logging and balance/allowance lookups.
    fn address_str(&self) -> String;
}

/// EVM signer wrapping ethers' `LocalWallet`. The chain id is bound at
/// construction so the resulting signatures are EIP-155 protected.
#[derive(Clone)]
pub struct EvmSigner {
    wallet: LocalWallet,
}

impl EvmSigner {
    pub fn from_private_key(private_key: &str, chain_id: u64) -> Result<Self> {
        let wallet: LocalWallet = private_key
            .parse::<LocalWallet>()
            .context("invalid EVM private key")?
            .with_chain_id(chain_id);
        Ok(Self { wallet })
    }

    pub fn address(&self) -> Address {
        self.wallet.address()
    }

    pub fn wallet(&self) -> &LocalWallet {
        &self.wallet
    }
}

impl Signer for EvmSigner {
    fn address_str(&self) -> String {
        format!("{:?}", self.wallet.address())
    }
}
