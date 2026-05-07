//! Cross-chain signer abstraction.
//!
//! EVM and Solana use different curves (secp256k1 vs ed25519), so the
//! existing `LocalWallet` (ethers) cannot front for both. `Signer` is the
//! minimal contract: callers ask the signer for the address that will
//! appear as `msg.sender` / `feePayer`, and the chain impls keep the
//! actual key material hidden inside their concrete signer types.

use anyhow::{Context, Result, anyhow};
use ethers::signers::{LocalWallet, Signer as EthersSigner};
use ethers::types::Address;
use solana_sdk::signature::{Keypair, Signer as SolanaSdkSigner};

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

/// Solana ed25519 signer wrapping `solana_sdk::Keypair`.
///
/// Accepts secret keys in either of the two formats Solana CLIs hand out:
///   * The 88-character base58 64-byte secret-key blob (output of
///     `solana-keygen` to a string), OR
///   * A JSON array of 64 bytes (the on-disk format of `~/.config/solana/id.json`).
///
/// Both forms decode to the same 64-byte `[secret || public]` layout, which
/// `Keypair::from_bytes` consumes directly.
pub struct SolanaSigner {
    keypair: Keypair,
}

impl SolanaSigner {
    pub fn from_secret_str(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        let bytes: Vec<u8> = if trimmed.starts_with('[') {
            // JSON-array format: `[12,34,...]` (64 entries).
            serde_json::from_str(trimmed)
                .context("parsing Solana keypair JSON-array secret")?
        } else {
            // Base58-encoded 64-byte secret.
            bs58::decode(trimmed)
                .into_vec()
                .context("decoding Solana keypair base58 secret")?
        };
        if bytes.len() != 64 {
            return Err(anyhow!(
                "Solana keypair must decode to exactly 64 bytes; got {}",
                bytes.len()
            ));
        }
        let keypair = Keypair::from_bytes(&bytes)
            .context("Keypair::from_bytes rejected the supplied secret")?;
        Ok(Self { keypair })
    }

    pub fn keypair(&self) -> &Keypair {
        &self.keypair
    }

    pub fn pubkey(&self) -> solana_sdk::pubkey::Pubkey {
        self.keypair.pubkey()
    }
}

impl Signer for SolanaSigner {
    fn address_str(&self) -> String {
        self.keypair.pubkey().to_string()
    }
}
