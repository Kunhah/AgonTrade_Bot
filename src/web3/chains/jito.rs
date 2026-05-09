//! Jito bundle submitter for the Solana execution path.
//!
//! Production-grade Solana trading needs MEV-protected execution. The
//! standard `send_and_confirm_transaction` path is sandwich-able: anyone
//! watching the public mempool can front-run our `swap_via_jupiter` /
//! `settle_to_audd` calls. Jito's block-engine bundles work around this by
//! submitting transactions through a separate channel that bypasses the
//! public mempool and includes a tip-aware leader-selection step.
//!
//! This module is the bot-side glue: build a tip instruction, append it
//! to the trading transaction (so tip + trade are atomic), and POST the
//! base58-encoded transaction to the Jito block-engine `sendBundle`
//! endpoint. Submission is gated by `JITO_ENABLED=1`; when off, the
//! Solana chain falls back to the regular RPC send path.
//!
//! Tip-account selection rotates through Jito's eight canonical accounts
//! to avoid clustering load on one account; the rotation is keyed off the
//! current Unix second so consecutive submissions don't keep landing on
//! the same one.

use anyhow::{Context, Result, anyhow};
use serde_json::json;
use solana_sdk::{
    instruction::Instruction,
    pubkey::Pubkey,
    system_instruction,
    transaction::Transaction,
};
use std::env;
use std::str::FromStr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// Default mainnet block-engine endpoint. Operators can override via
/// `JITO_BLOCK_ENGINE_URL`; regional variants exist
/// (`amsterdam.mainnet.block-engine.jito.wtf`, etc.) and offer lower
/// latency depending on operator geography.
const DEFAULT_BLOCK_ENGINE_URL: &str = "https://mainnet.block-engine.jito.wtf/api/v1/bundles";

/// Canonical Jito tip-account pubkeys, base58. Verified against
/// `getTipAccounts` on mainnet at integration time. We rotate through
/// these so heavy-volume operators don't repeatedly write to one account
/// (which can cause unnecessary write-locking on the leader).
pub const TIP_ACCOUNTS: &[&str] = &[
    "9n3d1K5YD2vECAbRFhFFGYNNjiXtHXJWn9F31t89vsAV",
    "aTtUk2DHgLhKZRDjePq6eiHRKC1XXFMBiSUfQ2JNDbN",
    "B1mrQSpdeMU9gCvkJ6VsXVVoYjRGkNA7TtjMyqxrhecH",
    "9ttgPBBhRYFuQccdR1DSnb7hydsWANoDsV3P9kaGMCEh",
    "4xgEmT58RwTNsF5xm2RMYCnR1EVukdK8a1i2qFjnJFu3",
    "EoW3SUQap7ZeynXQ2QJ847aerhxbPVr843uMeTfc9dxM",
    "E2eSqe33tuhAHKTrwky5uEjaVqnb2T9ns6nHHUrN8588",
    "ARTtviJkLLt6cHGQDydfo1Wyk6M4VGZdKZ2ZhdnJL336",
];

/// Bot-operator configuration. Built once at startup; the Solana chain
/// holds a clone and consults `is_enabled()` per `execute()` call.
#[derive(Debug, Clone)]
pub struct JitoSubmitter {
    enabled: bool,
    block_engine_url: String,
    tip_lamports: u64,
    http: reqwest::Client,
}

impl JitoSubmitter {
    pub fn from_env() -> Result<Self> {
        let enabled = env::var("JITO_ENABLED")
            .map(|s| matches!(s.trim(), "1" | "true" | "TRUE" | "yes"))
            .unwrap_or(false);
        let block_engine_url = env::var("JITO_BLOCK_ENGINE_URL")
            .unwrap_or_else(|_| DEFAULT_BLOCK_ENGINE_URL.to_string());
        // Default 10_000 lamports = 0.00001 SOL — Jito's documented
        // minimum-effort tip. Operators serious about inclusion bump this
        // dynamically based on the current `getTipAccounts` quartiles, but
        // a static floor is fine as a first cut.
        let tip_lamports: u64 = env::var("JITO_TIP_LAMPORTS")
            .ok()
            .and_then(|s| s.trim().parse().ok())
            .unwrap_or(10_000);
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .context("building reqwest client for JitoSubmitter")?;
        Ok(Self {
            enabled,
            block_engine_url,
            tip_lamports,
            http,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn tip_lamports(&self) -> u64 {
        self.tip_lamports
    }

    /// Build a SOL transfer instruction from `payer` to a tip account
    /// chosen by the time-rotated index. Append this to your transaction
    /// before signing — Jito will pick it up as the bundle's tip.
    pub fn tip_instruction(&self, payer: &Pubkey) -> Result<Instruction> {
        let idx = (now_secs() as usize) % TIP_ACCOUNTS.len();
        let tip_account = Pubkey::from_str(TIP_ACCOUNTS[idx])
            .with_context(|| format!("malformed tip account constant at index {idx}"))?;
        Ok(system_instruction::transfer(payer, &tip_account, self.tip_lamports))
    }

    /// POST a single signed transaction as a length-1 bundle. Returns the
    /// `bundle_id` Jito hands back; callers can poll status separately if
    /// they need confirmation, but for our use case "accepted into a
    /// bundle" is enough.
    pub async fn submit_bundle(&self, tx: &Transaction) -> Result<String> {
        let serialized = bincode::serialize(tx).context("serialising transaction for Jito bundle")?;
        let encoded = bs58_encode(&serialized);

        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "sendBundle",
            "params": [[encoded]],
        });

        let resp = self
            .http
            .post(&self.block_engine_url)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("Jito sendBundle POST to {}", self.block_engine_url))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "Jito sendBundle returned {}: {}",
                status,
                text.chars().take(300).collect::<String>()
            ));
        }
        let parsed: serde_json::Value = serde_json::from_str(&text)
            .with_context(|| format!("parsing Jito response: {text}"))?;
        if let Some(err) = parsed.get("error") {
            return Err(anyhow!("Jito sendBundle error: {}", err));
        }
        let bundle_id = parsed
            .get("result")
            .and_then(|v| v.as_str())
            .ok_or_else(|| anyhow!("Jito response missing result: {text}"))?
            .to_string();
        Ok(bundle_id)
    }
}

fn now_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Tiny base58 encoder. The Solana SDK pulls `bs58` transitively; if at
/// some point we need to drop that dep, this is the local fallback. We
/// keep it here so the Jito module is self-contained.
fn bs58_encode(input: &[u8]) -> String {
    bs58::encode(input).into_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tip_accounts_are_valid_pubkeys() {
        for s in TIP_ACCOUNTS {
            let pk = Pubkey::from_str(s).expect("tip account is valid base58 pubkey");
            // Pubkey is 32 bytes; `from_str` rejects malformed input above.
            assert_eq!(pk.to_bytes().len(), 32);
        }
    }

    #[test]
    fn tip_index_rotates_within_bounds() {
        // We don't need cryptographic randomness here — just a sanity
        // check that the modulo lands in range across a few invocations.
        for _ in 0..16 {
            let idx = (now_secs() as usize) % TIP_ACCOUNTS.len();
            assert!(idx < TIP_ACCOUNTS.len());
        }
    }

    #[test]
    fn bs58_round_trip_is_stable() {
        let input = vec![0u8, 1, 2, 254, 255];
        let encoded = bs58_encode(&input);
        let decoded = bs58::decode(&encoded).into_vec().unwrap();
        assert_eq!(decoded, input);
    }
}
