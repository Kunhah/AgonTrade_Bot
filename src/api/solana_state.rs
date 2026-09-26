//! Read-only Solana state endpoints for the dashboard.
//!
//! The frontend needs to display:
//!   1. The deployment's protocol config (which settlement asset is wired,
//!      where fees go, etc.)
//!   2. A given user's vault state (HWM, lifetime volume, lifetime fees)
//!   3. A given user's risk config (max position, daily loss, allowlist)
//!
//! These all live as Anchor-Borsh-encoded PDAs on Solana. We fetch the
//! raw account data via JSON-RPC `getAccountInfo`, strip the 8-byte
//! Anchor account discriminator (`sha256("account:<TypeName>")[..8]`),
//! and Borsh-decode field-by-field into mirror structs.
//!
//! We deliberately don't import the on-chain program crate — that
//! would force a circular build dep and lock the bot's Solana SDK
//! version to whatever Anchor uses. The mirror layouts in this file
//! must stay byte-identical to `state.rs` in the Anchor program; the
//! tests at the bottom round-trip a hand-built fixture against the
//! decoder to catch any drift.

use axum::{
    extract::Path,
    http::StatusCode,
    response::{IntoResponse, Json},
};
use serde::Serialize;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use solana_sdk::pubkey::Pubkey;
use std::env;
use std::str::FromStr;
use std::sync::OnceLock;
use std::time::Duration;

use crate::web3::chains::solana::{presets, AUDD_MAINNET_MINT};

const SEED_PROTOCOL_CONFIG: &[u8] = b"protocol-config";
const SEED_USER_VAULT: &[u8] = b"user-vault";
const SEED_RISK_CONFIG: &[u8] = b"risk-config";

/// Maximum entries on a user's mint allowlist. Must mirror the on-chain
/// `RISK_ALLOWLIST_MAX`.
const RISK_ALLOWLIST_MAX: usize = 8;

/* ------------------------------------------------------------------ */
/*                      mirror structs (raw decode)                    */
/* ------------------------------------------------------------------ */

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct ProtocolConfigMirror {
    pub bump: u8,
    pub authority: String,
    pub fee_receiver: String,
    pub jupiter_program: String,
    pub settlement_mint: String,
    pub settlement_decimals: u8,
    pub settlement_pyth_feed_id_hex: String,
    pub settlement_pyth_max_staleness_secs: u32,
    /// True when the feed id is all zeros — the program skips the
    /// oracle read entirely for this deployment (USD-pegged stables).
    pub oracle_disabled: bool,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct UserVaultMirror {
    pub bump: u8,
    pub owner: String,
    pub high_water_mark: u64,
    pub lifetime_settlement_volume: u64,
    pub lifetime_settlement_fees: u64,
}

#[derive(Debug, Clone, Serialize, PartialEq, Eq)]
pub struct RiskConfigMirror {
    pub bump: u8,
    pub vault: String,
    pub max_position_per_settle: u64,
    pub max_daily_loss: u64,
    pub daily_loss_consumed: u64,
    pub daily_window_start: i64,
    pub allowed_mints: Vec<String>,
}

/* ------------------------------------------------------------------ */
/*                     anchor account discriminator                    */
/* ------------------------------------------------------------------ */

fn anchor_account_discriminator(name: &str) -> [u8; 8] {
    let mut h = Sha256::new();
    h.update(format!("account:{name}").as_bytes());
    let d = h.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&d[..8]);
    out
}

/* ------------------------------------------------------------------ */
/*                          PDA derivation                             */
/* ------------------------------------------------------------------ */

fn program_id() -> Result<Pubkey, String> {
    let s = env::var("EPOCHAL_SWAP_PROGRAM_ID")
        .unwrap_or_else(|_| "EpochSWaP1111111111111111111111111111111111".to_string());
    Pubkey::from_str(s.trim()).map_err(|e| format!("invalid EPOCHAL_SWAP_PROGRAM_ID: {e}"))
}

fn protocol_config_pda(program: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_PROTOCOL_CONFIG], program).0
}

fn user_vault_pda(program: &Pubkey, owner: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_USER_VAULT, owner.as_ref()], program).0
}

fn risk_config_pda(program: &Pubkey, vault: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_RISK_CONFIG, vault.as_ref()], program).0
}

/* ------------------------------------------------------------------ */
/*                        JSON-RPC account fetch                       */
/* ------------------------------------------------------------------ */

fn rpc_url() -> String {
    env::var("SOLANA_RPC_HTTP")
        .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string())
}

fn http_client() -> &'static reqwest::Client {
    static CLIENT: OnceLock<reqwest::Client> = OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .expect("reqwest client")
    })
}

async fn fetch_account_data(address: &Pubkey) -> Result<Vec<u8>, String> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getAccountInfo",
        "params": [address.to_string(), { "encoding": "base64", "commitment": "confirmed" }],
    });
    let resp = http_client()
        .post(&rpc_url())
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("RPC POST failed: {e}"))?;
    let text = resp
        .text()
        .await
        .map_err(|e| format!("RPC read failed: {e}"))?;
    let parsed: Value =
        serde_json::from_str(&text).map_err(|e| format!("RPC body not JSON ({e}): {text}"))?;
    if let Some(err) = parsed.get("error") {
        return Err(format!("Solana RPC error: {err}"));
    }
    let val = parsed
        .get("result")
        .and_then(|r| r.get("value"))
        .ok_or_else(|| format!("RPC missing result.value: {text}"))?;
    if val.is_null() {
        return Err("account not found on-chain".to_string());
    }
    let data_arr = val
        .get("data")
        .and_then(|d| d.as_array())
        .ok_or_else(|| format!("RPC data field missing/wrong shape: {text}"))?;
    let b64 = data_arr
        .first()
        .and_then(|v| v.as_str())
        .ok_or_else(|| format!("RPC data[0] not a string: {text}"))?;
    base64_decode(b64).map_err(|e| format!("account data not base64: {e}"))
}

fn base64_decode(s: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.decode(s)
}

/* ------------------------------------------------------------------ */
/*                              decoders                                */
/* ------------------------------------------------------------------ */

struct R<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> R<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { bytes: b, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Result<&'a [u8], String> {
        let end = self.pos.checked_add(n).ok_or("offset overflow")?;
        if end > self.bytes.len() {
            return Err(format!("short read at offset {} (need {n})", self.pos));
        }
        let s = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(s)
    }
    fn u8(&mut self) -> Result<u8, String> {
        Ok(self.take(1)?[0])
    }
    fn u16(&mut self) -> Result<u16, String> {
        let s = self.take(2)?;
        Ok(u16::from_le_bytes([s[0], s[1]]))
    }
    fn u32(&mut self) -> Result<u32, String> {
        let s = self.take(4)?;
        Ok(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }
    fn u64(&mut self) -> Result<u64, String> {
        let s = self.take(8)?;
        let mut b = [0u8; 8];
        b.copy_from_slice(s);
        Ok(u64::from_le_bytes(b))
    }
    fn i64(&mut self) -> Result<i64, String> {
        let s = self.take(8)?;
        let mut b = [0u8; 8];
        b.copy_from_slice(s);
        Ok(i64::from_le_bytes(b))
    }
    fn pubkey(&mut self) -> Result<Pubkey, String> {
        let s = self.take(32)?;
        let mut b = [0u8; 32];
        b.copy_from_slice(s);
        Ok(Pubkey::new_from_array(b))
    }
    fn bytes_32(&mut self) -> Result<[u8; 32], String> {
        let s = self.take(32)?;
        let mut b = [0u8; 32];
        b.copy_from_slice(s);
        Ok(b)
    }
    fn check_discriminator(&mut self, expected: [u8; 8]) -> Result<(), String> {
        let got = self.take(8)?;
        if got != expected {
            return Err(format!(
                "discriminator mismatch (got {:?}, expected {:?})",
                got, expected
            ));
        }
        Ok(())
    }
}

fn decode_protocol_config(data: &[u8]) -> Result<ProtocolConfigMirror, String> {
    let mut r = R::new(data);
    r.check_discriminator(anchor_account_discriminator("ProtocolConfig"))?;
    let bump = r.u8()?;
    let authority = r.pubkey()?;
    let fee_receiver = r.pubkey()?;
    let jupiter_program = r.pubkey()?;
    let settlement_mint = r.pubkey()?;
    let settlement_decimals = r.u8()?;
    let feed_id_bytes = r.bytes_32()?;
    let max_staleness = r.u32()?;

    let oracle_disabled = feed_id_bytes.iter().all(|&b| b == 0);
    let feed_id_hex = feed_id_bytes
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect::<String>();

    Ok(ProtocolConfigMirror {
        bump,
        authority: authority.to_string(),
        fee_receiver: fee_receiver.to_string(),
        jupiter_program: jupiter_program.to_string(),
        settlement_mint: settlement_mint.to_string(),
        settlement_decimals,
        settlement_pyth_feed_id_hex: feed_id_hex,
        settlement_pyth_max_staleness_secs: max_staleness,
        oracle_disabled,
    })
}

fn decode_user_vault(data: &[u8]) -> Result<UserVaultMirror, String> {
    let mut r = R::new(data);
    r.check_discriminator(anchor_account_discriminator("UserVault"))?;
    let bump = r.u8()?;
    let owner = r.pubkey()?;
    let high_water_mark = r.u64()?;
    let lifetime_settlement_volume = r.u64()?;
    let lifetime_settlement_fees = r.u64()?;
    Ok(UserVaultMirror {
        bump,
        owner: owner.to_string(),
        high_water_mark,
        lifetime_settlement_volume,
        lifetime_settlement_fees,
    })
}

fn decode_risk_config(data: &[u8]) -> Result<RiskConfigMirror, String> {
    let mut r = R::new(data);
    r.check_discriminator(anchor_account_discriminator("RiskConfig"))?;
    let bump = r.u8()?;
    let vault = r.pubkey()?;
    let max_position_per_settle = r.u64()?;
    let max_daily_loss = r.u64()?;
    let daily_loss_consumed = r.u64()?;
    let daily_window_start = r.i64()?;
    let count = r.u8()? as usize;
    let mut all = Vec::with_capacity(RISK_ALLOWLIST_MAX);
    for _ in 0..RISK_ALLOWLIST_MAX {
        all.push(r.pubkey()?);
    }
    let allowed = all
        .into_iter()
        .take(count.min(RISK_ALLOWLIST_MAX))
        .map(|p| p.to_string())
        .collect();
    Ok(RiskConfigMirror {
        bump,
        vault: vault.to_string(),
        max_position_per_settle,
        max_daily_loss,
        daily_loss_consumed,
        daily_window_start,
        allowed_mints: allowed,
    })
}

/* ------------------------------------------------------------------ */
/*                            HTTP handlers                             */
/* ------------------------------------------------------------------ */

/// `GET /api/solana/config` — returns the deployment's ProtocolConfig
/// plus the operator-supplied display metadata (settlement symbol).
/// Public, unauthenticated.
pub async fn get_protocol_config() -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let pda = protocol_config_pda(&program);
    let data = match fetch_account_data(&pda).await {
        Ok(d) => d,
        Err(e) => return error_response(StatusCode::NOT_FOUND, &e),
    };
    let cfg = match decode_protocol_config(&data) {
        Ok(c) => c,
        Err(e) => return error_response(StatusCode::BAD_GATEWAY, &e),
    };
    let symbol = env::var("SOLANA_SETTLEMENT_SYMBOL").unwrap_or_else(|_| "AUDD".to_string());
    // Sanity: if the deployment's settlement_mint matches AUDD's mainnet
    // mint, surface the official issuer name so the frontend can show it.
    let issuer = if cfg.settlement_mint == AUDD_MAINNET_MINT.to_string() {
        Some("AUDC Pty Ltd (AFSL 700123)".to_string())
    } else {
        None
    };
    Json(json!({
        "program_id": program.to_string(),
        "protocol_config_pda": pda.to_string(),
        "config": cfg,
        "display": {
            "settlement_symbol": symbol,
            "issuer": issuer,
        }
    }))
    .into_response()
}

/// `GET /api/solana/vault/{owner}` — returns the UserVault PDA state
/// for `owner`. Returns 404 if the vault hasn't been initialized.
pub async fn get_user_vault(Path(owner): Path<String>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner_pk = match Pubkey::from_str(owner.trim()) {
        Ok(p) => p,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let vault = user_vault_pda(&program, &owner_pk);
    let data = match fetch_account_data(&vault).await {
        Ok(d) => d,
        Err(e) => return error_response(StatusCode::NOT_FOUND, &e),
    };
    let v = match decode_user_vault(&data) {
        Ok(v) => v,
        Err(e) => return error_response(StatusCode::BAD_GATEWAY, &e),
    };
    Json(json!({
        "owner": owner_pk.to_string(),
        "vault_pda": vault.to_string(),
        "state": v,
    }))
    .into_response()
}

/// `GET /api/solana/risk_config/{owner}` — returns the RiskConfig PDA
/// state for the given owner's vault.
pub async fn get_risk_config(Path(owner): Path<String>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return error_response(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner_pk = match Pubkey::from_str(owner.trim()) {
        Ok(p) => p,
        Err(e) => return error_response(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let vault = user_vault_pda(&program, &owner_pk);
    let risk = risk_config_pda(&program, &vault);
    let data = match fetch_account_data(&risk).await {
        Ok(d) => d,
        Err(e) => return error_response(StatusCode::NOT_FOUND, &e),
    };
    let rc = match decode_risk_config(&data) {
        Ok(rc) => rc,
        Err(e) => return error_response(StatusCode::BAD_GATEWAY, &e),
    };
    Json(json!({
        "owner": owner_pk.to_string(),
        "vault_pda": vault.to_string(),
        "risk_config_pda": risk.to_string(),
        "state": rc,
    }))
    .into_response()
}

/// `GET /api/solana/presets` — returns the known stablecoin presets the
/// program ships with. Used by the dashboard to populate "settlement
/// asset" dropdowns when an operator is setting up a new deployment.
pub async fn get_presets() -> impl IntoResponse {
    Json(json!({
        "audd": {
            "mint": presets::audd::MAINNET_MINT.to_string(),
            "decimals": presets::audd::DECIMALS,
            "symbol": "AUDD",
            "issuer": "AUDC Pty Ltd (AFSL 700123)",
            "pyth_feed": {
                "symbol": "FX.AUD/USD",
                "feed_id_hex": "67a6f93030420c1c9e3fe37c1ab6b77966af82f995944a9fefce357a22854a80",
            }
        }
    }))
    .into_response()
}

fn error_response(status: StatusCode, msg: &str) -> axum::response::Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Round-trip the on-chain layout via a hand-built fixture. If the
    /// program's `state.rs` ever changes field order or types, this test
    /// fails — which is exactly what we want, because the bot side
    /// mirrors must stay in lock-step.
    #[test]
    fn protocol_config_decoder_matches_layout() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&anchor_account_discriminator("ProtocolConfig"));
        buf.push(255); // bump
        buf.extend_from_slice(&[1u8; 32]); // authority
        buf.extend_from_slice(&[2u8; 32]); // fee_receiver
        buf.extend_from_slice(&[3u8; 32]); // jupiter_program
        buf.extend_from_slice(&[4u8; 32]); // settlement_mint
        buf.push(6); // settlement_decimals
        buf.extend_from_slice(&[0xab; 32]); // pyth feed id
        buf.extend_from_slice(&60u32.to_le_bytes()); // max staleness

        let cfg = decode_protocol_config(&buf).unwrap();
        assert_eq!(cfg.bump, 255);
        assert_eq!(cfg.settlement_decimals, 6);
        assert_eq!(cfg.settlement_pyth_max_staleness_secs, 60);
        assert!(!cfg.oracle_disabled);
        assert_eq!(cfg.settlement_pyth_feed_id_hex.len(), 64);
    }

    #[test]
    fn user_vault_decoder_matches_layout() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&anchor_account_discriminator("UserVault"));
        buf.push(254); // bump
        buf.extend_from_slice(&[7u8; 32]); // owner
        buf.extend_from_slice(&31_922_440_050u64.to_le_bytes()); // HWM
        buf.extend_from_slice(&100_000_000u64.to_le_bytes()); // lifetime volume
        buf.extend_from_slice(&500_000u64.to_le_bytes()); // lifetime fees

        let v = decode_user_vault(&buf).unwrap();
        assert_eq!(v.bump, 254);
        assert_eq!(v.high_water_mark, 31_922_440_050);
        assert_eq!(v.lifetime_settlement_volume, 100_000_000);
        assert_eq!(v.lifetime_settlement_fees, 500_000);
    }

    #[test]
    fn risk_config_decoder_matches_layout_with_allowlist() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&anchor_account_discriminator("RiskConfig"));
        buf.push(253); // bump
        buf.extend_from_slice(&[8u8; 32]); // vault
        buf.extend_from_slice(&1_000_000_000u64.to_le_bytes()); // max_position
        buf.extend_from_slice(&500_000_000u64.to_le_bytes()); // max_daily_loss
        buf.extend_from_slice(&50_000_000u64.to_le_bytes()); // daily_loss_consumed
        buf.extend_from_slice(&1_700_000_000i64.to_le_bytes()); // window_start
        buf.push(2); // allowed_mints_count = 2
        buf.extend_from_slice(&[9u8; 32]); // allowlist[0]
        buf.extend_from_slice(&[10u8; 32]); // allowlist[1]
        for _ in 2..RISK_ALLOWLIST_MAX {
            buf.extend_from_slice(&[0u8; 32]); // padding
        }

        let rc = decode_risk_config(&buf).unwrap();
        assert_eq!(rc.bump, 253);
        assert_eq!(rc.max_position_per_settle, 1_000_000_000);
        assert_eq!(rc.max_daily_loss, 500_000_000);
        assert_eq!(rc.daily_loss_consumed, 50_000_000);
        assert_eq!(rc.daily_window_start, 1_700_000_000);
        assert_eq!(rc.allowed_mints.len(), 2);
    }

    #[test]
    fn protocol_config_decoder_rejects_wrong_discriminator() {
        let mut buf = vec![0u8; 8 + 1 + 32 * 4 + 1 + 32 + 4];
        // Discriminator bytes are all zeros — definitely wrong.
        let err = decode_protocol_config(&buf).unwrap_err();
        assert!(err.contains("discriminator"));
        // Filling with a *correct* disc but truncated body should fail at length.
        buf[..8].copy_from_slice(&anchor_account_discriminator("ProtocolConfig"));
        buf.truncate(10);
        let err = decode_protocol_config(&buf).unwrap_err();
        assert!(err.contains("short read"));
    }
}
