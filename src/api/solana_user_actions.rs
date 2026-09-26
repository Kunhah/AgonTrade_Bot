//! User-signed Solana action builders.
//!
//! Four on-chain instructions are signed by the *user*, not the bot
//! operator: `initialize_user_vault`, `deposit`, `withdraw`, and
//! `update_risk_config`. The dashboard needs to drive them, but the
//! user's private key never touches the server.
//!
//! The pattern is "build → sign in the browser → submit":
//!
//! 1. The dashboard POSTs to one of these endpoints with the
//!    parameters (amount, mint, etc.). The endpoint returns the *raw
//!    unsigned transaction message* as base64.
//! 2. The browser uses the user's Solana wallet adapter (Phantom,
//!    Backpack, Solflare, …) to sign the message.
//! 3. The browser POSTs the signed transaction back to
//!    `/api/solana/submit_signed_tx`, which forwards it to the chain
//!    via `sendTransaction`.
//!
//! The bot never holds the user's key; the dashboard never has to
//! understand on-chain instruction encoding. The bot's role is purely
//! to encode the right instruction bytes against the configured program
//! id and current blockhash.

use anyhow::{anyhow, Context, Result};
use axum::{
    http::StatusCode,
    response::{IntoResponse, Json},
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use solana_sdk::{
    instruction::{AccountMeta, Instruction},
    message::Message,
    pubkey::Pubkey,
    system_program,
    transaction::Transaction,
};
use spl_associated_token_account::get_associated_token_address;
use std::env;
use std::str::FromStr;
use std::sync::OnceLock;
use std::time::Duration;

use crate::web3::chains::solana::presets;

const SEED_PROTOCOL_CONFIG: &[u8] = b"protocol-config";
const SEED_USER_VAULT: &[u8] = b"user-vault";
const SEED_VAULT_AUTHORITY: &[u8] = b"vault-authority";
const SEED_RISK_CONFIG: &[u8] = b"risk-config";

const SPL_TOKEN_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
const ASSOCIATED_TOKEN_PROGRAM_ID: Pubkey =
    solana_sdk::pubkey!("ATokenGPvbdGVxr1b2hvZbsiqW5xWH25efTNsLJA8knL");

fn program_id() -> Result<Pubkey, String> {
    let s = env::var("EPOCHAL_SWAP_PROGRAM_ID")
        .unwrap_or_else(|_| "EpochSWaP1111111111111111111111111111111111".to_string());
    Pubkey::from_str(s.trim()).map_err(|e| format!("invalid EPOCHAL_SWAP_PROGRAM_ID: {e}"))
}

fn rpc_url() -> String {
    env::var("SOLANA_RPC_HTTP")
        .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string())
}

fn settlement_mint() -> Pubkey {
    env::var("SOLANA_SETTLEMENT_MINT")
        .or_else(|_| env::var("SOLANA_AUDD_MINT"))
        .ok()
        .and_then(|s| Pubkey::from_str(s.trim()).ok())
        .unwrap_or(presets::audd::MAINNET_MINT)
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

fn anchor_ix_discriminator(name: &str) -> [u8; 8] {
    let mut h = Sha256::new();
    h.update(format!("global:{name}").as_bytes());
    let d = h.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&d[..8]);
    out
}

fn user_vault_pda(program: &Pubkey, owner: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_USER_VAULT, owner.as_ref()], program).0
}
fn vault_authority_pda(program: &Pubkey, vault: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_VAULT_AUTHORITY, vault.as_ref()], program).0
}
fn risk_config_pda(program: &Pubkey, vault: &Pubkey) -> Pubkey {
    Pubkey::find_program_address(&[SEED_RISK_CONFIG, vault.as_ref()], program).0
}

async fn fetch_recent_blockhash() -> Result<solana_sdk::hash::Hash, String> {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getLatestBlockhash",
        "params": [{ "commitment": "confirmed" }],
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
    let parsed: Value = serde_json::from_str(&text).map_err(|e| format!("RPC body: {e}"))?;
    let blockhash_str = parsed
        .get("result")
        .and_then(|r| r.get("value"))
        .and_then(|v| v.get("blockhash"))
        .and_then(|s| s.as_str())
        .ok_or_else(|| format!("RPC missing blockhash: {text}"))?;
    solana_sdk::hash::Hash::from_str(blockhash_str).map_err(|e| format!("blockhash parse: {e}"))
}

/// Wrap an `Instruction` into an unsigned `Transaction` with `payer` as
/// the fee payer, freshly fetched blockhash, and serialise to base64.
/// The returned blob is exactly what a Solana wallet adapter expects
/// at `wallet.signTransaction(Transaction.from(base64))`.
async fn build_unsigned_tx_base64(ixs: Vec<Instruction>, payer: &Pubkey) -> Result<String, String> {
    let blockhash = fetch_recent_blockhash().await?;
    let msg = Message::new_with_blockhash(&ixs, Some(payer), &blockhash);
    let tx = Transaction::new_unsigned(msg);
    let serialized = bincode::serialize(&tx).map_err(|e| format!("serialize unsigned tx: {e}"))?;
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    Ok(STANDARD.encode(serialized))
}

fn err_resp(status: StatusCode, msg: &str) -> axum::response::Response {
    (status, Json(json!({ "error": msg }))).into_response()
}

/* ================================================================== */
/*                       initialize_user_vault                         */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct BuildInitVaultRequest {
    pub owner: String,
}

pub async fn build_init_vault_tx(Json(req): Json<BuildInitVaultRequest>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner = match Pubkey::from_str(req.owner.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let vault = user_vault_pda(&program, &owner);
    let risk = risk_config_pda(&program, &vault);

    // Anchor's `initialize_user_vault(ctx)` has empty args (just the
    // 8-byte discriminator). Account order matches the InitializeUserVault
    // struct in instructions.rs.
    let mut data = Vec::with_capacity(8);
    data.extend_from_slice(&anchor_ix_discriminator("initialize_user_vault"));

    let ix = Instruction {
        program_id: program,
        accounts: vec![
            AccountMeta::new(owner, true),  // payer + signer
            AccountMeta::new(vault, false), // user_vault PDA being init'd
            AccountMeta::new(risk, false),  // risk_config PDA being init'd
            AccountMeta::new_readonly(system_program::ID, false),
        ],
        data,
    };

    match build_unsigned_tx_base64(vec![ix], &owner).await {
        Ok(b64) => Json(json!({
            "unsigned_tx_base64": b64,
            "vault_pda": vault.to_string(),
            "risk_config_pda": risk.to_string(),
            "instructions": [{ "name": "initialize_user_vault" }],
        }))
        .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, &e),
    }
}

/* ================================================================== */
/*                              deposit                                */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct BuildDepositRequest {
    pub owner: String,
    pub mint: String,
    /// Raw amount in mint base units. For AUDD (6 decimals), `1000000`
    /// is 1 AUDD.
    pub amount: u64,
}

pub async fn build_deposit_tx(Json(req): Json<BuildDepositRequest>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner = match Pubkey::from_str(req.owner.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let mint = match Pubkey::from_str(req.mint.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid mint: {e}")),
    };
    let vault = user_vault_pda(&program, &owner);
    let vault_authority = vault_authority_pda(&program, &vault);
    let user_ata = get_associated_token_address(&owner, &mint);
    let vault_ata = get_associated_token_address(&vault_authority, &mint);

    let mut data = Vec::with_capacity(8 + 8);
    data.extend_from_slice(&anchor_ix_discriminator("deposit"));
    data.extend_from_slice(&req.amount.to_le_bytes());

    let ix = Instruction {
        program_id: program,
        accounts: vec![
            AccountMeta::new(owner, true),  // user (signer + payer)
            AccountMeta::new(vault, false), // user_vault
            AccountMeta::new_readonly(mint, false),
            AccountMeta::new(user_ata, false), // user_token_account
            AccountMeta::new(vault_ata, false), // vault_token_account
            AccountMeta::new_readonly(vault_authority, false),
            AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
        ],
        data,
    };

    match build_unsigned_tx_base64(vec![ix], &owner).await {
        Ok(b64) => Json(json!({
            "unsigned_tx_base64": b64,
            "vault_pda": vault.to_string(),
            "vault_token_account": vault_ata.to_string(),
            "instructions": [{ "name": "deposit", "amount_raw": req.amount }],
            "note": "The vault_token_account must already exist. If this is the user's first deposit of this mint, the dashboard should also include an associated-token-account create instruction (idempotent) before the deposit."
        }))
        .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, &e),
    }
}

/* ================================================================== */
/*                             withdraw                                */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct BuildWithdrawRequest {
    pub owner: String,
    pub mint: String,
    pub amount: u64,
}

pub async fn build_withdraw_tx(Json(req): Json<BuildWithdrawRequest>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner = match Pubkey::from_str(req.owner.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let mint = match Pubkey::from_str(req.mint.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid mint: {e}")),
    };
    let vault = user_vault_pda(&program, &owner);
    let vault_authority = vault_authority_pda(&program, &vault);
    let user_ata = get_associated_token_address(&owner, &mint);
    let vault_ata = get_associated_token_address(&vault_authority, &mint);

    let mut data = Vec::with_capacity(8 + 8);
    data.extend_from_slice(&anchor_ix_discriminator("withdraw"));
    data.extend_from_slice(&req.amount.to_le_bytes());

    let ix = Instruction {
        program_id: program,
        accounts: vec![
            AccountMeta::new_readonly(owner, true), // user (signer only, not writable)
            AccountMeta::new(vault, false),
            AccountMeta::new_readonly(mint, false),
            AccountMeta::new(vault_ata, false),
            AccountMeta::new(user_ata, false),
            AccountMeta::new_readonly(vault_authority, false),
            AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
        ],
        data,
    };

    match build_unsigned_tx_base64(vec![ix], &owner).await {
        Ok(b64) => Json(json!({
            "unsigned_tx_base64": b64,
            "vault_pda": vault.to_string(),
            "vault_token_account": vault_ata.to_string(),
            "instructions": [{ "name": "withdraw", "amount_raw": req.amount }],
        }))
        .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, &e),
    }
}

/* ================================================================== */
/*                         update_risk_config                          */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct BuildUpdateRiskConfigRequest {
    pub owner: String,
    pub max_position_per_settle: u64,
    pub max_daily_loss: u64,
    pub allowed_mints: Vec<String>,
}

pub async fn build_update_risk_config_tx(
    Json(req): Json<BuildUpdateRiskConfigRequest>,
) -> impl IntoResponse {
    if req.allowed_mints.len() > 8 {
        return err_resp(
            StatusCode::BAD_REQUEST,
            "allowed_mints exceeds RISK_ALLOWLIST_MAX (8)",
        );
    }
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let owner = match Pubkey::from_str(req.owner.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid owner: {e}")),
    };
    let mut parsed_mints = Vec::with_capacity(req.allowed_mints.len());
    for s in &req.allowed_mints {
        match Pubkey::from_str(s.trim()) {
            Ok(p) => parsed_mints.push(p),
            Err(e) => {
                return err_resp(StatusCode::BAD_REQUEST, &format!("invalid mint '{s}': {e}"))
            }
        }
    }
    let vault = user_vault_pda(&program, &owner);
    let risk = risk_config_pda(&program, &vault);

    // Encode: discriminator || u64 || u64 || u32 LE count || N×Pubkey (32 bytes each).
    let mut data = Vec::with_capacity(8 + 8 + 8 + 4 + parsed_mints.len() * 32);
    data.extend_from_slice(&anchor_ix_discriminator("update_risk_config"));
    data.extend_from_slice(&req.max_position_per_settle.to_le_bytes());
    data.extend_from_slice(&req.max_daily_loss.to_le_bytes());
    data.extend_from_slice(&(parsed_mints.len() as u32).to_le_bytes());
    for pk in &parsed_mints {
        data.extend_from_slice(pk.as_ref());
    }

    let ix = Instruction {
        program_id: program,
        accounts: vec![
            AccountMeta::new_readonly(owner, true),  // user signer
            AccountMeta::new_readonly(vault, false), // read-only
            AccountMeta::new(risk, false),           // mut
        ],
        data,
    };

    match build_unsigned_tx_base64(vec![ix], &owner).await {
        Ok(b64) => Json(json!({
            "unsigned_tx_base64": b64,
            "vault_pda": vault.to_string(),
            "risk_config_pda": risk.to_string(),
            "instructions": [{
                "name": "update_risk_config",
                "max_position_per_settle": req.max_position_per_settle,
                "max_daily_loss": req.max_daily_loss,
                "allowed_mints_count": parsed_mints.len(),
            }],
        }))
        .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, &e),
    }
}

/* ================================================================== */
/*                             relay_swap                              */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct BuildRelaySwapRequest {
    pub user: String,
    pub mint_in: String,
    pub mint_out: String,
    pub amount_in: u64,
    /// Slippage in basis points (e.g. 50 = 0.5%). Default 50.
    #[serde(default)]
    pub slippage_bps: Option<u16>,
}

#[derive(Debug, Deserialize)]
struct JupiterRouteAccount {
    pubkey: String,
    #[serde(rename = "isSigner", default)]
    is_signer: bool,
    #[serde(rename = "isWritable", default)]
    is_writable: bool,
}

#[derive(Debug, Deserialize)]
struct JupiterSwapInstructionInner {
    #[serde(rename = "programId")]
    program_id: String,
    accounts: Vec<JupiterRouteAccount>,
    /// Base64-encoded calldata.
    data: String,
}

#[derive(Debug, Deserialize)]
struct JupiterSwapInstructionsResp {
    #[serde(rename = "swapInstruction")]
    swap_instruction: JupiterSwapInstructionInner,
}

pub async fn build_relay_swap_tx(Json(req): Json<BuildRelaySwapRequest>) -> impl IntoResponse {
    let program = match program_id() {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::INTERNAL_SERVER_ERROR, &e),
    };
    let user = match Pubkey::from_str(req.user.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid user: {e}")),
    };
    let mint_in = match Pubkey::from_str(req.mint_in.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid mint_in: {e}")),
    };
    let mint_out = match Pubkey::from_str(req.mint_out.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_REQUEST, &format!("invalid mint_out: {e}")),
    };
    let slippage_bps = req.slippage_bps.unwrap_or(50);

    // 1. Hit Jupiter /quote with the user as the wallet — Jupiter
    //    builds the route plan against the user's ATAs.
    let quote: Value = match http_client()
        .get("https://quote-api.jup.ag/v6/quote")
        .query(&[
            ("inputMint", mint_in.to_string()),
            ("outputMint", mint_out.to_string()),
            ("amount", req.amount_in.to_string()),
            ("slippageBps", slippage_bps.to_string()),
            ("swapMode", "ExactIn".to_string()),
        ])
        .send()
        .await
    {
        Ok(r) => match r.json::<Value>().await {
            Ok(v) => v,
            Err(e) => {
                return err_resp(
                    StatusCode::BAD_GATEWAY,
                    &format!("jupiter /quote parse: {e}"),
                )
            }
        },
        Err(e) => return err_resp(StatusCode::BAD_GATEWAY, &format!("jupiter /quote: {e}")),
    };
    let other_amount = quote
        .get("otherAmountThreshold")
        .and_then(|v| v.as_str())
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or(0);

    // 2. Hit Jupiter /swap-instructions with userPublicKey = the user.
    let body = serde_json::json!({
        "quoteResponse": quote,
        "userPublicKey": user.to_string(),
        "wrapAndUnwrapSol": false,
    });
    let ji: JupiterSwapInstructionsResp = match http_client()
        .post("https://quote-api.jup.ag/v6/swap-instructions")
        .json(&body)
        .send()
        .await
    {
        Ok(r) => match r.json().await {
            Ok(v) => v,
            Err(e) => {
                return err_resp(
                    StatusCode::BAD_GATEWAY,
                    &format!("jupiter /swap-instructions parse: {e}"),
                )
            }
        },
        Err(e) => {
            return err_resp(
                StatusCode::BAD_GATEWAY,
                &format!("jupiter /swap-instructions: {e}"),
            )
        }
    };
    let jupiter_program = match Pubkey::from_str(ji.swap_instruction.program_id.trim()) {
        Ok(p) => p,
        Err(e) => return err_resp(StatusCode::BAD_GATEWAY, &format!("jupiter programId: {e}")),
    };
    let jupiter_data = {
        use base64::{engine::general_purpose::STANDARD, Engine as _};
        match STANDARD.decode(&ji.swap_instruction.data) {
            Ok(b) => b,
            Err(e) => return err_resp(StatusCode::BAD_GATEWAY, &format!("jupiter data b64: {e}")),
        }
    };

    let user_ata_in = get_associated_token_address(&user, &mint_in);
    let user_ata_out = get_associated_token_address(&user, &mint_out);

    // 3. Translate Jupiter's account list into the program's remaining_accounts.
    let mut remaining: Vec<AccountMeta> = Vec::with_capacity(ji.swap_instruction.accounts.len());
    for a in &ji.swap_instruction.accounts {
        let pk = match Pubkey::from_str(a.pubkey.trim()) {
            Ok(p) => p,
            Err(e) => return err_resp(StatusCode::BAD_GATEWAY, &format!("jupiter account: {e}")),
        };
        remaining.push(AccountMeta {
            pubkey: pk,
            is_signer: a.is_signer,
            is_writable: a.is_writable,
        });
    }

    // 4. Encode the relay_swap instruction data.
    let mut data = Vec::with_capacity(8 + 8 + 8 + 4 + jupiter_data.len());
    data.extend_from_slice(&anchor_ix_discriminator("relay_swap"));
    data.extend_from_slice(&req.amount_in.to_le_bytes());
    data.extend_from_slice(&other_amount.to_le_bytes());
    data.extend_from_slice(&(jupiter_data.len() as u32).to_le_bytes());
    data.extend_from_slice(&jupiter_data);

    let config_pda = Pubkey::find_program_address(&[SEED_PROTOCOL_CONFIG], &program).0;

    // Static accounts must match Anchor's RelaySwap struct ordering.
    let mut accounts: Vec<AccountMeta> = vec![
        AccountMeta::new_readonly(config_pda, false),
        AccountMeta::new(user, true), // signer + writable
        AccountMeta::new_readonly(mint_in, false),
        AccountMeta::new_readonly(mint_out, false),
        AccountMeta::new(user_ata_in, false),
        AccountMeta::new(user_ata_out, false),
        AccountMeta::new_readonly(jupiter_program, false),
        AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
    ];
    accounts.extend(remaining);

    let ix = Instruction {
        program_id: program,
        accounts,
        data,
    };

    match build_unsigned_tx_base64(vec![ix], &user).await {
        Ok(b64) => Json(json!({
            "unsigned_tx_base64": b64,
            "user_ata_in": user_ata_in.to_string(),
            "user_ata_out": user_ata_out.to_string(),
            "expected_amount_out": other_amount.to_string(),
            "instructions": [{
                "name": "relay_swap",
                "amount_in": req.amount_in,
                "min_amount_out": other_amount,
            }],
            "note": "No-fee, no-vault relay. User signs the returned transaction with their wallet."
        }))
        .into_response(),
        Err(e) => err_resp(StatusCode::BAD_GATEWAY, &e),
    }
}

/* ================================================================== */
/*                          submit_signed_tx                            */
/* ================================================================== */

#[derive(Debug, Deserialize)]
pub struct SubmitSignedTxRequest {
    /// Wallet-signed transaction, base64-encoded. Same shape the
    /// browser wallet returns from `signTransaction`.
    pub signed_tx_base64: String,
}

pub async fn submit_signed_tx(Json(req): Json<SubmitSignedTxRequest>) -> impl IntoResponse {
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "sendTransaction",
        "params": [
            req.signed_tx_base64,
            { "encoding": "base64", "skipPreflight": false, "preflightCommitment": "confirmed" }
        ],
    });
    let resp = match http_client().post(&rpc_url()).json(&body).send().await {
        Ok(r) => r,
        Err(e) => {
            return err_resp(
                StatusCode::BAD_GATEWAY,
                &format!("sendTransaction failed: {e}"),
            )
        }
    };
    let text = resp.text().await.unwrap_or_default();
    let parsed: Value = match serde_json::from_str(&text) {
        Ok(v) => v,
        Err(e) => return err_resp(StatusCode::BAD_GATEWAY, &format!("RPC body: {e}")),
    };
    if let Some(err) = parsed.get("error") {
        return err_resp(StatusCode::BAD_GATEWAY, &format!("{err}"));
    }
    let signature = match parsed.get("result").and_then(|v| v.as_str()) {
        Some(s) => s.to_string(),
        None => {
            return err_resp(
                StatusCode::BAD_GATEWAY,
                &format!("RPC missing result: {text}"),
            )
        }
    };
    Json(json!({
        "signature": signature,
        "explorer_url": format!("https://solscan.io/tx/{signature}"),
    }))
    .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_ix_discriminator_matches_known_deposit_value() {
        // Independently computed:
        //   $ python3 -c 'import hashlib; print(hashlib.sha256(b"global:deposit").digest()[:8].hex())'
        //   f223c68952e1f2b6
        assert_eq!(
            anchor_ix_discriminator("deposit"),
            [0xf2, 0x23, 0xc6, 0x89, 0x52, 0xe1, 0xf2, 0xb6]
        );
        // Sanity: every name produces a deterministic 8-byte discriminator.
        for n in [
            "deposit",
            "withdraw",
            "initialize_user_vault",
            "update_risk_config",
        ] {
            assert_eq!(anchor_ix_discriminator(n).len(), 8);
        }
    }

    #[test]
    fn update_risk_config_encoding_layout() {
        // discriminator || u64 LE || u64 LE || u32 LE len || N×32 bytes
        let mut buf = Vec::new();
        buf.extend_from_slice(&anchor_ix_discriminator("update_risk_config"));
        buf.extend_from_slice(&1_000u64.to_le_bytes());
        buf.extend_from_slice(&500u64.to_le_bytes());
        buf.extend_from_slice(&1u32.to_le_bytes());
        let m = [9u8; 32];
        buf.extend_from_slice(&m);
        assert_eq!(buf.len(), 8 + 8 + 8 + 4 + 32);
    }
}
