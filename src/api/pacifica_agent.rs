//! Solana Perps onboarding: turn "connect wallet + sign once" into a stored
//! credential. No exchange account to open, no API key to paste. The markets
//! are Pacifica's (a perpetuals exchange on Solana); `pacifica` is the id.
//!
//! 1. `POST /api/brokers/pacifica/agent/prepare`: we generate an agent
//!    keypair and return the exact `bind_agent_wallet` message for the user's
//!    Solana wallet to sign, plus the agent key SEALED under the user's tenant
//!    key. Nothing is stored server-side yet, so this is safe across replicas
//!    and abandoned flows leave no residue.
//! 2. The wallet signs the message bytes (`signMessage`).
//! 3. `POST /api/brokers/pacifica/agent/confirm`: we unseal the agent key,
//!    check the signature really is this wallet's, submit the binding to the
//!    venue, then store the credential through the normal `create_credential`
//!    path (exchange cap + key scope check + vault encryption all apply).
//!
//! What the agent can do: place and cancel orders, set leverage and margin
//! mode, and (per the venue's API) request a withdrawal, which pays USDC back
//! to the account's own wallet and nowhere else. We never call the withdrawal
//! endpoint. The wallet's own key never reaches us.

use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use solana_sdk::pubkey::Pubkey;
use solana_sdk::signature::{Keypair, Signature, Signer};
use std::str::FromStr;
use tracing::{info, warn};
use uuid::Uuid;

use crate::api::credentials::{create_credential, CreateCredentialRequest, CredentialResponse};
use crate::api::AppState;
use crate::brokers::pacifica::signing_message;
use crate::security::auth::UserInfo;
use crate::security::tenant_keys::{tenant_decrypt_default, tenant_encrypt_default, KeyScope};

const MAINNET_BIND: &str = "https://api.pacifica.fi/api/v1/agent/bind";
const TESTNET_BIND: &str = "https://test-api.pacifica.fi/api/v1/agent/bind";
/// How long the user has to sign in their wallet. It is part of the signed
/// message, so the venue refuses the binding once it has passed.
const SIGN_WINDOW_MS: u64 = 5 * 60 * 1000;

#[derive(Debug, Deserialize)]
pub struct PrepareRequest {
    pub wallet_address: String,
    pub org_id: Option<Uuid>,
    #[serde(default)]
    pub is_testnet: bool,
}

#[derive(Debug, Serialize)]
pub struct PrepareResponse {
    pub agent_address: String,
    /// The exact text the wallet must sign, as UTF-8 bytes, unchanged.
    pub message: String,
    /// Agent key + binding parameters, encrypted under the user's tenant key.
    pub sealed: String,
    /// Milliseconds the user has to sign before starting over.
    pub expires_in_ms: u64,
}

#[derive(Debug, Serialize, Deserialize)]
struct SealedAgent {
    wallet: String,
    agent_key: String,
    agent_address: String,
    timestamp: u64,
    is_testnet: bool,
    org_id: Option<Uuid>,
}

#[derive(Debug, Deserialize)]
pub struct ConfirmRequest {
    pub sealed: String,
    /// The wallet's 64-byte signature over `message`: base58, or hex.
    pub signature: String,
    pub label: Option<String>,
}

fn bad_request(message: impl Into<String>) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": "bad_request", "message": message.into() })))
        .into_response()
}

/// The message a wallet signs to bind `agent_address` to its account.
fn bind_message(sealed: &SealedAgent) -> String {
    signing_message(
        "bind_agent_wallet",
        sealed.timestamp,
        SIGN_WINDOW_MS,
        &json!({ "agent_wallet": sealed.agent_address }),
    )
}

/// A wallet signature as sent by the browser: base58 (what Solana tools
/// print) or hex (what a byte array is easiest to send as).
fn parse_signature(raw: &str) -> Option<Signature> {
    let raw = raw.trim();
    let hex_part = raw.trim_start_matches("0x");
    let bytes = if hex_part.len() == 128 && hex_part.chars().all(|c| c.is_ascii_hexdigit()) {
        hex::decode(hex_part).ok()?
    } else {
        bs58::decode(raw).into_vec().ok()?
    };
    Signature::try_from(bytes.as_slice()).ok()
}

/// What to tell the user when the venue refuses the binding.
fn rejection_message(status: u16, reply: &Value, raw: &str) -> String {
    let reason = reply["error"].as_str().unwrap_or(raw);
    if status == 403 && reason.contains("deposit") {
        "This wallet has no account at Pacifica yet. Deposit USDC at app.pacifica.fi from this wallet, then connect again.".to_string()
    } else if status == 403 {
        "Pacifica is not available from this server's region.".to_string()
    } else if reply["error_id"] == "signature_expired" {
        "The signature expired before it was sent. Start again and sign within five minutes.".to_string()
    } else {
        format!("Pacifica rejected the binding: {}", reason.chars().take(200).collect::<String>())
    }
}

pub async fn prepare_agent(
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<PrepareRequest>,
) -> Result<Json<PrepareResponse>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    let wallet = request.wallet_address.trim().to_string();
    if Pubkey::from_str(&wallet).is_err() {
        return Err(bad_request("wallet_address must be a Solana address"));
    }

    let agent = Keypair::new();
    let sealed = SealedAgent {
        wallet,
        agent_key: agent.to_base58_string(),
        agent_address: agent.pubkey().to_string(),
        timestamp: chrono::Utc::now().timestamp_millis() as u64,
        is_testnet: request.is_testnet,
        org_id: request.org_id,
    };
    let message = bind_message(&sealed);
    let plaintext = serde_json::to_string(&sealed).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    // Sealed under the user's personal scope: the blob only ever comes back to
    // this same user, and `org_id` travels inside it for the final store.
    let blob = tenant_encrypt_default(KeyScope::for_owner(user_id, None), &plaintext)
        .await
        .map_err(|e| {
            warn!(user = %user_id, error = ?e, "solana perps prepare: seal failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?;

    Ok(Json(PrepareResponse {
        agent_address: sealed.agent_address,
        message,
        sealed: blob,
        expires_in_ms: SIGN_WINDOW_MS,
    }))
}

pub async fn confirm_agent(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<ConfirmRequest>,
) -> Result<Json<CredentialResponse>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;

    let plaintext = match tenant_decrypt_default(KeyScope::for_owner(user_id, None), &request.sealed).await {
        Ok(p) => p,
        Err(_) => return Err(bad_request("connection request expired or was issued to another account: start again")),
    };
    let sealed: SealedAgent =
        serde_json::from_str(&plaintext).map_err(|_| bad_request("malformed connection request: start again"))?;
    let now = chrono::Utc::now().timestamp_millis() as u64;
    if now.saturating_sub(sealed.timestamp) > SIGN_WINDOW_MS {
        return Err(bad_request("connection request expired: start again"));
    }

    // Check the signature here first: a wallet that signs in another format
    // (some hardware wallets wrap the message) gets a clear answer, and a
    // signature from a different wallet never reaches the venue.
    let signature = parse_signature(&request.signature).ok_or_else(|| bad_request("signature must be 64 bytes"))?;
    let wallet_key = Pubkey::from_str(&sealed.wallet).map_err(|_| bad_request("malformed connection request: start again"))?;
    let message = bind_message(&sealed);
    if !signature.verify(wallet_key.as_ref(), message.as_bytes()) {
        return Err(bad_request(
            "That signature is not this wallet's signature of the message. Sign with the same wallet you connected.",
        ));
    }

    let url = if sealed.is_testnet { TESTNET_BIND } else { MAINNET_BIND };
    let body = json!({
        "account": sealed.wallet,
        "signature": signature.to_string(),
        "timestamp": sealed.timestamp,
        "expiry_window": SIGN_WINDOW_MS,
        "agent_wallet": sealed.agent_address,
    });
    let sent = crate::brokers::http_client::build_low_latency_client().post(url).json(&body).send().await;
    let (status, raw) = match sent {
        Ok(resp) => (resp.status().as_u16(), resp.text().await.unwrap_or_default()),
        Err(error) => {
            warn!(user = %user_id, %error, "solana perps bind: request failed");
            return Err((
                StatusCode::BAD_GATEWAY,
                Json(json!({ "error": "venue_unreachable", "message": "Could not reach Pacifica. Try again in a moment." })),
            )
                .into_response());
        }
    };
    let reply: Value = serde_json::from_str(&raw).unwrap_or(Value::Null);
    if !(200..300).contains(&status) || reply["success"] == json!(false) {
        warn!(user = %user_id, status, reply = %raw.chars().take(300).collect::<String>(), "solana perps bind rejected");
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "pacifica_rejected", "message": rejection_message(status, &reply, &raw) })),
        )
            .into_response());
    }
    info!(user = %user_id, agent = %sealed.agent_address, "solana perps agent bound");

    let label = request.label.filter(|l| !l.trim().is_empty()).unwrap_or_else(|| {
        let w = &sealed.wallet;
        let network = if sealed.is_testnet { " (test network)" } else { "" };
        format!("Solana Perps {}…{}{network}", &w[..4], &w[w.len() - 4..])
    });
    create_credential(
        State(app_state),
        Extension(user),
        JsonBody(CreateCredentialRequest {
            org_id: sealed.org_id,
            broker: "pacifica".to_string(),
            label,
            api_key: sealed.wallet,
            secret_key: sealed.agent_key,
            passphrase: None,
            is_testnet: Some(sealed.is_testnet),
        }),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sealed_for(wallet: &Keypair, agent: &Keypair) -> SealedAgent {
        SealedAgent {
            wallet: wallet.pubkey().to_string(),
            agent_key: agent.to_base58_string(),
            agent_address: agent.pubkey().to_string(),
            timestamp: 1_800_000_000_000,
            is_testnet: false,
            org_id: None,
        }
    }

    #[test]
    fn bind_message_names_the_agent_and_the_sign_window() {
        let (wallet, agent) = (Keypair::new(), Keypair::new());
        let sealed = sealed_for(&wallet, &agent);
        assert_eq!(
            bind_message(&sealed),
            format!(
                r#"{{"data":{{"agent_wallet":"{}"}},"expiry_window":300000,"timestamp":1800000000000,"type":"bind_agent_wallet"}}"#,
                agent.pubkey()
            )
        );
    }

    #[test]
    fn a_wallet_signature_is_read_from_base58_or_hex_and_checked_against_the_wallet() {
        let (wallet, agent, stranger) = (Keypair::new(), Keypair::new(), Keypair::new());
        let message = bind_message(&sealed_for(&wallet, &agent));
        let signature = wallet.sign_message(message.as_bytes());
        let from_base58 = parse_signature(&signature.to_string()).unwrap();
        let from_hex = parse_signature(&hex::encode(signature.as_ref())).unwrap();
        assert_eq!(from_base58, signature);
        assert_eq!(from_hex, signature);
        assert!(from_hex.verify(wallet.pubkey().as_ref(), message.as_bytes()));
        // Someone else's signature of the same message does not pass.
        let other = stranger.sign_message(message.as_bytes());
        assert!(!other.verify(wallet.pubkey().as_ref(), message.as_bytes()));
        assert!(parse_signature("abc").is_none());
        assert!(parse_signature("").is_none());
    }

    #[test]
    fn rejections_are_explained() {
        let no_account = json!({ "error": "Invalid account. Account must have registered with platform by completing their first deposit.", "code": 403 });
        assert!(rejection_message(403, &no_account, "").contains("Deposit USDC"));
        let region = json!({ "error": "Forbidden", "code": 403 });
        assert!(rejection_message(403, &region, "").contains("region"));
        let expired = json!({ "error": "x", "error_id": "signature_expired" });
        assert!(rejection_message(400, &expired, "").contains("expired"));
        assert!(rejection_message(400, &json!({ "error": "Bad thing" }), "").ends_with("Bad thing"));
    }

    /// Sets up an account on the venue's TEST network (Solana devnet), end to
    /// end and with test funds only: mints test dollars from the venue's
    /// devnet faucet, deposits them, then binds a new agent key with the same
    /// message and request body the connect screen uses. Devnet addresses are
    /// hard-coded, so this cannot touch the main network.
    ///   PACIFICA_TEST_WALLET_FILE  a devnet keypair file holding a little devnet SOL
    ///   PACIFICA_TEST_AGENT_FILE   where to write the new agent's secret key
    /// `cargo test --lib pacifica_testnet_fund_and_bind -- --ignored --nocapture`
    #[tokio::test]
    #[ignore]
    async fn pacifica_testnet_fund_and_bind() {
        use solana_client::nonblocking::rpc_client::RpcClient;
        use solana_sdk::instruction::{AccountMeta, Instruction};
        use solana_sdk::signature::read_keypair_file;
        use solana_sdk::transaction::Transaction;
        use spl_associated_token_account::get_associated_token_address;

        const API: &str = "https://test-api.pacifica.fi/api/v1";
        let wallet_file = std::env::var("PACIFICA_TEST_WALLET_FILE").expect("PACIFICA_TEST_WALLET_FILE");
        let agent_file = std::env::var("PACIFICA_TEST_AGENT_FILE").expect("PACIFICA_TEST_AGENT_FILE");
        let wallet = read_keypair_file(&wallet_file).expect("a keypair file");
        let user = wallet.pubkey();
        let http = reqwest::Client::new();
        let account_exists = || async {
            let reply = http.get(format!("{API}/account?account={user}")).send().await.unwrap();
            let status = reply.status();
            let text = reply.text().await.unwrap();
            println!("account lookup: {status} {}", text.chars().take(300).collect::<String>());
            status.is_success() && !text.contains("\"success\":false")
        };

        if !account_exists().await {
            // The venue's devnet program, its test-dollar mint and its state account.
            let program = Pubkey::from_str("peRPsYCcB1J9jvrs29jiGdjkytxs8uHLmSPLKKP9ptm").unwrap();
            let mint = Pubkey::from_str("USDPqRbLidFGufty2s3oizmDEKdqx7ePTqzDMbf5ZKM").unwrap();
            let central_state = Pubkey::from_str("2zPRq1Qvdq5A4Ld6WsH7usgCge4ApZRYfhhf5VAjfXxv").unwrap();
            let vault = Pubkey::from_str("5SDFdHZGTZbyRYu54CgmRkCGnPHC5pYaN27p7XGLqnBs").unwrap();
            assert_eq!(Pubkey::find_program_address(&[b"central_state"], &program).0, central_state);
            assert_eq!(get_associated_token_address(&central_state, &mint), vault);
            let user_account = Pubkey::find_program_address(&[b"user_account", user.as_ref()], &program).0;
            let event_authority = Pubkey::find_program_address(&[b"__event_authority"], &program).0;
            let user_tokens = get_associated_token_address(&user, &mint);
            let ata_program = spl_associated_token_account::id();
            let system = solana_sdk::system_program::id();
            let data = |discriminator: [u8; 8], dollars: u64| {
                let mut bytes = discriminator.to_vec();
                bytes.extend_from_slice(&(dollars * 1_000_000).to_le_bytes());
                bytes
            };
            let mint_test_dollars = Instruction {
                program_id: program,
                accounts: vec![
                    AccountMeta::new(user, true),
                    AccountMeta::new(user_account, false),
                    AccountMeta::new(user_tokens, false),
                    AccountMeta::new(mint, false),
                    AccountMeta::new_readonly(central_state, false),
                    AccountMeta::new_readonly(ata_program, false),
                    AccountMeta::new_readonly(spl_token::id(), false),
                    AccountMeta::new_readonly(system, false),
                ],
                data: data([118, 144, 78, 118, 155, 214, 185, 186], 10_000),
            };
            let deposit = Instruction {
                program_id: program,
                accounts: vec![
                    AccountMeta::new(user, true),
                    AccountMeta::new(user_tokens, false),
                    AccountMeta::new(central_state, false),
                    AccountMeta::new(vault, false),
                    AccountMeta::new_readonly(spl_token::id(), false),
                    AccountMeta::new_readonly(ata_program, false),
                    AccountMeta::new_readonly(mint, false),
                    AccountMeta::new_readonly(system, false),
                    AccountMeta::new_readonly(event_authority, false),
                    AccountMeta::new_readonly(program, false),
                ],
                data: data([242, 35, 198, 137, 82, 225, 242, 182], 5_000),
            };
            let rpc = RpcClient::new("https://api.devnet.solana.com".to_string());
            for (name, instruction) in [("mint test dollars", mint_test_dollars), ("deposit", deposit)] {
                let blockhash = rpc.get_latest_blockhash().await.unwrap();
                let tx = Transaction::new_signed_with_payer(&[instruction], Some(&user), &[&wallet], blockhash);
                let signature = rpc.send_and_confirm_transaction(&tx).await.unwrap_or_else(|e| panic!("{name}: {e}"));
                println!("{name}: {signature}");
            }
            let mut ready = false;
            for _ in 0..30 {
                tokio::time::sleep(std::time::Duration::from_secs(3)).await;
                if account_exists().await {
                    ready = true;
                    break;
                }
            }
            assert!(ready, "the venue did not credit the deposit within 90 seconds");
        }

        // Bind a fresh agent exactly as confirm_agent does.
        let agent = Keypair::new();
        let mut sealed = sealed_for(&wallet, &agent);
        sealed.timestamp = chrono::Utc::now().timestamp_millis() as u64;
        sealed.is_testnet = true;
        let signature = wallet.sign_message(bind_message(&sealed).as_bytes());
        let body = json!({
            "account": sealed.wallet,
            "signature": signature.to_string(),
            "timestamp": sealed.timestamp,
            "expiry_window": SIGN_WINDOW_MS,
            "agent_wallet": sealed.agent_address,
        });
        let reply = http.post(TESTNET_BIND).json(&body).send().await.unwrap();
        let status = reply.status();
        let text = reply.text().await.unwrap();
        println!("bind: {status} {text}");
        assert!(status.is_success() && !text.contains("\"success\":false"), "bind refused");
        std::fs::write(&agent_file, agent.to_base58_string()).unwrap();
        println!("account {user}; agent {} bound; key written to the agent file", agent.pubkey());
    }
}
