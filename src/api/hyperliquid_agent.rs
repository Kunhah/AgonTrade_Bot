//! Hyperliquid onboarding: turn "connect wallet + sign once" into a stored,
//! trade-only credential. No exchange account, no API key to paste.
//!
//! 1. `POST /api/brokers/hyperliquid/agent/prepare` — we generate an agent
//!    keypair and return the EIP-712 `approveAgent` message for the user's
//!    wallet to sign, plus the agent key SEALED under the user's tenant key.
//!    Nothing is stored server-side yet, so this is safe across replicas and
//!    abandoned flows leave no residue.
//! 2. The wallet signs the typed data (`eth_signTypedData_v4`).
//! 3. `POST /api/brokers/hyperliquid/agent/confirm` — we unseal the agent key,
//!    submit the signed approval to Hyperliquid, then store the credential
//!    through the normal `create_credential` path (exchange cap + withdrawal
//!    scope check + vault encryption all apply).
//!
//! The agent can place and cancel orders but Hyperliquid does not let it
//! withdraw or transfer — the user's funds only ever leave via their own wallet.

use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use ethers::core::rand::thread_rng;
use ethers::signers::{LocalWallet, Signer};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tracing::{info, warn};
use uuid::Uuid;

use crate::api::credentials::{create_credential, CreateCredentialRequest, CredentialResponse};
use crate::api::AppState;
use crate::security::auth::UserInfo;
use crate::security::tenant_keys::{tenant_decrypt_default, tenant_encrypt_default, KeyScope};

const MAINNET_EXCHANGE: &str = "https://api.hyperliquid.xyz/exchange";
const TESTNET_EXCHANGE: &str = "https://api.hyperliquid-testnet.xyz/exchange";
/// How long a prepared approval stays valid before the user must start over.
const PREPARE_TTL_MS: i64 = 10 * 60 * 1000;
/// Hyperliquid caps agent names; the brand names we pass fit comfortably.
const MAX_AGENT_NAME: usize = 16;

#[derive(Debug, Deserialize)]
pub struct PrepareRequest {
    pub wallet_address: String,
    /// The wallet's active chain id. MetaMask refuses typed data whose domain
    /// chainId differs from the active chain, and Hyperliquid accepts any
    /// `signatureChainId`, so we sign on whatever chain the user is on.
    pub chain_id: u64,
    pub agent_name: Option<String>,
    pub org_id: Option<Uuid>,
    #[serde(default)]
    pub is_testnet: bool,
}

#[derive(Debug, Serialize)]
pub struct PrepareResponse {
    pub agent_address: String,
    /// Full EIP-712 payload for `eth_signTypedData_v4`.
    pub typed_data: Value,
    /// Agent key + approval parameters, encrypted under the user's tenant key.
    pub sealed: String,
    /// Present when the platform charges a builder fee: a second EIP-712
    /// message approving it, shown to the user as the max fee rate.
    pub builder_typed_data: Option<Value>,
    /// Human-readable max builder fee, e.g. "0.01%".
    pub builder_fee: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
struct SealedAgent {
    wallet: String,
    agent_key: String,
    agent_address: String,
    agent_name: String,
    nonce: u64,
    chain_id: u64,
    is_testnet: bool,
    org_id: Option<Uuid>,
    /// Builder address + max fee rate the user was asked to approve.
    #[serde(default)]
    builder: Option<(String, String)>,
}

#[derive(Debug, Deserialize)]
pub struct ConfirmRequest {
    pub sealed: String,
    /// 65-byte 0x-hex signature from the wallet.
    pub signature: String,
    /// Signature over `builder_typed_data`, when one was issued.
    pub builder_signature: Option<String>,
    pub label: Option<String>,
}

fn bad_request(message: impl Into<String>) -> Response {
    (StatusCode::BAD_REQUEST, Json(json!({ "error": "bad_request", "message": message.into() })))
        .into_response()
}

fn is_evm_address(s: &str) -> bool {
    s.len() == 42 && s.starts_with("0x") && s[2..].chars().all(|c| c.is_ascii_hexdigit())
}

fn hyperliquid_chain(is_testnet: bool) -> &'static str {
    if is_testnet { "Testnet" } else { "Mainnet" }
}

/// Tenths of a bp → Hyperliquid's percent string (10 → "0.01%").
fn fee_rate_percent(tenths_bps: u64) -> String {
    format!("{}%", rust_decimal::Decimal::new(tenths_bps as i64, 3).normalize())
}

fn user_signed_domain(chain_id: u64) -> Value {
    json!({
        "name": "HyperliquidSignTransaction",
        "version": "1",
        "chainId": chain_id,
        "verifyingContract": "0x0000000000000000000000000000000000000000"
    })
}

const EIP712_DOMAIN_TYPE: &str = r#"[
    { "name": "name", "type": "string" },
    { "name": "version", "type": "string" },
    { "name": "chainId", "type": "uint256" },
    { "name": "verifyingContract", "type": "address" }
]"#;

fn approve_builder_fee_typed_data(sealed: &SealedAgent, builder: &str, max_fee_rate: &str) -> Value {
    json!({
        "types": {
            "EIP712Domain": serde_json::from_str::<Value>(EIP712_DOMAIN_TYPE).unwrap(),
            "HyperliquidTransaction:ApproveBuilderFee": [
                { "name": "hyperliquidChain", "type": "string" },
                { "name": "maxFeeRate", "type": "string" },
                { "name": "builder", "type": "address" },
                { "name": "nonce", "type": "uint64" }
            ]
        },
        "primaryType": "HyperliquidTransaction:ApproveBuilderFee",
        "domain": user_signed_domain(sealed.chain_id),
        "message": {
            "hyperliquidChain": hyperliquid_chain(sealed.is_testnet),
            "maxFeeRate": max_fee_rate,
            "builder": builder,
            "nonce": builder_nonce(sealed)
        }
    })
}

/// The builder approval needs its own nonce; the agent approval's + 1.
fn builder_nonce(sealed: &SealedAgent) -> u64 {
    sealed.nonce + 1
}

/// Split a 65-byte wallet signature into Hyperliquid's {r, s, v}.
fn split_signature(signature: &str) -> Result<Value, Response> {
    let sig_bytes = hex::decode(signature.trim().trim_start_matches("0x"))
        .map_err(|_| bad_request("signature must be hex"))?;
    if sig_bytes.len() != 65 {
        return Err(bad_request("signature must be 65 bytes"));
    }
    let v = match sig_bytes[64] {
        0 | 1 => sig_bytes[64] + 27,
        other => other,
    };
    Ok(json!({
        "r": format!("0x{}", hex::encode(&sig_bytes[..32])),
        "s": format!("0x{}", hex::encode(&sig_bytes[32..64])),
        "v": v,
    }))
}

/// POST a user-signed action; Ok(()) on `status: ok`, Err(reason) otherwise.
async fn submit_user_action(is_testnet: bool, action: Value, nonce: u64, signature: Value) -> Result<(), String> {
    let url = if is_testnet { TESTNET_EXCHANGE } else { MAINNET_EXCHANGE };
    let body = json!({ "action": action, "nonce": nonce, "signature": signature });
    let resp = crate::brokers::http_client::build_low_latency_client()
        .post(url)
        .json(&body)
        .send()
        .await
        .map_err(|e| format!("request failed: {e}"))?;
    let reply: Value = resp.json().await.map_err(|e| format!("bad reply: {e}"))?;
    if reply["status"] == "ok" {
        Ok(())
    } else {
        Err(reply["response"].as_str().map(str::to_string).unwrap_or_else(|| reply.to_string()))
    }
}

fn approve_agent_typed_data(sealed: &SealedAgent) -> Value {
    json!({
        "types": {
            "EIP712Domain": [
                { "name": "name", "type": "string" },
                { "name": "version", "type": "string" },
                { "name": "chainId", "type": "uint256" },
                { "name": "verifyingContract", "type": "address" }
            ],
            "HyperliquidTransaction:ApproveAgent": [
                { "name": "hyperliquidChain", "type": "string" },
                { "name": "agentAddress", "type": "address" },
                { "name": "agentName", "type": "string" },
                { "name": "nonce", "type": "uint64" }
            ]
        },
        "primaryType": "HyperliquidTransaction:ApproveAgent",
        "domain": user_signed_domain(sealed.chain_id),
        "message": {
            "hyperliquidChain": hyperliquid_chain(sealed.is_testnet),
            "agentAddress": sealed.agent_address,
            "agentName": sealed.agent_name,
            "nonce": sealed.nonce
        }
    })
}

pub async fn prepare_agent(
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<PrepareRequest>,
) -> Result<Json<PrepareResponse>, Response> {
    let user_id = Uuid::parse_str(&user.id).map_err(|_| StatusCode::BAD_REQUEST.into_response())?;
    let wallet = request.wallet_address.trim().to_ascii_lowercase();
    if !is_evm_address(&wallet) {
        return Err(bad_request("wallet_address must be a 0x-prefixed EVM address"));
    }
    if request.chain_id == 0 {
        return Err(bad_request("chain_id is required"));
    }
    let agent_name: String = request
        .agent_name
        .as_deref()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .unwrap_or("Trading bot")
        .chars()
        .take(MAX_AGENT_NAME)
        .collect();

    let agent = LocalWallet::new(&mut thread_rng());
    let sealed = SealedAgent {
        wallet,
        agent_key: hex::encode(agent.signer().to_bytes()),
        agent_address: format!("{:#x}", agent.address()),
        agent_name,
        nonce: chrono::Utc::now().timestamp_millis() as u64,
        chain_id: request.chain_id,
        is_testnet: request.is_testnet,
        org_id: request.org_id,
        builder: crate::brokers::hyperliquid::builder_config()
            .map(|(address, tenths)| (address, fee_rate_percent(tenths))),
    };
    let typed_data = approve_agent_typed_data(&sealed);
    let builder_typed_data = sealed
        .builder
        .as_ref()
        .map(|(address, rate)| approve_builder_fee_typed_data(&sealed, address, rate));
    let builder_fee = sealed.builder.as_ref().map(|(_, rate)| rate.clone());
    let plaintext = serde_json::to_string(&sealed).map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
    // Sealed under the user's personal scope: the blob only ever comes back to
    // this same user, and `org_id` travels inside it for the final store.
    let blob = tenant_encrypt_default(KeyScope::for_owner(user_id, None), &plaintext)
        .await
        .map_err(|e| {
            warn!(user = %user_id, error = ?e, "hyperliquid prepare: seal failed");
            StatusCode::INTERNAL_SERVER_ERROR.into_response()
        })?;

    Ok(Json(PrepareResponse {
        agent_address: sealed.agent_address,
        typed_data,
        sealed: blob,
        builder_typed_data,
        builder_fee,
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
        Err(_) => return Err(bad_request("approval expired or was issued to another account — start again")),
    };
    let sealed: SealedAgent =
        serde_json::from_str(&plaintext).map_err(|_| bad_request("malformed approval — start again"))?;
    if chrono::Utc::now().timestamp_millis() - sealed.nonce as i64 > PREPARE_TTL_MS {
        return Err(bad_request("approval expired — start again"));
    }

    let signature = split_signature(&request.signature)?;
    let action = json!({
        "type": "approveAgent",
        "signatureChainId": format!("0x{:x}", sealed.chain_id),
        "hyperliquidChain": hyperliquid_chain(sealed.is_testnet),
        "agentAddress": sealed.agent_address,
        "agentName": sealed.agent_name,
        "nonce": sealed.nonce,
    });
    if let Err(reason) = submit_user_action(sealed.is_testnet, action, sealed.nonce, signature).await {
        warn!(user = %user_id, %reason, "hyperliquid approveAgent rejected");
        // The most common cause for a fresh wallet: it has never deposited, so
        // Hyperliquid has no account to attach the agent to.
        let message = if reason.contains("does not exist") {
            "Deposit USDC to Hyperliquid from this wallet first, then connect again.".to_string()
        } else {
            format!("Hyperliquid rejected the approval: {reason}")
        };
        return Err((StatusCode::BAD_REQUEST, Json(json!({ "error": "hyperliquid_rejected", "message": message })))
            .into_response());
    }
    info!(user = %user_id, agent = %sealed.agent_address, "hyperliquid agent approved");

    // Builder fee approval is best-effort: if it fails the user still trades,
    // just without the platform fee (the broker only attaches an approved one).
    if let (Some((builder, rate)), Some(builder_sig)) = (&sealed.builder, request.builder_signature.as_deref()) {
        let action = json!({
            "type": "approveBuilderFee",
            "signatureChainId": format!("0x{:x}", sealed.chain_id),
            "hyperliquidChain": hyperliquid_chain(sealed.is_testnet),
            "maxFeeRate": rate,
            "builder": builder,
            "nonce": builder_nonce(&sealed),
        });
        match split_signature(builder_sig) {
            Ok(sig) => match submit_user_action(sealed.is_testnet, action, builder_nonce(&sealed), sig).await {
                Ok(()) => info!(user = %user_id, %rate, "hyperliquid builder fee approved"),
                Err(reason) => warn!(user = %user_id, %reason, "hyperliquid builder fee approval rejected"),
            },
            Err(_) => warn!(user = %user_id, "hyperliquid builder fee signature malformed"),
        }
    }

    let label = request
        .label
        .filter(|l| !l.trim().is_empty())
        .unwrap_or_else(|| format!("Hyperliquid {}…{}", &sealed.wallet[..6], &sealed.wallet[38..]));
    create_credential(
        State(app_state),
        Extension(user),
        JsonBody(CreateCredentialRequest {
            org_id: sealed.org_id,
            broker: "hyperliquid".to_string(),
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

    #[test]
    fn fee_rate_formats_as_percent() {
        assert_eq!(fee_rate_percent(10), "0.01%");
        assert_eq!(fee_rate_percent(1), "0.001%");
        assert_eq!(fee_rate_percent(100), "0.1%");
        assert_eq!(fee_rate_percent(25), "0.025%");
    }
}
