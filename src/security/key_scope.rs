//! Pre-storage validation that a customer's exchange API key is *trade-only*
//! (cannot withdraw funds).
//!
//! A key with withdrawal permission is a severe liability: if the key ever
//! leaks — or the platform's master encryption key leaks — funds can be pulled
//! off the exchange, not merely traded. We therefore reject keys that can
//! withdraw at credential-creation time.
//!
//! Implemented exchanges: Binance (spot + futures share one API-key namespace)
//! and Bybit. Other exchanges return [`WithdrawalScope::Unknown`] until their
//! permission-introspection endpoint is wired; callers proceed on `Unknown` but
//! log a warning (or reject under `WITHDRAWAL_SCOPE_STRICT`), so adding an
//! exchange here only ever tightens enforcement.
//!
//! Each exchange has TWO parts: a network function that fetches the raw
//! permission response, and a PURE parser (`parse_*`) that maps the response to
//! a [`WithdrawalScope`]. The parsers are unit-tested against real response
//! shapes so the field logic is verified even without a live key — a wrong
//! parser silently returning `Unknown` (false coverage) is exactly the failure
//! the tests guard against.

use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WithdrawalScope {
    /// Verified: the key cannot withdraw. Safe to store.
    Disabled,
    /// Verified: the key CAN withdraw. Reject it.
    Enabled,
    /// Could not determine — network error, a testnet key (the introspection
    /// endpoint is mainnet-only), or an exchange not yet supported. Callers
    /// should proceed but warn; we never block on an inconclusive check.
    Unknown,
}

fn hmac_sha256_hex(secret: &str, message: &str) -> String {
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(message.as_bytes());
    hex::encode(mac.finalize().into_bytes())
}

fn now_millis() -> Option<u128> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis())
}

// ── Binance ───────────────────────────────────────────────────────────────

/// Pure parser for Binance `GET /sapi/v1/account/apiRestrictions`. The relevant
/// field is `enableWithdrawals`.
pub fn parse_binance_api_restrictions(body: &serde_json::Value) -> WithdrawalScope {
    match body.get("enableWithdrawals").and_then(|v| v.as_bool()) {
        Some(true) => WithdrawalScope::Enabled,
        Some(false) => WithdrawalScope::Disabled,
        None => WithdrawalScope::Unknown,
    }
}

/// Query Binance `GET /sapi/v1/account/apiRestrictions` and report whether
/// withdrawals are enabled. Always hits mainnet (the endpoint does not exist on
/// testnet), so a testnet key returns [`WithdrawalScope::Unknown`].
pub async fn binance_withdrawal_scope(api_key: &str, secret_key: &str) -> WithdrawalScope {
    let Some(timestamp) = now_millis() else {
        return WithdrawalScope::Unknown;
    };
    let query = format!("recvWindow=5000&timestamp={timestamp}");
    let signature = hmac_sha256_hex(secret_key, &query);
    let url = format!(
        "https://api.binance.com/sapi/v1/account/apiRestrictions?{query}&signature={signature}"
    );

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return WithdrawalScope::Unknown,
    };

    let resp = match client.get(&url).header("X-MBX-APIKEY", api_key).send().await {
        Ok(r) => r,
        Err(_) => return WithdrawalScope::Unknown,
    };
    if !resp.status().is_success() {
        // 401/418/etc — invalid key, testnet key, or rate limited. Inconclusive.
        return WithdrawalScope::Unknown;
    }
    match resp.json::<serde_json::Value>().await {
        Ok(body) => parse_binance_api_restrictions(&body),
        Err(_) => WithdrawalScope::Unknown,
    }
}

// ── Bybit ───────────────────────────────────────────────────────────────────

/// Pure parser for Bybit `GET /v5/user/query-api`. The response carries the
/// key's permissions under `result.permissions`; the withdrawal permission shows
/// up as the string `"Withdraw"` in the `Wallet` array. We only conclude when
/// `retCode == 0` and the permissions object is present — otherwise `Unknown`.
pub fn parse_bybit_query_api(body: &serde_json::Value) -> WithdrawalScope {
    // Non-zero retCode = auth/permission error → inconclusive.
    if body.get("retCode").and_then(|v| v.as_i64()) != Some(0) {
        return WithdrawalScope::Unknown;
    }
    let Some(perms) = body.pointer("/result/permissions") else {
        return WithdrawalScope::Unknown;
    };
    // The Wallet array lists wallet-scoped permissions; "Withdraw" ⇒ can withdraw.
    let Some(wallet) = perms.get("Wallet").and_then(|v| v.as_array()) else {
        // Permissions present but no Wallet key — shape we don't recognize.
        return WithdrawalScope::Unknown;
    };
    let can_withdraw = wallet
        .iter()
        .filter_map(|v| v.as_str())
        .any(|s| s.eq_ignore_ascii_case("Withdraw"));
    if can_withdraw {
        WithdrawalScope::Enabled
    } else {
        WithdrawalScope::Disabled
    }
}

/// Query Bybit `GET /v5/user/query-api` (HMAC-signed) and report whether the key
/// can withdraw. Mainnet only; testnet/invalid keys return `Unknown`.
pub async fn bybit_withdrawal_scope(api_key: &str, secret_key: &str) -> WithdrawalScope {
    let Some(timestamp) = now_millis() else {
        return WithdrawalScope::Unknown;
    };
    let recv_window = "5000";
    // Bybit v5 GET signature: HMAC_SHA256(timestamp + apiKey + recvWindow + query).
    // This endpoint takes no query params, so the query string is empty.
    let sign_payload = format!("{timestamp}{api_key}{recv_window}");
    let signature = hmac_sha256_hex(secret_key, &sign_payload);
    let url = "https://api.bybit.com/v5/user/query-api";

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return WithdrawalScope::Unknown,
    };

    let resp = match client
        .get(url)
        .header("X-BAPI-API-KEY", api_key)
        .header("X-BAPI-TIMESTAMP", timestamp.to_string())
        .header("X-BAPI-RECV-WINDOW", recv_window)
        .header("X-BAPI-SIGN", signature)
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return WithdrawalScope::Unknown,
    };
    if !resp.status().is_success() {
        return WithdrawalScope::Unknown;
    }
    match resp.json::<serde_json::Value>().await {
        Ok(body) => parse_bybit_query_api(&body),
        Err(_) => WithdrawalScope::Unknown,
    }
}

// ── OKX ──────────────────────────────────────────────────────────────────────

fn hmac_sha256_base64(secret: &str, message: &str) -> String {
    use base64::{engine::general_purpose, Engine as _};
    use hmac::{Hmac, Mac};
    use sha2::Sha256;
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts any key length");
    mac.update(message.as_bytes());
    general_purpose::STANDARD.encode(mac.finalize().into_bytes())
}

/// Pure parser for OKX `GET /api/v5/account/config`. The API key's permissions
/// are in `data[0].perm` as a comma-separated string (`read_only`, `trade`,
/// `withdraw`). We only conclude on `code == "0"` with `perm` present.
pub fn parse_okx_account_config(body: &serde_json::Value) -> WithdrawalScope {
    if body.get("code").and_then(|v| v.as_str()) != Some("0") {
        return WithdrawalScope::Unknown;
    }
    let Some(perm) = body.pointer("/data/0/perm").and_then(|v| v.as_str()) else {
        return WithdrawalScope::Unknown;
    };
    let can_withdraw = perm
        .split(',')
        .any(|p| p.trim().eq_ignore_ascii_case("withdraw"));
    if can_withdraw {
        WithdrawalScope::Enabled
    } else {
        WithdrawalScope::Disabled
    }
}

/// Query OKX `GET /api/v5/account/config` (HMAC-SHA256, base64 signature, ISO
/// timestamp) and report whether the key can withdraw. OKX signing requires the
/// API passphrase; without it we can't sign, so we return `Unknown`.
pub async fn okx_withdrawal_scope(
    api_key: &str,
    secret_key: &str,
    passphrase: &str,
) -> WithdrawalScope {
    let request_path = "/api/v5/account/config";
    let timestamp = chrono::Utc::now()
        .format("%Y-%m-%dT%H:%M:%S%.3fZ")
        .to_string();
    // OKX prehash = timestamp + method + requestPath + body (body empty for GET).
    let prehash = format!("{timestamp}GET{request_path}");
    let signature = hmac_sha256_base64(secret_key, &prehash);
    let url = format!("https://www.okx.com{request_path}");

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return WithdrawalScope::Unknown,
    };

    let resp = match client
        .get(&url)
        .header("OK-ACCESS-KEY", api_key)
        .header("OK-ACCESS-SIGN", signature)
        .header("OK-ACCESS-TIMESTAMP", timestamp)
        .header("OK-ACCESS-PASSPHRASE", passphrase)
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return WithdrawalScope::Unknown,
    };
    if !resp.status().is_success() {
        return WithdrawalScope::Unknown;
    }
    match resp.json::<serde_json::Value>().await {
        Ok(body) => parse_okx_account_config(&body),
        Err(_) => WithdrawalScope::Unknown,
    }
}

// ── KuCoin ─────────────────────────────────────────────────────────────────
//
// BEST-EFFORT: the endpoint/shape below has NOT been verified against a live
// KuCoin key from this codebase. The pure parser is tested against the shape we
// expect; if the real response differs, the fetcher fails safe to `Unknown`
// (which only blocks under `WITHDRAWAL_SCOPE_STRICT`). Verify with a real
// trade-only AND a withdraw-enabled key before relying on this for enforcement.

/// Pure parser for KuCoin's API-key info. KuCoin reports a key's granted
/// permissions as a comma-separated string (e.g. `"General,Spot,Futures,Withdraw"`).
/// We only conclude on `code == "200000"` with the permission string present.
pub fn parse_kucoin_api_key_perms(body: &serde_json::Value) -> WithdrawalScope {
    if body.get("code").and_then(|v| v.as_str()) != Some("200000") {
        return WithdrawalScope::Unknown;
    }
    let perm = body
        .pointer("/data/permission")
        .or_else(|| body.pointer("/data/permissions"))
        .and_then(|v| v.as_str());
    let Some(perm) = perm else {
        return WithdrawalScope::Unknown;
    };
    if perm
        .split(',')
        .any(|p| p.trim().eq_ignore_ascii_case("withdraw"))
    {
        WithdrawalScope::Enabled
    } else {
        WithdrawalScope::Disabled
    }
}

/// Query KuCoin for the calling key's permissions. KuCoin signs
/// `base64(HMAC-SHA256(secret, ts+method+endpoint+body))`, with the passphrase
/// itself HMAC-signed (key version 2). Requires the passphrase.
pub async fn kucoin_withdrawal_scope(
    api_key: &str,
    secret_key: &str,
    passphrase: &str,
) -> WithdrawalScope {
    let Some(ts) = now_millis() else {
        return WithdrawalScope::Unknown;
    };
    let timestamp = ts.to_string();
    let endpoint = "/api/v1/user/api-key";
    let sign = hmac_sha256_base64(secret_key, &format!("{timestamp}GET{endpoint}"));
    let signed_passphrase = hmac_sha256_base64(secret_key, passphrase);
    let url = format!("https://api.kucoin.com{endpoint}");

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return WithdrawalScope::Unknown,
    };
    let resp = match client
        .get(&url)
        .header("KC-API-KEY", api_key)
        .header("KC-API-SIGN", sign)
        .header("KC-API-TIMESTAMP", timestamp)
        .header("KC-API-PASSPHRASE", signed_passphrase)
        .header("KC-API-KEY-VERSION", "2")
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return WithdrawalScope::Unknown,
    };
    if !resp.status().is_success() {
        return WithdrawalScope::Unknown;
    }
    match resp.json::<serde_json::Value>().await {
        Ok(body) => parse_kucoin_api_key_perms(&body),
        Err(_) => WithdrawalScope::Unknown,
    }
}

// ── Bitget ─────────────────────────────────────────────────────────────────
//
// BEST-EFFORT (see the KuCoin note): unverified endpoint/shape, fails safe to
// `Unknown`. Verify with real keys before relying on it.

/// Pure parser for Bitget account info. Bitget reports a key's granted
/// authorities as an array (e.g. `["spot_trade","withdraw"]`). We only conclude
/// on `code == "00000"` with the authorities array present.
pub fn parse_bitget_account_info(body: &serde_json::Value) -> WithdrawalScope {
    if body.get("code").and_then(|v| v.as_str()) != Some("00000") {
        return WithdrawalScope::Unknown;
    }
    let auth = body
        .pointer("/data/authorities")
        .or_else(|| body.pointer("/data/permList"))
        .and_then(|v| v.as_array());
    let Some(auth) = auth else {
        return WithdrawalScope::Unknown;
    };
    let can_withdraw = auth.iter().filter_map(|v| v.as_str()).any(|s| {
        s.eq_ignore_ascii_case("withdraw") || s.eq_ignore_ascii_case("withdrawal")
    });
    if can_withdraw {
        WithdrawalScope::Enabled
    } else {
        WithdrawalScope::Disabled
    }
}

/// Query Bitget for the calling key's authorities. Bitget signs
/// `base64(HMAC-SHA256(secret, ts+method+path+body))` with a plaintext
/// `ACCESS-PASSPHRASE`. Requires the passphrase.
pub async fn bitget_withdrawal_scope(
    api_key: &str,
    secret_key: &str,
    passphrase: &str,
) -> WithdrawalScope {
    let Some(ts) = now_millis() else {
        return WithdrawalScope::Unknown;
    };
    let timestamp = ts.to_string();
    let path = "/api/v2/spot/account/info";
    let sign = hmac_sha256_base64(secret_key, &format!("{timestamp}GET{path}"));
    let url = format!("https://api.bitget.com{path}");

    let client = match reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
    {
        Ok(c) => c,
        Err(_) => return WithdrawalScope::Unknown,
    };
    let resp = match client
        .get(&url)
        .header("ACCESS-KEY", api_key)
        .header("ACCESS-SIGN", sign)
        .header("ACCESS-TIMESTAMP", timestamp)
        .header("ACCESS-PASSPHRASE", passphrase)
        .header("locale", "en-US")
        .send()
        .await
    {
        Ok(r) => r,
        Err(_) => return WithdrawalScope::Unknown,
    };
    if !resp.status().is_success() {
        return WithdrawalScope::Unknown;
    }
    match resp.json::<serde_json::Value>().await {
        Ok(body) => parse_bitget_account_info(&body),
        Err(_) => WithdrawalScope::Unknown,
    }
}

// ── Dispatch ─────────────────────────────────────────────────────────────────

/// Dispatch the withdrawal-scope check by broker name. Returns
/// [`WithdrawalScope::Unknown`] for exchanges whose check is not implemented.
///
/// `passphrase` is accepted for exchanges whose signed requests require one
/// (OKX, KuCoin, Coinbase Advanced). None of the *implemented* checks use it
/// yet, but threading it here means wiring those exchanges later is a local
/// change with no caller churn.
///
/// Per-exchange status:
/// - Binance (spot/futures): IMPLEMENTED — `/sapi/v1/account/apiRestrictions`.
/// - Bybit: IMPLEMENTED — `/v5/user/query-api`, withdrawal = `"Withdraw"` in the
///   `Wallet` permission list.
/// - OKX: IMPLEMENTED — `/api/v5/account/config`, withdrawal = `"withdraw"` in
///   the key's `perm` string. Requires the API passphrase to sign; without it we
///   return `Unknown`.
/// - KuCoin / Bitget: IMPLEMENTED best-effort (passphrase required). The endpoint
///   shapes are UNVERIFIED against live keys; the fetchers fail safe to `Unknown`
///   on any unexpected response, so they only ever tighten enforcement once
///   confirmed. Verify with real keys before trusting them.
/// - Kraken: NOT POSSIBLE — Kraken exposes no endpoint that reports an API key's
///   permission set, so it stays `Unknown` by necessity.
/// - Coinbase Advanced / MEXC: no reliable, uniform introspection endpoint
///   confirmed yet, so they stay `Unknown`.
///
/// Operators who require positive verification can set
/// `WITHDRAWAL_SCOPE_STRICT=true` to reject any key we can't verify.
///
/// When adding an exchange, implement (and unit-test) a `parse_*` function
/// against the real permission-response shape for BOTH a trade-only AND a
/// withdraw-enabled key — a wrong implementation silently returns `Unknown`
/// (fails open) and gives false coverage.
pub async fn withdrawal_scope(
    broker: &str,
    api_key: &str,
    secret_key: &str,
    passphrase: Option<&str>,
) -> WithdrawalScope {
    let broker = broker.trim().to_ascii_lowercase();
    if broker.starts_with("binance") {
        binance_withdrawal_scope(api_key, secret_key).await
    } else if broker.starts_with("bybit") {
        bybit_withdrawal_scope(api_key, secret_key).await
    } else if broker.starts_with("okx") {
        // OKX signing requires the passphrase; can't verify without it.
        match passphrase.map(str::trim).filter(|p| !p.is_empty()) {
            Some(pass) => okx_withdrawal_scope(api_key, secret_key, pass).await,
            None => WithdrawalScope::Unknown,
        }
    } else if broker.starts_with("kucoin") {
        match passphrase.map(str::trim).filter(|p| !p.is_empty()) {
            Some(pass) => kucoin_withdrawal_scope(api_key, secret_key, pass).await,
            None => WithdrawalScope::Unknown,
        }
    } else if broker.starts_with("bitget") {
        match passphrase.map(str::trim).filter(|p| !p.is_empty()) {
            Some(pass) => bitget_withdrawal_scope(api_key, secret_key, pass).await,
            None => WithdrawalScope::Unknown,
        }
    } else if broker.starts_with("hyperliquid") {
        hyperliquid_withdrawal_scope(api_key, secret_key).await
    } else if broker.starts_with("pacifica") || broker.starts_with("solana_perps") {
        pacifica_withdrawal_scope(api_key, secret_key)
    } else {
        WithdrawalScope::Unknown
    }
}

/// Solana Perps (Pacifica): `api_key` is the wallet address, `secret_key` the
/// signing key. A key whose address is the wallet itself is the user's own
/// wallet key: it controls the wallet, so it is rejected. Any other key is an
/// agent. The venue's API lets an agent sign a withdrawal request, which pays
/// out to the account's own wallet and nowhere else, so an agent is neither
/// "cannot withdraw" nor able to take funds: it is reported as `Unknown`, and
/// there is no public endpoint that lists an account's bound agents to check
/// against. No network call is made.
pub fn pacifica_withdrawal_scope(api_key: &str, secret_key: &str) -> WithdrawalScope {
    use solana_sdk::signature::{Keypair, Signer};
    let raw = secret_key.trim();
    let bytes: Option<Vec<u8>> = if raw.starts_with('[') {
        serde_json::from_str(raw).ok()
    } else {
        bs58::decode(raw).into_vec().ok()
    };
    match bytes.and_then(|b| Keypair::from_bytes(&b).ok()) {
        Some(key) if key.pubkey().to_string() == api_key.trim() => WithdrawalScope::Enabled,
        _ => WithdrawalScope::Unknown,
    }
}

/// Hyperliquid agent wallets cannot withdraw by protocol design, but the
/// user's MASTER key can. `api_key` is the account address, `secret_key` the
/// signing key: if the key's address is the account itself it is the master
/// key (can withdraw); if it is one of the account's approved agents it is
/// trade-only.
pub async fn hyperliquid_withdrawal_scope(api_key: &str, secret_key: &str) -> WithdrawalScope {
    use ethers::signers::{LocalWallet, Signer};
    let Ok(wallet) = secret_key.trim().trim_start_matches("0x").parse::<LocalWallet>() else {
        return WithdrawalScope::Unknown;
    };
    let signer = format!("{:#x}", wallet.address());
    let account = api_key.trim().to_ascii_lowercase();
    if signer == account {
        return WithdrawalScope::Enabled;
    }
    let resp = crate::brokers::http_client::build_low_latency_client()
        .post("https://api.hyperliquid.xyz/info")
        .json(&serde_json::json!({ "type": "extraAgents", "user": account }))
        .send()
        .await;
    let Ok(resp) = resp else { return WithdrawalScope::Unknown };
    let Ok(body) = resp.json::<serde_json::Value>().await else { return WithdrawalScope::Unknown };
    parse_hyperliquid_extra_agents(&body, &signer)
}

pub fn parse_hyperliquid_extra_agents(body: &serde_json::Value, signer: &str) -> WithdrawalScope {
    let approved = body.as_array().into_iter().flatten().any(|agent| {
        agent["address"]
            .as_str()
            .is_some_and(|a| a.eq_ignore_ascii_case(signer))
    });
    if approved { WithdrawalScope::Disabled } else { WithdrawalScope::Unknown }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn binance_withdraw_enabled() {
        let body = json!({ "enableWithdrawals": true, "ipRestrict": false });
        assert_eq!(parse_binance_api_restrictions(&body), WithdrawalScope::Enabled);
    }

    #[test]
    fn binance_withdraw_disabled() {
        let body = json!({ "enableWithdrawals": false, "enableReading": true });
        assert_eq!(parse_binance_api_restrictions(&body), WithdrawalScope::Disabled);
    }

    #[test]
    fn binance_missing_field_is_unknown() {
        let body = json!({ "enableReading": true });
        assert_eq!(parse_binance_api_restrictions(&body), WithdrawalScope::Unknown);
    }

    #[test]
    fn bybit_withdraw_enabled() {
        // Real v5/user/query-api shape (trimmed) for a withdraw-enabled key.
        let body = json!({
            "retCode": 0,
            "retMsg": "",
            "result": {
                "id": "123",
                "permissions": {
                    "ContractTrade": ["Order", "Position"],
                    "Spot": ["SpotTrade"],
                    "Wallet": ["AccountTransfer", "SubMemberTransfer", "Withdraw"],
                    "Options": [],
                    "Exchange": []
                }
            }
        });
        assert_eq!(parse_bybit_query_api(&body), WithdrawalScope::Enabled);
    }

    #[test]
    fn bybit_trade_only_is_disabled() {
        let body = json!({
            "retCode": 0,
            "result": {
                "permissions": {
                    "Spot": ["SpotTrade"],
                    "Wallet": ["AccountTransfer"]
                }
            }
        });
        assert_eq!(parse_bybit_query_api(&body), WithdrawalScope::Disabled);
    }

    #[test]
    fn bybit_auth_error_is_unknown() {
        let body = json!({ "retCode": 10003, "retMsg": "API key is invalid." });
        assert_eq!(parse_bybit_query_api(&body), WithdrawalScope::Unknown);
    }

    #[test]
    fn bybit_unexpected_shape_is_unknown() {
        // retCode ok but no permissions object — don't guess "Disabled".
        let body = json!({ "retCode": 0, "result": { "id": "123" } });
        assert_eq!(parse_bybit_query_api(&body), WithdrawalScope::Unknown);
    }

    #[test]
    fn okx_withdraw_enabled() {
        let body = json!({ "code": "0", "data": [ { "perm": "read_only,trade,withdraw" } ] });
        assert_eq!(parse_okx_account_config(&body), WithdrawalScope::Enabled);
    }

    #[test]
    fn okx_trade_only_is_disabled() {
        let body = json!({ "code": "0", "data": [ { "perm": "read_only,trade" } ] });
        assert_eq!(parse_okx_account_config(&body), WithdrawalScope::Disabled);
    }

    #[test]
    fn okx_error_code_is_unknown() {
        let body = json!({ "code": "50111", "msg": "Invalid API Key", "data": [] });
        assert_eq!(parse_okx_account_config(&body), WithdrawalScope::Unknown);
    }

    #[test]
    fn okx_missing_perm_is_unknown() {
        let body = json!({ "code": "0", "data": [ { "acctLv": "1" } ] });
        assert_eq!(parse_okx_account_config(&body), WithdrawalScope::Unknown);
    }

    #[test]
    fn kucoin_withdraw_enabled() {
        let body = json!({ "code": "200000", "data": { "permission": "General,Spot,Futures,Withdraw" } });
        assert_eq!(parse_kucoin_api_key_perms(&body), WithdrawalScope::Enabled);
    }

    #[test]
    fn kucoin_trade_only_is_disabled() {
        let body = json!({ "code": "200000", "data": { "permission": "General,Spot" } });
        assert_eq!(parse_kucoin_api_key_perms(&body), WithdrawalScope::Disabled);
    }

    #[test]
    fn kucoin_error_or_missing_is_unknown() {
        assert_eq!(
            parse_kucoin_api_key_perms(&json!({ "code": "400001", "msg": "bad" })),
            WithdrawalScope::Unknown
        );
        assert_eq!(
            parse_kucoin_api_key_perms(&json!({ "code": "200000", "data": { "level": 1 } })),
            WithdrawalScope::Unknown
        );
    }

    #[test]
    fn bitget_withdraw_enabled() {
        let body = json!({ "code": "00000", "data": { "authorities": ["spot_trade", "withdraw"] } });
        assert_eq!(parse_bitget_account_info(&body), WithdrawalScope::Enabled);
    }

    #[test]
    fn bitget_trade_only_is_disabled() {
        let body = json!({ "code": "00000", "data": { "authorities": ["spot_trade", "contract_trade"] } });
        assert_eq!(parse_bitget_account_info(&body), WithdrawalScope::Disabled);
    }

    #[test]
    fn bitget_error_or_missing_is_unknown() {
        assert_eq!(
            parse_bitget_account_info(&json!({ "code": "40001", "msg": "bad" })),
            WithdrawalScope::Unknown
        );
        assert_eq!(
            parse_bitget_account_info(&json!({ "code": "00000", "data": { "userId": "1" } })),
            WithdrawalScope::Unknown
        );
    }

    #[test]
    fn solana_perps_rejects_the_wallet_key_and_does_not_vouch_for_an_agent() {
        use solana_sdk::signature::{Keypair, Signer};
        let wallet = Keypair::new();
        let agent = Keypair::new();
        let address = wallet.pubkey().to_string();
        assert_eq!(pacifica_withdrawal_scope(&address, &wallet.to_base58_string()), WithdrawalScope::Enabled);
        assert_eq!(pacifica_withdrawal_scope(&address, &agent.to_base58_string()), WithdrawalScope::Unknown);
        assert_eq!(pacifica_withdrawal_scope(&address, "not a key"), WithdrawalScope::Unknown);
    }

    #[test]
    fn hyperliquid_listed_agent_is_trade_only() {
        let body = json!([{ "name": "AgonTrade", "address": "0xAbC0000000000000000000000000000000000001", "validUntil": 0 }]);
        assert_eq!(
            parse_hyperliquid_extra_agents(&body, "0xabc0000000000000000000000000000000000001"),
            WithdrawalScope::Disabled
        );
        assert_eq!(
            parse_hyperliquid_extra_agents(&body, "0xdef0000000000000000000000000000000000002"),
            WithdrawalScope::Unknown
        );
    }
}
