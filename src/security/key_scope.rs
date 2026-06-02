//! Pre-storage validation that a customer's exchange API key is *trade-only*
//! (cannot withdraw funds).
//!
//! A key with withdrawal permission is a severe liability: if the key ever
//! leaks — or the platform's master encryption key leaks — funds can be pulled
//! off the exchange, not merely traded. We therefore reject keys that can
//! withdraw at credential-creation time.
//!
//! Currently implements Binance (spot + futures share one API-key namespace).
//! Other exchanges return [`WithdrawalScope::Unknown`] until their
//! permission-introspection endpoint is wired; callers proceed on `Unknown` but
//! log a warning, so adding an exchange here only ever tightens enforcement.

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

/// Query Binance `GET /sapi/v1/account/apiRestrictions` and report whether
/// withdrawals are enabled. Always hits mainnet (the endpoint does not exist on
/// testnet), so a testnet key returns [`WithdrawalScope::Unknown`].
pub async fn binance_withdrawal_scope(api_key: &str, secret_key: &str) -> WithdrawalScope {
    let timestamp = match SystemTime::now().duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_millis(),
        Err(_) => return WithdrawalScope::Unknown,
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
    let body: serde_json::Value = match resp.json().await {
        Ok(v) => v,
        Err(_) => return WithdrawalScope::Unknown,
    };
    match body.get("enableWithdrawals").and_then(|v| v.as_bool()) {
        Some(true) => WithdrawalScope::Enabled,
        Some(false) => WithdrawalScope::Disabled,
        None => WithdrawalScope::Unknown,
    }
}

/// Dispatch the withdrawal-scope check by broker name. Returns
/// [`WithdrawalScope::Unknown`] for exchanges whose check is not implemented.
///
/// Per-exchange status:
/// - Binance (spot/futures): IMPLEMENTED — `/sapi/v1/account/apiRestrictions`.
/// - Bybit: has `GET /v5/user/query-api` (HMAC-signed) exposing key permissions;
///   not wired here because the exact withdrawal-permission field needs
///   verification against a live key before we rely on it for a security gate.
/// - OKX / KuCoin / Coinbase Advanced / Kraken / MEXC / Bitget: no reliable,
///   uniform "introspect this key's withdrawal permission" endpoint, so they
///   stay `Unknown`. Operators who require positive verification can set
///   `WITHDRAWAL_SCOPE_STRICT=true` to reject any key we can't verify.
///
/// When adding an exchange, implement it only after confirming the real
/// permission-response shape against a live trade-only AND a withdraw-enabled
/// key — a wrong implementation silently returns `Unknown` (fails open) and
/// gives false coverage.
pub async fn withdrawal_scope(broker: &str, api_key: &str, secret_key: &str) -> WithdrawalScope {
    let broker = broker.trim().to_ascii_lowercase();
    if broker.starts_with("binance") {
        binance_withdrawal_scope(api_key, secret_key).await
    } else {
        WithdrawalScope::Unknown
    }
}
