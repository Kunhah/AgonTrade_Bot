# EpochalQuant Rust SDK

Official Rust client for the EpochalQuant Business API. Wraps the
REST surface used by white-label deployments — webhooks, desks, risk
limits, SLA, branding, SAML SSO config, audit log, reports, and API
keys — with strongly-typed responses (`serde` + `chrono::DateTime` +
`uuid::Uuid`) and a typed error enum.

## Install

```toml
[dependencies]
epochalquant = "0.1"
tokio = { version = "1.0", features = ["macros", "rt-multi-thread"] }
```

Requires Rust 1.75+ (`async fn` in traits). The default features pull
in `reqwest` with `rustls-tls`; no `openssl-sys` system dep.

## Quickstart

```rust
use epochalquant::EpochalQuantClient;

#[tokio::main]
async fn main() -> Result<(), epochalquant::Error> {
    let eq = EpochalQuantClient::new(std::env::var("EQ_API_KEY").unwrap())?;

    let org_id = uuid::Uuid::parse_str("11111111-2222-3333-4444-555555555555")?;
    // Engine SLA over the standard windows.
    let sla = eq.sla().get().await?;
    println!("status = {:?}", sla.current_status);

    // Subscribe to outbound webhooks. The plaintext signing_secret
    // is returned exactly once — persist it before the next line.
    let hook = eq
        .webhooks()
        .create(
            org_id,
            epochalquant::types::CreateWebhookRequest {
                name: "prod-orders".into(),
                url: "https://app.example.com/eq-hook".into(),
                event_types: Some(vec!["order.executed".into()]),
                max_attempts: None,
            },
        )
        .await?;
    println!("store this: {}", hook.signing_secret);

    // Current caps.
    let exchanges = eq.limits().exchanges(org_id).await?;
    let retention = eq.limits().retention(org_id).await?;
    let seats = eq.limits().users(org_id).await?;
    Ok(())
}
```

For dedicated / on-prem deployments use the builder:

```rust
let eq = EpochalQuantClient::builder(api_key)
    .base_url("https://api.acme.epochalquant.com")
    .timeout(std::time::Duration::from_secs(60))
    .max_retries(5)
    .build()?;
```

## Auth — API keys

The SDK authenticates with long-lived API keys issued under an org.
Create one via the workspace REST API (or the in-dashboard workspace
panel); the response carries a plaintext key starting with `eq_live_`
that's surfaced **exactly once**.

## Resources

| Accessor       | Methods                                                                                  |
|----------------|------------------------------------------------------------------------------------------|
| `webhooks()`   | `create`, `list`, `get`, `update`, `delete`, `rotate_secret`, `test`, `list_deliveries`, `requeue_delivery` |
| `desks()`      | `create`, `list`, `get`, `update`, `delete`, `assign_bot`, `unassign_bot`, `list_bots`   |
| `limits()`     | `exchanges`, `user_exchanges`, `retention`, `users`                                      |
| `branding()`   | `get`, `get_public`, `update`                                                            |
| `saml()`       | `get`, `upsert`, `patch`, `delete`, `metadata_xml`                                       |
| `sla()`        | `get`                                                                                    |
| `reports()`    | `trades_json`, `trades_csv`                                                              |
| `audit()`      | `list`                                                                                   |
| `api_keys()`   | `create`, `list`, `revoke`                                                               |

## Errors

Every non-2xx response is converted to one of the
[`Error`](crate::Error) variants:

```rust
use epochalquant::Error;

match eq.webhooks().create(org_id, body).await {
    Ok(hook) => { /* ... */ }
    Err(Error::Authentication { .. }) => { /* rotate API key */ }
    Err(Error::Conflict { code: Some(c), .. }) if c == "exchange_cap_exceeded" => {
        // raise the cap or revoke an unused credential
    }
    Err(Error::Validation { message, .. }) => eprintln!("bad request: {message}"),
    Err(Error::RateLimit { retry_after_seconds, .. }) => {
        eprintln!("retry after {retry_after_seconds:?}s");
    }
    Err(other) => return Err(other),
}
```

Every variant carries the HTTP status, the server's `error` code
(for 409 / 400 structured bodies), and the raw `response_body` as a
`serde_json::Value`.

## Retries

The client retries on 5xx and 429 with exponential backoff + full
jitter; `Retry-After` is honored. Default is 2 retries (3 total
attempts). Tune via `EpochalQuantClient::builder(...).max_retries(...)`.

## Verifying webhook signatures

```rust
use epochalquant::{verify_signature, VerifySignatureError};

fn on_webhook(
    signing_secret: &str,
    sig_header: Option<&str>,
    ts_header: Option<&str>,
    raw_body: &[u8],
) -> Result<(), VerifySignatureError> {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    verify_signature(
        signing_secret,
        raw_body,
        sig_header,
        ts_header,
        now,
        epochalquant::webhook_verify::DEFAULT_TOLERANCE_SECONDS,
    )
}
```

The verifier checks HMAC-SHA256 over `<X-EQ-Timestamp>.<raw body>`
plus a 5-minute freshness window. It uses `hmac::Mac::verify_slice`
for constant-time comparison.

## Lower-level access

The full HTTP client is exposed at `eq.raw()` for endpoints the SDK
doesn't wrap yet:

```rust
use reqwest::Method;
let limits: serde_json::Value = eq
    .raw()
    .request_with_body(
        Method::POST,
        "/api/risk/limits",
        &serde_json::json!({
            "org_id": org_id,
            "scope_type": "desk",
            "scope_id": desk_id,
            "max_leverage": 5
        }),
    )
    .await?;
```

## License

Apache-2.0.
