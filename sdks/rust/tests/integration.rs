//! Integration tests against a `wiremock` HTTP server. Each test
//! spins up a real localhost server, points an `EpochalQuantClient`
//! at it, and verifies the wire-level interaction.

use std::time::Duration;

use epochalquant::types::{CreateWebhookRequest, EngineStatus, NewApiKey, NewDesk};
use epochalquant::{EpochalQuantClient, Error};
use uuid::Uuid;
use wiremock::matchers::{body_json, header, method, path};
use wiremock::{Mock, MockServer, Request, ResponseTemplate};

fn api_key() -> String {
    format!("eq_live_{}{}", "a".repeat(12), "b".repeat(32))
}

fn org_id() -> Uuid {
    Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap()
}

async fn client_against(server: &MockServer) -> EpochalQuantClient {
    EpochalQuantClient::builder(api_key())
        .base_url(server.uri())
        .max_retries(0)
        .timeout(Duration::from_secs(2))
        .build()
        .expect("builder")
}

// -- Headers + auth ---------------------------------------------------------

#[tokio::test]
async fn requests_carry_bearer_auth_and_accept_headers() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .and(header("authorization", format!("Bearer {}", api_key()).as_str()))
        .and(header("accept", "application/json"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "target": 0.9995,
            "current_status": "up",
            "last_heartbeat_at": null,
            "windows": [],
        })))
        .expect(1)
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let report = eq.sla().get().await.expect("ok");
    assert_eq!(report.current_status, EngineStatus::Up);
}

// -- 401 / 403 / 404 / 409 / 4xx / 5xx mapping ------------------------------

#[tokio::test]
async fn maps_401_to_authentication_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .respond_with(ResponseTemplate::new(401).set_body_string(""))
        .mount(&server)
        .await;
    let eq = client_against(&server).await;
    let err = eq.sla().get().await.expect_err("should fail");
    assert!(matches!(err, Error::Authentication { .. }), "got {err:?}");
}

#[tokio::test]
async fn maps_403_to_permission_error_404_to_not_found() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/api/orgs/{}/desks", org_id())))
        .respond_with(ResponseTemplate::new(403))
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path(format!("/api/orgs/{}/branding", org_id())))
        .respond_with(ResponseTemplate::new(404))
        .mount(&server)
        .await;
    let eq = client_against(&server).await;
    assert!(matches!(
        eq.desks().list(org_id(), false).await,
        Err(Error::Permission { .. })
    ));
    assert!(matches!(
        eq.branding().get(org_id()).await,
        Err(Error::NotFound { .. })
    ));
}

#[tokio::test]
async fn maps_409_preserves_server_code() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("/api/orgs/{}/desks", org_id())))
        .respond_with(ResponseTemplate::new(409).set_body_json(serde_json::json!({
            "error": "desk_name_taken",
            "message": "Another active desk in this organization already has that name."
        })))
        .mount(&server)
        .await;
    let eq = client_against(&server).await;
    let err = eq
        .desks()
        .create(
            org_id(),
            NewDesk {
                name: "alpha".into(),
                description: None,
            },
        )
        .await
        .expect_err("should fail");
    match err {
        Error::Conflict { code, .. } => {
            assert_eq!(code.as_deref(), Some("desk_name_taken"))
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
}

#[tokio::test]
async fn retries_5xx_then_succeeds() {
    let server = MockServer::start().await;
    // First two attempts fail with 500, third succeeds. wiremock
    // resolves overlapping mocks in registration order, so the
    // up_to_n_times API gives us a clean way to stage them.
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .up_to_n_times(2)
        .mount(&server)
        .await;
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "target": 0.9995,
            "current_status": "up",
            "last_heartbeat_at": null,
            "windows": [],
        })))
        .mount(&server)
        .await;

    let eq = EpochalQuantClient::builder(api_key())
        .base_url(server.uri())
        .max_retries(3)
        .timeout(Duration::from_secs(2))
        .build()
        .expect("builder");
    let report = eq.sla().get().await.expect("ok");
    assert_eq!(report.current_status, EngineStatus::Up);
}

#[tokio::test]
async fn retries_5xx_exhausted_raises_server_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .respond_with(ResponseTemplate::new(500).set_body_string("boom"))
        .mount(&server)
        .await;
    let eq = EpochalQuantClient::builder(api_key())
        .base_url(server.uri())
        .max_retries(1)
        .timeout(Duration::from_secs(2))
        .build()
        .expect("builder");
    let err = eq.sla().get().await.expect_err("should fail");
    assert!(matches!(err, Error::Server { .. }), "got {err:?}");
}

#[tokio::test]
async fn rate_limit_exhausts_to_typed_error() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path("/api/sla"))
        .respond_with(
            ResponseTemplate::new(429)
                .insert_header("retry-after", "0")
                .set_body_string("slow"),
        )
        .mount(&server)
        .await;
    let eq = EpochalQuantClient::builder(api_key())
        .base_url(server.uri())
        .max_retries(1)
        .timeout(Duration::from_secs(2))
        .build()
        .expect("builder");
    match eq.sla().get().await {
        Err(Error::RateLimit {
            retry_after_seconds,
            ..
        }) => {
            assert_eq!(retry_after_seconds, Some(0));
        }
        other => panic!("expected RateLimit, got {other:?}"),
    }
}

// -- Resource-level wire shape ---------------------------------------------

#[tokio::test]
async fn webhooks_create_sends_correct_body() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("/api/orgs/{}/webhooks", org_id())))
        .and(body_json(serde_json::json!({
            "name": "prod",
            "url": "https://hook.example/cb",
            "event_types": ["order.executed"],
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "webhook_id": Uuid::new_v4(),
            "org_id": org_id(),
            "name": "prod",
            "url": "https://hook.example/cb",
            "event_types": ["order.executed"],
            "is_active": true,
            "max_attempts": 7,
            "created_at": "2026-05-15T00:00:00Z",
            "updated_at": "2026-05-15T00:00:00Z",
            "last_success_at": null,
            "last_failure_at": null,
            "consecutive_failures": 0,
            "signing_secret": "whsec_test_returned_once",
        })))
        .expect(1)
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let response = eq
        .webhooks()
        .create(
            org_id(),
            CreateWebhookRequest {
                name: "prod".into(),
                url: "https://hook.example/cb".into(),
                event_types: Some(vec!["order.executed".into()]),
                max_attempts: None,
            },
        )
        .await
        .expect("ok");
    assert_eq!(response.signing_secret, "whsec_test_returned_once");
}

#[tokio::test]
async fn webhooks_list_deliveries_unwraps_envelope() {
    let server = MockServer::start().await;
    let webhook_id = Uuid::new_v4();
    Mock::given(method("GET"))
        .and(path(format!(
            "/api/orgs/{}/webhooks/{}/deliveries",
            org_id(),
            webhook_id
        )))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "deliveries": [
                {
                    "delivery_id": Uuid::new_v4(),
                    "webhook_id": webhook_id,
                    "org_id": org_id(),
                    "event_id": Uuid::new_v4(),
                    "event_type": "order.executed",
                    "payload": {},
                    "status": "succeeded",
                    "attempt_count": 1,
                    "next_attempt_at": "2026-05-15T00:00:00Z",
                    "last_http_status": 200,
                    "last_response_body": "ok",
                    "last_error": null,
                    "duration_ms": 42,
                    "created_at": "2026-05-15T00:00:00Z",
                    "updated_at": "2026-05-15T00:00:00Z",
                    "completed_at": "2026-05-15T00:00:00Z"
                }
            ]
        })))
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let deliveries = eq
        .webhooks()
        .list_deliveries(org_id(), webhook_id, Some(25))
        .await
        .expect("ok");
    assert_eq!(deliveries.len(), 1);
    assert_eq!(deliveries[0].status, "succeeded");
}

#[tokio::test]
async fn desks_list_passes_include_inactive_only_when_true() {
    let server = MockServer::start().await;
    // Two distinct mocks: one for include_inactive=true, one without.
    Mock::given(method("GET"))
        .and(path(format!("/api/orgs/{}/desks", org_id())))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!([])))
        .expect(2)
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    eq.desks().list(org_id(), false).await.expect("ok");
    eq.desks().list(org_id(), true).await.expect("ok");

    // wiremock verifies that both calls happened above; here we
    // verify the include_inactive query was sent only on the second.
    let recorded = server
        .received_requests()
        .await
        .expect("test mode records requests");
    let urls: Vec<_> = recorded.iter().map(|r: &Request| r.url.as_str().to_string()).collect();
    assert!(urls[0].ends_with("/desks"), "first call: no query");
    assert!(
        urls[1].contains("include_inactive=true"),
        "second call: include_inactive should be set, got {}",
        urls[1]
    );
}

#[tokio::test]
async fn limits_exchanges_returns_typed_status() {
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/api/orgs/{}/limits/exchanges", org_id())))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "scope": "org",
            "cap": 10,
            "in_use": 2,
            "source": "tier",
            "active_brokers": ["Binance Spot", "Coinbase"],
        })))
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let status = eq.limits().exchanges(org_id()).await.expect("ok");
    assert_eq!(status.cap, 10);
    assert_eq!(status.in_use, 2);
    assert!(status.active_brokers.iter().any(|b| b == "Coinbase"));
}

#[tokio::test]
async fn api_keys_create_returns_one_time_plaintext() {
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(format!("/api/orgs/{}/api-keys", org_id())))
        .and(body_json(serde_json::json!({"label": "ci-prod"})))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "key_id": Uuid::new_v4(),
            "prefix": "abcdef012345",
            "label": "ci-prod",
            "created_at": "2026-05-15T00:00:00Z",
            "expires_at": null,
            "api_key": format!("eq_live_{}{}", "x".repeat(12), "y".repeat(32)),
        })))
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let created = eq
        .api_keys()
        .create(
            org_id(),
            NewApiKey {
                label: Some("ci-prod".into()),
                expires_at: None,
            },
        )
        .await
        .expect("ok");
    assert!(created.api_key.starts_with("eq_live_"));
}

#[tokio::test]
async fn saml_metadata_xml_returns_raw_string() {
    let server = MockServer::start().await;
    let xml = "<?xml version=\"1.0\"?>\n<md:EntityDescriptor xmlns:md=\"urn:oasis:names:tc:SAML:2.0:metadata\" />";
    Mock::given(method("GET"))
        .and(path(format!("/api/orgs/{}/sso/saml/metadata.xml", org_id())))
        .and(header("accept", "application/samlmetadata+xml"))
        .respond_with(
            ResponseTemplate::new(200)
                .insert_header("content-type", "application/samlmetadata+xml")
                .set_body_string(xml),
        )
        .expect(1)
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let result = eq.saml().metadata_xml(org_id()).await.expect("ok");
    assert_eq!(result, xml);
}

#[tokio::test]
async fn branding_get_public_does_not_require_org_member() {
    // The path is /api/public/branding/{org_id} — wiremock just
    // matches the path; the SDK doesn't know it's "public" but we
    // do verify here it hits the right URL.
    let server = MockServer::start().await;
    Mock::given(method("GET"))
        .and(path(format!("/api/public/branding/{}", org_id())))
        .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "org_id": org_id(),
            "brand_name": "Acme",
            "accent_color": null,
            "secondary_color": null,
            "logo_url": null,
            "favicon_url": null,
            "theme_mode": null
        })))
        .expect(1)
        .mount(&server)
        .await;

    let eq = client_against(&server).await;
    let branding = eq.branding().get_public(org_id()).await.expect("ok");
    assert_eq!(branding.brand_name.as_deref(), Some("Acme"));
}

#[tokio::test]
async fn delete_returns_unit_on_204() {
    let server = MockServer::start().await;
    let webhook_id = Uuid::new_v4();
    Mock::given(method("DELETE"))
        .and(path(format!(
            "/api/orgs/{}/webhooks/{}",
            org_id(),
            webhook_id
        )))
        .respond_with(ResponseTemplate::new(204))
        .expect(1)
        .mount(&server)
        .await;
    let eq = client_against(&server).await;
    eq.webhooks()
        .delete(org_id(), webhook_id)
        .await
        .expect("204 → Ok(())");
}

#[tokio::test]
async fn builder_rejects_empty_api_key() {
    // `EpochalQuantClient` doesn't impl Debug, so `expect_err` would
    // require us to format the Ok case — match instead.
    match EpochalQuantClient::builder("").build() {
        Ok(_) => panic!("empty api_key must be rejected"),
        Err(Error::Config(_)) => (),
        Err(other) => panic!("expected Config error, got {other:?}"),
    }
}
