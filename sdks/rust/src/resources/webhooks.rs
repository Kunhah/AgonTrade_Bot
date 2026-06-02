use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{
    CreateWebhookRequest, CreateWebhookResponse, DeliveriesEnvelope, RequeueDeliveryResponse,
    RotateSecretResponse, TestPingResponse, UpdateWebhookRequest, Webhook, WebhookDelivery,
};

pub struct WebhooksResource<'a> {
    http: &'a HttpClient,
}

impl<'a> WebhooksResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    /// Create a webhook. The plaintext `signing_secret` is in the
    /// response **exactly once** — persist it before discarding.
    pub async fn create(
        &self,
        org_id: Uuid,
        body: CreateWebhookRequest,
    ) -> Result<CreateWebhookResponse, Error> {
        self.http
            .request_with_body(Method::POST, &format!("/api/orgs/{org_id}/webhooks"), &body)
            .await
    }

    pub async fn list(&self, org_id: Uuid) -> Result<Vec<Webhook>, Error> {
        self.http
            .request(Method::GET, &format!("/api/orgs/{org_id}/webhooks"))
            .await
    }

    pub async fn get(&self, org_id: Uuid, webhook_id: Uuid) -> Result<Webhook, Error> {
        self.http
            .request(
                Method::GET,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}"),
            )
            .await
    }

    pub async fn update(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
        patch: UpdateWebhookRequest,
    ) -> Result<Webhook, Error> {
        self.http
            .request_with_body(
                Method::PATCH,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}"),
                &patch,
            )
            .await
    }

    pub async fn delete(&self, org_id: Uuid, webhook_id: Uuid) -> Result<(), Error> {
        self.http
            .request_empty(
                Method::DELETE,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}"),
            )
            .await
    }

    pub async fn rotate_secret(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
    ) -> Result<RotateSecretResponse, Error> {
        self.http
            .request(
                Method::POST,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}/rotate-secret"),
            )
            .await
    }

    pub async fn test(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
    ) -> Result<TestPingResponse, Error> {
        self.http
            .request(
                Method::POST,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}/test"),
            )
            .await
    }

    pub async fn list_deliveries(
        &self,
        org_id: Uuid,
        webhook_id: Uuid,
        limit: Option<i64>,
    ) -> Result<Vec<WebhookDelivery>, Error> {
        let query: Vec<(&str, String)> = limit
            .into_iter()
            .map(|v| ("limit", v.to_string()))
            .collect();
        let envelope: DeliveriesEnvelope = self
            .http
            .request_with_query(
                Method::GET,
                &format!("/api/orgs/{org_id}/webhooks/{webhook_id}/deliveries"),
                &query,
            )
            .await?;
        Ok(envelope.deliveries)
    }

    pub async fn requeue_delivery(
        &self,
        org_id: Uuid,
        delivery_id: Uuid,
    ) -> Result<RequeueDeliveryResponse, Error> {
        self.http
            .request(
                Method::POST,
                &format!("/api/orgs/{org_id}/webhooks/deliveries/{delivery_id}/retry"),
            )
            .await
    }
}
