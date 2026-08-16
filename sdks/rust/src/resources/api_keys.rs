use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{ApiKeyView, CreateApiKeyResponse, NewApiKey, RevokeApiKeyResponse};

pub struct ApiKeysResource<'a> {
    http: &'a HttpClient,
}

impl<'a> ApiKeysResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    /// Issue a new API key. The plaintext `api_key` is in the response
    /// **exactly once** — persist it before the call returns.
    pub async fn create(
        &self,
        org_id: Uuid,
        body: NewApiKey,
    ) -> Result<CreateApiKeyResponse, Error> {
        self.http
            .request_with_body(
                Method::POST,
                &format!("/api/orgs/{org_id}/api-keys"),
                &body,
            )
            .await
    }

    pub async fn list(&self, org_id: Uuid) -> Result<Vec<ApiKeyView>, Error> {
        self.http
            .request(Method::GET, &format!("/api/orgs/{org_id}/api-keys"))
            .await
    }

    pub async fn revoke(
        &self,
        org_id: Uuid,
        key_id: Uuid,
    ) -> Result<RevokeApiKeyResponse, Error> {
        self.http
            .request(
                Method::DELETE,
                &format!("/api/orgs/{org_id}/api-keys/{key_id}"),
            )
            .await
    }
}
