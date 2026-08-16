use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{NewSamlIdpConfig, SamlIdpConfig};

pub struct SamlResource<'a> {
    http: &'a HttpClient,
}

impl<'a> SamlResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    pub async fn get(&self, org_id: Uuid) -> Result<SamlIdpConfig, Error> {
        self.http
            .request(Method::GET, &format!("/api/orgs/{org_id}/sso/saml"))
            .await
    }

    /// Replace the IdP config.
    pub async fn upsert(
        &self,
        org_id: Uuid,
        config: NewSamlIdpConfig,
    ) -> Result<SamlIdpConfig, Error> {
        self.http
            .request_with_body(
                Method::PUT,
                &format!("/api/orgs/{org_id}/sso/saml"),
                &config,
            )
            .await
    }

    /// Partial patch. Callers serialize their own JSON body — keep the
    /// SDK out of the way of "clear the SLO URL via null" semantics.
    pub async fn patch(
        &self,
        org_id: Uuid,
        body: serde_json::Value,
    ) -> Result<SamlIdpConfig, Error> {
        self.http
            .request_with_body(
                Method::PATCH,
                &format!("/api/orgs/{org_id}/sso/saml"),
                &body,
            )
            .await
    }

    pub async fn delete(&self, org_id: Uuid) -> Result<(), Error> {
        self.http
            .request_empty(Method::DELETE, &format!("/api/orgs/{org_id}/sso/saml"))
            .await
    }

    /// SP metadata XML — hand this to your IdP team to register
    /// EpochalQuant as a Service Provider.
    pub async fn metadata_xml(&self, org_id: Uuid) -> Result<String, Error> {
        self.http
            .request_text(
                Method::GET,
                &format!("/api/orgs/{org_id}/sso/saml/metadata.xml"),
                Some("application/samlmetadata+xml"),
                &[],
            )
            .await
    }
}
