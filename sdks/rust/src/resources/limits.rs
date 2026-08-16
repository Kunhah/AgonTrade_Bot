use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{ExchangeCapStatus, RetentionStatus, UserCapStatus};

pub struct LimitsResource<'a> {
    http: &'a HttpClient,
}

impl<'a> LimitsResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    pub async fn exchanges(&self, org_id: Uuid) -> Result<ExchangeCapStatus, Error> {
        self.http
            .request(
                Method::GET,
                &format!("/api/orgs/{org_id}/limits/exchanges"),
            )
            .await
    }

    /// Caller's personal-vault exchange cap (no org context).
    pub async fn user_exchanges(&self) -> Result<ExchangeCapStatus, Error> {
        self.http
            .request(Method::GET, "/api/credentials/limits/exchanges")
            .await
    }

    pub async fn retention(&self, org_id: Uuid) -> Result<RetentionStatus, Error> {
        self.http
            .request(
                Method::GET,
                &format!("/api/orgs/{org_id}/limits/retention"),
            )
            .await
    }

    pub async fn users(&self, org_id: Uuid) -> Result<UserCapStatus, Error> {
        self.http
            .request(Method::GET, &format!("/api/orgs/{org_id}/limits/users"))
            .await
    }
}
