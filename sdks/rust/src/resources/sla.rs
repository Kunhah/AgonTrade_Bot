use reqwest::Method;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::SlaReport;

pub struct SlaResource<'a> {
    http: &'a HttpClient,
}

impl<'a> SlaResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    /// Engine uptime over the 1h / 24h / 7d / 30d / 90d windows plus
    /// a current-liveness signal.
    pub async fn get(&self) -> Result<SlaReport, Error> {
        self.http.request(Method::GET, "/api/sla").await
    }
}
