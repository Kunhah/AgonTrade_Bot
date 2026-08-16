use chrono::{DateTime, Utc};
use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;

#[derive(Debug, Clone, Default)]
pub struct TradeReportFilters {
    pub org_id: Option<Uuid>,
    pub from: Option<DateTime<Utc>>,
    pub to: Option<DateTime<Utc>>,
    pub symbol: Option<String>,
    pub limit: Option<i64>,
}

impl TradeReportFilters {
    fn to_query(&self) -> Vec<(&str, String)> {
        let mut q: Vec<(&str, String)> = Vec::new();
        if let Some(org) = &self.org_id {
            q.push(("org_id", org.to_string()));
        }
        if let Some(from) = &self.from {
            q.push(("from", from.to_rfc3339()));
        }
        if let Some(to) = &self.to {
            q.push(("to", to.to_rfc3339()));
        }
        if let Some(symbol) = &self.symbol {
            q.push(("symbol", symbol.clone()));
        }
        if let Some(limit) = self.limit {
            q.push(("limit", limit.to_string()));
        }
        q
    }
}

pub struct ReportsResource<'a> {
    http: &'a HttpClient,
}

impl<'a> ReportsResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    /// Trades report as structured JSON. The shape is server-defined;
    /// callers deserialize into their own struct.
    pub async fn trades_json(
        &self,
        filters: TradeReportFilters,
    ) -> Result<serde_json::Value, Error> {
        self.http
            .request_with_query(Method::GET, "/api/reports/trades", &filters.to_query())
            .await
    }

    /// Trades report as a CSV string.
    pub async fn trades_csv(
        &self,
        filters: TradeReportFilters,
    ) -> Result<String, Error> {
        self.http
            .request_text(
                Method::GET,
                "/api/reports/trades.csv",
                Some("text/csv"),
                &filters.to_query(),
            )
            .await
    }
}
