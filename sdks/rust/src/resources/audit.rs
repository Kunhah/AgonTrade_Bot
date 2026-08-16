use reqwest::Method;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::AuditEvent;

#[derive(Debug, Clone, Default)]
pub struct AuditListFilters {
    pub org_id: Option<Uuid>,
    pub limit: Option<i64>,
}

impl AuditListFilters {
    fn to_query(&self) -> Vec<(&str, String)> {
        let mut q: Vec<(&str, String)> = Vec::new();
        if let Some(org) = &self.org_id {
            q.push(("org_id", org.to_string()));
        }
        if let Some(limit) = self.limit {
            q.push(("limit", limit.to_string()));
        }
        q
    }
}

pub struct AuditResource<'a> {
    http: &'a HttpClient,
}

impl<'a> AuditResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    pub async fn list(
        &self,
        filters: AuditListFilters,
    ) -> Result<Vec<AuditEvent>, Error> {
        self.http
            .request_with_query(Method::GET, "/api/audit/events", &filters.to_query())
            .await
    }
}
