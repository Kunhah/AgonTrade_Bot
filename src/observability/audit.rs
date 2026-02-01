use anyhow::Result;
use chrono::Utc;
use scylla::statement::Consistency;
use uuid::Uuid;

use crate::database::CassandraClient;

pub struct AuditService {
    cassandra: std::sync::Arc<CassandraClient>,
}

impl AuditService {
    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        Self { cassandra }
    }

    pub async fn record_event(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        actor_id: Option<Uuid>,
        action: &str,
        resource: &str,
        metadata: serde_json::Value,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            let query = r#"
                INSERT INTO org_audit_events (org_id, event_id, actor_id, action, resource, metadata, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        org_id,
                        Uuid::new_v4(),
                        actor_id,
                        action,
                        resource,
                        metadata.to_string(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        } else {
            let query = r#"
                INSERT INTO audit_events (user_id, event_id, actor_id, action, resource, metadata, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        user_id,
                        Uuid::new_v4(),
                        actor_id,
                        action,
                        resource,
                        metadata.to_string(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        }

        Ok(())
    }
}

pub struct OrderLifecycleService {
    cassandra: std::sync::Arc<CassandraClient>,
}

impl OrderLifecycleService {
    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        Self { cassandra }
    }

    pub async fn record_event(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        order_id: &str,
        status: &str,
        reason: Option<&str>,
        metadata: serde_json::Value,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            let query = r#"
                INSERT INTO org_order_lifecycle_events (org_id, order_id, event_id, status, reason, metadata, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        org_id,
                        order_id,
                        Uuid::new_v4(),
                        status,
                        reason,
                        metadata.to_string(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        } else {
            let query = r#"
                INSERT INTO order_lifecycle_events (user_id, order_id, event_id, status, reason, metadata, created_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        user_id,
                        order_id,
                        Uuid::new_v4(),
                        status,
                        reason,
                        metadata.to_string(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        }

        Ok(())
    }
}
