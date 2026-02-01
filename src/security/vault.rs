use anyhow::{anyhow, Result};
use chrono::Utc;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use uuid::Uuid;

use crate::database::CassandraClient;
use crate::security::crypto::{decrypt_api_key, encrypt_api_key};
use crate::observability::AuditService;

#[derive(Debug, Clone)]
pub struct VaultCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

#[derive(Debug, Clone, DeserializeRow)]
struct VaultRow {
    pub broker: String,
    pub label: String,
    pub api_key_encrypted: String,
    pub secret_key_encrypted: String,
    pub passphrase_encrypted: Option<String>,
    pub is_active: bool,
}

pub struct VaultService {
    cassandra: std::sync::Arc<CassandraClient>,
    audit: AuditService,
}

impl VaultService {
    pub fn new(cassandra: std::sync::Arc<CassandraClient>) -> Self {
        let audit = AuditService::new(cassandra.clone());
        Self { cassandra, audit }
    }

    pub async fn list_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
    ) -> Result<Vec<(Uuid, String, String, bool)>> {
        let query = if org_id.is_some() {
            "SELECT credential_id, broker, label, is_active FROM org_credential_vault WHERE org_id = ?"
        } else {
            "SELECT credential_id, broker, label, is_active FROM credential_vault WHERE user_id = ?"
        };

        #[derive(DeserializeRow)]
        struct ListRow {
            credential_id: Uuid,
            broker: String,
            label: String,
            is_active: bool,
        }

        let rows: Vec<ListRow> = if let Some(org_id) = org_id {
            self.cassandra
                .execute_typed(query, (org_id,), Consistency::One)
                .await?
        } else {
            self.cassandra
                .execute_typed(query, (user_id,), Consistency::One)
                .await?
        };

        Ok(rows
            .into_iter()
            .map(|row| (row.credential_id, row.broker, row.label, row.is_active))
            .collect())
    }

    pub async fn store_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        broker: &str,
        label: &str,
        credentials: VaultCredentials,
        actor_id: Option<Uuid>,
    ) -> Result<Uuid> {
        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let credential_id = Uuid::new_v4();
        let api_key_encrypted = encrypt_api_key(&credentials.api_key, &master_key)?;
        let secret_key_encrypted = encrypt_api_key(&credentials.secret_key, &master_key)?;
        let passphrase_encrypted = credentials
            .passphrase
            .as_ref()
            .map(|p| encrypt_api_key(p, &master_key))
            .transpose()?;

        if let Some(org_id) = org_id {
            let query = r#"
                INSERT INTO org_credential_vault (
                    org_id, credential_id, broker, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        org_id,
                        credential_id,
                        broker,
                        label,
                        api_key_encrypted,
                        secret_key_encrypted,
                        passphrase_encrypted,
                        true,
                        Utc::now().timestamp_millis(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.create",
                    "credential_vault",
                    serde_json::json!({
                        "credential_id": credential_id.to_string(),
                        "broker": broker,
                        "label": label,
                    }),
                )
                .await?;
        } else {
            let query = r#"
                INSERT INTO credential_vault (
                    user_id, credential_id, broker, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        user_id,
                        credential_id,
                        broker,
                        label,
                        api_key_encrypted,
                        secret_key_encrypted,
                        passphrase_encrypted,
                        true,
                        Utc::now().timestamp_millis(),
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.create",
                    "credential_vault",
                    serde_json::json!({
                        "credential_id": credential_id.to_string(),
                        "broker": broker,
                        "label": label,
                    }),
                )
                .await?;
        }

        Ok(credential_id)
    }

    pub async fn load_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
    ) -> Result<VaultCredentials> {
        let rows: Vec<VaultRow> = if let Some(org_id) = org_id {
            let query = r#"
                SELECT broker, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active
                FROM org_credential_vault
                WHERE org_id = ? AND credential_id = ?
            "#;
            self.cassandra
                .execute_typed(query, (org_id, credential_id), Consistency::One)
                .await?
        } else {
            let query = r#"
                SELECT broker, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active
                FROM credential_vault
                WHERE user_id = ? AND credential_id = ?
            "#;
            self.cassandra
                .execute_typed(query, (user_id, credential_id), Consistency::One)
                .await?
        };

        let row = rows.into_iter().next().ok_or_else(|| anyhow!("Credential not found"))?;
        if !row.is_active {
            return Err(anyhow!("Credential is inactive"));
        }

        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let api_key = decrypt_api_key(&row.api_key_encrypted, &master_key)?;
        let secret_key = decrypt_api_key(&row.secret_key_encrypted, &master_key)?;
        let passphrase = match row.passphrase_encrypted {
            Some(enc) => Some(decrypt_api_key(&enc, &master_key)?),
            None => None,
        };

        self.record_access(user_id, org_id, credential_id, actor_id, "load").await?;

        Ok(VaultCredentials {
            api_key,
            secret_key,
            passphrase,
        })
    }

    pub async fn rotate_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        credentials: VaultCredentials,
        actor_id: Option<Uuid>,
    ) -> Result<()> {
        let master_key = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;

        let api_key_encrypted = encrypt_api_key(&credentials.api_key, &master_key)?;
        let secret_key_encrypted = encrypt_api_key(&credentials.secret_key, &master_key)?;
        let passphrase_encrypted = credentials
            .passphrase
            .as_ref()
            .map(|p| encrypt_api_key(p, &master_key))
            .transpose()?;

        if let Some(org_id) = org_id {
            let query = r#"
                UPDATE org_credential_vault
                SET api_key_encrypted = ?, secret_key_encrypted = ?, passphrase_encrypted = ?,
                    updated_at = ?, rotated_at = ?
                WHERE org_id = ? AND credential_id = ?
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        api_key_encrypted,
                        secret_key_encrypted,
                        passphrase_encrypted,
                        Utc::now().timestamp_millis(),
                        Utc::now().timestamp_millis(),
                        org_id,
                        credential_id,
                    ),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        } else {
            let query = r#"
                UPDATE credential_vault
                SET api_key_encrypted = ?, secret_key_encrypted = ?, passphrase_encrypted = ?,
                    updated_at = ?, rotated_at = ?
                WHERE user_id = ? AND credential_id = ?
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        api_key_encrypted,
                        secret_key_encrypted,
                        passphrase_encrypted,
                        Utc::now().timestamp_millis(),
                        Utc::now().timestamp_millis(),
                        user_id,
                        credential_id,
                    ),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        }

        Ok(())
    }

    pub async fn revoke_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            let query = r#"
                UPDATE org_credential_vault
                SET is_active = false, updated_at = ?
                WHERE org_id = ? AND credential_id = ?
            "#;
            self.cassandra
                .execute_void(
                    query,
                    (Utc::now().timestamp_millis(), org_id, credential_id),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        } else {
            let query = r#"
                UPDATE credential_vault
                SET is_active = false, updated_at = ?
                WHERE user_id = ? AND credential_id = ?
            "#;
            self.cassandra
                .execute_void(
                    query,
                    (Utc::now().timestamp_millis(), user_id, credential_id),
                    Consistency::Quorum,
                )
                .await?;

            self.audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await?;
        }

        Ok(())
    }

    async fn record_access(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
        action: &str,
    ) -> Result<()> {
        if let Some(org_id) = org_id {
            let query = r#"
                INSERT INTO org_credential_access_log (
                    org_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        org_id,
                        credential_id,
                        Uuid::new_v4(),
                        actor_id,
                        action,
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        } else {
            let query = r#"
                INSERT INTO credential_access_log (
                    user_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES (?, ?, ?, ?, ?, ?)
            "#;

            self.cassandra
                .execute_void(
                    query,
                    (
                        user_id,
                        credential_id,
                        Uuid::new_v4(),
                        actor_id,
                        action,
                        Utc::now().timestamp_millis(),
                    ),
                    Consistency::Quorum,
                )
                .await?;
        }

        Ok(())
    }
}
