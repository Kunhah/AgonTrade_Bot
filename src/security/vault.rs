use anyhow::{anyhow, Result};
use sqlx::{FromRow, PgPool};
use tracing::{error, info, warn};
use uuid::Uuid;

use crate::observability::AuditService;

/// Strip credentials from a postgres URL so it's safe to log.
/// `postgres://user:pass@host:5432/db` → `postgres://***:***@host:5432/db`
fn sanitize_db_url(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://") {
        if let Some((_, host_part)) = rest.split_once('@') {
            return format!("{}://***:***@{}", scheme, host_part);
        }
        return format!("{}://{}", scheme, rest);
    }
    url.to_string()
}

/// Try to extract sqlx database error details for richer logs.
/// Returns (code, constraint, table, message) tuple. Empty strings if not a db error.
fn db_err_detail(err: &sqlx::Error) -> (String, String, String, String) {
    if let Some(db) = err.as_database_error() {
        return (
            db.code().map(|c| c.to_string()).unwrap_or_default(),
            db.constraint().unwrap_or("").to_string(),
            db.table().unwrap_or("").to_string(),
            db.message().to_string(),
        );
    }
    (String::new(), String::new(), String::new(), err.to_string())
}

#[derive(Debug, Clone)]
pub struct VaultCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
    /// True when these keys are for the venue's testnet/sandbox (e.g. Binance
    /// testnet). Drives whether the broker is built against testnet endpoints.
    pub is_testnet: bool,
}

#[derive(Debug, Clone, FromRow)]
struct VaultRow {
    pub broker: String,
    pub label: String,
    pub api_key_encrypted: String,
    pub secret_key_encrypted: String,
    pub passphrase_encrypted: Option<String>,
    pub is_active: bool,
    pub is_testnet: bool,
}

pub struct VaultService {
    pg_pool: PgPool,
    audit: AuditService,
}

impl VaultService {
    pub fn new() -> Self {
        let (database_url, source) = match std::env::var("POSTGRES_DATABASE_URL") {
            Ok(v) => (v, "POSTGRES_DATABASE_URL"),
            Err(_) => match std::env::var("DATABASE_URL") {
                Ok(v) => (v, "DATABASE_URL"),
                Err(_) => {
                    warn!(
                        "vault.new: neither POSTGRES_DATABASE_URL nor DATABASE_URL set — \
                         falling back to localhost:5432/epochalquant (this WILL fail in prod)"
                    );
                    (
                        "postgres://postgres:postgres@localhost:5432/epochalquant".to_string(),
                        "fallback-localhost",
                    )
                }
            },
        };
        info!(
            db_url = %sanitize_db_url(&database_url),
            db_url_source = %source,
            "vault.new: initializing pool"
        );
        let pg_pool = crate::database::create_pool_disabled(&database_url)
            .expect("Failed to initialize Postgres pool for VaultService");
        let audit = AuditService::new();
        Self { pg_pool, audit }
    }

    /// Encrypt a secret under the owner's per-tenant DEK (software KMS). The
    /// single entry point other modules reuse so the pool + keyring live here.
    pub async fn tenant_encrypt(
        &self,
        scope: crate::security::tenant_keys::KeyScope,
        plaintext: &str,
    ) -> Result<String> {
        crate::security::tenant_keys::tenant_encrypt(&self.pg_pool, scope, plaintext).await
    }

    /// Decrypt a stored secret (DEK path, or legacy master-key fallback).
    pub async fn tenant_decrypt(
        &self,
        scope: crate::security::tenant_keys::KeyScope,
        blob: &str,
    ) -> Result<String> {
        crate::security::tenant_keys::tenant_decrypt(&self.pg_pool, scope, blob).await
    }

    pub async fn list_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
    ) -> Result<Vec<(Uuid, String, String, bool)>> {
        #[derive(FromRow)]
        struct ListRow {
            credential_id: Uuid,
            broker: String,
            label: String,
            is_active: bool,
        }

        let rows: Vec<ListRow> = if let Some(org_id) = org_id {
            sqlx::query_as::<_, ListRow>(
                "SELECT credential_id, broker, label, is_active FROM org_credential_vault WHERE org_id = $1 ORDER BY created_at DESC",
            )
            .bind(org_id)
            .fetch_all(&self.pg_pool)
            .await?
        } else {
            sqlx::query_as::<_, ListRow>(
                "SELECT credential_id, broker, label, is_active FROM credential_vault WHERE user_id = $1 ORDER BY created_at DESC",
            )
            .bind(user_id)
            .fetch_all(&self.pg_pool)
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
        info!(
            user = %user_id,
            org = ?org_id,
            broker = %broker,
            label = %label,
            api_key_len = credentials.api_key.len(),
            secret_key_len = credentials.secret_key.len(),
            has_passphrase = credentials.passphrase.is_some(),
            "vault.store_credentials: begin"
        );

        // Pre-flight: confirm we can actually talk to Postgres before doing
        // expensive Argon2 key derivation. If the pool can't acquire a
        // connection, this surfaces the real error (DNS, auth, network, pool
        // exhaustion) instead of a generic 500 later.
        if let Err(err) = sqlx::query("SELECT 1").execute(&self.pg_pool).await {
            let (code, _, _, msg) = db_err_detail(&err);
            error!(
                error = ?err,
                sqlstate = %code,
                msg = %msg,
                "vault.store_credentials: DB connectivity preflight (SELECT 1) failed"
            );
            return Err(err.into());
        }

        // Encrypt under the owner's per-tenant DEK (software KMS). The KEK
        // (master keyring) wraps the DEK; a missing master key surfaces here.
        let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, org_id);
        let credential_id = Uuid::new_v4();
        let api_key_encrypted = self
            .tenant_encrypt(scope, &credentials.api_key)
            .await
            .map_err(|err| {
                error!(error = ?err, "vault.store_credentials: encrypt(api_key) failed");
                err
            })?;
        let secret_key_encrypted = self
            .tenant_encrypt(scope, &credentials.secret_key)
            .await
            .map_err(|err| {
                error!(error = ?err, "vault.store_credentials: encrypt(secret_key) failed");
                err
            })?;
        let passphrase_encrypted = match credentials.passphrase.as_ref() {
            Some(p) => Some(self.tenant_encrypt(scope, p).await.map_err(|err| {
                error!(error = ?err, "vault.store_credentials: encrypt(passphrase) failed");
                err
            })?),
            None => None,
        };

        if let Some(org_id) = org_id {
            if let Err(err) = sqlx::query(
                r#"
                INSERT INTO org_credential_vault (
                    org_id, credential_id, broker, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, is_testnet, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE, $8, NOW(), NOW())
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .bind(broker)
            .bind(label)
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(credentials.is_testnet)
            .execute(&self.pg_pool)
            .await
            {
                let (code, constraint, table, msg) = db_err_detail(&err);
                error!(
                    user = %user_id,
                    org = %org_id,
                    broker = %broker,
                    error = ?err,
                    sqlstate = %code,
                    constraint = %constraint,
                    table = %table,
                    msg = %msg,
                    "vault.store_credentials: INSERT into org_credential_vault failed"
                );
                return Err(err.into());
            }

            if let Err(err) = self
                .audit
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
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.store_credentials: audit record_event failed after org credential insert"
                );
            }
        } else {
            if let Err(err) = sqlx::query(
                r#"
                INSERT INTO credential_vault (
                    user_id, credential_id, broker, label,
                    api_key_encrypted, secret_key_encrypted, passphrase_encrypted,
                    is_active, is_testnet, created_at, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, TRUE, $8, NOW(), NOW())
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .bind(broker)
            .bind(label)
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(credentials.is_testnet)
            .execute(&self.pg_pool)
            .await
            {
                let (code, constraint, table, msg) = db_err_detail(&err);
                error!(
                    user = %user_id,
                    broker = %broker,
                    error = ?err,
                    sqlstate = %code,
                    constraint = %constraint,
                    table = %table,
                    msg = %msg,
                    "vault.store_credentials: INSERT into credential_vault failed"
                );
                return Err(err.into());
            }

            if let Err(err) = self
                .audit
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
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.store_credentials: audit record_event failed after user credential insert"
                );
            }
        }

        info!(
            credential_id = %credential_id,
            user = %user_id,
            broker = %broker,
            "vault.store_credentials: stored OK"
        );
        Ok(credential_id)
    }

    /// Return the broker slug a stored credential is filed under, scoped to its
    /// owner (org vault when `org_id` is set, else the user vault). Cheap
    /// metadata lookup that decrypts nothing, so a caller can confirm a
    /// credential matches the venue it is about to be routed to BEFORE any
    /// secret is loaded and handed to a broker client.
    pub async fn credential_broker(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
    ) -> Result<String> {
        let row: Option<(String,)> = if let Some(org_id) = org_id {
            sqlx::query_as::<_, (String,)>(
                "SELECT broker FROM org_credential_vault WHERE org_id = $1 AND credential_id = $2",
            )
            .bind(org_id)
            .bind(credential_id)
            .fetch_optional(&self.pg_pool)
            .await?
        } else {
            sqlx::query_as::<_, (String,)>(
                "SELECT broker FROM credential_vault WHERE user_id = $1 AND credential_id = $2",
            )
            .bind(user_id)
            .bind(credential_id)
            .fetch_optional(&self.pg_pool)
            .await?
        };
        row.map(|(broker,)| broker)
            .ok_or_else(|| anyhow!("Credential not found"))
    }

    pub async fn load_credentials(
        &self,
        user_id: Uuid,
        org_id: Option<Uuid>,
        credential_id: Uuid,
        actor_id: Option<Uuid>,
    ) -> Result<VaultCredentials> {
        let rows: Vec<VaultRow> = if let Some(org_id) = org_id {
            sqlx::query_as::<_, VaultRow>(
                r#"
                SELECT broker, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active, is_testnet
                FROM org_credential_vault
                WHERE org_id = $1 AND credential_id = $2
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .fetch_all(&self.pg_pool)
            .await?
        } else {
            sqlx::query_as::<_, VaultRow>(
                r#"
                SELECT broker, label, api_key_encrypted, secret_key_encrypted, passphrase_encrypted, is_active, is_testnet
                FROM credential_vault
                WHERE user_id = $1 AND credential_id = $2
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .fetch_all(&self.pg_pool)
            .await?
        };

        let row = rows
            .into_iter()
            .next()
            .ok_or_else(|| anyhow!("Credential not found"))?;
        if !row.is_active {
            return Err(anyhow!("Credential is inactive"));
        }

        // Decrypt under the owner's DEK (or the legacy master-key fallback for
        // pre-KMS blobs — tenant_decrypt picks the right key per-blob).
        let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, org_id);
        let api_key = self.tenant_decrypt(scope, &row.api_key_encrypted).await?;
        let secret_key = self.tenant_decrypt(scope, &row.secret_key_encrypted).await?;
        let passphrase = match row.passphrase_encrypted {
            Some(enc) => Some(self.tenant_decrypt(scope, &enc).await?),
            None => None,
        };

        self.record_access(user_id, org_id, credential_id, actor_id, "load")
            .await?;

        Ok(VaultCredentials {
            api_key,
            secret_key,
            passphrase,
            is_testnet: row.is_testnet,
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
        // Re-encrypt under the owner's DEK (this also migrates a legacy blob to
        // the per-tenant path on rotation).
        let scope = crate::security::tenant_keys::KeyScope::for_owner(user_id, org_id);
        let api_key_encrypted = self.tenant_encrypt(scope, &credentials.api_key).await?;
        let secret_key_encrypted = self.tenant_encrypt(scope, &credentials.secret_key).await?;
        let passphrase_encrypted = match credentials.passphrase.as_ref() {
            Some(p) => Some(self.tenant_encrypt(scope, p).await?),
            None => None,
        };

        if let Some(org_id) = org_id {
            sqlx::query(
                r#"
                UPDATE org_credential_vault
                SET api_key_encrypted = $1, secret_key_encrypted = $2, passphrase_encrypted = $3,
                    updated_at = NOW(), rotated_at = NOW()
                WHERE org_id = $4 AND credential_id = $5
                "#,
            )
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(org_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            if let Err(err) = self
                .audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.rotate_credentials: audit record_event failed after org credential update"
                );
            }
        } else {
            sqlx::query(
                r#"
                UPDATE credential_vault
                SET api_key_encrypted = $1, secret_key_encrypted = $2, passphrase_encrypted = $3,
                    updated_at = NOW(), rotated_at = NOW()
                WHERE user_id = $4 AND credential_id = $5
                "#,
            )
            .bind(api_key_encrypted)
            .bind(secret_key_encrypted)
            .bind(passphrase_encrypted)
            .bind(user_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            if let Err(err) = self
                .audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.rotate",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.rotate_credentials: audit record_event failed after user credential update"
                );
            }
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
            sqlx::query(
                "UPDATE org_credential_vault SET is_active = false, updated_at = NOW() WHERE org_id = $1 AND credential_id = $2",
            )
            .bind(org_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            if let Err(err) = self
                .audit
                .record_event(
                    user_id,
                    Some(org_id),
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.revoke_credentials: audit record_event failed after org credential revoke"
                );
            }
        } else {
            sqlx::query(
                "UPDATE credential_vault SET is_active = false, updated_at = NOW() WHERE user_id = $1 AND credential_id = $2",
            )
            .bind(user_id)
            .bind(credential_id)
            .execute(&self.pg_pool)
            .await?;

            if let Err(err) = self
                .audit
                .record_event(
                    user_id,
                    None,
                    actor_id,
                    "credential.revoke",
                    "credential_vault",
                    serde_json::json!({ "credential_id": credential_id.to_string() }),
                )
                .await
            {
                warn!(
                    credential_id = %credential_id,
                    error = ?err,
                    "vault.revoke_credentials: audit record_event failed after user credential revoke"
                );
            }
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
            sqlx::query(
                r#"
                INSERT INTO org_credential_access_log (
                    org_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES ($1, $2, $3, $4, $5, NOW())
                "#,
            )
            .bind(org_id)
            .bind(credential_id)
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .execute(&self.pg_pool)
            .await?;
        } else {
            sqlx::query(
                r#"
                INSERT INTO credential_access_log (
                    user_id, credential_id, access_id, actor_id, action, created_at
                ) VALUES ($1, $2, $3, $4, $5, NOW())
                "#,
            )
            .bind(user_id)
            .bind(credential_id)
            .bind(Uuid::new_v4())
            .bind(actor_id)
            .bind(action)
            .execute(&self.pg_pool)
            .await?;
        }

        Ok(())
    }
}
