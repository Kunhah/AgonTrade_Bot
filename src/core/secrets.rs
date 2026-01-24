use async_trait::async_trait;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct CredentialRef {
    pub id: Uuid,
    pub tenant_id: Uuid,
    pub account_id: Uuid,
    pub broker: String,
    pub label: String,
}

#[derive(Debug, Clone)]
pub struct BrokerCredentials {
    pub api_key: String,
    pub secret_key: String,
    pub passphrase: Option<String>,
}

#[async_trait]
pub trait SecretVault: Send + Sync {
    async fn store_credentials(
        &self,
        tenant_id: Uuid,
        account_id: Uuid,
        broker: &str,
        label: &str,
        credentials: BrokerCredentials,
    ) -> Result<CredentialRef, anyhow::Error>;

    async fn load_credentials(&self, credential_ref: &CredentialRef) -> Result<BrokerCredentials, anyhow::Error>;
    async fn rotate_credentials(&self, credential_ref: &CredentialRef, credentials: BrokerCredentials) -> Result<(), anyhow::Error>;
    async fn revoke_credentials(&self, credential_ref: &CredentialRef) -> Result<(), anyhow::Error>;
}
