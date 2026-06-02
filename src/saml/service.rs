// SAML IdP configuration service.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use sqlx::types::Json as SqlxJson;
use uuid::Uuid;

use crate::saml::validation::{
    validate_entity_id, validate_name_id_format, validate_optional_url, validate_url,
    validate_x509_pem, ValidationError,
};
use crate::saml::{sp_acs_url_for, sp_entity_id_for, DEFAULT_NAME_ID_FORMAT};

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct IdpConfig {
    pub org_id: Uuid,
    pub is_enabled: bool,
    pub idp_entity_id: String,
    pub idp_sso_url: String,
    pub idp_slo_url: Option<String>,
    pub idp_x509_certificate: String,
    pub name_id_format: String,
    pub attribute_mapping: SqlxJson<serde_json::Value>,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl IdpConfig {
    pub fn sp_entity_id(&self) -> String {
        sp_entity_id_for(self.org_id)
    }
    pub fn sp_acs_url(&self) -> String {
        sp_acs_url_for(self.org_id)
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct IdpConfigPatch {
    /// Toggling `is_enabled=true` does NOT itself activate the login
    /// flow (that ships in Phase 2). It marks the config as
    /// "production-ready" so the next release can opt orgs in
    /// gradually rather than all at once.
    pub is_enabled: Option<bool>,
    pub idp_entity_id: Option<String>,
    pub idp_sso_url: Option<String>,
    /// `Some(None)` clears the SLO URL; `None` leaves it alone.
    #[serde(default, deserialize_with = "deserialize_option_option_string")]
    pub idp_slo_url: Option<Option<String>>,
    pub idp_x509_certificate: Option<String>,
    pub name_id_format: Option<String>,
    pub attribute_mapping: Option<serde_json::Value>,
}

fn deserialize_option_option_string<'de, D>(de: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<String>::deserialize(de)?))
}

impl IdpConfigPatch {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(v) = &self.idp_entity_id {
            validate_entity_id("idp_entity_id", v)?;
        }
        if let Some(v) = &self.idp_sso_url {
            validate_url("idp_sso_url", v)?;
        }
        if let Some(slo) = &self.idp_slo_url {
            validate_optional_url("idp_slo_url", slo.as_deref())?;
        }
        if let Some(v) = &self.idp_x509_certificate {
            validate_x509_pem(v)?;
        }
        if let Some(v) = &self.name_id_format {
            validate_name_id_format(v)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewIdpConfig {
    pub idp_entity_id: String,
    pub idp_sso_url: String,
    #[serde(default)]
    pub idp_slo_url: Option<String>,
    pub idp_x509_certificate: String,
    #[serde(default)]
    pub name_id_format: Option<String>,
    #[serde(default)]
    pub attribute_mapping: Option<serde_json::Value>,
    #[serde(default)]
    pub is_enabled: Option<bool>,
}

impl NewIdpConfig {
    pub fn validate(&self) -> Result<(), ValidationError> {
        validate_entity_id("idp_entity_id", &self.idp_entity_id)?;
        validate_url("idp_sso_url", &self.idp_sso_url)?;
        validate_optional_url("idp_slo_url", self.idp_slo_url.as_deref())?;
        validate_x509_pem(&self.idp_x509_certificate)?;
        if let Some(v) = &self.name_id_format {
            validate_name_id_format(v)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
pub struct SamlService {
    pool: PgPool,
}

impl SamlService {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn get(&self, org_id: Uuid) -> Result<Option<IdpConfig>> {
        let row = sqlx::query_as::<_, IdpConfig>(
            "SELECT * FROM org_saml_idp_configs WHERE org_id = $1",
        )
        .bind(org_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Replaces the IdP config for this org. Atomic UPSERT — partial
    /// patches go through `update()` instead.
    pub async fn upsert(
        &self,
        org_id: Uuid,
        request: NewIdpConfig,
        created_by: Option<Uuid>,
    ) -> Result<IdpConfig> {
        request.validate()?;
        let name_id_format = request
            .name_id_format
            .unwrap_or_else(|| DEFAULT_NAME_ID_FORMAT.to_string());
        let attribute_mapping = request
            .attribute_mapping
            .unwrap_or_else(|| serde_json::json!({}));
        let row = sqlx::query_as::<_, IdpConfig>(
            r#"
            INSERT INTO org_saml_idp_configs (
                org_id, is_enabled, idp_entity_id, idp_sso_url, idp_slo_url,
                idp_x509_certificate, name_id_format, attribute_mapping, created_by
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            ON CONFLICT (org_id) DO UPDATE SET
                is_enabled = EXCLUDED.is_enabled,
                idp_entity_id = EXCLUDED.idp_entity_id,
                idp_sso_url = EXCLUDED.idp_sso_url,
                idp_slo_url = EXCLUDED.idp_slo_url,
                idp_x509_certificate = EXCLUDED.idp_x509_certificate,
                name_id_format = EXCLUDED.name_id_format,
                attribute_mapping = EXCLUDED.attribute_mapping,
                updated_at = NOW()
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(request.is_enabled.unwrap_or(false))
        .bind(request.idp_entity_id.trim())
        .bind(request.idp_sso_url.trim())
        .bind(request.idp_slo_url.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .bind(request.idp_x509_certificate.trim())
        .bind(name_id_format)
        .bind(SqlxJson(attribute_mapping))
        .bind(created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn update(
        &self,
        org_id: Uuid,
        patch: IdpConfigPatch,
    ) -> Result<Option<IdpConfig>> {
        patch.validate()?;
        let row = sqlx::query_as::<_, IdpConfig>(
            r#"
            UPDATE org_saml_idp_configs SET
                is_enabled           = COALESCE($2,  is_enabled),
                idp_entity_id        = COALESCE($3,  idp_entity_id),
                idp_sso_url          = COALESCE($4,  idp_sso_url),
                idp_slo_url          = CASE WHEN $5  THEN $6  ELSE idp_slo_url END,
                idp_x509_certificate = COALESCE($7,  idp_x509_certificate),
                name_id_format       = COALESCE($8,  name_id_format),
                attribute_mapping    = COALESCE($9,  attribute_mapping),
                updated_at = NOW()
            WHERE org_id = $1
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(patch.is_enabled)
        .bind(patch.idp_entity_id.as_deref().map(str::trim))
        .bind(patch.idp_sso_url.as_deref().map(str::trim))
        .bind(patch.idp_slo_url.is_some())
        .bind(patch.idp_slo_url.clone().flatten().map(|s| s.trim().to_string()).filter(|s| !s.is_empty()))
        .bind(patch.idp_x509_certificate.as_deref().map(str::trim))
        .bind(patch.name_id_format.as_deref().map(str::trim))
        .bind(patch.attribute_mapping.map(SqlxJson))
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn delete(&self, org_id: Uuid) -> Result<bool> {
        let res = sqlx::query("DELETE FROM org_saml_idp_configs WHERE org_id = $1")
            .bind(org_id)
            .execute(&self.pool)
            .await?;
        Ok(res.rows_affected() > 0)
    }
}
