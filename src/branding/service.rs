// Repository + service for org branding.
//
// All fields are nullable. The repository's read returns whatever the
// org currently has set; the write merges a `BrandingPatch` so callers
// can update individual fields without resending the whole record.
// Explicitly setting a field to `None` in a patch is a clear-back-to-
// default operation (we distinguish "field absent" from "field=null"
// using `Option<Option<T>>` — `None` = leave alone, `Some(None)` =
// clear).

use anyhow::Result;
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::branding::validation::{
    validate_brand_name, validate_hex_color, validate_theme_mode, validate_url, ValidationError,
};

#[derive(Debug, Clone, Serialize, FromRow, Default)]
pub struct Branding {
    pub org_id: Uuid,
    pub brand_name: Option<String>,
    pub accent_color: Option<String>,
    pub secondary_color: Option<String>,
    pub logo_url: Option<String>,
    pub favicon_url: Option<String>,
    pub theme_mode: Option<String>,
}

/// Partial update. Fields set to `None` are left alone; fields set to
/// `Some(None)` are cleared back to the platform default; fields set
/// to `Some(Some(value))` are written.
#[derive(Debug, Clone, Default, Deserialize)]
pub struct BrandingPatch {
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub brand_name: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub accent_color: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub secondary_color: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub logo_url: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub favicon_url: Option<Option<String>>,
    #[serde(default, deserialize_with = "deserialize_option_option")]
    pub theme_mode: Option<Option<String>>,
}

// JSON `field: null` → `Some(None)` (clear)
// JSON field missing → `None` (leave alone)
// JSON `field: "x"`  → `Some(Some("x"))` (set)
fn deserialize_option_option<'de, T, D>(de: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: serde::Deserializer<'de>,
{
    Ok(Some(Option::<T>::deserialize(de)?))
}

impl BrandingPatch {
    pub fn validate(&self) -> Result<(), ValidationError> {
        if let Some(Some(v)) = &self.brand_name {
            validate_brand_name(v)?;
        }
        if let Some(Some(v)) = &self.accent_color {
            validate_hex_color("accent_color", v)?;
        }
        if let Some(Some(v)) = &self.secondary_color {
            validate_hex_color("secondary_color", v)?;
        }
        if let Some(Some(v)) = &self.logo_url {
            validate_url("logo_url", v)?;
        }
        if let Some(Some(v)) = &self.favicon_url {
            validate_url("favicon_url", v)?;
        }
        if let Some(Some(v)) = &self.theme_mode {
            validate_theme_mode(v)?;
        }
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.brand_name.is_none()
            && self.accent_color.is_none()
            && self.secondary_color.is_none()
            && self.logo_url.is_none()
            && self.favicon_url.is_none()
            && self.theme_mode.is_none()
    }
}

#[derive(Clone)]
pub struct BrandingService {
    pool: PgPool,
}

impl BrandingService {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn get(&self, org_id: Uuid) -> Result<Option<Branding>> {
        let row = sqlx::query_as::<_, Branding>(
            r#"
            SELECT
                org_id,
                brand_name,
                accent_color,
                secondary_color,
                logo_url,
                favicon_url,
                theme_mode
            FROM organizations
            WHERE org_id = $1
            "#,
        )
        .bind(org_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Apply a patch. Returns `Ok(None)` if the org_id is unknown.
    pub async fn update(&self, org_id: Uuid, patch: BrandingPatch) -> Result<Option<Branding>> {
        patch.validate()?;
        if patch.is_empty() {
            // Nothing to update — return current state.
            return self.get(org_id).await;
        }

        // COALESCE pattern: for each column, the SQL takes either the
        // "should we update" flag's value or keeps the existing value.
        // Two bind slots per field: a "do we touch this column" bool
        // and the new value (which may itself be NULL = explicit clear).
        let row = sqlx::query_as::<_, Branding>(
            r#"
            UPDATE organizations SET
                brand_name      = CASE WHEN $2  THEN $3  ELSE brand_name      END,
                accent_color    = CASE WHEN $4  THEN $5  ELSE accent_color    END,
                secondary_color = CASE WHEN $6  THEN $7  ELSE secondary_color END,
                logo_url        = CASE WHEN $8  THEN $9  ELSE logo_url        END,
                favicon_url     = CASE WHEN $10 THEN $11 ELSE favicon_url     END,
                theme_mode      = CASE WHEN $12 THEN $13 ELSE theme_mode      END,
                updated_at = NOW()
            WHERE org_id = $1
            RETURNING
                org_id,
                brand_name,
                accent_color,
                secondary_color,
                logo_url,
                favicon_url,
                theme_mode
            "#,
        )
        .bind(org_id)
        .bind(patch.brand_name.is_some())
        .bind(patch.brand_name.flatten())
        .bind(patch.accent_color.is_some())
        .bind(patch.accent_color.flatten())
        .bind(patch.secondary_color.is_some())
        .bind(patch.secondary_color.flatten())
        .bind(patch.logo_url.is_some())
        .bind(patch.logo_url.flatten())
        .bind(patch.favicon_url.is_some())
        .bind(patch.favicon_url.flatten())
        .bind(patch.theme_mode.is_some())
        .bind(patch.theme_mode.flatten())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }
}
