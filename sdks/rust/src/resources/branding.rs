use reqwest::Method;
use serde::Serialize;
use uuid::Uuid;

use crate::client::HttpClient;
use crate::errors::Error;
use crate::types::{Branding, BrandingPatch};

pub struct BrandingResource<'a> {
    http: &'a HttpClient,
}

impl<'a> BrandingResource<'a> {
    pub(crate) fn new(http: &'a HttpClient) -> Self {
        Self { http }
    }

    /// Authenticated read of the org's branding config.
    pub async fn get(&self, org_id: Uuid) -> Result<Branding, Error> {
        self.http
            .request(Method::GET, &format!("/api/orgs/{org_id}/branding"))
            .await
    }

    /// Unauthenticated read — what the dashboard hits at boot to apply
    /// white-label theming before login.
    pub async fn get_public(&self, org_id: Uuid) -> Result<Branding, Error> {
        self.http
            .request(Method::GET, &format!("/api/public/branding/{org_id}"))
            .await
    }

    /// Partial update. `None` leaves a field alone; `Some(None)`
    /// clears it; `Some(Some(value))` sets it.
    pub async fn update(&self, org_id: Uuid, patch: BrandingPatch) -> Result<Branding, Error> {
        let body = BrandingPatchJson::from_patch(patch);
        self.http
            .request_with_body(Method::PUT, &format!("/api/orgs/{org_id}/branding"), &body)
            .await
    }
}

#[derive(Serialize, Default)]
struct BrandingPatchJson {
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    brand_name: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    accent_color: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    secondary_color: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    logo_url: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    favicon_url: Option<Option<String>>,
    #[serde(skip_serializing_if = "Option::is_none", with = "serde_with_option_option")]
    theme_mode: Option<Option<String>>,
}

impl BrandingPatchJson {
    fn from_patch(p: BrandingPatch) -> Self {
        Self {
            brand_name: p.brand_name,
            accent_color: p.accent_color,
            secondary_color: p.secondary_color,
            logo_url: p.logo_url,
            favicon_url: p.favicon_url,
            theme_mode: p.theme_mode,
        }
    }
}

mod serde_with_option_option {
    use serde::ser::Serializer;
    use serde::Serialize;

    pub fn serialize<T, S>(value: &Option<Option<T>>, serializer: S) -> Result<S::Ok, S::Error>
    where
        T: Serialize,
        S: Serializer,
    {
        match value {
            None => serializer.serialize_none(),
            Some(None) => serializer.serialize_none(),
            Some(Some(v)) => v.serialize(serializer),
        }
    }
}
