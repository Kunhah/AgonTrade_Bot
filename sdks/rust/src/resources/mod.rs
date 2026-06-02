//! Resource modules — thin typed wrappers over the base HTTP client.

mod api_keys;
mod audit;
mod branding;
mod desks;
mod limits;
mod reports;
mod saml;
mod sla;
mod webhooks;

pub use api_keys::ApiKeysResource;
pub use audit::AuditResource;
pub use branding::BrandingResource;
pub use desks::DesksResource;
pub use limits::LimitsResource;
pub use reports::ReportsResource;
pub use saml::SamlResource;
pub use sla::SlaResource;
pub use webhooks::WebhooksResource;
