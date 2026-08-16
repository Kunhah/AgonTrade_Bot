// White-label branding for organizations.
//
// An org with white-label rights in their Order Form populates these
// fields; the dashboard frontend reads them via the public branding
// endpoint and applies CSS variable overrides at runtime.
//
// All fields are optional, validated in Rust before they reach the DB
// (defence in depth via CHECK constraints in the migration).

pub mod service;
pub mod validation;

pub use service::{Branding, BrandingPatch, BrandingService};
pub use validation::ValidationError;
