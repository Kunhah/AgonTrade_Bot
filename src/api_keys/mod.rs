// Long-lived API keys for server-to-server SDK integrations.
//
// Format: `eq_live_<12-char prefix><32-char tail>`
//   - `eq_live_` is the brand prefix so accidental commits to
//     GitHub trigger their secret-scanning + revocation flow.
//   - The 12-char prefix is indexed in the DB (UNIQUE column) so
//     lookup is O(1). It's also long enough that two random keys
//     colliding is effectively zero (62^12 ≈ 3.2 * 10^21).
//   - The 32-char tail is the high-entropy portion; the row stores
//     only the Argon2id hash of (prefix + tail), so a prefix leak
//     does not enable a preimage attack.
//
// Auth middleware extension: any `Authorization: Bearer eq_live_*`
// header is routed through `verify_api_key` before falling back to
// the JWT path. A verified key resolves to its issuer user_id, and
// the rest of the request pipeline runs as if that user had logged
// in normally — same RBAC, same audit trail.

pub mod service;
pub mod validation;

pub use service::{
    ApiKeyRecord, ApiKeyService, NewApiKey, NewApiKeyResponse, VerifiedApiKey,
    KEY_BODY_PREFIX, KEY_PREFIX_LEN, KEY_TAIL_LEN,
};
pub use validation::ApiKeyError;
