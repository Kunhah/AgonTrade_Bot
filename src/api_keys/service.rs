// API key generation, hashing, lookup, verification.

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::api_keys::validation::ApiKeyError;
use crate::security::crypto::{hash_password_secure, verify_password_secure};

pub const KEY_BODY_PREFIX: &str = "eq_live_";
pub const KEY_PREFIX_LEN: usize = 12;
pub const KEY_TAIL_LEN: usize = 32;

#[derive(Debug, Clone, Deserialize)]
pub struct NewApiKey {
    /// Optional human-readable name for the key.
    #[serde(default)]
    pub label: Option<String>,
    /// Optional expiry. Leaving this `None` means "no expiry"; the key
    /// is valid until revoked.
    #[serde(default)]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct ApiKeyRecord {
    pub key_id: Uuid,
    pub org_id: Uuid,
    pub user_id: Uuid,
    pub prefix: String,
    #[serde(skip)]
    pub secret_hash: String,
    pub label: Option<String>,
    pub scopes: Vec<String>,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
    pub expires_at: Option<DateTime<Utc>>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize)]
pub struct NewApiKeyResponse {
    pub key_id: Uuid,
    pub prefix: String,
    pub label: Option<String>,
    pub created_at: DateTime<Utc>,
    pub expires_at: Option<DateTime<Utc>>,
    /// Plaintext key value. Surfaced exactly once at creation —
    /// store it client-side immediately; the server keeps only its
    /// Argon2id hash and cannot recover it.
    pub api_key: String,
}

#[derive(Debug, Clone)]
pub struct VerifiedApiKey {
    pub key_id: Uuid,
    pub org_id: Uuid,
    pub user_id: Uuid,
}

/// Returns true if the token *looks like* one of our keys. Cheap
/// shape check used by the auth middleware to decide whether to route
/// to the JWT path or the API-key path.
pub fn looks_like_api_key(token: &str) -> bool {
    token.starts_with(KEY_BODY_PREFIX)
        && token.len() == KEY_BODY_PREFIX.len() + KEY_PREFIX_LEN + KEY_TAIL_LEN
}

fn parse_token(token: &str) -> Result<(&str, &str), ApiKeyError> {
    let stripped = token
        .strip_prefix(KEY_BODY_PREFIX)
        .ok_or(ApiKeyError::BadFormat)?;
    if stripped.len() != KEY_PREFIX_LEN + KEY_TAIL_LEN {
        return Err(ApiKeyError::BadLength);
    }
    let (prefix, _tail) = stripped.split_at(KEY_PREFIX_LEN);
    Ok((prefix, stripped))
}

#[derive(Clone)]
pub struct ApiKeyService {
    pool: PgPool,
}

impl ApiKeyService {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Generate a new key under (org_id, user_id), persist its hash,
    /// and return the plaintext for one-time display.
    pub async fn create(
        &self,
        org_id: Uuid,
        user_id: Uuid,
        request: NewApiKey,
    ) -> Result<NewApiKeyResponse, anyhow::Error> {
        let prefix = random_alphanumeric(KEY_PREFIX_LEN);
        let tail = random_alphanumeric(KEY_TAIL_LEN);
        let stripped = format!("{prefix}{tail}");
        let plaintext = format!("{KEY_BODY_PREFIX}{stripped}");
        let secret_hash = hash_password_secure(&stripped)
            .map_err(|e| anyhow::anyhow!("API key hash failed: {e}"))?;

        let row = sqlx::query_as::<_, ApiKeyRecord>(
            r#"
            INSERT INTO org_api_keys (org_id, user_id, prefix, secret_hash, label, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(user_id)
        .bind(&prefix)
        .bind(&secret_hash)
        .bind(request.label.as_deref().map(str::trim).filter(|s| !s.is_empty()))
        .bind(request.expires_at)
        .fetch_one(&self.pool)
        .await?;

        Ok(NewApiKeyResponse {
            key_id: row.key_id,
            prefix: row.prefix,
            label: row.label,
            created_at: row.created_at,
            expires_at: row.expires_at,
            api_key: plaintext,
        })
    }

    pub async fn list(&self, org_id: Uuid) -> Result<Vec<ApiKeyRecord>, sqlx::Error> {
        sqlx::query_as::<_, ApiKeyRecord>(
            "SELECT * FROM org_api_keys WHERE org_id = $1 ORDER BY created_at DESC",
        )
        .bind(org_id)
        .fetch_all(&self.pool)
        .await
    }

    pub async fn revoke(&self, org_id: Uuid, key_id: Uuid) -> Result<bool, sqlx::Error> {
        let res = sqlx::query(
            r#"
            UPDATE org_api_keys
            SET revoked_at = NOW()
            WHERE org_id = $1 AND key_id = $2 AND revoked_at IS NULL
            "#,
        )
        .bind(org_id)
        .bind(key_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    /// Parse + verify a bearer token. The middleware calls this when
    /// the token *looks like* an API key. On success returns the
    /// resolved (key_id, org_id, user_id) so the rest of the auth
    /// pipeline can build a `UserInfo` and run normal RBAC.
    pub async fn verify(&self, token: &str) -> Result<VerifiedApiKey, ApiKeyError> {
        let (prefix, stripped) = parse_token(token)?;
        let row: Option<ApiKeyRecord> = sqlx::query_as::<_, ApiKeyRecord>(
            "SELECT * FROM org_api_keys WHERE prefix = $1",
        )
        .bind(prefix)
        .fetch_optional(&self.pool)
        .await?;
        let record = row.ok_or(ApiKeyError::NotFound)?;
        if record.revoked_at.is_some() {
            return Err(ApiKeyError::Revoked);
        }
        if let Some(exp) = record.expires_at {
            if exp <= Utc::now() {
                return Err(ApiKeyError::Expired);
            }
        }
        let ok = verify_password_secure(stripped, &record.secret_hash)
            .map_err(|_| ApiKeyError::HashMismatch)?;
        if !ok {
            return Err(ApiKeyError::HashMismatch);
        }
        Ok(VerifiedApiKey {
            key_id: record.key_id,
            org_id: record.org_id,
            user_id: record.user_id,
        })
    }

    /// Best-effort write to `org_api_key_usage`. Logs but never fails
    /// the request — usage tracking is observability, not security.
    pub async fn record_usage(
        &self,
        key_id: Uuid,
        org_id: Uuid,
        ip: Option<&str>,
        user_agent: Option<&str>,
        status: i32,
    ) {
        let _ = sqlx::query(
            r#"
            INSERT INTO org_api_key_usage (key_id, org_id, ip, user_agent, status)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(key_id)
        .bind(org_id)
        .bind(ip)
        .bind(user_agent)
        .bind(status)
        .execute(&self.pool)
        .await;
        let _ = sqlx::query(
            "UPDATE org_api_keys SET last_used_at = NOW() WHERE key_id = $1",
        )
        .bind(key_id)
        .execute(&self.pool)
        .await;
    }
}

/// `len` lowercase hex characters from cryptographically random bytes.
/// rand 0.10 dropped the `Alphanumeric` distribution shortcut, so we
/// match the convention the rest of the codebase already follows
/// (see `crate::webhooks::service::generate_signing_secret`):
/// produce raw bytes via `rand::random()` and hex-encode.
fn random_alphanumeric(len: usize) -> String {
    // Each byte produces two hex characters. Round up so the final
    // truncation yields exactly `len` characters.
    let byte_count = (len + 1) / 2;
    let mut buf = vec![0u8; byte_count];
    for b in &mut buf {
        *b = rand::random();
    }
    let mut s = hex::encode(&buf);
    s.truncate(len);
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn looks_like_api_key_recognizes_correct_shape() {
        let valid = format!("{}{}{}", KEY_BODY_PREFIX, "a".repeat(12), "b".repeat(32));
        assert!(looks_like_api_key(&valid));
    }

    #[test]
    fn looks_like_api_key_rejects_wrong_length() {
        let too_short = format!("{}{}", KEY_BODY_PREFIX, "a".repeat(20));
        assert!(!looks_like_api_key(&too_short));
        let too_long = format!("{}{}", KEY_BODY_PREFIX, "a".repeat(50));
        assert!(!looks_like_api_key(&too_long));
    }

    #[test]
    fn looks_like_api_key_rejects_wrong_prefix() {
        let wrong = format!("eq_test_{}{}", "a".repeat(12), "b".repeat(32));
        assert!(!looks_like_api_key(&wrong));
        let no_prefix = format!("{}{}", "a".repeat(12), "b".repeat(32));
        assert!(!looks_like_api_key(&no_prefix));
    }

    #[test]
    fn parse_token_extracts_prefix_and_stripped() {
        let token = format!("{}{}{}", KEY_BODY_PREFIX, "abcdef012345", "x".repeat(32));
        let (prefix, stripped) = parse_token(&token).expect("parses");
        assert_eq!(prefix, "abcdef012345");
        assert_eq!(stripped.len(), 12 + 32);
        assert!(stripped.starts_with("abcdef012345"));
    }

    #[test]
    fn parse_token_errors_on_bad_format() {
        let bad = format!("oops_{}{}", "a".repeat(12), "b".repeat(32));
        assert!(matches!(parse_token(&bad), Err(ApiKeyError::BadFormat)));
    }

    #[test]
    fn parse_token_errors_on_bad_length() {
        let bad = format!("{}{}", KEY_BODY_PREFIX, "short");
        assert!(matches!(parse_token(&bad), Err(ApiKeyError::BadLength)));
    }

    #[test]
    fn random_alphanumeric_has_correct_length_and_charset() {
        for len in [1, 12, 20, 32, 33] {
            let s = random_alphanumeric(len);
            assert_eq!(s.len(), len, "len={len}");
            for c in s.chars() {
                assert!(
                    c.is_ascii_hexdigit() && !c.is_ascii_uppercase(),
                    "non-lowercase-hex char {c:?} in random output"
                );
            }
        }
    }

    #[test]
    fn two_random_keys_are_different() {
        // Statistical: with 62^12 prefix space, collision is ~0.
        let a = random_alphanumeric(KEY_PREFIX_LEN);
        let b = random_alphanumeric(KEY_PREFIX_LEN);
        assert_ne!(a, b);
    }
}
