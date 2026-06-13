//! Self-hosted software KMS: per-tenant Data Encryption Keys (DEKs).
//!
//! Each tenant (a user or an org) gets its own random DEK, stored **wrapped**
//! (encrypted under the master keyring / KEK) in `tenant_data_keys`. Customer
//! secrets are encrypted under the tenant DEK, not directly under the master
//! key — so a leaked DEK exposes only one tenant, and rotating the master KEK
//! only re-wraps the small DEKs (no need to re-encrypt every secret).
//!
//! Everything runs on the existing host: the KEK is the env keyring
//! (`MASTER_ENCRYPTION_KEYS`), the wrapped DEKs live in Postgres. No external
//! KMS service is required.

use std::collections::HashMap;
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use anyhow::{anyhow, Result};
use sqlx::PgPool;
use uuid::Uuid;

use crate::security::crypto;

/// Which tenant a secret belongs to. Mirrors the vault's user/org credential
/// split.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum KeyScope {
    User(Uuid),
    Org(Uuid),
}

impl KeyScope {
    /// `(scope_type, scope_id)` as stored in `tenant_data_keys`.
    fn parts(&self) -> (&'static str, Uuid) {
        match self {
            KeyScope::User(id) => ("user", *id),
            KeyScope::Org(id) => ("org", *id),
        }
    }

    /// Org scope when an org id is present, else the user scope — the same
    /// routing the vault uses to pick `org_credential_vault` vs `credential_vault`.
    pub fn for_owner(user_id: Uuid, org_id: Option<Uuid>) -> Self {
        match org_id {
            Some(org) => KeyScope::Org(org),
            None => KeyScope::User(user_id),
        }
    }
}

/// Short in-process cache of *unwrapped* DEKs so the hot decrypt path (every
/// order load) avoids a DB round-trip + an AES unwrap per call. DEKs are already
/// held in plaintext transiently while a secret is in use, so a brief cache is no
/// additional exposure; 60s bounds staleness after a KEK/DEK rotation.
const CACHE_TTL: Duration = Duration::from_secs(60);

fn cache() -> &'static Mutex<HashMap<(&'static str, Uuid), ([u8; 32], Instant)>> {
    static C: OnceLock<Mutex<HashMap<(&'static str, Uuid), ([u8; 32], Instant)>>> = OnceLock::new();
    C.get_or_init(|| Mutex::new(HashMap::new()))
}

fn cache_get(scope_type: &'static str, scope_id: Uuid) -> Option<[u8; 32]> {
    let map = cache().lock().ok()?;
    let (dek, at) = map.get(&(scope_type, scope_id))?;
    if at.elapsed() < CACHE_TTL {
        Some(*dek)
    } else {
        None
    }
}

fn cache_put(scope_type: &'static str, scope_id: Uuid, dek: [u8; 32]) {
    if let Ok(mut map) = cache().lock() {
        map.insert((scope_type, scope_id), (dek, Instant::now()));
    }
}

async fn fetch_wrapped(pool: &PgPool, scope_type: &str, scope_id: Uuid) -> Result<Option<String>> {
    let row: Option<(String,)> = sqlx::query_as(
        "SELECT dek_wrapped FROM tenant_data_keys WHERE scope_type = $1 AND scope_id = $2 AND is_active = TRUE",
    )
    .bind(scope_type)
    .bind(scope_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(w,)| w))
}

/// Get the tenant's DEK, creating + persisting one on first use. Race-safe: a
/// concurrent creator is absorbed by `ON CONFLICT DO NOTHING` + re-select.
pub async fn dek_for_scope(pool: &PgPool, scope: KeyScope) -> Result<[u8; 32]> {
    let (scope_type, scope_id) = scope.parts();

    if let Some(dek) = cache_get(scope_type, scope_id) {
        return Ok(dek);
    }

    if let Some(wrapped) = fetch_wrapped(pool, scope_type, scope_id).await? {
        let dek = crypto::unwrap_dek(&wrapped)?;
        cache_put(scope_type, scope_id, dek);
        return Ok(dek);
    }

    // First use for this tenant: mint + wrap + persist.
    let dek = crypto::generate_dek();
    let wrapped = crypto::wrap_dek(&dek)?;
    sqlx::query(
        "INSERT INTO tenant_data_keys (scope_type, scope_id, dek_wrapped) VALUES ($1, $2, $3) ON CONFLICT (scope_type, scope_id) DO NOTHING",
    )
    .bind(scope_type)
    .bind(scope_id)
    .bind(&wrapped)
    .execute(pool)
    .await?;

    // Re-select so that if a concurrent request won the insert, we use ITS DEK
    // (the unwrapped bytes are what matters, not which row we wrote).
    let wrapped = fetch_wrapped(pool, scope_type, scope_id)
        .await?
        .ok_or_else(|| anyhow!("tenant_data_keys row missing immediately after insert"))?;
    let dek = crypto::unwrap_dek(&wrapped)?;
    cache_put(scope_type, scope_id, dek);
    Ok(dek)
}

/// A process-wide lazily-built Postgres pool for call sites that don't already
/// hold one (e.g. the inline-credential decrypt path in the trade engine). Built
/// once (lazy, no connections until used) and reused, so it adds no per-call
/// pool construction on the hot path.
fn shared_pool() -> Result<&'static PgPool> {
    static P: OnceLock<Option<PgPool>> = OnceLock::new();
    let built = P.get_or_init(|| {
        let url = std::env::var("POSTGRES_DATABASE_URL")
            .or_else(|_| std::env::var("DATABASE_URL"))
            .ok()?;
        crate::database::create_pool_disabled(&url).ok()
    });
    built
        .as_ref()
        .ok_or_else(|| anyhow!("tenant_keys: no Postgres pool (set POSTGRES_DATABASE_URL/DATABASE_URL)"))
}

/// [`tenant_encrypt`] using the shared pool.
pub async fn tenant_encrypt_default(scope: KeyScope, plaintext: &str) -> Result<String> {
    tenant_encrypt(shared_pool()?, scope, plaintext).await
}

/// [`tenant_decrypt`] using the shared pool.
pub async fn tenant_decrypt_default(scope: KeyScope, blob: &str) -> Result<String> {
    tenant_decrypt(shared_pool()?, scope, blob).await
}

/// Encrypt a secret under the tenant's DEK (always the per-tenant path for new
/// writes).
pub async fn tenant_encrypt(pool: &PgPool, scope: KeyScope, plaintext: &str) -> Result<String> {
    let dek = dek_for_scope(pool, scope).await?;
    crypto::encrypt_with_dek(plaintext, &dek)
}

/// Decrypt a stored secret. DEK-encrypted blobs use the tenant DEK; legacy
/// master-key/keyring blobs (no `dek_version`) fall back to the master key, so
/// nothing written before this feature breaks.
pub async fn tenant_decrypt(pool: &PgPool, scope: KeyScope, blob: &str) -> Result<String> {
    if crypto::blob_is_dek_encrypted(blob) {
        let dek = dek_for_scope(pool, scope).await?;
        crypto::decrypt_with_dek(blob, &dek)
    } else {
        let master = std::env::var("MASTER_ENCRYPTION_KEY")
            .map_err(|_| anyhow!("Missing MASTER_ENCRYPTION_KEY"))?;
        crypto::decrypt_api_key(blob, &master)
    }
}
