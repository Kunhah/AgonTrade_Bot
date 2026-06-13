use std::collections::HashMap;
use std::env;

use aes_gcm::aead::{Aead, AeadCore};
use aes_gcm::{Aes256Gcm, Key, KeyInit, Nonce};
use anyhow::{Result, anyhow};
use argon2::password_hash::{
    PasswordHash, PasswordHasher, PasswordVerifier, SaltString, rand_core::OsRng,
};
use argon2::{Algorithm, Argon2, Params, Version};
use base64::{Engine as _, engine::general_purpose};
use serde::{Deserialize, Serialize};

const ARGON2_MEMORY_COST_KIB: u32 = 65_536;
const ARGON2_TIME_COST: u32 = 3;
const ARGON2_THREADS: u32 = 2;
const PASSWORD_PEPPER_ENV: &str = "PASSWORD_PEPPER";

/// Key-derivation version for the credential envelope. Legacy records written
/// before versioning carry no `version` field (→ `None`), which we treat as
/// Argon2id. New records are written with `KDF_VERSION_HKDF` and use HKDF —
/// AES-256-GCM is unchanged, so only the KDF differs.
const KDF_VERSION_HKDF: u8 = 2;
/// HKDF context-separation label. Must never change without a new version.
const HKDF_INFO: &[u8] = b"epochalquant-credential-key-v2";

/// JSON map of `{kid: secret}` of ALL known master keys (current primary +
/// retired keys still referenced by at-rest ciphertext). When unset, the system
/// runs in legacy single-key mode using `MASTER_ENCRYPTION_KEY`.
const KEYRING_ENV: &str = "MASTER_ENCRYPTION_KEYS";
/// Which `kid` in `MASTER_ENCRYPTION_KEYS` is the primary for new writes.
/// Required when the keyring has more than one entry.
const KEYRING_PRIMARY_ENV: &str = "MASTER_ENCRYPTION_KEY_ID";

#[derive(Serialize, Deserialize)]
struct EncryptedData {
    ciphertext: String,
    nonce: String,
    salt: String,
    /// `None`/`Some(1)` = legacy Argon2id; `Some(2)` = HKDF-SHA256. Absent in
    /// old serialized blobs (serde default), so existing keys still decrypt.
    #[serde(default)]
    version: Option<u8>,
    /// Identifies WHICH master key encrypted this record, enabling zero-downtime
    /// key rotation. Absent (`None`) means the record was written before keyring
    /// support (or on a single-key deployment) → decrypt with the legacy
    /// `MASTER_ENCRYPTION_KEY`. Present → resolve the secret from the keyring.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    kid: Option<String>,
    /// Present (`Some(v)`) when this record was encrypted under a per-tenant Data
    /// Encryption Key (software-KMS envelope encryption) rather than directly
    /// under the master key. The caller decrypts it via the tenant's DEK; the
    /// value is the DEK version. Absent → legacy master-key/keyring path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    dek_version: Option<u32>,
}

/// Current per-tenant Data Encryption Key version stamped on new DEK-encrypted
/// records. Bump when introducing DEK rotation.
pub const DEK_VERSION: u32 = 1;

/// A resolved set of master keys plus which one is primary for new writes.
struct Keyring {
    primary_kid: String,
    keys: HashMap<String, String>,
}

impl Keyring {
    fn primary_secret(&self) -> &str {
        // primary_kid is guaranteed present by parse_keyring.
        self.keys.get(&self.primary_kid).map(String::as_str).unwrap_or_default()
    }
    fn secret_for(&self, kid: &str) -> Option<&str> {
        self.keys.get(kid).map(String::as_str)
    }
}

/// Parse a keyring from its raw env values (pure — no env access — so it's
/// unit-testable without racing other tests on process env). Returns `Ok(None)`
/// for legacy single-key mode (no `MASTER_ENCRYPTION_KEYS`).
fn parse_keyring(keys_json: Option<&str>, key_id: Option<&str>) -> Result<Option<Keyring>> {
    let keys_json = match keys_json.map(str::trim).filter(|s| !s.is_empty()) {
        Some(s) => s,
        None => return Ok(None),
    };
    let keys: HashMap<String, String> = serde_json::from_str(keys_json).map_err(|e| {
        anyhow!("{KEYRING_ENV} must be a JSON object of {{\"kid\":\"secret\"}}: {e}")
    })?;
    if keys.is_empty() {
        return Ok(None);
    }
    if keys.values().any(|v| v.trim().is_empty()) {
        return Err(anyhow!("{KEYRING_ENV} contains an empty secret"));
    }
    let primary_kid = match key_id.map(str::trim).filter(|s| !s.is_empty()) {
        Some(id) => {
            if !keys.contains_key(id) {
                return Err(anyhow!(
                    "{KEYRING_PRIMARY_ENV} '{id}' is not present in {KEYRING_ENV}"
                ));
            }
            id.to_string()
        }
        None => {
            if keys.len() == 1 {
                keys.keys().next().cloned().expect("len==1")
            } else {
                return Err(anyhow!(
                    "{KEYRING_PRIMARY_ENV} is required when {KEYRING_ENV} has more than one key"
                ));
            }
        }
    };
    Ok(Some(Keyring { primary_kid, keys }))
}

/// Resolve the keyring from process env. `Ok(None)` → legacy single-key mode.
fn load_keyring() -> Result<Option<Keyring>> {
    parse_keyring(
        env::var(KEYRING_ENV).ok().as_deref(),
        env::var(KEYRING_PRIMARY_ENV).ok().as_deref(),
    )
}

fn parse_envelope(encrypted_data: &str) -> Result<EncryptedData> {
    let json_bytes = general_purpose::STANDARD
        .decode(encrypted_data)
        .map_err(|e| anyhow!("Invalid base64: {}", e))?;
    let json_str = String::from_utf8(json_bytes)?;
    Ok(serde_json::from_str(&json_str)?)
}

/// Secure password hashing using Argon2id with a per-hash salt stored in the PHC string.
pub fn hash_password_secure(password: &str) -> Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    configured_argon2()?
        .hash_password(&peppered_password(password)?, &salt)
        .map(|hash| hash.to_string())
        .map_err(|e| anyhow!("Password hashing failed: {}", e))
}

/// Verify password against the current peppered Argon2id configuration.
pub fn verify_password_secure(password: &str, hash: &str) -> Result<bool> {
    let parsed_hash = PasswordHash::new(hash).map_err(|e| anyhow!("Invalid hash format: {}", e))?;

    match configured_argon2()?.verify_password(&peppered_password(password)?, &parsed_hash) {
        Ok(()) => Ok(true),
        Err(argon2::password_hash::Error::Password) => Ok(false),
        Err(e) => Err(anyhow!("Password verification failed: {}", e)),
    }
}

/// Legacy Argon2id key derivation. Retained ONLY to decrypt credentials stored
/// before the HKDF migration; never used for new encryptions.
fn derive_key_argon2(password: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|e| anyhow!("Key derivation failed: {}", e))?;
    Ok(key)
}

/// HKDF-SHA256 key derivation (current). The master key is already
/// high-entropy, so a memory-hard KDF buys nothing here while making every
/// encrypt/decrypt on the trade hot path needlessly expensive (a self-inflicted
/// DoS vector). HKDF gives proper key separation per-record via the random salt
/// at negligible cost.
fn derive_key_hkdf(master_key: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let hk = hkdf::Hkdf::<sha2::Sha256>::new(Some(salt), master_key.as_bytes());
    let mut key = [0u8; 32];
    hk.expand(HKDF_INFO, &mut key)
        .map_err(|e| anyhow!("HKDF key derivation failed: {}", e))?;
    Ok(key)
}

/// Derive the data key for a given envelope version. Unknown/absent versions
/// fall back to Argon2id, matching how legacy records were written.
fn derive_key_for_version(master_key: &str, salt: &[u8], version: Option<u8>) -> Result<[u8; 32]> {
    match version {
        Some(KDF_VERSION_HKDF) => derive_key_hkdf(master_key, salt),
        _ => derive_key_argon2(master_key, salt),
    }
}

/// Encrypt API keys and sensitive data using AES-256-GCM. When a keyring is
/// configured the record is encrypted under the primary key and stamped with its
/// `kid`; otherwise it falls back to the single `master_key` (legacy mode).
pub fn encrypt_api_key(api_key: &str, master_key: &str) -> Result<String> {
    let keyring = load_keyring()?;
    encrypt_with(api_key, keyring.as_ref(), master_key)
}

/// Decrypt API keys. Records carrying a `kid` are decrypted with that key from
/// the keyring (error if it's missing — a retired key must stay in the ring);
/// records with no `kid` use the legacy `master_key`.
pub fn decrypt_api_key(encrypted_data: &str, master_key: &str) -> Result<String> {
    let keyring = load_keyring()?;
    decrypt_with(encrypted_data, keyring.as_ref(), master_key)
}

/// Re-encrypt a record under the current primary key if it isn't already. For a
/// bulk key-rotation migration. Returns `Ok(None)` when the record is already
/// under the primary `kid` (nothing to do).
pub fn reencrypt_to_primary(
    encrypted_data: &str,
    fallback_master_key: &str,
) -> Result<Option<String>> {
    let keyring = load_keyring()?;
    reencrypt_with(encrypted_data, keyring.as_ref(), fallback_master_key)
}

fn reencrypt_with(
    encrypted_data: &str,
    keyring: Option<&Keyring>,
    fallback_master_key: &str,
) -> Result<Option<String>> {
    let current_kid = parse_envelope(encrypted_data)?.kid;
    let primary_kid = keyring.map(|k| k.primary_kid.clone());
    if current_kid == primary_kid {
        return Ok(None);
    }
    let plaintext = decrypt_with(encrypted_data, keyring, fallback_master_key)?;
    let reencrypted = encrypt_with(&plaintext, keyring, fallback_master_key)?;
    Ok(Some(reencrypted))
}

fn encrypt_with(
    api_key: &str,
    keyring: Option<&Keyring>,
    fallback_master_key: &str,
) -> Result<String> {
    let (secret, kid) = match keyring {
        Some(kr) => (kr.primary_secret(), Some(kr.primary_kid.clone())),
        None => (fallback_master_key, None),
    };
    let salt_bytes: [u8; 16] = rand::random();
    let salt_b64 = general_purpose::STANDARD.encode(salt_bytes);
    let key_bytes = derive_key_hkdf(secret, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);

    let ciphertext = cipher
        .encrypt(&nonce, api_key.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {}", e))?;

    let encrypted_data = EncryptedData {
        ciphertext: general_purpose::STANDARD.encode(ciphertext),
        nonce: general_purpose::STANDARD.encode(nonce),
        salt: salt_b64,
        version: Some(KDF_VERSION_HKDF),
        kid,
        dek_version: None,
    };

    let json = serde_json::to_string(&encrypted_data)?;
    Ok(general_purpose::STANDARD.encode(json))
}

fn decrypt_with(
    encrypted_data: &str,
    keyring: Option<&Keyring>,
    fallback_master_key: &str,
) -> Result<String> {
    let encrypted = parse_envelope(encrypted_data)?;

    let secret: &str = match encrypted.kid.as_deref() {
        Some(kid) => {
            let kr = keyring.ok_or_else(|| {
                anyhow!("ciphertext is keyed (kid={kid}) but no keyring is configured ({KEYRING_ENV})")
            })?;
            kr.secret_for(kid).ok_or_else(|| {
                anyhow!("unknown key id '{kid}' — a retired key is missing from {KEYRING_ENV}")
            })?
        }
        None => fallback_master_key,
    };

    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {}", e))?;
    let key_bytes = derive_key_for_version(secret, &salt_bytes, encrypted.version)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;

    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;

    Ok(String::from_utf8(plaintext)?)
}

// ── Per-tenant envelope encryption (software KMS) ───────────────────────────
//
// Customer secrets are encrypted under a per-tenant Data Encryption Key (DEK),
// and each DEK is itself encrypted ("wrapped") under the master Key Encryption
// Key (the env keyring above). This isolates blast radius — a leaked tenant DEK
// exposes only that tenant — and makes KEK rotation cheap (re-wrap the small
// DEKs, no need to re-encrypt every secret). All self-hosted: the KEK is the env
// keyring, the wrapped DEKs live in Postgres. No external KMS.

/// A fresh random 256-bit Data Encryption Key.
pub fn generate_dek() -> [u8; 32] {
    rand::random()
}

/// Resolve the KEK material (keyring + legacy master key), erroring if NEITHER
/// is configured — so a DEK is never wrapped under an empty/predictable key.
fn kek_material() -> Result<(Option<Keyring>, String)> {
    let keyring = load_keyring()?;
    let master = env::var("MASTER_ENCRYPTION_KEY").unwrap_or_default();
    if keyring.is_none() && master.trim().is_empty() {
        return Err(anyhow!(
            "No master key configured (set MASTER_ENCRYPTION_KEY or MASTER_ENCRYPTION_KEYS)"
        ));
    }
    Ok((keyring, master))
}

/// Wrap (encrypt) a DEK under the master keyring (KEK). The wrapped blob is a
/// normal master-key envelope carrying the KEK `kid`, so KEK rotation re-wraps it
/// via [`reencrypt_to_primary`] without touching any tenant secret.
pub fn wrap_dek(dek: &[u8; 32]) -> Result<String> {
    let (keyring, master) = kek_material()?;
    encrypt_with(&general_purpose::STANDARD.encode(dek), keyring.as_ref(), &master)
}

/// Unwrap a DEK previously produced by [`wrap_dek`].
pub fn unwrap_dek(wrapped: &str) -> Result<[u8; 32]> {
    let (keyring, master) = kek_material()?;
    let dek_b64 = decrypt_with(wrapped, keyring.as_ref(), &master)?;
    let bytes = general_purpose::STANDARD
        .decode(dek_b64.trim())
        .map_err(|e| anyhow!("wrapped DEK is not valid base64: {e}"))?;
    bytes
        .as_slice()
        .try_into()
        .map_err(|_| anyhow!("wrapped DEK is not 32 bytes"))
}

/// Encrypt a secret under a tenant DEK. Same AES-256-GCM + HKDF envelope as the
/// master path (a per-record salt derives the actual key from the DEK), but
/// stamped `dek_version` so the reader knows to use the tenant DEK.
pub fn encrypt_with_dek(plaintext: &str, dek: &[u8; 32]) -> Result<String> {
    let dek_b64 = general_purpose::STANDARD.encode(dek);
    let salt_bytes: [u8; 16] = rand::random();
    let salt_b64 = general_purpose::STANDARD.encode(salt_bytes);
    let key_bytes = derive_key_hkdf(&dek_b64, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    let ciphertext = cipher
        .encrypt(&nonce, plaintext.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {}", e))?;

    let encrypted_data = EncryptedData {
        ciphertext: general_purpose::STANDARD.encode(ciphertext),
        nonce: general_purpose::STANDARD.encode(nonce),
        salt: salt_b64,
        version: Some(KDF_VERSION_HKDF),
        kid: None,
        dek_version: Some(DEK_VERSION),
    };
    let json = serde_json::to_string(&encrypted_data)?;
    Ok(general_purpose::STANDARD.encode(json))
}

/// Decrypt a secret produced by [`encrypt_with_dek`] with the same tenant DEK.
pub fn decrypt_with_dek(encrypted_data: &str, dek: &[u8; 32]) -> Result<String> {
    let encrypted = parse_envelope(encrypted_data)?;
    let dek_b64 = general_purpose::STANDARD.encode(dek);
    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {}", e))?;
    let key_bytes = derive_key_for_version(&dek_b64, &salt_bytes, encrypted.version)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;
    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;
    Ok(String::from_utf8(plaintext)?)
}

/// Whether a stored blob was encrypted under a per-tenant DEK (vs the legacy
/// master-key path). Lets the reader pick the right key without a separate flag.
pub fn blob_is_dek_encrypted(encrypted_data: &str) -> bool {
    parse_envelope(encrypted_data)
        .ok()
        .and_then(|e| e.dek_version)
        .is_some()
}

/// Generate cryptographically secure random string
pub fn generate_secure_token(length: usize) -> String {
    let bytes: Vec<u8> = (0..length).map(|_| rand::random::<u8>()).collect();
    general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

fn configured_argon2() -> Result<Argon2<'static>> {
    let params = Params::new(
        ARGON2_MEMORY_COST_KIB,
        ARGON2_TIME_COST,
        ARGON2_THREADS,
        Some(32),
    )
    .map_err(|e| anyhow!("Invalid Argon2 parameters: {}", e))?;
    Ok(Argon2::new(Algorithm::Argon2id, Version::V0x13, params))
}

fn peppered_password(password: &str) -> Result<Vec<u8>> {
    let pepper = env::var(PASSWORD_PEPPER_ENV).map_err(|_| {
        anyhow!(
            "Missing required {} environment variable",
            PASSWORD_PEPPER_ENV
        )
    })?;
    let mut combined = Vec::with_capacity(pepper.len() + password.len() + 1);
    combined.extend_from_slice(pepper.as_bytes());
    combined.push(0);
    combined.extend_from_slice(password.as_bytes());
    Ok(combined)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_password_hashing() {
        unsafe {
            std::env::set_var(PASSWORD_PEPPER_ENV, "test-pepper");
        }
        let password = "test_password_123!";
        let hash = hash_password_secure(password).unwrap();

        assert!(verify_password_secure(password, &hash).unwrap());
        assert!(!verify_password_secure("wrong_password", &hash).unwrap());
    }

    #[test]
    fn test_api_key_encryption() {
        let api_key = "test_api_key_12345";
        let master_key = "master_encryption_key";

        let encrypted = encrypt_api_key(api_key, master_key).unwrap();
        let decrypted = decrypt_api_key(&encrypted, master_key).unwrap();

        assert_eq!(api_key, decrypted);
    }

    #[test]
    fn new_encryptions_use_hkdf_version() {
        let blob = encrypt_api_key("k", "m").unwrap();
        let json = String::from_utf8(general_purpose::STANDARD.decode(&blob).unwrap()).unwrap();
        let parsed: EncryptedData = serde_json::from_str(&json).unwrap();
        assert_eq!(parsed.version, Some(KDF_VERSION_HKDF));
    }

    #[test]
    fn legacy_argon2_envelope_still_decrypts() {
        // Build an envelope EXACTLY as the pre-migration code did: Argon2id KDF
        // and NO version field. This must still decrypt after the HKDF switch.
        let api_key = "legacy_secret_key";
        let master_key = "master_encryption_key";
        let salt_bytes: [u8; 16] = rand::random();
        let key_bytes = derive_key_argon2(master_key, &salt_bytes).unwrap();
        let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
        let cipher = Aes256Gcm::new(key);
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ciphertext = cipher.encrypt(&nonce, api_key.as_bytes()).unwrap();
        // Legacy JSON: note the absence of a "version" field.
        let legacy_json = format!(
            r#"{{"ciphertext":"{}","nonce":"{}","salt":"{}"}}"#,
            general_purpose::STANDARD.encode(&ciphertext),
            general_purpose::STANDARD.encode(nonce),
            general_purpose::STANDARD.encode(salt_bytes),
        );
        let legacy_blob = general_purpose::STANDARD.encode(legacy_json);

        let decrypted = decrypt_api_key(&legacy_blob, master_key).unwrap();
        assert_eq!(api_key, decrypted);
    }

    // --- Keyring / rotation (env-free: drive the `*_with` inner fns directly) ---

    fn ring(json: &str, primary: Option<&str>) -> Keyring {
        parse_keyring(Some(json), primary).unwrap().unwrap()
    }

    #[test]
    fn no_keyring_is_legacy_mode_no_kid() {
        // parse_keyring(None) → legacy single-key mode.
        assert!(parse_keyring(None, None).unwrap().is_none());
        let blob = encrypt_with("k", None, "legacy-master").unwrap();
        let env: EncryptedData = serde_json::from_str(
            &String::from_utf8(general_purpose::STANDARD.decode(&blob).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(env.kid, None);
        assert_eq!(decrypt_with(&blob, None, "legacy-master").unwrap(), "k");
    }

    #[test]
    fn keyring_round_trip_stamps_primary_kid() {
        let kr = ring(r#"{"v2":"secret-two","v1":"secret-one"}"#, Some("v2"));
        let blob = encrypt_with("apikey", Some(&kr), "ignored-fallback").unwrap();
        let env: EncryptedData = serde_json::from_str(
            &String::from_utf8(general_purpose::STANDARD.decode(&blob).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(env.kid.as_deref(), Some("v2"));
        assert_eq!(decrypt_with(&blob, Some(&kr), "ignored").unwrap(), "apikey");
    }

    #[test]
    fn rotation_old_kid_decrypts_new_writes_use_new_primary() {
        // Written when only v1 existed.
        let kr_v1 = ring(r#"{"v1":"secret-one"}"#, None);
        let old_blob = encrypt_with("k", Some(&kr_v1), "fb").unwrap();

        // Operator adds v2 and makes it primary (keeping v1 in the ring).
        let kr_v2 = ring(r#"{"v1":"secret-one","v2":"secret-two"}"#, Some("v2"));
        // Old ciphertext still decrypts via its stamped kid=v1.
        assert_eq!(decrypt_with(&old_blob, Some(&kr_v2), "fb").unwrap(), "k");
        // New writes are stamped v2.
        let new_blob = encrypt_with("k2", Some(&kr_v2), "fb").unwrap();
        let env: EncryptedData = serde_json::from_str(
            &String::from_utf8(general_purpose::STANDARD.decode(&new_blob).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(env.kid.as_deref(), Some("v2"));
    }

    #[test]
    fn unknown_kid_is_an_error() {
        let kr_v1 = ring(r#"{"v1":"secret-one"}"#, None);
        let blob = encrypt_with("k", Some(&kr_v1), "fb").unwrap();
        // A ring that no longer contains v1 cannot decrypt it.
        let kr_v2 = ring(r#"{"v2":"secret-two"}"#, None);
        assert!(decrypt_with(&blob, Some(&kr_v2), "fb").is_err());
        // Nor can legacy mode (no keyring) decrypt a kid'd blob.
        assert!(decrypt_with(&blob, None, "fb").is_err());
    }

    #[test]
    fn legacy_blob_decrypts_in_keyring_mode_via_fallback() {
        // No-kid blob written in legacy mode...
        let legacy = encrypt_with("k", None, "old-master").unwrap();
        // ...still decrypts after a keyring is configured, via the fallback key.
        let kr = ring(r#"{"v2":"secret-two"}"#, None);
        assert_eq!(decrypt_with(&legacy, Some(&kr), "old-master").unwrap(), "k");
    }

    #[test]
    fn parse_keyring_requires_primary_id_when_multiple() {
        assert!(parse_keyring(Some(r#"{"a":"x","b":"y"}"#), None).is_err());
        assert!(parse_keyring(Some(r#"{"a":"x","b":"y"}"#), Some("c")).is_err());
        assert!(parse_keyring(Some(r#"{"a":"x","b":"y"}"#), Some("b")).unwrap().is_some());
        // Single-key ring needs no explicit primary.
        assert!(parse_keyring(Some(r#"{"only":"x"}"#), None).unwrap().is_some());
        // Empty secret rejected.
        assert!(parse_keyring(Some(r#"{"a":""}"#), None).is_err());
    }

    #[test]
    fn reencrypt_migrates_to_primary_and_noops_when_current() {
        let kr_v1 = ring(r#"{"v1":"secret-one"}"#, None);
        let old_blob = encrypt_with("k", Some(&kr_v1), "fb").unwrap();
        let kr_v2 = ring(r#"{"v1":"secret-one","v2":"secret-two"}"#, Some("v2"));

        // v1 blob is migrated to v2.
        let migrated = reencrypt_with(&old_blob, Some(&kr_v2), "fb").unwrap().unwrap();
        let env: EncryptedData = serde_json::from_str(
            &String::from_utf8(general_purpose::STANDARD.decode(&migrated).unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(env.kid.as_deref(), Some("v2"));
        assert_eq!(decrypt_with(&migrated, Some(&kr_v2), "fb").unwrap(), "k");

        // Already-primary blob → no-op.
        assert!(reencrypt_with(&migrated, Some(&kr_v2), "fb").unwrap().is_none());
    }

    // --- Per-tenant DEK (software KMS) ---

    #[test]
    fn dek_encrypt_round_trip_and_marker() {
        let dek = generate_dek();
        let blob = encrypt_with_dek("sk-secret", &dek).unwrap();
        assert!(blob_is_dek_encrypted(&blob));
        assert_eq!(decrypt_with_dek(&blob, &dek).unwrap(), "sk-secret");
    }

    #[test]
    fn dek_scope_isolation_a_cannot_decrypt_b() {
        let dek_a = generate_dek();
        let dek_b = generate_dek();
        let blob = encrypt_with_dek("tenant-a-secret", &dek_a).unwrap();
        // A different tenant's DEK must NOT decrypt it — that's the whole point.
        assert!(decrypt_with_dek(&blob, &dek_b).is_err());
    }

    #[test]
    fn legacy_master_blob_is_not_dek_marked() {
        // A master-key (non-DEK) blob carries no dek_version.
        let blob = encrypt_with("k", None, "master").unwrap();
        assert!(!blob_is_dek_encrypted(&blob));
    }

    #[test]
    fn wrap_unwrap_dek_round_trip_legacy_kek() {
        // With no keyring configured, wrap/unwrap fall back to MASTER_ENCRYPTION_KEY.
        // Drive the inner primitives directly to stay env-free.
        let dek = generate_dek();
        let wrapped = encrypt_with(&general_purpose::STANDARD.encode(dek), None, "kek-master").unwrap();
        let unwrapped_b64 = decrypt_with(&wrapped, None, "kek-master").unwrap();
        let bytes = general_purpose::STANDARD.decode(unwrapped_b64.trim()).unwrap();
        assert_eq!(bytes.as_slice(), &dek[..]);
    }

    #[test]
    fn wrap_dek_survives_kek_rotation() {
        // DEK wrapped under v1; v2 becomes primary but v1 stays in the ring →
        // the DEK still unwraps (KEK rotation never loses tenant DEKs).
        let dek = generate_dek();
        let kr_v1 = ring(r#"{"v1":"kek-one"}"#, None);
        let wrapped = encrypt_with(&general_purpose::STANDARD.encode(dek), Some(&kr_v1), "fb").unwrap();
        let kr_v2 = ring(r#"{"v1":"kek-one","v2":"kek-two"}"#, Some("v2"));
        let unwrapped_b64 = decrypt_with(&wrapped, Some(&kr_v2), "fb").unwrap();
        let bytes = general_purpose::STANDARD.decode(unwrapped_b64.trim()).unwrap();
        assert_eq!(bytes.as_slice(), &dek[..]);
    }
}
