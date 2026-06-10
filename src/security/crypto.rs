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

#[derive(Serialize, Deserialize)]
struct EncryptedData {
    ciphertext: String,
    nonce: String,
    salt: String,
    /// `None`/`Some(1)` = legacy Argon2id; `Some(2)` = HKDF-SHA256. Absent in
    /// old serialized blobs (serde default), so existing keys still decrypt.
    #[serde(default)]
    version: Option<u8>,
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

/// Encrypt API keys and sensitive data using AES-256-GCM
pub fn encrypt_api_key(api_key: &str, master_key: &str) -> Result<String> {
    let salt_bytes: [u8; 16] = rand::random();
    let salt_b64 = general_purpose::STANDARD.encode(salt_bytes);
    let key_bytes = derive_key_hkdf(master_key, &salt_bytes)?;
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
    };

    let json = serde_json::to_string(&encrypted_data)?;
    Ok(general_purpose::STANDARD.encode(json))
}

/// Decrypt API keys
pub fn decrypt_api_key(encrypted_data: &str, master_key: &str) -> Result<String> {
    let json_bytes = general_purpose::STANDARD
        .decode(encrypted_data)
        .map_err(|e| anyhow!("Invalid base64: {}", e))?;

    let json_str = String::from_utf8(json_bytes)?;
    let encrypted: EncryptedData = serde_json::from_str(&json_str)?;

    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {}", e))?;
    let key_bytes = derive_key_for_version(master_key, &salt_bytes, encrypted.version)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);

    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;

    let plaintext = cipher
        .decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;

    Ok(String::from_utf8(plaintext)?)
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
}
