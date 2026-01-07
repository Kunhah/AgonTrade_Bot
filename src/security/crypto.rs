use argon2::{Argon2, PasswordHash, PasswordHasher, PasswordVerifier};
use argon2::password_hash::{SaltString, rand_core::OsRng};
use aes_gcm::{Aes256Gcm, Key, Nonce, KeyInit};
use aes_gcm::aead::{Aead, AeadCore};
use base64::{Engine as _, engine::general_purpose};
use anyhow::{Result, anyhow};
use serde::{Serialize, Deserialize};

#[derive(Serialize, Deserialize)]
struct EncryptedData {
    ciphertext: String,
    nonce: String,
    salt: String,
}

/// Secure password hashing using Argon2id
pub fn hash_password_secure(password: &str) -> Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    let argon2 = Argon2::default();
    
    let password_hash = argon2.hash_password(password.as_bytes(), &salt)
        .map_err(|e| anyhow!("Password hashing failed: {}", e))?;
    
    Ok(password_hash.to_string())
}

/// Verify password against Argon2 hash
pub fn verify_password_secure(password: &str, hash: &str) -> Result<bool> {
    let parsed_hash = PasswordHash::new(hash)
        .map_err(|e| anyhow!("Invalid hash format: {}", e))?;
    
    match Argon2::default().verify_password(password.as_bytes(), &parsed_hash) {
        Ok(()) => Ok(true),
        Err(_) => Ok(false),
    }
}

/// Derive a 256-bit key from the provided password using Argon2id and a supplied salt
fn derive_key(password: &str, salt: &[u8]) -> Result<[u8; 32]> {
    let mut key = [0u8; 32];
    Argon2::default()
        .hash_password_into(password.as_bytes(), salt, &mut key)
        .map_err(|e| anyhow!("Key derivation failed: {}", e))?;
    Ok(key)
}

/// Encrypt API keys and sensitive data using AES-256-GCM
pub fn encrypt_api_key(api_key: &str, master_key: &str) -> Result<String> {
    let salt_bytes: [u8; 16] = rand::random();
    let salt_b64 = general_purpose::STANDARD.encode(salt_bytes);
    let key_bytes = derive_key(master_key, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
    
    let cipher = Aes256Gcm::new(key);
    let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
    
    let ciphertext = cipher.encrypt(&nonce, api_key.as_bytes())
        .map_err(|e| anyhow!("Encryption failed: {}", e))?;
    
    let encrypted_data = EncryptedData {
        ciphertext: general_purpose::STANDARD.encode(ciphertext),
        nonce: general_purpose::STANDARD.encode(nonce),
        salt: salt_b64,
    };
    
    let json = serde_json::to_string(&encrypted_data)?;
    Ok(general_purpose::STANDARD.encode(json))
}

/// Decrypt API keys
pub fn decrypt_api_key(encrypted_data: &str, master_key: &str) -> Result<String> {
    let json_bytes = general_purpose::STANDARD.decode(encrypted_data)
        .map_err(|e| anyhow!("Invalid base64: {}", e))?;
    
    let json_str = String::from_utf8(json_bytes)?;
    let encrypted: EncryptedData = serde_json::from_str(&json_str)?;
    
    let salt_bytes = general_purpose::STANDARD
        .decode(&encrypted.salt)
        .map_err(|e| anyhow!("Invalid salt encoding: {}", e))?;
    let key_bytes = derive_key(master_key, &salt_bytes)?;
    let key = Key::<Aes256Gcm>::from_slice(&key_bytes);
    
    let cipher = Aes256Gcm::new(key);
    let nonce = general_purpose::STANDARD.decode(&encrypted.nonce)?;
    let ciphertext = general_purpose::STANDARD.decode(&encrypted.ciphertext)?;
    
    let plaintext = cipher.decrypt(Nonce::from_slice(&nonce), ciphertext.as_ref())
        .map_err(|e| anyhow!("Decryption failed: {}", e))?;
    
    Ok(String::from_utf8(plaintext)?)
}

/// Generate cryptographically secure random string
pub fn generate_secure_token(length: usize) -> String {
    let bytes: Vec<u8> = (0..length).map(|_| rand::random::<u8>()).collect();
    general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_password_hashing() {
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
}
