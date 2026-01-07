// DEPRECATED: This module contains legacy insecure crypto functions
// Use crate::security::crypto for secure implementations

use sha3::{Digest, Keccak256};
use hex;
use anyhow::Result;

/// DEPRECATED: Insecure password hashing using Keccak256
/// Use crate::security::crypto::hash_password_secure instead
#[deprecated(note = "Use crate::security::crypto::hash_password_secure for secure hashing")]
pub fn hash_password(password: &str) -> String {
    hex::encode(Keccak256::digest(password.as_bytes()))
}

/// DEPRECATED: Insecure password verification
/// Use crate::security::crypto::verify_password_secure instead
#[deprecated(note = "Use crate::security::crypto::verify_password_secure for secure verification")]
pub fn verify_password(password: &str, hash: &str) -> bool {
    let computed_hash = hash_password(password);
    computed_hash == hash
}

/// Extract and verify authorization header
pub fn verify_auth_header(auth_header: &str, expected_hash: &str) -> bool {
    // Extract password from "Bearer <password>" or just the password
    let password = if auth_header.starts_with("Bearer ") {
        &auth_header[7..]
    } else {
        auth_header
    };
    
    verify_password(password, expected_hash)
}

/// Generate a secure random string for API keys
pub fn generate_random_string(length: usize) -> String {
    use rand::Rng;
    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::thread_rng();
    
    (0..length)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}