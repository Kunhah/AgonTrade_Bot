// Compatibility wrappers around the current secure password helpers.

use anyhow::Result;

use crate::security::crypto::{hash_password_secure, verify_password_secure};

pub fn hash_password(password: &str) -> String {
    hash_password_secure(password).expect("PASSWORD_PEPPER must be configured")
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    verify_password_secure(password, hash).unwrap_or(false)
}

pub fn verify_auth_header(auth_header: &str, expected_hash: &str) -> bool {
    let password = if auth_header.starts_with("Bearer ") {
        &auth_header[7..]
    } else {
        auth_header
    };

    verify_password(password, expected_hash)
}

pub fn generate_random_string(length: usize) -> String {
    use rand::RngExt;

    const CHARSET: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";
    let mut rng = rand::rng();

    (0..length)
        .map(|_| {
            let idx = rng.random_range(0..CHARSET.len());
            CHARSET[idx] as char
        })
        .collect()
}

pub fn hash_password_result(password: &str) -> Result<String> {
    hash_password_secure(password)
}
