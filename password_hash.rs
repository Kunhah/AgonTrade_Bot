use std::env;

use argon2::password_hash::{PasswordHasher, SaltString, rand_core::OsRng};
use argon2::{Algorithm, Argon2, Params, Version};

const ARGON2_MEMORY_COST_KIB: u32 = 65_536;
const ARGON2_TIME_COST: u32 = 3;
const ARGON2_THREADS: u32 = 2;

fn main() {
    let password = env::args().nth(1).expect("usage: password_hash <password>");
    let pepper = env::var("PASSWORD_PEPPER").expect("PASSWORD_PEPPER must be set");
    let mut peppered = Vec::with_capacity(pepper.len() + password.len() + 1);
    peppered.extend_from_slice(pepper.as_bytes());
    peppered.push(0);
    peppered.extend_from_slice(password.as_bytes());

    let params = Params::new(
        ARGON2_MEMORY_COST_KIB,
        ARGON2_TIME_COST,
        ARGON2_THREADS,
        Some(32),
    )
    .expect("valid Argon2 params");
    let argon2 = Argon2::new(Algorithm::Argon2id, Version::V0x13, params);
    let salt = SaltString::generate(&mut OsRng);
    let hash = argon2
        .hash_password(&peppered, &salt)
        .expect("hash password")
        .to_string();
    println!("{hash}");
}
