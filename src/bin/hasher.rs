use sha3::{Digest, Keccak256};
use std::io;

fn main() {
    println!("Enter password: ");
    let mut password = String::new();
    io::stdin().read_line(&mut password).expect("Failed to read password");
    let password = password.trim();
    let password_hash = sha3::Keccak256::digest(password.as_bytes());
    println!("{}", hex::encode(password_hash));
}