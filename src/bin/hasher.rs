use std::io;

use epochalquant::security::crypto::hash_password_secure;

fn main() {
    println!("Enter password: ");
    let mut password = String::new();
    io::stdin()
        .read_line(&mut password)
        .expect("Failed to read password");
    let password = password.trim();
    let password_hash = hash_password_secure(password).expect("PASSWORD_PEPPER must be configured");
    println!("{password_hash}");
}
