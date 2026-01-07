use sha3::{Digest, Keccak256};

fn main() {
    let passwords = ["admin", "password", "123456", "test", "binance", "trading"];
    let target_hash = "99616bd97893a215f4b212584f68f967228b1b93d6bd0058767245f9f3e61f39";
    
    for pwd in passwords {
        let hash = hex::encode(Keccak256::digest(pwd.as_bytes()));
        println!("{}: {}", pwd, hash);
        if hash == target_hash {
            println!("MATCH FOUND: {}", pwd);
        }
    }
}