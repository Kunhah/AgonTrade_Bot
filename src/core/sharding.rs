use uuid::Uuid;

pub const DEFAULT_ROUTING_VERSION: u16 = 1;
pub const DEFAULT_SHARD_COUNT: u16 = 1;

/// Deterministic shard key from UUID using FNV-1a 64-bit hash.
/// Stable across process restarts and Rust versions.
pub fn shard_id_for_uuid(id: Uuid, shard_count: u16) -> u16 {
    let shard_count = shard_count.max(1);
    let hash = fnv1a64(id.as_bytes());
    (hash % shard_count as u64) as u16
}

pub fn shard_id_for_user_id(user_id: Uuid, shard_count: u16) -> u16 {
    shard_id_for_uuid(user_id, shard_count)
}

pub fn shard_id_for_org_id(org_id: Uuid, shard_count: u16) -> u16 {
    shard_id_for_uuid(org_id, shard_count)
}

/// Fully-qualified shard key value for storage/auditing.
/// Format: `<routing_version>:<shard_id>`.
pub fn shard_key_string(id: Uuid, shard_count: u16, routing_version: u16) -> String {
    let sid = shard_id_for_uuid(id, shard_count);
    format!("{}:{}", routing_version, sid)
}

fn fnv1a64(bytes: &[u8]) -> u64 {
    const OFFSET_BASIS: u64 = 0xcbf29ce484222325;
    const PRIME: u64 = 0x00000100000001b3;

    let mut hash = OFFSET_BASIS;
    for b in bytes {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stable_shard_id_for_known_uuid() {
        // Pins the FNV-1a 64-bit output for a known UUID so any change to the
        // hashing algorithm shows up here instead of silently re-shuffling
        // every row in production.
        let id = Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap();
        assert_eq!(shard_id_for_uuid(id, 32), 5);
    }

    #[test]
    fn shard_id_is_bounded() {
        let id = Uuid::parse_str("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee").unwrap();
        let sid = shard_id_for_uuid(id, 64);
        assert!(sid < 64);
    }

    #[test]
    fn shard_count_zero_defaults_to_one() {
        let id = Uuid::nil();
        assert_eq!(shard_id_for_uuid(id, 0), 0);
    }
}
