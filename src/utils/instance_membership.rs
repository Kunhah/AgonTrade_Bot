use anyhow::Result;
use redis::AsyncCommands;
use std::sync::Arc;
use std::time::Duration;
use tracing::warn;
use uuid::Uuid;

use crate::database::ValkeyClient;

const LIVE_INSTANCES_KEY: &str = "instances:live";
const DEFAULT_HEARTBEAT_SECS: u64 = 3;
const DEFAULT_STALE_AFTER_MS: i64 = 10_000;
const LEASE_KEY_PREFIX: &str = "bot:exec-lease:";

/// Acquire the lease if it is free or already held by us, and (re)set its TTL.
/// Atomic compare-and-set so two instances racing for a just-expired lease
/// can't both win. Returns 1 if we now hold it, 0 if another instance does.
const ACQUIRE_LEASE_LUA: &str = r#"
local holder = redis.call('GET', KEYS[1])
if holder == false or holder == ARGV[1] then
  redis.call('SET', KEYS[1], ARGV[1], 'EX', ARGV[2])
  return 1
end
return 0
"#;

/// Release the lease only if we still hold it — never stomp another instance
/// that legitimately took over after our TTL lapsed.
const RELEASE_LEASE_LUA: &str = r#"
if redis.call('GET', KEYS[1]) == ARGV[1] then
  return redis.call('DEL', KEYS[1])
end
return 0
"#;

#[derive(Clone)]
pub struct InstanceMembership {
    valkey: Arc<ValkeyClient>,
    instance_id: String,
    heartbeat_interval: Duration,
    stale_after_ms: i64,
}

impl InstanceMembership {
    pub fn new(valkey: Arc<ValkeyClient>, instance_id: String) -> Self {
        Self {
            valkey,
            instance_id,
            heartbeat_interval: Duration::from_secs(DEFAULT_HEARTBEAT_SECS),
            stale_after_ms: DEFAULT_STALE_AFTER_MS,
        }
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub async fn heartbeat(&self) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let _: i32 = conn
            .zadd(LIVE_INSTANCES_KEY, &self.instance_id, now_ms)
            .await?;
        let cutoff = now_ms - self.stale_after_ms;
        let _: i32 = redis::cmd("ZREMRANGEBYSCORE")
            .arg(LIVE_INSTANCES_KEY)
            .arg("-inf")
            .arg(format!("({}", cutoff))
            .query_async(&mut *conn)
            .await
            .unwrap_or(0);
        Ok(())
    }

    pub async fn deregister(&self) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: i32 = conn
            .zrem(LIVE_INSTANCES_KEY, &self.instance_id)
            .await
            .unwrap_or(0);
        Ok(())
    }

    pub async fn live_instances(&self) -> Result<Vec<String>> {
        let mut conn = self.valkey.get_conn().await?;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let cutoff = now_ms - self.stale_after_ms;
        let members: Vec<String> = redis::cmd("ZRANGEBYSCORE")
            .arg(LIVE_INSTANCES_KEY)
            .arg(cutoff)
            .arg("+inf")
            .query_async(&mut *conn)
            .await?;
        Ok(members)
    }

    fn lease_key(bot_id: &Uuid) -> String {
        format!("{LEASE_KEY_PREFIX}{bot_id}")
    }

    /// Try to acquire or renew this instance's exclusive execution lease for
    /// `bot_id`, with a fresh `ttl_secs` TTL. Returns `Ok(true)` if we hold the
    /// lease (and may place orders for the bot), `Ok(false)` if another live
    /// instance currently holds it.
    ///
    /// HRW ownership (`owns_bot` / `reconcile`) decides which instance *runs* a
    /// bot, but membership changes open a window — up to one reconcile interval
    /// — where two instances can both have the bot in their in-memory
    /// `active_bots`. This lease is the hard, atomic guarantee that only one of
    /// them actually executes trades during that window.
    pub async fn acquire_execution_lease(&self, bot_id: &Uuid, ttl_secs: u64) -> Result<bool> {
        let mut conn = self.valkey.get_conn().await?;
        let held: i64 = redis::cmd("EVAL")
            .arg(ACQUIRE_LEASE_LUA)
            .arg(1)
            .arg(Self::lease_key(bot_id))
            .arg(&self.instance_id)
            .arg(ttl_secs)
            .query_async(&mut *conn)
            .await?;
        Ok(held == 1)
    }

    /// Release our execution lease for `bot_id` (no-op if we no longer hold it).
    /// Called when this instance drops a bot during reconcile so the new owner
    /// can take over immediately instead of waiting for the TTL to lapse.
    pub async fn release_execution_lease(&self, bot_id: &Uuid) -> Result<()> {
        let mut conn = self.valkey.get_conn().await?;
        let _: i64 = redis::cmd("EVAL")
            .arg(RELEASE_LEASE_LUA)
            .arg(1)
            .arg(Self::lease_key(bot_id))
            .arg(&self.instance_id)
            .query_async(&mut *conn)
            .await?;
        Ok(())
    }

    pub fn start_heartbeat_task(&self) {
        let me = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(me.heartbeat_interval);
            loop {
                interval.tick().await;
                if let Err(err) = me.heartbeat().await {
                    warn!("instance heartbeat failed: {err:?}");
                }
            }
        });
    }
}

/// Returns true if `instance_id` is the rendezvous-hash winner for `bot_id`
/// among `live`. Stable across instances at a given moment because it uses a
/// fixed-seed FNV-1a 64-bit hash over the bot+instance bytes.
pub fn owns_bot(bot_id: &Uuid, instance_id: &str, live: &[String]) -> bool {
    match hrw_owner(bot_id, live) {
        Some(owner) => owner == instance_id,
        None => false,
    }
}

pub fn hrw_owner<'a>(bot_id: &Uuid, live: &'a [String]) -> Option<&'a str> {
    if live.is_empty() {
        return None;
    }
    let bot_bytes = bot_id.as_bytes();
    let mut best: Option<(&str, u64)> = None;
    for inst in live {
        let score = hrw_score(bot_bytes, inst.as_bytes());
        match best {
            Some((_, s)) if s >= score => {}
            _ => best = Some((inst.as_str(), score)),
        }
    }
    best.map(|(name, _)| name)
}

fn hrw_score(bot: &[u8], inst: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bot {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h ^= b'|' as u64;
    h = h.wrapping_mul(0x100000001b3);
    for &b in inst {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    // splitmix64 finalizer: FNV-1a's avalanche is poor for short tail
    // differences (e.g. one-byte instance names) and would cluster ownership.
    h = (h ^ (h >> 30)).wrapping_mul(0xBF58476D1CE4E5B9);
    h = (h ^ (h >> 27)).wrapping_mul(0x94D049BB133111EB);
    h ^ (h >> 31)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_live_owns_nothing() {
        let bot = Uuid::new_v4();
        assert!(!owns_bot(&bot, "a", &[]));
    }

    #[test]
    fn single_instance_owns_everything() {
        let bot = Uuid::new_v4();
        let live = vec!["only".to_string()];
        assert!(owns_bot(&bot, "only", &live));
    }

    #[test]
    fn ownership_is_consistent_across_views() {
        let bot = Uuid::parse_str("12345678-1234-1234-1234-123456789012").unwrap();
        let live = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let owner1 = hrw_owner(&bot, &live).unwrap().to_string();
        let mut shuffled = live.clone();
        shuffled.reverse();
        let owner2 = hrw_owner(&bot, &shuffled).unwrap().to_string();
        assert_eq!(owner1, owner2);
    }

    #[test]
    fn ownership_is_balanced() {
        let live: Vec<String> = (0..4).map(|i| format!("inst-{i}")).collect();
        let mut counts = std::collections::HashMap::<String, usize>::new();
        for _ in 0..1000 {
            let bot = Uuid::new_v4();
            let owner = hrw_owner(&bot, &live).unwrap().to_string();
            *counts.entry(owner).or_insert(0) += 1;
        }
        for inst in &live {
            let c = counts.get(inst).copied().unwrap_or(0);
            assert!(c > 150, "instance {inst} got too few bots: {c}");
        }
    }

    #[test]
    fn removing_winner_minimally_reshuffles() {
        let live = vec!["a".to_string(), "b".to_string(), "c".to_string()];
        let smaller: Vec<String> = live
            .iter()
            .filter(|x| x.as_str() != "a")
            .cloned()
            .collect();
        let mut moved = 0;
        let total = 1000;
        for _ in 0..total {
            let bot = Uuid::new_v4();
            let owner = hrw_owner(&bot, &live).unwrap().to_string();
            let new_owner = hrw_owner(&bot, &smaller).unwrap().to_string();
            if owner != new_owner {
                moved += 1;
            }
        }
        // Only bots that were owned by "a" (~1/3) must move. Allow slack for
        // sampling noise — tighten well below the modulo-rebalancing baseline
        // (~2/3 churn) so this test still catches a regression to plain modulo.
        assert!(
            moved < total * 45 / 100,
            "too many bots moved: {moved}/{total}"
        );
    }
}

