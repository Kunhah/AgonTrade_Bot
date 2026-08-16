use std::sync::Arc;

use sqlx::PgPool;
use uuid::Uuid;

use crate::core::sharding::{self, DEFAULT_ROUTING_VERSION, DEFAULT_SHARD_COUNT};
use crate::database::CassandraClient;

/// Router abstraction for future multi-shard deployments.
/// Current default behavior stays single-cluster/single-pool.
#[derive(Clone)]
pub struct TenantRouter {
    routing_version: u16,
    pg_shards: Vec<PgPool>,
    cassandra_shards: Vec<Arc<CassandraClient>>,
    default_pg: PgPool,
    default_cassandra: Arc<CassandraClient>,
}

impl TenantRouter {
    pub fn new(default_pg: PgPool, default_cassandra: Arc<CassandraClient>) -> Self {
        Self {
            routing_version: DEFAULT_ROUTING_VERSION,
            pg_shards: Vec::new(),
            cassandra_shards: Vec::new(),
            default_pg,
            default_cassandra,
        }
    }

    pub fn with_routing_version(mut self, routing_version: u16) -> Self {
        self.routing_version = routing_version.max(1);
        self
    }

    pub fn with_pg_shards(mut self, shards: Vec<PgPool>) -> Self {
        self.pg_shards = shards;
        self
    }

    pub fn with_cassandra_shards(mut self, shards: Vec<Arc<CassandraClient>>) -> Self {
        self.cassandra_shards = shards;
        self
    }

    pub fn routing_version(&self) -> u16 {
        self.routing_version
    }

    pub fn pg_shard_count(&self) -> u16 {
        let n = self.pg_shards.len() as u16;
        if n == 0 { DEFAULT_SHARD_COUNT } else { n }
    }

    pub fn cassandra_shard_count(&self) -> u16 {
        let n = self.cassandra_shards.len() as u16;
        if n == 0 { DEFAULT_SHARD_COUNT } else { n }
    }

    pub fn pg_shard_id_for_user(&self, user_id: Uuid) -> u16 {
        sharding::shard_id_for_user_id(user_id, self.pg_shard_count())
    }

    pub fn cassandra_shard_id_for_user(&self, user_id: Uuid) -> u16 {
        sharding::shard_id_for_user_id(user_id, self.cassandra_shard_count())
    }

    pub fn pg_pool_for_user(&self, user_id: Uuid) -> &PgPool {
        if self.pg_shards.is_empty() {
            return &self.default_pg;
        }
        let idx = self.pg_shard_id_for_user(user_id) as usize;
        &self.pg_shards[idx]
    }

    pub fn cassandra_for_user(&self, user_id: Uuid) -> Arc<CassandraClient> {
        if self.cassandra_shards.is_empty() {
            return self.default_cassandra.clone();
        }
        let idx = self.cassandra_shard_id_for_user(user_id) as usize;
        self.cassandra_shards[idx].clone()
    }

    pub fn shard_key_for_user(&self, user_id: Uuid, pg_domain: bool) -> String {
        let shard_count = if pg_domain {
            self.pg_shard_count()
        } else {
            self.cassandra_shard_count()
        };
        sharding::shard_key_string(user_id, shard_count, self.routing_version)
    }
}
