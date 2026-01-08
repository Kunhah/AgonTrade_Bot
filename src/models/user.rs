use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;
use rust_decimal::Decimal;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: Uuid,
    pub username: String,
    pub password_hash: String, // Keccak256 hash
    pub email: Option<String>,
    pub tier: i32, // 0: Free, 1: Pro, 2: Advanced, 3: VIP
    pub is_active: bool,
    pub max_active_bots: i32,
    pub max_active_bots_full: i32,
    pub amount_tradeable: rust_decimal::Decimal,
    pub amount_traded: rust_decimal::Decimal,
    pub max_online_backtests: i32,
    pub amount_online_backtests: i32,
    pub reset_timestamp: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Deserialize)]
pub struct CreateUser {
    pub username: String,
    pub password: String,
    pub email: Option<String>,
    pub tier: Option<i32>,
}

#[derive(Debug, Deserialize)]
pub struct LoginRequest {
    pub username: String,
    pub password: String,
}

impl User {
    pub fn get_tier_limits(&self) -> TierLimits {
        match self.tier {
            0 => TierLimits::free(),
            1 => TierLimits::pro(),
            2 => TierLimits::advanced(),
            3 => TierLimits::vip(),
            _ => TierLimits::free(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct TierLimits {
    pub amount_tradeable: rust_decimal::Decimal,
    pub max_active_bots: i32,
    pub max_active_bots_full: i32,
    pub max_online_backtests: i32,
}

impl TierLimits {
    pub fn free() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(2000),
            max_active_bots: 1,
            max_active_bots_full: 0,
            max_online_backtests: 0,
        }
    }
    
    pub fn pro() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(10000),
            max_active_bots: 5,
            max_active_bots_full: 1,
            max_online_backtests: 1,
        }
    }
    
    pub fn advanced() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(75000),
            max_active_bots: 12,
            max_active_bots_full: 4,
            max_online_backtests: 3,
        }
    }
    
    pub fn vip() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(300000),
            max_active_bots: 25,
            max_active_bots_full: 10,
            max_online_backtests: 5,
        }
    }
}
