use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct User {
    pub id: Uuid,
    pub username: String,
    pub password_hash: String, // Argon2id PHC string with embedded salt
    pub email: Option<String>,
    pub tier: i32, // 0: Free, 1: Basic, 2: Pro, 3: Advanced, 4: VIP, 5: Enterprise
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
            1 => TierLimits::basic(),
            2 => TierLimits::pro(),
            3 => TierLimits::advanced(),
            4 => TierLimits::vip(),
            5 => TierLimits::fund(),
            6 => TierLimits::enterprise(),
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
            amount_tradeable: rust_decimal::Decimal::from(10000),
            max_active_bots: 3,
            max_active_bots_full: 2,
            max_online_backtests: 10,
        }
    }

    pub fn basic() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(25000),
            max_active_bots: 6,
            max_active_bots_full: 3,
            max_online_backtests: 25,
        }
    }

    pub fn pro() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(100000),
            max_active_bots: 15,
            max_active_bots_full: 8,
            max_online_backtests: 100,
        }
    }

    pub fn advanced() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(250000),
            max_active_bots: 40,
            max_active_bots_full: 20,
            max_online_backtests: 250,
        }
    }

    pub fn vip() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(750000),
            max_active_bots: 75,
            max_active_bots_full: 35,
            max_online_backtests: 1000,
        }
    }

    pub fn fund() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(2000000),
            max_active_bots: 150,
            max_active_bots_full: 75,
            max_online_backtests: 5000,
        }
    }

    pub fn enterprise() -> Self {
        Self {
            amount_tradeable: rust_decimal::Decimal::from(9999999),
            max_active_bots: 999999,
            max_active_bots_full: 999999,
            max_online_backtests: 999999,
        }
    }
}
