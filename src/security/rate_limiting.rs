// Tower_governor removed due to axum version conflict
// We use database-backed tier rate limiting in auth.rs instead

use axum::{
    extract::{ConnectInfo, Request},
    http::StatusCode,
    middleware::{self, Next},
    response::Json,
};
use std::{
    net::SocketAddr,
    sync::Arc,
    time::Duration,
    collections::HashMap,
};
use serde_json::json;
use tokio::sync::RwLock;

/// Rate limiter configuration for different endpoints
#[derive(Clone)]
pub struct RateLimitConfig {
    pub requests_per_minute: u32,
    pub burst_size: u32,
}

impl Default for RateLimitConfig {
    fn default() -> Self {
        Self {
            requests_per_minute: 60,
            burst_size: 10,
        }
    }
}

/// Rate limit configurations for different endpoint types
pub struct RateLimitConfigs {
    pub auth: RateLimitConfig,
    pub trading: RateLimitConfig,
    pub api_general: RateLimitConfig,
    pub admin: RateLimitConfig,
}

impl Default for RateLimitConfigs {
    fn default() -> Self {
        Self {
            // Stricter limits for auth endpoints (prevent brute force)
            auth: RateLimitConfig {
                requests_per_minute: 5,
                burst_size: 2,
            },
            // Moderate limits for trading endpoints
            trading: RateLimitConfig {
                requests_per_minute: 30,
                burst_size: 5,
            },
            // General API endpoints
            api_general: RateLimitConfig {
                requests_per_minute: 60,
                burst_size: 10,
            },
            // Admin endpoints (very restrictive)
            admin: RateLimitConfig {
                requests_per_minute: 10,
                burst_size: 2,
            },
        }
    }
}

/// Custom rate limiter for user-specific limits
#[derive(Clone)]
pub struct UserRateLimiter {
    limits: Arc<RwLock<HashMap<String, UserLimitState>>>,
}

#[derive(Clone)]
struct UserLimitState {
    requests: u32,
    last_reset: std::time::Instant,
    tier_multiplier: f32,
}

impl UserRateLimiter {
    pub fn new() -> Self {
        Self {
            limits: Arc::new(RwLock::new(HashMap::new())),
        }
    }

    /// Check if user can make a request based on their tier
    pub async fn check_user_limit(
        &self, 
        user_id: &str, 
        tier: i32, 
        base_limit: u32
    ) -> bool {
        let mut limits = self.limits.write().await;
        let now = std::time::Instant::now();
        
        // Calculate tier-based multiplier (canonical scheme: Fund=5, Enterprise=6)
        let tier_multiplier = match tier {
            0 => 1.0,     // Free tier
            1 => 3.0,     // Basic tier
            2 => 10.0,    // Pro tier
            3 => 25.0,    // Advanced tier
            4 => 50.0,    // VIP tier
            5 => 500.0,   // Fund tier
            6 => 999.0,   // Enterprise tier (virtually unlimited)
            _ => 1.0,
        };
        
        let effective_limit = (base_limit as f32 * tier_multiplier) as u32;
        
        match limits.get_mut(user_id) {
            Some(state) => {
                // Reset counter if a minute has passed
                if now.duration_since(state.last_reset) > Duration::from_secs(60) {
                    state.requests = 0;
                    state.last_reset = now;
                }
                
                if state.requests >= effective_limit {
                    false
                } else {
                    state.requests += 1;
                    true
                }
            }
            None => {
                // First request for this user
                limits.insert(user_id.to_string(), UserLimitState {
                    requests: 1,
                    last_reset: now,
                    tier_multiplier,
                });
                true
            }
        }
    }
    
    /// Clean up old entries to prevent memory leaks
    pub async fn cleanup_old_entries(&self) {
        let mut limits = self.limits.write().await;
        let now = std::time::Instant::now();
        
        limits.retain(|_, state| {
            now.duration_since(state.last_reset) < Duration::from_secs(300) // Keep for 5 minutes
        });
    }
}

/// Middleware for custom error responses on rate limit
pub async fn rate_limit_error_handler() -> Json<serde_json::Value> {
    Json(json!({
        "error": "Rate limit exceeded",
        "message": "Too many requests. Please try again later.",
        "retry_after": 60
    }))
}

/// Helper to extract real IP from headers (for proxy setups)
pub fn extract_real_ip<B>(request: &Request<B>) -> Option<SocketAddr> {
    // Check X-Forwarded-For header first (for reverse proxies)
    if let Some(forwarded) = request.headers().get("x-forwarded-for") {
        if let Ok(forwarded_str) = forwarded.to_str() {
            if let Some(ip_str) = forwarded_str.split(',').next() {
                if let Ok(ip) = ip_str.trim().parse::<std::net::IpAddr>() {
                    return Some(SocketAddr::from((ip, 0)));
                }
            }
        }
    }
    
    // Check X-Real-IP header
    if let Some(real_ip) = request.headers().get("x-real-ip") {
        if let Ok(ip_str) = real_ip.to_str() {
            if let Ok(ip) = ip_str.parse::<std::net::IpAddr>() {
                return Some(SocketAddr::from((ip, 0)));
            }
        }
    }
    
    // Fall back to connection info
    request.extensions().get::<ConnectInfo<SocketAddr>>()
        .map(|connect_info| connect_info.0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::time::{sleep, Duration};

    #[tokio::test]
    async fn test_user_rate_limiter() {
        let limiter = UserRateLimiter::new();
        let user_id = "test_user";
        let base_limit = 5;
        let tier = 0; // Free tier
        
        // Should allow first few requests
        for _ in 0..base_limit {
            assert!(limiter.check_user_limit(user_id, tier, base_limit).await);
        }
        
        // Should deny next request
        assert!(!limiter.check_user_limit(user_id, tier, base_limit).await);
    }

    #[tokio::test]
    async fn test_tier_multiplier() {
        let limiter = UserRateLimiter::new();
        let user_id = "vip_user";
        let base_limit = 5;
        let tier = 4; // VIP tier (50x multiplier)
        
        // Should allow way more requests for VIP
        for _ in 0..(base_limit * 50) {
            assert!(limiter.check_user_limit(user_id, tier, base_limit).await);
        }
        
        // Should deny next request
        assert!(!limiter.check_user_limit(user_id, tier, base_limit).await);
    }
}