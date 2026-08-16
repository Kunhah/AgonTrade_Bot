// Exchange-count cap enforcement.
//
// A "connected exchange" is one distinct `broker` value with at least
// one active credential in the relevant vault table. Repeated
// credentials for the same broker (e.g. main + sub-account on the same
// venue) do not count toward the cap — they're operationally the same
// integration.
//
// Caps come from two sources, in priority order:
//   1. organizations.max_exchanges (org-scoped credentials only,
//      NULL → fall through)
//   2. TierLimits::for_tier(user_tier).max_exchanges (user-scoped, or
//      org-scoped when no override is set)
//
// The Enterprise tier's TierLimits.max_exchanges is set to a sentinel
// 999999 — practically unlimited — so a Business customer with no
// override gets no enforcement until the operator dials one in.

use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

use crate::security::auth::{TierLimits, UserTier};

#[derive(Debug, Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExchangeCapSource {
    /// Cap derives from the user's tier (or the creator's tier for
    /// org credentials when no org override is set).
    Tier,
    /// Cap is an explicit value on `organizations.max_exchanges`.
    OrgOverride,
}

#[derive(Debug, Clone, Serialize)]
pub struct ExchangeCapStatus {
    pub cap: u32,
    pub in_use: u32,
    pub source: ExchangeCapSource,
    pub active_brokers: Vec<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum ExchangeCapError {
    // Field is renamed `cap_source` (not `source`) to dodge thiserror's
    // implicit `#[source]` treatment of a field literally named `source`.
    #[error("exchange cap exceeded: scope already has {in_use} of {cap} allowed exchanges")]
    Exceeded {
        cap: u32,
        in_use: u32,
        cap_source: ExchangeCapSource,
    },
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

/// Cap status for an individual user's personal credential vault.
pub async fn status_for_user(
    pool: &PgPool,
    user_id: Uuid,
    tier: UserTier,
) -> Result<ExchangeCapStatus, sqlx::Error> {
    let limits = TierLimits::for_tier(&tier);
    let brokers = active_brokers_for_user(pool, user_id).await?;
    Ok(ExchangeCapStatus {
        cap: limits.max_exchanges,
        in_use: brokers.len() as u32,
        source: ExchangeCapSource::Tier,
        active_brokers: brokers,
    })
}

/// Cap status for an org's shared credential vault. `fallback_tier` is
/// applied when `organizations.max_exchanges` is NULL.
pub async fn status_for_org(
    pool: &PgPool,
    org_id: Uuid,
    fallback_tier: UserTier,
) -> Result<ExchangeCapStatus, sqlx::Error> {
    let override_cap = fetch_org_override(pool, org_id).await?;
    let brokers = active_brokers_for_org(pool, org_id).await?;
    let (cap, source) = match override_cap {
        Some(value) => (value, ExchangeCapSource::OrgOverride),
        None => (
            TierLimits::for_tier(&fallback_tier).max_exchanges,
            ExchangeCapSource::Tier,
        ),
    };
    Ok(ExchangeCapStatus {
        cap,
        in_use: brokers.len() as u32,
        source,
        active_brokers: brokers,
    })
}

/// Returns Ok(()) if the new broker fits under the cap, or
/// `ExchangeCapError::Exceeded` if it would push usage over the limit.
///
/// Re-adding an already-active broker is always allowed: the user is
/// rotating or labelling another credential for an exchange they're
/// already connected to.
pub async fn check_user_can_add(
    pool: &PgPool,
    user_id: Uuid,
    tier: UserTier,
    broker: &str,
) -> Result<(), ExchangeCapError> {
    let status = status_for_user(pool, user_id, tier).await?;
    enforce(&status, broker)
}

pub async fn check_org_can_add(
    pool: &PgPool,
    org_id: Uuid,
    fallback_tier: UserTier,
    broker: &str,
) -> Result<(), ExchangeCapError> {
    let status = status_for_org(pool, org_id, fallback_tier).await?;
    enforce(&status, broker)
}

fn enforce(status: &ExchangeCapStatus, new_broker: &str) -> Result<(), ExchangeCapError> {
    let already_connected = status
        .active_brokers
        .iter()
        .any(|b| b.eq_ignore_ascii_case(new_broker));
    if already_connected {
        return Ok(());
    }
    if status.in_use >= status.cap {
        return Err(ExchangeCapError::Exceeded {
            cap: status.cap,
            in_use: status.in_use,
            cap_source: status.source,
        });
    }
    Ok(())
}

async fn fetch_org_override(pool: &PgPool, org_id: Uuid) -> Result<Option<u32>, sqlx::Error> {
    let row: Option<(Option<i32>,)> = sqlx::query_as(
        "SELECT max_exchanges FROM organizations WHERE org_id = $1",
    )
    .bind(org_id)
    .fetch_optional(pool)
    .await?;
    Ok(row
        .and_then(|(v,)| v)
        .map(|v| if v < 0 { 0 } else { v as u32 }))
}

pub async fn set_org_override(
    pool: &PgPool,
    org_id: Uuid,
    max_exchanges: Option<i32>,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE organizations SET max_exchanges = $2, updated_at = NOW() WHERE org_id = $1",
    )
    .bind(org_id)
    .bind(max_exchanges)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

async fn active_brokers_for_user(
    pool: &PgPool,
    user_id: Uuid,
) -> Result<Vec<String>, sqlx::Error> {
    let rows: Vec<(String,)> = sqlx::query_as(
        r#"
        SELECT DISTINCT broker
        FROM credential_vault
        WHERE user_id = $1 AND is_active = TRUE
        ORDER BY broker
        "#,
    )
    .bind(user_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(b,)| b).collect())
}

async fn active_brokers_for_org(
    pool: &PgPool,
    org_id: Uuid,
) -> Result<Vec<String>, sqlx::Error> {
    let rows: Vec<(String,)> = sqlx::query_as(
        r#"
        SELECT DISTINCT broker
        FROM org_credential_vault
        WHERE org_id = $1 AND is_active = TRUE
        ORDER BY broker
        "#,
    )
    .bind(org_id)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(|(b,)| b).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn status(cap: u32, brokers: &[&str], source: ExchangeCapSource) -> ExchangeCapStatus {
        ExchangeCapStatus {
            cap,
            in_use: brokers.len() as u32,
            source,
            active_brokers: brokers.iter().map(|s| s.to_string()).collect(),
        }
    }

    #[test]
    fn re_adding_existing_broker_is_always_allowed() {
        let s = status(2, &["Binance Spot", "Coinbase"], ExchangeCapSource::Tier);
        assert!(enforce(&s, "Binance Spot").is_ok());
        assert!(enforce(&s, "binance spot").is_ok(), "case-insensitive match");
    }

    #[test]
    fn new_broker_under_cap_is_allowed() {
        let s = status(3, &["Binance Spot", "Coinbase"], ExchangeCapSource::Tier);
        assert!(enforce(&s, "Kraken").is_ok());
    }

    #[test]
    fn new_broker_at_cap_is_blocked() {
        let s = status(2, &["Binance Spot", "Coinbase"], ExchangeCapSource::Tier);
        let err = enforce(&s, "Kraken").unwrap_err();
        match err {
            ExchangeCapError::Exceeded { cap, in_use, .. } => {
                assert_eq!(cap, 2);
                assert_eq!(in_use, 2);
            }
            _ => panic!("expected Exceeded"),
        }
    }

    #[test]
    fn zero_cap_blocks_first_add() {
        let s = status(0, &[], ExchangeCapSource::OrgOverride);
        let err = enforce(&s, "Binance Spot").unwrap_err();
        match err {
            ExchangeCapError::Exceeded { cap, in_use, .. } => {
                assert_eq!(cap, 0);
                assert_eq!(in_use, 0);
            }
            _ => panic!("expected Exceeded"),
        }
    }

    #[test]
    fn enterprise_tier_has_huge_default() {
        let limits = TierLimits::for_tier(&UserTier::Enterprise);
        assert!(limits.max_exchanges >= 100_000);
    }

    #[test]
    fn tier_caps_are_monotone_with_tier() {
        let tiers = [
            UserTier::Free,
            UserTier::Basic,
            UserTier::Pro,
            UserTier::Advanced,
            UserTier::VIP,
            UserTier::Fund,
            UserTier::Enterprise,
        ];
        let caps: Vec<u32> = tiers
            .iter()
            .map(|t| TierLimits::for_tier(t).max_exchanges)
            .collect();
        for win in caps.windows(2) {
            assert!(
                win[0] <= win[1],
                "tier caps must grow monotonically: {:?}",
                caps
            );
        }
    }
}
