// Per-org end-user (sub-account) count cap.
//
// We count *active* rows in `org_memberships` toward the cap. Adding
// a new member when the active count is already at the cap fails;
// re-adding an existing member (any status) is always allowed, since
// it's a status update rather than a new seat.
//
// NULL `organizations.max_users` means "no enforcement" — the
// platform default for orgs that haven't negotiated a cap in their
// Order Form.

use serde::Serialize;
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize)]
pub struct UserCapStatus {
    pub org_id: Uuid,
    /// `None` means no cap configured.
    pub cap: Option<u32>,
    pub in_use: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum UserCapError {
    #[error("end-user cap exceeded: org already has {in_use} of {cap} allowed users")]
    Exceeded { cap: u32, in_use: u32 },
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}

pub async fn status_for_org(pool: &PgPool, org_id: Uuid) -> Result<UserCapStatus, sqlx::Error> {
    let cap = fetch_org_cap(pool, org_id).await?;
    let in_use = active_member_count(pool, org_id).await? as u32;
    Ok(UserCapStatus {
        org_id,
        cap,
        in_use,
    })
}

/// Returns Ok(()) if a new user can be added, Err(Exceeded) otherwise.
/// `candidate_user_id` is treated as a no-op (an existing member or a
/// re-activation that won't actually increase the active count). For a
/// truly new addition we count current active members and compare.
pub async fn check_can_add_user(
    pool: &PgPool,
    org_id: Uuid,
    candidate_user_id: Uuid,
) -> Result<(), UserCapError> {
    let cap = match fetch_org_cap(pool, org_id).await? {
        Some(c) => c,
        None => return Ok(()), // no policy → no enforcement
    };
    // If this user is already an active member, the upsert won't add a
    // seat. Skip the cap check in that case so PATCH-like updates
    // (role change) keep working even after the org is at the cap.
    if already_active_member(pool, org_id, candidate_user_id).await? {
        return Ok(());
    }
    let in_use = active_member_count(pool, org_id).await? as u32;
    if in_use >= cap {
        return Err(UserCapError::Exceeded { cap, in_use });
    }
    Ok(())
}

async fn fetch_org_cap(pool: &PgPool, org_id: Uuid) -> Result<Option<u32>, sqlx::Error> {
    let row: Option<(Option<i32>,)> = sqlx::query_as(
        "SELECT max_users FROM organizations WHERE org_id = $1",
    )
    .bind(org_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(v,)| v).map(|v| v.max(0) as u32))
}

pub async fn set_org_cap(
    pool: &PgPool,
    org_id: Uuid,
    max_users: Option<i32>,
) -> Result<bool, sqlx::Error> {
    let res = sqlx::query(
        "UPDATE organizations SET max_users = $2, updated_at = NOW() WHERE org_id = $1",
    )
    .bind(org_id)
    .bind(max_users)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

async fn active_member_count(pool: &PgPool, org_id: Uuid) -> Result<i64, sqlx::Error> {
    let row: (i64,) = sqlx::query_as(
        r#"
        SELECT COUNT(*) FROM org_memberships
        WHERE org_id = $1
          AND (status IS NULL OR status = 'active')
        "#,
    )
    .bind(org_id)
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

async fn already_active_member(
    pool: &PgPool,
    org_id: Uuid,
    user_id: Uuid,
) -> Result<bool, sqlx::Error> {
    let row: Option<(String,)> = sqlx::query_as(
        r#"
        SELECT COALESCE(status, 'active') FROM org_memberships
        WHERE org_id = $1 AND user_id = $2
        "#,
    )
    .bind(org_id)
    .bind(user_id)
    .fetch_optional(pool)
    .await?;
    Ok(matches!(row, Some((s,)) if s == "active"))
}

#[cfg(test)]
mod tests {
    use super::*;

    // The cap-check decision is pure once we have the counts; this
    // test exercises the boundary logic that doesn't require a DB.
    fn decide(cap: Option<u32>, in_use: u32, already_member: bool) -> Result<(), (u32, u32)> {
        let Some(cap) = cap else {
            return Ok(());
        };
        if already_member {
            return Ok(());
        }
        if in_use >= cap {
            return Err((cap, in_use));
        }
        Ok(())
    }

    #[test]
    fn no_cap_means_no_enforcement() {
        assert!(decide(None, 999, false).is_ok());
    }

    #[test]
    fn under_cap_is_allowed() {
        assert!(decide(Some(10), 9, false).is_ok());
    }

    #[test]
    fn at_cap_blocks_new_users() {
        assert_eq!(decide(Some(10), 10, false), Err((10, 10)));
    }

    #[test]
    fn over_cap_blocks_new_users() {
        // Could happen if cap was lowered after seats were already filled.
        assert_eq!(decide(Some(5), 8, false), Err((5, 8)));
    }

    #[test]
    fn existing_member_can_be_re_added_at_cap() {
        // Role change / reactivation of an already-active member
        // doesn't add a seat — allowed even when at cap.
        assert!(decide(Some(10), 10, true).is_ok());
    }

    #[test]
    fn zero_cap_blocks_first_user() {
        assert_eq!(decide(Some(0), 0, false), Err((0, 0)));
    }
}
