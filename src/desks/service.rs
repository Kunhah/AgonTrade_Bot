// Repository + service for trading desks.

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{FromRow, PgPool};
use uuid::Uuid;

use crate::desks::validation::{validate_description, validate_name, ValidationError};

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct Desk {
    pub desk_id: Uuid,
    pub org_id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub is_active: bool,
    pub created_by: Option<Uuid>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct NewDesk {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct DeskPatch {
    pub name: Option<String>,
    pub description: Option<Option<String>>,
    pub is_active: Option<bool>,
}

#[derive(Debug, Clone, Serialize, FromRow)]
pub struct BotDeskAssignment {
    pub bot_id: Uuid,
    pub desk_id: Uuid,
    pub org_id: Uuid,
    pub assigned_by: Option<Uuid>,
    pub assigned_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct DeskService {
    pool: PgPool,
}

impl DeskService {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    pub async fn create(
        &self,
        org_id: Uuid,
        request: NewDesk,
        created_by: Option<Uuid>,
    ) -> Result<Desk> {
        validate_name(&request.name)?;
        if let Some(desc) = request.description.as_deref() {
            validate_description(desc)?;
        }
        let row = sqlx::query_as::<_, Desk>(
            r#"
            INSERT INTO desks (org_id, name, description, created_by)
            VALUES ($1, $2, $3, $4)
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(request.name.trim())
        .bind(request.description.as_deref().map(str::trim))
        .bind(created_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list(&self, org_id: Uuid, include_inactive: bool) -> Result<Vec<Desk>> {
        let rows = if include_inactive {
            sqlx::query_as::<_, Desk>(
                "SELECT * FROM desks WHERE org_id = $1 ORDER BY is_active DESC, name ASC",
            )
            .bind(org_id)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, Desk>(
                "SELECT * FROM desks WHERE org_id = $1 AND is_active = TRUE ORDER BY name ASC",
            )
            .bind(org_id)
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows)
    }

    pub async fn get(&self, org_id: Uuid, desk_id: Uuid) -> Result<Option<Desk>> {
        let row = sqlx::query_as::<_, Desk>(
            "SELECT * FROM desks WHERE org_id = $1 AND desk_id = $2",
        )
        .bind(org_id)
        .bind(desk_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn update(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
        patch: DeskPatch,
    ) -> Result<Option<Desk>> {
        if let Some(name) = patch.name.as_deref() {
            validate_name(name)?;
        }
        if let Some(Some(desc)) = patch.description.as_ref() {
            validate_description(desc)?;
        }

        let row = sqlx::query_as::<_, Desk>(
            r#"
            UPDATE desks SET
                name        = CASE WHEN $3  THEN $4  ELSE name        END,
                description = CASE WHEN $5  THEN $6  ELSE description END,
                is_active   = CASE WHEN $7  THEN $8  ELSE is_active   END,
                updated_at  = NOW()
            WHERE org_id = $1 AND desk_id = $2
            RETURNING *
            "#,
        )
        .bind(org_id)
        .bind(desk_id)
        .bind(patch.name.is_some())
        .bind(patch.name.as_deref().map(str::trim))
        .bind(patch.description.is_some())
        .bind(patch.description.clone().flatten())
        .bind(patch.is_active.is_some())
        .bind(patch.is_active)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Hard delete. Cascade also drops bot_desk_assignments rows.
    /// Most callers should prefer `update(is_active=false)` for a
    /// soft-delete that preserves history; the hard delete is exposed
    /// for completeness and admin tools.
    pub async fn delete(&self, org_id: Uuid, desk_id: Uuid) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM desks WHERE org_id = $1 AND desk_id = $2",
        )
        .bind(org_id)
        .bind(desk_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn assign_bot(
        &self,
        org_id: Uuid,
        desk_id: Uuid,
        bot_id: Uuid,
        assigned_by: Option<Uuid>,
    ) -> Result<BotDeskAssignment> {
        // Guard: the desk must exist *and* belong to the org we're
        // attaching the bot to. Otherwise a caller could attach their
        // org's bot to another org's desk.
        let exists: Option<(bool,)> = sqlx::query_as(
            "SELECT is_active FROM desks WHERE org_id = $1 AND desk_id = $2",
        )
        .bind(org_id)
        .bind(desk_id)
        .fetch_optional(&self.pool)
        .await?;
        let active = exists.map(|(a,)| a).ok_or_else(|| {
            anyhow::anyhow!("desk does not exist in this org")
        })?;
        if !active {
            return Err(anyhow::anyhow!("cannot assign bot to an inactive desk"));
        }

        let row = sqlx::query_as::<_, BotDeskAssignment>(
            r#"
            INSERT INTO bot_desk_assignments (bot_id, desk_id, org_id, assigned_by)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (bot_id) DO UPDATE SET
                desk_id = EXCLUDED.desk_id,
                org_id = EXCLUDED.org_id,
                assigned_by = EXCLUDED.assigned_by,
                assigned_at = NOW()
            RETURNING *
            "#,
        )
        .bind(bot_id)
        .bind(desk_id)
        .bind(org_id)
        .bind(assigned_by)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn unassign_bot(&self, org_id: Uuid, bot_id: Uuid) -> Result<bool> {
        let res = sqlx::query(
            "DELETE FROM bot_desk_assignments WHERE org_id = $1 AND bot_id = $2",
        )
        .bind(org_id)
        .bind(bot_id)
        .execute(&self.pool)
        .await?;
        Ok(res.rows_affected() > 0)
    }

    pub async fn list_bots(&self, org_id: Uuid, desk_id: Uuid) -> Result<Vec<BotDeskAssignment>> {
        let rows = sqlx::query_as::<_, BotDeskAssignment>(
            r#"
            SELECT * FROM bot_desk_assignments
            WHERE org_id = $1 AND desk_id = $2
            ORDER BY assigned_at DESC
            "#,
        )
        .bind(org_id)
        .bind(desk_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }
}

/// Standalone lookup used by the risk service. Returns the active
/// desk_id assigned to a bot within the given org, or None if the bot
/// is unassigned, the desk is inactive, or there's no matching row.
///
/// Defensive: if the assignment exists but points at a soft-deleted
/// desk, we return None so the inactive desk's stale limits aren't
/// applied to live trades.
pub async fn lookup_active_desk_for_bot(
    pool: &PgPool,
    org_id: Uuid,
    bot_id: Uuid,
) -> Result<Option<Uuid>, sqlx::Error> {
    let row: Option<(Uuid,)> = sqlx::query_as(
        r#"
        SELECT a.desk_id
        FROM bot_desk_assignments a
        JOIN desks d ON d.desk_id = a.desk_id
        WHERE a.org_id = $1
          AND a.bot_id = $2
          AND d.is_active = TRUE
        "#,
    )
    .bind(org_id)
    .bind(bot_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(|(id,)| id))
}
