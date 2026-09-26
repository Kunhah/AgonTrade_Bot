//! Strategy entities — the research-platform spine.
//!
//! A strategy here is NOT a bot: it's a research object (name, economic
//! rationale, config, category) that moves through the enforced lifecycle
//! research → validated → paper → live → deprecated (see
//! `crate::strategy_lifecycle`). This module owns:
//!
//!   * CRUD for `strategies` (no hard delete — deprecation only),
//!   * the transition endpoint that enforces the state machine and checks
//!     walk-forward evidence against the strategy's CURRENT config hash,
//!   * the append-only `strategy_status_events` audit trail,
//!   * the immutable `validation_runs` research log (also written by the
//!     walk-forward endpoint).
//!
//! Design rule carried through every handler: the platform explains WHY it
//! refuses something. Rejections are complete sentences a user can act on.

use axum::{
    extract::{Extension, Path, Query, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::{DateTime, TimeZone, Utc};
use scylla::{statement::Consistency, value::CqlTimestamp, DeserializeRow};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    api::backtest::{err_response, truncate_for_user},
    api::AppState,
    database::cassandra::CassandraClient,
    security::auth::UserInfo,
    strategy_lifecycle::{
        transition_requirement, Evidence, StrategyCategory, StrategyStatus,
        PASSING_WALK_FORWARD_VERDICT,
    },
};

/// Crate version stamped onto strategies and validation runs so every stored
/// artifact records which engine produced it — reproducibility metadata.
pub const ENGINE_VERSION: &str = env!("CARGO_PKG_VERSION");

/// SHA-256 over the canonical JSON encoding of a config. serde_json's default
/// `Map` is a BTreeMap, so object keys serialize in sorted order and the hash
/// is stable regardless of the order the client sent fields in.
pub fn canonical_config_hash(config: &Value) -> String {
    let canonical = serde_json::to_string(config).unwrap_or_default();
    format!("{:x}", Sha256::digest(canonical.as_bytes()))
}

// ─────────────────────────── validation runs ───────────────────────────

/// Everything needed to persist one immutable validation-run artifact.
pub struct NewValidationRun<'a> {
    pub user_id: Uuid,
    /// 'strategy' | 'bot'
    pub subject_kind: &'a str,
    pub subject_id: Uuid,
    /// 'walk_forward' | 'backtest' | 'monte_carlo'
    pub kind: &'a str,
    pub symbol: &'a str,
    pub timeframe: &'a str,
    pub config_hash: &'a str,
    pub data_start_ms: i64,
    pub data_end_ms: i64,
    pub verdict: &'a str,
    /// Full response JSON, stored verbatim. Immutable once written.
    pub report: &'a str,
}

#[derive(scylla::SerializeRow)]
struct InsertValidationRunParams<'a> {
    user_id: Uuid,
    subject_kind: &'a str,
    subject_id: Uuid,
    created_at: CqlTimestamp,
    run_id: Uuid,
    kind: &'a str,
    symbol: &'a str,
    timeframe: &'a str,
    config_hash: &'a str,
    engine_version: &'a str,
    data_start_ms: i64,
    data_end_ms: i64,
    verdict: &'a str,
    report: &'a str,
}

/// Persist a validation run and return its id. Shared by this module and the
/// walk-forward endpoint.
pub async fn record_validation_run(
    cassandra: &CassandraClient,
    run: NewValidationRun<'_>,
) -> anyhow::Result<Uuid> {
    let run_id = Uuid::new_v4();
    let params = InsertValidationRunParams {
        user_id: run.user_id,
        subject_kind: run.subject_kind,
        subject_id: run.subject_id,
        created_at: CqlTimestamp(Utc::now().timestamp_millis()),
        run_id,
        kind: run.kind,
        symbol: run.symbol,
        timeframe: run.timeframe,
        config_hash: run.config_hash,
        engine_version: ENGINE_VERSION,
        data_start_ms: run.data_start_ms,
        data_end_ms: run.data_end_ms,
        verdict: run.verdict,
        report: run.report,
    };
    cassandra
        .execute_void(
            "INSERT INTO validation_runs (user_id, subject_kind, subject_id, created_at, run_id, kind, symbol, timeframe, config_hash, engine_version, data_start_ms, data_end_ms, verdict, report) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params,
            Consistency::One,
        )
        .await?;
    Ok(run_id)
}

#[derive(Debug, DeserializeRow)]
struct ValidationRunRow {
    created_at: CqlTimestamp,
    run_id: Uuid,
    kind: String,
    symbol: String,
    timeframe: String,
    config_hash: String,
    engine_version: String,
    data_start_ms: i64,
    data_end_ms: i64,
    verdict: String,
    report: String,
}

#[derive(Debug, Serialize)]
pub struct ValidationRunDto {
    pub run_id: Uuid,
    pub kind: String,
    pub symbol: String,
    pub timeframe: String,
    pub config_hash: String,
    pub engine_version: String,
    pub data_start_ms: i64,
    pub data_end_ms: i64,
    pub verdict: String,
    pub created_at: DateTime<Utc>,
    /// The full stored report, parsed back to JSON for the client.
    pub report: Value,
}

impl From<ValidationRunRow> for ValidationRunDto {
    fn from(r: ValidationRunRow) -> Self {
        Self {
            run_id: r.run_id,
            kind: r.kind,
            symbol: r.symbol,
            timeframe: r.timeframe,
            config_hash: r.config_hash,
            engine_version: r.engine_version,
            data_start_ms: r.data_start_ms,
            data_end_ms: r.data_end_ms,
            verdict: r.verdict,
            created_at: ts_to_datetime(r.created_at),
            report: serde_json::from_str(&r.report).unwrap_or(Value::Null),
        }
    }
}

const SELECT_VALIDATION_RUNS: &str = "SELECT created_at, run_id, kind, symbol, timeframe, config_hash, engine_version, data_start_ms, data_end_ms, verdict, report FROM validation_runs WHERE user_id = ? AND subject_kind = ? AND subject_id = ?";

/// List a subject's validation runs, newest first (table clustering order).
pub async fn list_validation_runs(
    cassandra: &CassandraClient,
    user_id: Uuid,
    subject_kind: &str,
    subject_id: Uuid,
) -> anyhow::Result<Vec<ValidationRunDto>> {
    let rows: Vec<ValidationRunRow> = cassandra
        .execute_typed(
            SELECT_VALIDATION_RUNS,
            (user_id, subject_kind, subject_id),
            Consistency::One,
        )
        .await?;
    Ok(rows.into_iter().map(Into::into).collect())
}

// ─────────────────────────── strategy entity ───────────────────────────

#[derive(Debug, DeserializeRow)]
struct StrategyRow {
    strategy_id: Uuid,
    name: String,
    description: Option<String>,
    category: String,
    status: String,
    config: String,
    config_hash: String,
    engine_version: String,
    created_at: CqlTimestamp,
    updated_at: CqlTimestamp,
}

const SELECT_STRATEGY_COLS: &str = "SELECT strategy_id, name, description, category, status, config, config_hash, engine_version, created_at, updated_at FROM strategies";

#[derive(Debug, Serialize)]
pub struct StrategyDto {
    pub id: Uuid,
    pub name: String,
    pub description: Option<String>,
    pub category: String,
    pub status: String,
    pub config: Value,
    pub config_hash: String,
    pub engine_version: String,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl From<StrategyRow> for StrategyDto {
    fn from(r: StrategyRow) -> Self {
        Self {
            id: r.strategy_id,
            name: r.name,
            description: r.description,
            category: r.category,
            status: r.status,
            config: serde_json::from_str(&r.config).unwrap_or(Value::Null),
            config_hash: r.config_hash,
            engine_version: r.engine_version,
            created_at: ts_to_datetime(r.created_at),
            updated_at: ts_to_datetime(r.updated_at),
        }
    }
}

fn ts_to_datetime(ts: CqlTimestamp) -> DateTime<Utc> {
    Utc.timestamp_millis_opt(ts.0).single().unwrap_or_default()
}

/// All of one user's strategies as DTOs, newest first. Used by the caller's
/// own list endpoint and by the org research workspace (which fans out over
/// member user ids after its own membership checks).
pub async fn strategies_for_user(
    app_state: &AppState,
    user_id: Uuid,
) -> anyhow::Result<Vec<StrategyDto>> {
    let query = format!("{SELECT_STRATEGY_COLS} WHERE user_id = ?");
    let rows: Vec<StrategyRow> = app_state
        .cassandra
        .execute_typed(&query, (user_id,), Consistency::One)
        .await?;
    let mut dtos: Vec<StrategyDto> = rows.into_iter().map(Into::into).collect();
    dtos.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Ok(dtos)
}

fn parse_user_id(user: &UserInfo) -> Result<Uuid, Response> {
    Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))
}

async fn load_strategy(
    app_state: &AppState,
    user_id: Uuid,
    strategy_id: Uuid,
) -> Result<StrategyRow, Response> {
    let query = format!("{SELECT_STRATEGY_COLS} WHERE user_id = ? AND strategy_id = ?");
    let rows: Vec<StrategyRow> = app_state
        .cassandra
        .execute_typed(&query, (user_id, strategy_id), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "strategies: lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to look up the strategy: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;
    rows.into_iter().next().ok_or_else(|| {
        err_response(
            StatusCode::NOT_FOUND,
            "Strategy not found. Strategies are never deleted — check the id; deprecated strategies still appear in your list.",
        )
    })
}

/// Minimal strategy view for endpoints that RUN a strategy's config (e.g.
/// walk-forward): the authoritative stored config + its hash. Callers must
/// use this config, not a client-supplied copy — evidence is only valid when
/// produced from the stored object.
pub struct StrategyForRun {
    pub name: String,
    pub description: Option<String>,
    pub category: String,
    pub config: Value,
    pub config_hash: String,
    pub status: String,
}

pub async fn load_strategy_for_run(
    app_state: &AppState,
    user_id: Uuid,
    strategy_id: Uuid,
) -> Result<StrategyForRun, Response> {
    let row = load_strategy(app_state, user_id, strategy_id).await?;
    Ok(StrategyForRun {
        name: row.name,
        description: row.description,
        category: row.category,
        config: serde_json::from_str(&row.config).unwrap_or(Value::Null),
        config_hash: row.config_hash,
        status: row.status,
    })
}

// ─────────────────────────── status events ───────────────────────────

#[derive(scylla::SerializeRow)]
struct InsertStatusEventParams<'a> {
    user_id: Uuid,
    strategy_id: Uuid,
    created_at: CqlTimestamp,
    event_id: Uuid,
    from_status: Option<&'a str>,
    to_status: &'a str,
    reason: &'a str,
    evidence_run_id: Option<Uuid>,
    actor: &'a str,
}

async fn record_status_event(
    app_state: &AppState,
    user_id: Uuid,
    strategy_id: Uuid,
    from_status: Option<&str>,
    to_status: &str,
    reason: &str,
    evidence_run_id: Option<Uuid>,
) -> anyhow::Result<()> {
    let params = InsertStatusEventParams {
        user_id,
        strategy_id,
        created_at: CqlTimestamp(Utc::now().timestamp_millis()),
        event_id: Uuid::new_v4(),
        from_status,
        to_status,
        reason,
        evidence_run_id,
        actor: "user",
    };
    app_state
        .cassandra
        .execute_void(
            "INSERT INTO strategy_status_events (user_id, strategy_id, created_at, event_id, from_status, to_status, reason, evidence_run_id, actor) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            params,
            Consistency::One,
        )
        .await?;
    Ok(())
}

#[derive(Debug, DeserializeRow)]
struct StatusEventRow {
    created_at: CqlTimestamp,
    event_id: Uuid,
    from_status: Option<String>,
    to_status: String,
    reason: String,
    evidence_run_id: Option<Uuid>,
    actor: String,
}

#[derive(Debug, Serialize)]
pub struct StatusEventDto {
    pub event_id: Uuid,
    pub from_status: Option<String>,
    pub to_status: String,
    pub reason: String,
    pub evidence_run_id: Option<Uuid>,
    pub actor: String,
    pub created_at: DateTime<Utc>,
}

// ─────────────────────────── handlers ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct CreateStrategyRequest {
    pub name: String,
    #[serde(default)]
    pub description: Option<String>,
    /// 'alpha' | 'risk_overlay'
    pub category: String,
    /// Runner-config envelope — the same `parameters` shape /api/backtests
    /// and /api/walk-forward accept. This is THE config; validation evidence
    /// is only valid for this exact object (by hash).
    pub config: Value,
}

pub async fn create_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    JsonBody(request): JsonBody<CreateStrategyRequest>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;

    let name = request.name.trim();
    if name.is_empty() || name.chars().count() > 100 {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "Strategy name must be 1–100 characters.",
        ));
    }
    let category = StrategyCategory::parse(&request.category).ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            "category must be 'alpha' (seeks excess return) or 'risk_overlay' (seeks risk reduction).",
        )
    })?;
    if !request.config.is_object() {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "config must be a JSON object (the same envelope /api/backtests accepts: { \"symbol\": …, \"timeframe\": …, \"bot\": { … } }).",
        ));
    }

    let strategy_id = Uuid::new_v4();
    let now = Utc::now().timestamp_millis();
    let config_text = serde_json::to_string(&request.config).map_err(|e| {
        err_response(
            StatusCode::BAD_REQUEST,
            &format!(
                "Could not serialize config: {}",
                truncate_for_user(&format!("{e:#}"), 200)
            ),
        )
    })?;
    let config_hash = canonical_config_hash(&request.config);
    let status = StrategyStatus::Research;

    #[derive(scylla::SerializeRow)]
    struct InsertStrategyParams<'a> {
        user_id: Uuid,
        strategy_id: Uuid,
        name: &'a str,
        description: Option<&'a str>,
        category: &'a str,
        status: &'a str,
        config: &'a str,
        config_hash: &'a str,
        engine_version: &'a str,
        created_at: CqlTimestamp,
        updated_at: CqlTimestamp,
    }

    app_state
        .cassandra
        .execute_void(
            "INSERT INTO strategies (user_id, strategy_id, name, description, category, status, config, config_hash, engine_version, created_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            InsertStrategyParams {
                user_id,
                strategy_id,
                name,
                description: request.description.as_deref(),
                category: category.as_str(),
                status: status.as_str(),
                config: &config_text,
                config_hash: &config_hash,
                engine_version: ENGINE_VERSION,
                created_at: CqlTimestamp(now),
                updated_at: CqlTimestamp(now),
            },
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "create_strategy: INSERT failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Failed to save the strategy: {}", truncate_for_user(&format!("{e:#}"), 300)),
            )
        })?;

    if let Err(e) = record_status_event(
        &app_state,
        user_id,
        strategy_id,
        None,
        status.as_str(),
        "Strategy created. Every strategy starts in research.",
        None,
    )
    .await
    {
        tracing::warn!(user = %user_id, strategy = %strategy_id, error = ?e, "create_strategy: status event write failed (non-fatal)");
    }

    let strategy = load_strategy(&app_state, user_id, strategy_id).await?;
    Ok((StatusCode::CREATED, Json(StrategyDto::from(strategy))).into_response())
}

pub async fn list_strategies(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    let query = format!("{SELECT_STRATEGY_COLS} WHERE user_id = ?");
    let rows: Vec<StrategyRow> = app_state
        .cassandra
        .execute_typed(&query, (user_id,), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "list_strategies failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to list strategies: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;
    let mut dtos: Vec<StrategyDto> = rows.into_iter().map(Into::into).collect();
    // Newest first — Cassandra clustering here is by strategy_id, which is
    // meaningless to a human.
    dtos.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    Ok(Json(dtos).into_response())
}

pub async fn get_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    let strategy = load_strategy(&app_state, user_id, strategy_id).await?;
    Ok(Json(StrategyDto::from(strategy)).into_response())
}

#[derive(Debug, Deserialize)]
pub struct UpdateStrategyRequest {
    #[serde(default)]
    pub name: Option<String>,
    #[serde(default)]
    pub description: Option<String>,
    /// Changing the config invalidates all validation evidence: the strategy
    /// is reset to `research` and must re-earn its way down the pipeline.
    #[serde(default)]
    pub config: Option<Value>,
}

pub async fn update_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
    JsonBody(request): JsonBody<UpdateStrategyRequest>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    let existing = load_strategy(&app_state, user_id, strategy_id).await?;
    let current_status =
        StrategyStatus::parse(&existing.status).unwrap_or(StrategyStatus::Research);

    let name = match &request.name {
        Some(n) => {
            let n = n.trim();
            if n.is_empty() || n.chars().count() > 100 {
                return Err(err_response(
                    StatusCode::BAD_REQUEST,
                    "Strategy name must be 1–100 characters.",
                ));
            }
            n.to_string()
        }
        None => existing.name.clone(),
    };
    let description = request.description.clone().or(existing.description.clone());

    let (config_text, config_hash, config_changed) = match &request.config {
        Some(cfg) => {
            if !cfg.is_object() {
                return Err(err_response(
                    StatusCode::BAD_REQUEST,
                    "config must be a JSON object.",
                ));
            }
            let new_hash = canonical_config_hash(cfg);
            let changed = new_hash != existing.config_hash;
            if changed && current_status == StrategyStatus::Deprecated {
                return Err(err_response(
                    StatusCode::CONFLICT,
                    "This strategy is deprecated. Revive it into 'research' first (POST …/transition { \"to_status\": \"research\" }), then edit its configuration.",
                ));
            }
            let text = serde_json::to_string(cfg).map_err(|e| {
                err_response(
                    StatusCode::BAD_REQUEST,
                    &format!(
                        "Could not serialize config: {}",
                        truncate_for_user(&format!("{e:#}"), 200)
                    ),
                )
            })?;
            (text, new_hash, changed)
        }
        None => (existing.config.clone(), existing.config_hash.clone(), false),
    };

    // A config edit resets the lifecycle: evidence hashes no longer match, so
    // pretending the strategy is still validated/paper/live would be exactly
    // the silent drift this platform exists to prevent.
    let new_status = if config_changed && current_status != StrategyStatus::Research {
        StrategyStatus::Research
    } else {
        current_status
    };

    #[derive(scylla::SerializeRow)]
    struct UpdateStrategyParams<'a> {
        name: &'a str,
        description: Option<&'a str>,
        status: &'a str,
        config: &'a str,
        config_hash: &'a str,
        engine_version: &'a str,
        updated_at: CqlTimestamp,
        user_id: Uuid,
        strategy_id: Uuid,
    }

    app_state
        .cassandra
        .execute_void(
            "UPDATE strategies SET name = ?, description = ?, status = ?, config = ?, config_hash = ?, engine_version = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?",
            UpdateStrategyParams {
                name: &name,
                description: description.as_deref(),
                status: new_status.as_str(),
                config: &config_text,
                config_hash: &config_hash,
                engine_version: ENGINE_VERSION,
                updated_at: CqlTimestamp(Utc::now().timestamp_millis()),
                user_id,
                strategy_id,
            },
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "update_strategy: UPDATE failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Failed to update the strategy: {}", truncate_for_user(&format!("{e:#}"), 300)),
            )
        })?;

    if config_changed && new_status != current_status {
        if let Err(e) = record_status_event(
            &app_state,
            user_id,
            strategy_id,
            Some(current_status.as_str()),
            new_status.as_str(),
            "Configuration changed — existing validation evidence no longer matches the config hash, so the strategy returns to research.",
            None,
        )
        .await
        {
            tracing::warn!(user = %user_id, strategy = %strategy_id, error = ?e, "update_strategy: status event write failed (non-fatal)");
        }
    }

    let strategy = load_strategy(&app_state, user_id, strategy_id).await?;
    Ok(Json(StrategyDto::from(strategy)).into_response())
}

#[derive(Debug, Deserialize)]
pub struct TransitionRequest {
    pub to_status: String,
    #[serde(default)]
    pub reason: Option<String>,
}

pub async fn transition_strategy(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
    JsonBody(request): JsonBody<TransitionRequest>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    let existing = load_strategy(&app_state, user_id, strategy_id).await?;

    let from = StrategyStatus::parse(&existing.status).ok_or_else(|| {
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Stored strategy status is corrupt; contact support.",
        )
    })?;
    let to = StrategyStatus::parse(&request.to_status).ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            "to_status must be one of: research, validated, paper, live, deprecated.",
        )
    })?;

    let requirement = transition_requirement(from, to).map_err(|why| {
        (
            StatusCode::CONFLICT,
            Json(json!({
                "error": "lifecycle_violation",
                "from": from.as_str(),
                "to": to.as_str(),
                "message": why,
            })),
        )
            .into_response()
    })?;

    // Evidence check: the newest passing walk-forward run whose config hash
    // matches the strategy's CURRENT config. Runs from older configs are
    // visible in the research log but do not count — evidence is only valid
    // for the exact object it was produced from.
    let evidence_run_id = match requirement {
        Evidence::None => None,
        Evidence::PassingWalkForward => {
            let runs = list_validation_runs(&app_state.cassandra, user_id, "strategy", strategy_id)
                .await
                .map_err(|e| {
                    tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "transition: runs lookup failed");
                    err_response(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        &format!("Failed to check validation evidence: {}", truncate_for_user(&format!("{e:#}"), 300)),
                    )
                })?;
            let passing = runs.iter().find(|r| {
                r.kind == "walk_forward"
                    && r.verdict == PASSING_WALK_FORWARD_VERDICT
                    && r.config_hash == existing.config_hash
            });
            match passing {
                Some(run) => Some(run.run_id),
                None => {
                    let stale = runs.iter().any(|r| {
                        r.kind == "walk_forward" && r.verdict == PASSING_WALK_FORWARD_VERDICT
                    });
                    let message = if stale {
                        "This strategy has a passing walk-forward run, but it was produced from an OLDER configuration — the config has changed since. Re-run POST /api/walk-forward with this strategy_id to re-validate the current config."
                    } else {
                        "This transition requires passing walk-forward evidence for the strategy's current configuration, and none exists. Run POST /api/walk-forward with this strategy_id; the run is stored automatically, and if its verdict is 'Validated' this transition will be allowed."
                    };
                    return Err((
                        StatusCode::CONFLICT,
                        Json(json!({
                            "error": "missing_validation_evidence",
                            "from": from.as_str(),
                            "to": to.as_str(),
                            "required_verdict": PASSING_WALK_FORWARD_VERDICT,
                            "config_hash": existing.config_hash,
                            "message": message,
                        })),
                    )
                        .into_response());
                }
            }
        }
    };

    // Org governance ("compliance as code"): going live must additionally
    // satisfy every applicable org policy — minimum paper-trading duration
    // and, where required, a second admin's sign-off bound to this exact
    // config hash. Users without an org (or whose orgs set no policy) pass
    // straight through.
    let consumed_approval_ids = if to == StrategyStatus::Live {
        let entered_paper_at = latest_entry_into_status(&app_state, user_id, strategy_id, "paper")
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(user = %user_id, strategy = %strategy_id, error = ?e, "transition: paper-entry lookup failed");
                None
            });
        let ids = crate::api::governance::check_go_live_policy(
            &app_state.pg_pool,
            user_id,
            strategy_id,
            &existing.config_hash,
            entered_paper_at,
        )
        .await?;
        // Consume the sign-offs ATOMICALLY, before flipping status. A
        // conditional claim (see `claim_approvals`) is the serialization point:
        // it closes the replay/concurrency window the old best-effort
        // post-flip consume left open. If the claim fails (already consumed),
        // go-live is refused here and the status flip below never runs.
        crate::api::governance::claim_approvals(&app_state.pg_pool, &ids).await?;
        ids
    } else {
        Vec::new()
    };

    #[derive(scylla::SerializeRow)]
    struct TransitionParams<'a> {
        status: &'a str,
        updated_at: CqlTimestamp,
        user_id: Uuid,
        strategy_id: Uuid,
    }

    app_state
        .cassandra
        .execute_void(
            "UPDATE strategies SET status = ?, updated_at = ? WHERE user_id = ? AND strategy_id = ?",
            TransitionParams {
                status: to.as_str(),
                updated_at: CqlTimestamp(Utc::now().timestamp_millis()),
                user_id,
                strategy_id,
            },
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "transition: UPDATE failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Failed to apply the transition: {}", truncate_for_user(&format!("{e:#}"), 300)),
            )
        })?;

    let default_reason = format!("Transitioned {} → {}.", from.as_str(), to.as_str());
    let reason = request
        .reason
        .as_deref()
        .map(str::trim)
        .filter(|r| !r.is_empty())
        .unwrap_or(&default_reason);
    if let Err(e) = record_status_event(
        &app_state,
        user_id,
        strategy_id,
        Some(from.as_str()),
        to.as_str(),
        reason,
        evidence_run_id,
    )
    .await
    {
        tracing::warn!(user = %user_id, strategy = %strategy_id, error = ?e, "transition: status event write failed (non-fatal)");
    }

    // The sign-offs were already consumed atomically before the status flip
    // (see `claim_approvals` above), so nothing to consume here — just record
    // the attribution. Per-member attribution lands in each org's log.
    crate::api::governance::record_org_events_best_effort(
        &app_state.pg_pool,
        user_id,
        "strategy.transition",
        "strategy",
        json!({
            "strategy_id": strategy_id,
            "strategy_name": existing.name,
            "from": from.as_str(),
            "to": to.as_str(),
            "config_hash": existing.config_hash,
            "evidence_run_id": evidence_run_id,
            "consumed_approval_ids": consumed_approval_ids,
        }),
    )
    .await;

    let strategy = load_strategy(&app_state, user_id, strategy_id).await?;
    Ok(Json(json!({
        "strategy": StrategyDto::from(strategy),
        "evidence_run_id": evidence_run_id,
    }))
    .into_response())
}

/// Newest status event that ENTERED `status` — e.g. when the strategy last
/// moved into paper trading. Used by the org min-paper-days policy.
async fn latest_entry_into_status(
    app_state: &AppState,
    user_id: Uuid,
    strategy_id: Uuid,
    status: &str,
) -> anyhow::Result<Option<DateTime<Utc>>> {
    let rows: Vec<StatusEventRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT created_at, event_id, from_status, to_status, reason, evidence_run_id, actor FROM strategy_status_events WHERE user_id = ? AND strategy_id = ?",
            (user_id, strategy_id),
            Consistency::One,
        )
        .await?;
    Ok(rows
        .iter()
        .filter(|r| r.to_status == status)
        .map(|r| ts_to_datetime(r.created_at))
        .max())
}

pub async fn list_strategy_events(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    // Existence check first so an unknown id is a 404, not an empty list.
    load_strategy(&app_state, user_id, strategy_id).await?;
    let rows: Vec<StatusEventRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT created_at, event_id, from_status, to_status, reason, evidence_run_id, actor FROM strategy_status_events WHERE user_id = ? AND strategy_id = ?",
            (user_id, strategy_id),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "list_strategy_events failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Failed to list status events: {}", truncate_for_user(&format!("{e:#}"), 300)),
            )
        })?;
    let dtos: Vec<StatusEventDto> = rows
        .into_iter()
        .map(|r| StatusEventDto {
            event_id: r.event_id,
            from_status: r.from_status,
            to_status: r.to_status,
            reason: r.reason,
            evidence_run_id: r.evidence_run_id,
            actor: r.actor,
            created_at: ts_to_datetime(r.created_at),
        })
        .collect();
    Ok(Json(dtos).into_response())
}

#[derive(Debug, Deserialize)]
pub struct ResearchLogQuery {
    /// Case-insensitive substring match against strategy name, run kind,
    /// verdict and symbol.
    #[serde(default)]
    pub q: Option<String>,
    /// Exact filter: 'walk_forward' | 'research_report' | 'backtest' | …
    #[serde(default)]
    pub kind: Option<String>,
    /// Exact filter on the stored verdict (e.g. 'REJECTED', 'Validated').
    #[serde(default)]
    pub verdict: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct ResearchLogEntry {
    pub run_id: Uuid,
    pub strategy_id: Uuid,
    pub strategy_name: String,
    pub strategy_status: String,
    pub kind: String,
    pub verdict: String,
    pub symbol: String,
    pub timeframe: String,
    pub config_hash: String,
    pub engine_version: String,
    pub created_at: DateTime<Utc>,
}

/// GET /api/research-log — every validation run across the caller's
/// strategies, newest first, filterable. Rejected experiments are the point:
/// the log is the institutional memory of what was tried and why it was
/// kept or killed. Full reports stay behind GET /api/strategies/{id}/runs;
/// this endpoint is the lean, searchable index.
pub async fn research_log(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<ResearchLogQuery>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    let query = format!("{SELECT_STRATEGY_COLS} WHERE user_id = ?");
    let strategies: Vec<StrategyRow> = app_state
        .cassandra
        .execute_typed(&query, (user_id,), Consistency::One)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, error = ?e, "research_log: strategies lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!(
                    "Failed to load the research log: {}",
                    truncate_for_user(&format!("{e:#}"), 300)
                ),
            )
        })?;

    // Fan out per strategy (partition-key lookups). Capped to keep the
    // endpoint bounded; the cap is reported so truncation is never silent.
    const STRATEGY_CAP: usize = 50;
    const ENTRY_CAP: usize = 500;
    let truncated_strategies = strategies.len() > STRATEGY_CAP;
    let mut entries: Vec<ResearchLogEntry> = Vec::new();
    for s in strategies.iter().take(STRATEGY_CAP) {
        let runs = list_validation_runs(&app_state.cassandra, user_id, "strategy", s.strategy_id)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(user = %user_id, strategy = %s.strategy_id, error = ?e, "research_log: runs lookup failed for one strategy");
                Vec::new()
            });
        for r in runs {
            entries.push(ResearchLogEntry {
                run_id: r.run_id,
                strategy_id: s.strategy_id,
                strategy_name: s.name.clone(),
                strategy_status: s.status.clone(),
                kind: r.kind,
                verdict: r.verdict,
                symbol: r.symbol,
                timeframe: r.timeframe,
                config_hash: r.config_hash,
                engine_version: r.engine_version,
                created_at: r.created_at,
            });
        }
    }

    if let Some(kind) = params
        .kind
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        entries.retain(|e| e.kind.eq_ignore_ascii_case(kind));
    }
    if let Some(verdict) = params
        .verdict
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        entries.retain(|e| e.verdict.eq_ignore_ascii_case(verdict));
    }
    if let Some(q) = params.q.as_deref().map(str::trim).filter(|s| !s.is_empty()) {
        let q = q.to_lowercase();
        entries.retain(|e| {
            e.strategy_name.to_lowercase().contains(&q)
                || e.kind.to_lowercase().contains(&q)
                || e.verdict.to_lowercase().contains(&q)
                || e.symbol.to_lowercase().contains(&q)
        });
    }
    entries.sort_by(|a, b| b.created_at.cmp(&a.created_at));
    let truncated_entries = entries.len() > ENTRY_CAP;
    entries.truncate(ENTRY_CAP);

    Ok(Json(serde_json::json!({
        "entries": entries,
        "truncated": truncated_strategies || truncated_entries,
    }))
    .into_response())
}

pub async fn list_strategy_runs(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Path(strategy_id): Path<Uuid>,
) -> Result<Response, Response> {
    let user_id = parse_user_id(&user)?;
    load_strategy(&app_state, user_id, strategy_id).await?;
    let runs = list_validation_runs(&app_state.cassandra, user_id, "strategy", strategy_id)
        .await
        .map_err(|e| {
            tracing::error!(user = %user_id, strategy = %strategy_id, error = ?e, "list_strategy_runs failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("Failed to list validation runs: {}", truncate_for_user(&format!("{e:#}"), 300)),
            )
        })?;
    Ok(Json(runs).into_response())
}
