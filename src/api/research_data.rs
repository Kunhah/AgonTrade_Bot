//! Research data API: dataset catalog, productized IC feature screen, and
//! user dataset uploads — the HTTP surface of the unified data layer.
//!
//! Tenant safety re-checked here (on top of the registry): every spec that
//! names a `User` namespace must name the AUTHENTICATED user, and `Custom`
//! specs must be user-namespaced. A request can never read another tenant's
//! uploads or graft user data into the core corpus.

use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::{Extension, Json};
use rust_decimal::prelude::ToPrimitive;
use serde::{Deserialize, Serialize};
use serde_json::json;
use uuid::Uuid;

use crate::api::backtest::{err_response, parse_iso_date_to_ms, resolve_runtime_data_dir};
use crate::api::AppState;
use crate::data::user_datasets::{
    delete_user_dataset, normalize_user_csv, valid_slug, write_user_dataset, IngestCaps,
    UserCsvMapping,
};
use crate::data::{
    build_frame_disk, CatalogEntry, DataRegistry, FeatureSpec, FrameContext, Namespace, SeriesKind,
};
use crate::research::ic::{equal_folds, permutation_ic, rolling_ic};
use crate::security::auth::{UserInfo, UserTier};

fn data_root() -> String {
    // Same resolution as the backtest API so both see one corpus.
    resolve_runtime_data_dir()
}

fn parse_user_id(user: &UserInfo) -> Result<Uuid, Response> {
    Uuid::parse_str(&user.id).map_err(|_| err_response(StatusCode::UNAUTHORIZED, "Invalid user id"))
}

/// Max stored datasets + per-file ingest caps per tier. Capacity scales with
/// tier; the honest tooling itself is available to everyone (same stance as
/// `backtest_research_policy_for_tier`).
pub fn dataset_caps_for_tier(tier: &UserTier) -> (i64, IngestCaps) {
    match tier {
        UserTier::Free => (
            1,
            IngestCaps {
                max_rows: 50_000,
                max_bytes: 2_000_000,
            },
        ),
        UserTier::Basic => (
            3,
            IngestCaps {
                max_rows: 200_000,
                max_bytes: 10_000_000,
            },
        ),
        UserTier::Pro => (
            10,
            IngestCaps {
                max_rows: 500_000,
                max_bytes: 25_000_000,
            },
        ),
        UserTier::Advanced | UserTier::VIP => (
            20,
            IngestCaps {
                max_rows: 1_000_000,
                max_bytes: 50_000_000,
            },
        ),
        UserTier::Fund => (
            50,
            IngestCaps {
                max_rows: 2_000_000,
                max_bytes: 100_000_000,
            },
        ),
        // Enterprise: effectively unlimited dataset COUNT; per-file caps stay
        // (20M rows / 1 GB) purely as an abuse/OOM backstop — a single CSV
        // larger than that is an ops conversation, not a self-serve upload.
        UserTier::Enterprise => (
            i64::MAX,
            IngestCaps {
                max_rows: 20_000_000,
                max_bytes: 1_000_000_000,
            },
        ),
    }
}

/// Every namespace in the request must be Core or the caller themself —
/// referencing another user's namespace is 403, never silent narrowing.
/// Custom specs are REWRITTEN onto the caller's namespace (the frontend
/// doesn't need to know its own UUID, and a Custom spec can only ever mean
/// "my upload").
///
/// This is the tenancy boundary for the unified data layer: it MUST run on
/// any client-supplied `feature_specs` before they reach the frame builder,
/// which resolves `Namespace::User { user_id }` straight to
/// `past_data/user_{user_id}/…` on disk. The backtest / walk-forward /
/// research-report handlers build a runner config from arbitrary client
/// `parameters` and call this on the resulting specs so a crafted config
/// can't read another tenant's private dataset.
pub(crate) fn resolve_spec_tenancy(
    specs: &mut [FeatureSpec],
    caller: Uuid,
) -> Result<(), Response> {
    for spec in specs {
        if let Namespace::User { user_id } = &spec.namespace {
            if *user_id != caller {
                return Err(err_response(
                    StatusCode::FORBIDDEN,
                    "Spec references another user's namespace",
                ));
            }
        }
        if spec.kind == SeriesKind::Custom {
            spec.namespace = Namespace::User { user_id: caller };
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// GET /api/research/catalog?symbol=BTCUSDT
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct CatalogQuery {
    pub symbol: String,
}

pub async fn get_catalog(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(q): Query<CatalogQuery>,
) -> Result<Response, Response> {
    let caller = parse_user_id(&user)?;
    let registry = DataRegistry::new(data_root());
    let ns = Namespace::User { user_id: caller };
    let entries = registry
        .catalog(&ns, &q.symbol)
        .map_err(|e| err_response(StatusCode::BAD_REQUEST, &format!("catalog failed: {e}")))?;

    let (mut core, mut user_entries): (Vec<CatalogEntry>, Vec<CatalogEntry>) = entries
        .into_iter()
        .partition(|e| e.kind != SeriesKind::Custom);

    // Fill user-dataset column names from Postgres metadata (the registry's
    // directory scan can't know them).
    let rows: Vec<(String, Vec<String>)> =
        sqlx::query_as("SELECT slug, columns FROM user_datasets WHERE user_id = $1")
            .bind(caller)
            .fetch_all(app_state.pg_reader())
            .await
            .unwrap_or_default();
    for entry in &mut user_entries {
        if let Some((_, cols)) = rows.iter().find(|(slug, _)| *slug == entry.name) {
            let spec = FeatureSpec {
                namespace: Namespace::User { user_id: caller },
                dataset: Some(entry.name.clone()),
                custom_columns: Some(cols.clone()),
                ..FeatureSpec::new(SeriesKind::Custom)
            };
            entry.columns = spec.column_names();
        }
    }

    core.sort_by_key(|e| format!("{:?}:{}", e.kind, e.name));
    Ok(Json(json!({ "core": core, "user": user_entries })).into_response())
}

// ---------------------------------------------------------------------------
// POST /api/research/feature-screen
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
pub struct FeatureScreenRequest {
    pub symbol: String,
    #[serde(default = "default_timeframe")]
    pub timeframe: String,
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
    /// Forward-return horizon in bars (the IC target).
    #[serde(default = "default_horizon")]
    pub horizon: usize,
    #[serde(default = "default_folds")]
    pub folds: usize,
    /// 0 = no permutation test; capped at 500.
    #[serde(default)]
    pub permutations: usize,
    pub specs: Vec<FeatureSpec>,
}

fn default_timeframe() -> String {
    "1h".to_string()
}
fn default_horizon() -> usize {
    12
}
fn default_folds() -> usize {
    8
}

#[derive(Debug, Serialize)]
pub struct FeatureScreenColumn {
    pub name: String,
    pub mean_ic: f64,
    pub ic_t: f64,
    pub ic_ir: f64,
    pub sign_stability: f64,
    pub fold_ics: Vec<f64>,
    /// Circular-shift permutation p-value; null when permutations = 0.
    pub perm_p: Option<f64>,
    /// Fraction of samples where the column is defined.
    pub coverage_pct: f64,
    pub n_samples: usize,
}

pub async fn feature_screen(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Json(mut req): Json<FeatureScreenRequest>,
) -> Result<Response, Response> {
    let caller = parse_user_id(&user)?;
    resolve_spec_tenancy(&mut req.specs, caller)?;
    // Fill Custom specs' raw column lists from dataset metadata so the
    // frontend only has to name the slug.
    for spec in &mut req.specs {
        if spec.kind == SeriesKind::Custom
            && spec
                .custom_columns
                .as_deref()
                .map_or(true, |c| c.is_empty())
        {
            let slug = spec.dataset.clone().ok_or_else(|| {
                err_response(StatusCode::BAD_REQUEST, "custom spec requires dataset")
            })?;
            let row: Option<(Vec<String>,)> = sqlx::query_as(
                "SELECT columns FROM user_datasets WHERE user_id = $1 AND slug = $2",
            )
            .bind(caller)
            .bind(&slug)
            .fetch_optional(app_state.pg_reader())
            .await
            .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "db error"))?;
            let (columns,) = row.ok_or_else(|| {
                err_response(StatusCode::NOT_FOUND, &format!("dataset {slug} not found"))
            })?;
            spec.custom_columns = Some(columns);
        }
    }
    if req.specs.is_empty() {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "specs must not be empty",
        ));
    }
    if req.specs.len() > 32 {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "too many specs (max 32)",
        ));
    }
    if !req
        .symbol
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        || req.symbol.is_empty()
    {
        return Err(err_response(StatusCode::BAD_REQUEST, "invalid symbol"));
    }
    let horizon = req.horizon.clamp(1, 2000);
    let folds = req.folds.clamp(3, 12);
    let permutations = req.permutations.min(500);

    let range = match (&req.start_date, &req.end_date) {
        (Some(s), Some(e)) => {
            let lo = parse_iso_date_to_ms(s)
                .ok_or_else(|| err_response(StatusCode::BAD_REQUEST, "invalid start_date"))?;
            let hi = parse_iso_date_to_ms(e)
                .ok_or_else(|| err_response(StatusCode::BAD_REQUEST, "invalid end_date"))?;
            Some((lo, hi))
        }
        _ => None,
    };

    let ctx = FrameContext {
        registry: DataRegistry::new(data_root()),
        symbol: req.symbol.clone(),
        base_timeframe_dir: "5m".to_string(),
        timeframe: req.timeframe.clone(),
    };
    let specs = req.specs.clone();
    // Frame building + IC is CPU/disk work — run it off the async executor.
    let result = tokio::task::spawn_blocking(move || -> anyhow::Result<_> {
        let (frame, notes) = build_frame_disk(&ctx, range, Some(200_000), &specs, false)?;
        if frame.len() < 300 {
            anyhow::bail!("only {} bars in range — need at least 300", frame.len());
        }
        let n = frame.len();
        let closes: Vec<f64> = frame.klines.iter().map(|k| k.close).collect();
        // Signed forward return at `horizon` bars — the same target the
        // ml_test --ic screen uses.
        let mut fwd = vec![f64::NAN; n];
        for i in 0..n.saturating_sub(horizon) {
            if closes[i] > 0.0 {
                fwd[i] = closes[i + horizon] / closes[i] - 1.0;
            }
        }
        let fold_ranges = equal_folds(n, folds);
        let mut out: Vec<FeatureScreenColumn> = Vec::new();
        for (name, col) in &frame.columns {
            let summary = rolling_ic(col, &fwd, &fold_ranges, 30);
            let perm_p = if permutations > 0 {
                Some(permutation_ic(col, &fwd, &fold_ranges, 30, permutations, 7).p_value)
            } else {
                None
            };
            let defined = col.iter().filter(|x| x.is_finite()).count();
            out.push(FeatureScreenColumn {
                name: name.clone(),
                mean_ic: summary.mean_ic,
                ic_t: summary.t_stat,
                ic_ir: summary.ir,
                sign_stability: summary.sign_stability,
                fold_ics: summary.per_fold.clone(),
                perm_p,
                coverage_pct: 100.0 * defined as f64 / n.max(1) as f64,
                n_samples: summary.n_samples,
            });
        }
        out.sort_by(|a, b| {
            b.mean_ic
                .abs()
                .partial_cmp(&a.mean_ic.abs())
                .unwrap_or(std::cmp::Ordering::Equal)
        });
        Ok((out, notes, n))
    })
    .await
    .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "screen task failed"))?
    .map_err(|e| {
        err_response(
            StatusCode::BAD_REQUEST,
            &format!("feature screen failed: {e}"),
        )
    })?;

    let (columns, notes, samples) = result;
    Ok(Json(json!({
        "symbol": req.symbol,
        "timeframe": req.timeframe,
        "horizon": horizon,
        "folds": folds,
        "permutations": permutations,
        "samples": samples,
        "columns": columns,
        "notes": notes,
    }))
    .into_response())
}

// ---------------------------------------------------------------------------
// Datasets CRUD
// ---------------------------------------------------------------------------

#[derive(Debug, Serialize, sqlx::FromRow)]
pub struct DatasetRow {
    pub id: Uuid,
    pub name: String,
    pub slug: String,
    pub columns: Vec<String>,
    pub row_count: i64,
    pub size_bytes: i64,
    pub first_time_ms: i64,
    pub last_time_ms: i64,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// POST /api/datasets — raw CSV body (`Content-Type: text/csv`), metadata in
/// headers: `x-dataset-name` (required), `x-dataset-slug` (optional, derived
/// from name), `x-dataset-mapping` (optional JSON [`UserCsvMapping`]).
/// Re-uploading an existing slug replaces the dataset (explicit upsert).
pub async fn upload_dataset(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    headers: HeaderMap,
    body: String,
) -> Result<Response, Response> {
    let caller = parse_user_id(&user)?;
    let (max_datasets, caps) = dataset_caps_for_tier(&user.tier);

    let name = headers
        .get("x-dataset-name")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 120)
        .ok_or_else(|| err_response(StatusCode::BAD_REQUEST, "x-dataset-name header required"))?
        .to_string();
    let slug = headers
        .get("x-dataset-slug")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string)
        .unwrap_or_else(|| {
            name.chars()
                .map(|c| {
                    let c = c.to_ascii_lowercase();
                    if c.is_ascii_lowercase() || c.is_ascii_digit() {
                        c
                    } else {
                        '_'
                    }
                })
                .take(64)
                .collect()
        });
    if !valid_slug(&slug) {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "slug must match ^[a-z0-9_]{1,64}$",
        ));
    }
    let mapping: UserCsvMapping = match headers
        .get("x-dataset-mapping")
        .and_then(|v| v.to_str().ok())
    {
        Some(raw) => serde_json::from_str(raw)
            .map_err(|e| err_response(StatusCode::BAD_REQUEST, &format!("bad mapping: {e}")))?,
        None => UserCsvMapping::default(),
    };

    // Tier cap on stored datasets (replacing an existing slug is always allowed).
    let existing: Option<(Uuid,)> =
        sqlx::query_as("SELECT id FROM user_datasets WHERE user_id = $1 AND slug = $2")
            .bind(caller)
            .bind(&slug)
            .fetch_optional(app_state.pg_reader())
            .await
            .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "db error"))?;
    if existing.is_none() {
        let (count,): (i64,) =
            sqlx::query_as("SELECT COUNT(*) FROM user_datasets WHERE user_id = $1")
                .bind(caller)
                .fetch_one(app_state.pg_reader())
                .await
                .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "db error"))?;
        if count >= max_datasets {
            return Err(err_response(
                StatusCode::FORBIDDEN,
                &format!("dataset limit for your tier is {max_datasets}"),
            ));
        }
    }

    let (normalized, report) = normalize_user_csv(&body, &mapping, caps)
        .map_err(|e| err_response(StatusCode::BAD_REQUEST, &format!("upload rejected: {e}")))?;

    write_user_dataset(&data_root(), caller, &slug, &normalized).map_err(|e| {
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            &format!("write failed: {e}"),
        )
    })?;

    let row: DatasetRow = sqlx::query_as(
        r#"
        INSERT INTO user_datasets
            (user_id, name, slug, columns, row_count, size_bytes, first_time_ms, last_time_ms, mapping)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        ON CONFLICT (user_id, slug) DO UPDATE SET
            name = EXCLUDED.name,
            columns = EXCLUDED.columns,
            row_count = EXCLUDED.row_count,
            size_bytes = EXCLUDED.size_bytes,
            first_time_ms = EXCLUDED.first_time_ms,
            last_time_ms = EXCLUDED.last_time_ms,
            mapping = EXCLUDED.mapping
        RETURNING id, name, slug, columns, row_count, size_bytes, first_time_ms, last_time_ms, created_at
        "#,
    )
    .bind(caller)
    .bind(&name)
    .bind(&slug)
    .bind(&report.columns)
    .bind(report.row_count as i64)
    .bind(report.size_bytes as i64)
    .bind(report.first_time_ms)
    .bind(report.last_time_ms)
    .bind(serde_json::to_value(&mapping).unwrap_or(serde_json::Value::Null))
    .fetch_one(app_state.pg_writer())
    .await
    .map_err(|e| {
        err_response(StatusCode::INTERNAL_SERVER_ERROR, &format!("metadata insert failed: {e}"))
    })?;

    // How to use it: the ready-made spec for this dataset.
    let spec = FeatureSpec {
        namespace: Namespace::User { user_id: caller },
        dataset: Some(slug.clone()),
        custom_columns: Some(report.columns.clone()),
        ..FeatureSpec::new(SeriesKind::Custom)
    };
    let ext_keys: Vec<String> = spec
        .column_names()
        .iter()
        .map(|c| format!("ext:{c}"))
        .collect();
    Ok(Json(json!({ "dataset": row, "spec": spec, "ext_keys": ext_keys })).into_response())
}

/// GET /api/datasets
pub async fn list_datasets(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
) -> Result<Response, Response> {
    let caller = parse_user_id(&user)?;
    let rows: Vec<DatasetRow> = sqlx::query_as(
        "SELECT id, name, slug, columns, row_count, size_bytes, first_time_ms, last_time_ms, created_at \
         FROM user_datasets WHERE user_id = $1 ORDER BY created_at DESC",
    )
    .bind(caller)
    .fetch_all(app_state.pg_reader())
    .await
    .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "db error"))?;
    let (max_datasets, caps) = dataset_caps_for_tier(&user.tier);
    Ok(Json(json!({
        "datasets": rows,
        "limits": {
            "max_datasets": max_datasets,
            "max_rows": caps.max_rows,
            "max_bytes": caps.max_bytes,
        }
    }))
    .into_response())
}

/// DELETE /api/datasets/{id}
pub async fn delete_dataset(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    AxumPath(id): AxumPath<Uuid>,
) -> Result<Response, Response> {
    let caller = parse_user_id(&user)?;
    let row: Option<(String,)> =
        sqlx::query_as("DELETE FROM user_datasets WHERE id = $1 AND user_id = $2 RETURNING slug")
            .bind(id)
            .bind(caller)
            .fetch_optional(app_state.pg_writer())
            .await
            .map_err(|_| err_response(StatusCode::INTERNAL_SERVER_ERROR, "db error"))?;
    let Some((slug,)) = row else {
        return Err(err_response(StatusCode::NOT_FOUND, "dataset not found"));
    };
    if let Err(e) = delete_user_dataset(&data_root(), caller, &slug) {
        // Row is gone; a missing file is fine, log anything else.
        tracing::warn!("dataset file delete failed for {caller}/{slug}: {e}");
    }
    Ok(Json(json!({ "deleted": slug })).into_response())
}

// Keep ToPrimitive in scope for future Decimal fields without a direct use.
#[allow(dead_code)]
fn _keep_to_primitive(v: rust_decimal::Decimal) -> Option<f64> {
    v.to_f64()
}
