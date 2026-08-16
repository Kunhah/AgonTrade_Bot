//! Walk-forward / robustness research endpoint.
//!
//! Splits the bot's history into K contiguous segments, runs the *same*
//! bot config on each, and reports per-segment stats plus an aggregate
//! "robustness score" derived from consistency (% profitable segments)
//! and stability (return spread). Answers "did the edge keep working
//! across different chunks of time, or did one lucky window carry it?"
//!
//! This is anchored walk-forward (no parameter re-fitting). Honest about
//! what it measures: it's a robustness probe, not a forecast.

use axum::{
    Json as JsonBody,
    extract::{Extension, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
};
use scylla::{DeserializeRow, statement::Consistency};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::{
    api::AppState,
    api::backtest::{
        backtest_research_policy_for_tier, err_response, parse_iso_date_to_ms,
        runner_config_from_parameters, runner_config_from_saved_bot, truncate_for_user,
    },
    research::{
        WalkForwardReport, WalkForwardSegmentResult, run_walk_forward_from_config,
    },
    security::auth::{InternalAdminAccess, UserInfo},
    validation_stats::{bootstrap_mean_gt_zero_pvalue, deflated_sharpe, series_sharpe},
};

#[derive(Debug, Deserialize)]
pub struct CreateWalkForwardRequest {
    /// When BOTH this and `strategy_id` are omitted, runs in PREVIEW mode (no
    /// ownership check, no persistence — just compute and return). Matches
    /// the backtest / monte-carlo preview flow.
    #[serde(default)]
    pub bot_id: Option<Uuid>,
    /// Run against a strategy entity instead. The strategy's STORED config is
    /// used (any inline `parameters` are ignored) and the run is persisted to
    /// the research log as validation evidence for that exact config hash —
    /// this is how a strategy earns its research → validated transition.
    /// Takes precedence over `bot_id`.
    #[serde(default)]
    pub strategy_id: Option<Uuid>,
    #[serde(default = "default_initial_balance")]
    pub initial_balance: f64,
    /// Number of contiguous segments to evaluate. Clamped to 3..=12, and
    /// additionally capped per tier (see `max_walk_forward_segments` in the
    /// backtest research policy). The default of 6 gives ~bi-monthly slices on
    /// a 1-year history and ~quarterly on a 2-year one — long enough to trade
    /// meaningfully, short enough to catch regime variation.
    #[serde(default = "default_segments")]
    pub n_segments: u32,
    /// Same envelope shape used by /api/backtests — `{ symbol, timeframe,
    /// bot: {...}, backtest: {...}, monte_carlo: {...}, ... }`.
    #[serde(default)]
    pub parameters: Value,
    /// Optional date range (ISO YYYY-MM-DD). Currently informational only —
    /// the underlying engine uses the configured `max_candles` window. We
    /// validate it for symmetry with the backtest endpoint so the frontend
    /// can ship the same payload shape.
    #[serde(default)]
    pub start_date: Option<String>,
    #[serde(default)]
    pub end_date: Option<String>,
}

fn default_initial_balance() -> f64 {
    10_000.0
}

fn default_segments() -> u32 {
    6
}

#[derive(Debug, Serialize)]
pub struct WalkForwardSegmentDto {
    pub segment_index: u32,
    pub start_time_ms: i64,
    pub end_time_ms: i64,
    pub start_date: String,
    pub end_date: String,
    pub candles: u32,
    pub initial_balance: f64,
    pub final_balance: f64,
    pub return_pct: f64,
    pub buy_hold_return_pct: f64,
    pub alpha_vs_hold_pct: f64,
    pub max_drawdown: f64,
    pub sharpe_ratio: Option<f64>,
    pub total_trades: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub win_rate: f64,
}

impl From<WalkForwardSegmentResult> for WalkForwardSegmentDto {
    fn from(s: WalkForwardSegmentResult) -> Self {
        Self {
            segment_index: s.segment_index,
            start_time_ms: s.start_time_ms,
            end_time_ms: s.end_time_ms,
            start_date: s.start_date,
            end_date: s.end_date,
            candles: s.candles,
            initial_balance: s.initial_balance,
            final_balance: s.final_balance,
            return_pct: s.return_pct,
            buy_hold_return_pct: s.buy_hold_return_pct,
            alpha_vs_hold_pct: s.alpha_vs_hold_pct,
            max_drawdown: s.max_drawdown,
            sharpe_ratio: s.sharpe_ratio,
            total_trades: s.total_trades,
            winning_trades: s.winning_trades,
            losing_trades: s.losing_trades,
            win_rate: s.win_rate,
        }
    }
}

#[derive(Debug, Serialize)]
pub struct WalkForwardResponse {
    pub bot_id: Option<Uuid>,
    /// Strategy entity this run validates, when run with `strategy_id`.
    pub strategy_id: Option<Uuid>,
    /// Id of the persisted validation-run artifact (research log). `None` for
    /// preview runs (never stored) or when the log write itself failed.
    pub persisted_run_id: Option<Uuid>,
    pub symbol: String,
    pub timeframe: String,
    pub n_segments: u32,
    pub segments: Vec<WalkForwardSegmentDto>,
    pub positive_periods: u32,
    pub total_periods: u32,
    pub positive_pct: f64,
    pub mean_return_pct: f64,
    pub std_return_pct: f64,
    pub worst_return_pct: f64,
    pub best_return_pct: f64,
    pub mean_sharpe: f64,
    pub worst_drawdown_pct: f64,
    pub mean_buy_hold_return_pct: f64,
    pub mean_alpha_pct: f64,
    pub segments_beating_hold: u32,
    pub robustness_score: f64,
    pub summary: String,
    /// Plain-language verdict: "Validated" | "Promising" | "Unvalidated" | "Likely no edge".
    pub verdict: String,
    /// One-sentence honest explanation of the verdict, safe to show a beginner.
    pub verdict_detail: String,
    /// Formal statistical evidence backing (or undercutting) the verdict.
    pub significance: WalkForwardSignificance,
}

/// Statistical-significance block computed from the per-segment results.
/// These are the numbers an institutional reviewer asks for after seeing the
/// robustness score: "is the alpha distinguishable from noise, and with how
/// much data?" Deterministic (fixed bootstrap seed) so the same run always
/// reports the same p-value — reproducibility over cosmetic randomness.
#[derive(Debug, Serialize)]
pub struct WalkForwardSignificance {
    /// Segment-level Sharpe: mean ÷ std of the per-segment returns. NOT
    /// annualized — segments are arbitrary-length slices, so this is a
    /// relative score, comparable across runs with the same segmentation.
    pub observed_segment_sharpe: f64,
    /// Probabilistic Sharpe Ratio (López de Prado): probability the
    /// segment-level Sharpe is genuinely above zero given the sample size and
    /// the return distribution's skew/kurtosis. 0.5 ≈ no evidence either way.
    pub probabilistic_sharpe: f64,
    /// One-sided bootstrap p-value for H0 "mean segment alpha (strategy −
    /// buy-and-hold) ≤ 0". Small (< 0.05) = the average alpha is unlikely to
    /// be a resampling artifact.
    pub alpha_bootstrap_p_value: f64,
    /// Number of segment observations behind these statistics. Reported
    /// deliberately: with 3–12 segments the tests have LOW power.
    pub n_observations: u32,
    /// Honest interpretation guidance, safe to show a beginner.
    pub note: String,
}

impl WalkForwardSignificance {
    fn from_segments(segments: &[WalkForwardSegmentResult]) -> Self {
        use rand::{SeedableRng, rngs::StdRng};

        let seg_returns: Vec<f64> = segments.iter().map(|s| s.return_pct).collect();
        let seg_alphas: Vec<f64> = segments.iter().map(|s| s.alpha_vs_hold_pct).collect();
        // n_trials = 1: the user evaluated ONE config, so no multiple-testing
        // haircut applies and the deflated benchmark degenerates to zero —
        // this is the plain PSR. (Parameter-sweep flows must pass their real
        // trial count instead; see validation_stats::deflated_sharpe.)
        let ds = deflated_sharpe(&seg_returns, &[series_sharpe(&seg_returns)], 1);
        // Fixed seed: the report is a document, not a dice roll.
        let mut rng = StdRng::seed_from_u64(0xE90C_4A17);
        let p = bootstrap_mean_gt_zero_pvalue(&seg_alphas, 5_000, &mut rng);
        let n = segments.len() as u32;
        let note = format!(
            "Computed on {n} out-of-sample segments — low statistical power. \
             A p-value ≥ 0.05 here means 'not proven', not 'proven absent'; \
             a p-value < 0.05 with so few observations is encouraging but not conclusive."
        );
        Self {
            observed_segment_sharpe: ds.observed_sharpe,
            probabilistic_sharpe: ds.probabilistic_sharpe,
            alpha_bootstrap_p_value: p,
            n_observations: n,
            note,
        }
    }
}

/// Plain-language, deliberately conservative verdict on whether a strategy's
/// walk-forward evidence supports running it live. Honesty over optimism: we
/// only say "Validated" when the strategy beat buy-and-hold out-of-sample in a
/// clear majority of unseen folds with positive average alpha. Pure function so
/// it can be unit-tested and reused by any consumer of a walk-forward report.
pub fn validation_verdict(
    robustness_score: f64,
    segments_beating_hold: u32,
    n_segments: u32,
    mean_alpha_pct: f64,
) -> (&'static str, String) {
    if n_segments == 0 {
        return (
            "Unvalidated",
            "No out-of-sample folds were evaluated — not enough data to judge this strategy."
                .to_string(),
        );
    }
    let beat = segments_beating_hold;
    let n = n_segments;
    let frac = beat as f64 / n as f64;
    let beats_line = format!("beat buy & hold in {beat}/{n} unseen periods");
    if frac >= 0.60 && mean_alpha_pct > 0.0 && robustness_score >= 60.0 {
        (
            "Validated",
            format!("Held up out-of-sample: {beats_line}, with {mean_alpha_pct:+.2}% average alpha and a robustness score of {robustness_score:.0}/100."),
        )
    } else if frac >= 0.40 && (mean_alpha_pct > 0.0 || robustness_score >= 45.0) {
        (
            "Promising",
            format!("Mixed but encouraging: {beats_line} ({mean_alpha_pct:+.2}% average alpha, robustness {robustness_score:.0}/100). Run it in paper first."),
        )
    } else if mean_alpha_pct <= 0.0 && frac < 0.40 {
        (
            "Likely no edge",
            format!("Did not beat simply holding: {beats_line}, {mean_alpha_pct:+.2}% average alpha. Buy & hold was as good or better out-of-sample."),
        )
    } else {
        (
            "Unvalidated",
            format!("Not enough evidence of a durable edge: {beats_line} ({mean_alpha_pct:+.2}% average alpha, robustness {robustness_score:.0}/100). Treat as experimental."),
        )
    }
}

impl WalkForwardResponse {
    /// pub(crate): the research-report endpoint composes the same response
    /// shape (verdict + significance included) as its validation section.
    pub(crate) fn from_report(bot_id: Option<Uuid>, report: WalkForwardReport) -> Self {
        let summary = format!(
            "{}/{} positive · {}/{} beat hold · avg {:+.2}% vs hold {:+.2}% (alpha {:+.2}%) · worst {:+.2}% · best {:+.2}% · max DD {:.2}% · robustness {:.0}/100",
            report.positive_periods,
            report.total_periods,
            report.segments_beating_hold,
            report.total_periods,
            report.mean_return_pct,
            report.mean_buy_hold_return_pct,
            report.mean_alpha_pct,
            report.worst_return_pct,
            report.best_return_pct,
            report.worst_drawdown_pct,
            report.robustness_score,
        );
        let (verdict, verdict_detail) = validation_verdict(
            report.robustness_score,
            report.segments_beating_hold,
            report.n_segments,
            report.mean_alpha_pct,
        );
        let significance = WalkForwardSignificance::from_segments(&report.segments);
        Self {
            bot_id,
            strategy_id: None,
            persisted_run_id: None,
            symbol: report.symbol,
            timeframe: report.timeframe,
            n_segments: report.n_segments,
            segments: report.segments.into_iter().map(Into::into).collect(),
            positive_periods: report.positive_periods,
            total_periods: report.total_periods,
            positive_pct: report.positive_pct,
            mean_return_pct: report.mean_return_pct,
            std_return_pct: report.std_return_pct,
            worst_return_pct: report.worst_return_pct,
            best_return_pct: report.best_return_pct,
            mean_sharpe: report.mean_sharpe,
            worst_drawdown_pct: report.worst_drawdown_pct,
            mean_buy_hold_return_pct: report.mean_buy_hold_return_pct,
            mean_alpha_pct: report.mean_alpha_pct,
            segments_beating_hold: report.segments_beating_hold,
            robustness_score: report.robustness_score,
            summary,
            verdict: verdict.to_string(),
            verdict_detail,
            significance,
        }
    }
}

#[derive(DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
}

pub async fn create_walk_forward(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(request): JsonBody<CreateWalkForwardRequest>,
) -> Result<Response, Response> {
    let preview_mode = request.bot_id.is_none() && request.strategy_id.is_none();

    tracing::info!(
        sub = %user.id,
        tier = ?user.tier,
        bot_id = ?request.bot_id,
        strategy_id = ?request.strategy_id,
        preview = preview_mode,
        requested_segments = request.n_segments,
        initial_balance = request.initial_balance,
        "create_walk_forward: handler entered"
    );

    // Priority research compute: bounded concurrency with a reserved
    // Fund/Enterprise lane (crate::research_compute). The slot is held for
    // the whole computation and freed when the handler returns.
    let _compute_slot = crate::research_compute::acquire(&user.tier)
        .await
        .map_err(|q| err_response(axum::http::StatusCode::SERVICE_UNAVAILABLE, q.message))?;

    if request.initial_balance <= 0.0 {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "Initial balance must be greater than 0.",
        ));
    }

    // Tier gate: walk-forward is heavier than a single backtest (K segments
    // = K backtests), so its access and segment count come from the shared
    // backtest research policy. Internal admins bypass the tier caps.
    let policy = backtest_research_policy_for_tier(&user.tier);
    if !policy.allow_walk_forward && !internal_admin.0 {
        return Ok((
            StatusCode::BAD_REQUEST,
            Json(json!({
                "error": "research_policy_violation",
                "field": "walk_forward",
                "tier": format!("{:?}", user.tier).to_lowercase(),
                "message": "Walk-forward robustness analysis is temporarily unavailable for your account."
            })),
        )
            .into_response());
    }

    // Per-tier cap on segments: each segment is a full backtest, so the
    // number of segments is the main compute knob. Higher tiers may probe
    // more slices. Admins are capped only by the global 3..=12 bound.
    let n_segments = if internal_admin.0 {
        request.n_segments.clamp(3, 12) as usize
    } else {
        if request.n_segments > policy.max_walk_forward_segments {
            return Ok((
                StatusCode::BAD_REQUEST,
                Json(json!({
                    "error": "research_policy_violation",
                    "field": "n_segments",
                    "tier": format!("{:?}", user.tier).to_lowercase(),
                    "requested": request.n_segments,
                    "limit": policy.max_walk_forward_segments,
                    "message": format!(
                        "Your tier allows up to {} walk-forward segments; you requested {}.",
                        policy.max_walk_forward_segments, request.n_segments
                    )
                })),
            )
                .into_response());
        }
        request
            .n_segments
            .clamp(3, policy.max_walk_forward_segments.min(12)) as usize
    };

    let user_id = Uuid::parse_str(&user.id).map_err(|e| {
        tracing::error!(sub = %user.id, error = ?e, "create_walk_forward: invalid user.id uuid");
        err_response(StatusCode::BAD_REQUEST, "Invalid authentication token.")
    })?;

    // Strategy runs use the STORED config as the single source of truth —
    // evidence generated from a client-supplied copy could silently diverge
    // from what the strategy will actually trade.
    let strategy = match request.strategy_id {
        Some(sid) => Some(
            crate::api::strategies::load_strategy_for_run(&app_state, user_id, sid).await?,
        ),
        None => None,
    };

    if let Some(bot_id) = request.bot_id {
        let owner_rows: Vec<BotOwnerRow> = app_state
            .cassandra
            .execute_typed(
                "SELECT user_id FROM trading_bots WHERE id = ?",
                (bot_id,),
                Consistency::One,
            )
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "create_walk_forward: bot owner lookup failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to look up the bot in the database: {}",
                        truncate_for_user(&format!("{e:#}"), 400)
                    ),
                )
            })?;
        let owner = owner_rows.into_iter().next().ok_or_else(|| {
            err_response(
                StatusCode::NOT_FOUND,
                "Bot not found. It may have been deleted.",
            )
        })?;
        if owner.user_id != user_id && !internal_admin.0 {
            return Err(err_response(
                StatusCode::FORBIDDEN,
                "You do not have access to this bot.",
            ));
        }
    }

    if let Some(start) = request.start_date.as_deref() {
        if parse_iso_date_to_ms(start).is_none() {
            return Err(err_response(
                StatusCode::BAD_REQUEST,
                "start_date is not a valid ISO date (expected YYYY-MM-DD).",
            ));
        }
    }
    if let Some(end) = request.end_date.as_deref() {
        if parse_iso_date_to_ms(end).is_none() {
            return Err(err_response(
                StatusCode::BAD_REQUEST,
                "end_date is not a valid ISO date (expected YYYY-MM-DD).",
            ));
        }
    }

    let params_source: &Value = match &strategy {
        Some(s) => &s.config,
        None => &request.parameters,
    };

    let symbol = params_source
        .get("symbol")
        .and_then(Value::as_str)
        .unwrap_or("BTCUSDT");
    let interval = params_source
        .get("interval")
        .and_then(Value::as_str)
        .or_else(|| params_source.get("timeframe").and_then(Value::as_str))
        .unwrap_or("1h");

    let mut runner_config = runner_config_from_parameters(
        params_source,
        symbol,
        interval,
        request.initial_balance,
    );
    if runner_config.is_none() && strategy.is_none() {
        if let Some(bot_id) = request.bot_id {
            runner_config = Some(
                runner_config_from_saved_bot(
                    &app_state.cassandra,
                    bot_id,
                    request.initial_balance,
                )
                .await?,
            );
        }
    }
    let mut runner_config = runner_config.ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            if strategy.is_some() {
                "This strategy's stored config is not a runnable bot envelope. Update the strategy config (PATCH /api/strategies/{id}) so it contains { \"symbol\": …, \"timeframe\": …, \"bot\": { … } }."
            } else {
                "Walk-forward requires a saved bot_id, a strategy_id, or an inline bot envelope."
            },
        )
    })?;

    // Tenancy: client-supplied `feature_specs` (inline parameters or a saved
    // bot) resolve to `past_data/user_{id}/…` in the frame builder. Reject any
    // spec naming another user's namespace and rewrite Custom specs onto the
    // caller, so a crafted config can't read another tenant's dataset.
    if let Some(specs) = runner_config.bot.indicator_config.ml_config.feature_specs.as_deref_mut() {
        crate::api::research_data::resolve_spec_tenancy(specs, user_id)?;
    }

    let report = tokio::task::spawn_blocking(move || run_walk_forward_from_config(&runner_config, n_segments))
        .await
        .map_err(|e| {
            tracing::error!(error = ?e, "create_walk_forward: blocking task panicked");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Walk-forward computation failed (internal panic).",
            )
        })?
        .map_err(|e| {
            tracing::warn!(error = %e, "create_walk_forward: compute failed");
            err_response(
                StatusCode::BAD_REQUEST,
                &format!(
                    "Walk-forward failed: {}",
                    truncate_for_user(&format!("{e:#}"), 400)
                ),
            )
        })?;

    let data_start_ms = report.segments.first().map(|s| s.start_time_ms).unwrap_or(0);
    let data_end_ms = report.segments.last().map(|s| s.end_time_ms).unwrap_or(0);

    let mut response = WalkForwardResponse::from_report(request.bot_id, report);
    response.strategy_id = request.strategy_id;

    // Persist every non-preview run to the immutable research log. For
    // strategy runs the stored config hash is the evidence key that the
    // lifecycle transition endpoint checks; for bot runs it documents exactly
    // what was tested. Persistence failure is surfaced (persisted_run_id
    // stays null) but doesn't destroy the computed result.
    if !preview_mode {
        let request_params_hash;
        let (subject_kind, subject_id, config_hash): (&str, Uuid, &str) =
            if let (Some(sid), Some(s)) = (request.strategy_id, &strategy) {
                ("strategy", sid, s.config_hash.as_str())
            } else {
                // preview_mode is false and strategy is None ⇒ bot_id is Some.
                let bot_id = request.bot_id.expect("non-preview walk-forward without strategy has a bot_id");
                request_params_hash =
                    crate::api::strategies::canonical_config_hash(&request.parameters);
                ("bot", bot_id, request_params_hash.as_str())
            };
        let report_json = serde_json::to_string(&response).unwrap_or_default();
        match crate::api::strategies::record_validation_run(
            &app_state.cassandra,
            crate::api::strategies::NewValidationRun {
                user_id,
                subject_kind,
                subject_id,
                kind: "walk_forward",
                symbol: &response.symbol,
                timeframe: &response.timeframe,
                config_hash,
                data_start_ms,
                data_end_ms,
                verdict: &response.verdict,
                report: &report_json,
            },
        )
        .await
        {
            Ok(run_id) => response.persisted_run_id = Some(run_id),
            Err(e) => {
                tracing::warn!(user = %user_id, subject = %subject_id, error = ?e, "create_walk_forward: validation_runs INSERT failed (result still returned; persisted_run_id = null)");
            }
        }
    }

    Ok((StatusCode::OK, Json(response)).into_response())
}

/// GET /api/walk-forward/bot/{bot_id} — the persisted walk-forward history
/// for a bot, newest first. Part of the "no run ever silently disappears"
/// research-log guarantee.
pub async fn list_bot_walk_forwards(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    axum::extract::Path(bot_id): axum::extract::Path<Uuid>,
) -> Result<Response, Response> {
    let user_id = Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))?;
    let runs =
        crate::api::strategies::list_validation_runs(&app_state.cassandra, user_id, "bot", bot_id)
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot = %bot_id, error = ?e, "list_bot_walk_forwards failed");
                err_response(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    &format!(
                        "Failed to list walk-forward history: {}",
                        truncate_for_user(&format!("{e:#}"), 300)
                    ),
                )
            })?;
    Ok(Json(runs).into_response())
}

#[cfg(test)]
mod tests {
    use super::validation_verdict;
    use super::{WalkForwardSegmentResult, WalkForwardSignificance};

    fn segment(i: u32, return_pct: f64, alpha_vs_hold_pct: f64) -> WalkForwardSegmentResult {
        WalkForwardSegmentResult {
            segment_index: i,
            start_time_ms: 0,
            end_time_ms: 0,
            start_date: String::new(),
            end_date: String::new(),
            candles: 100,
            initial_balance: 10_000.0,
            final_balance: 10_000.0 * (1.0 + return_pct / 100.0),
            return_pct,
            buy_hold_return_pct: return_pct - alpha_vs_hold_pct,
            alpha_vs_hold_pct,
            max_drawdown: 0.1,
            sharpe_ratio: Some(1.0),
            total_trades: 10,
            winning_trades: 6,
            losing_trades: 4,
            win_rate: 0.6,
        }
    }

    #[test]
    fn significance_is_deterministic() {
        let segs: Vec<_> = (0..8).map(|i| segment(i, 2.0 + i as f64, 1.0)).collect();
        let a = WalkForwardSignificance::from_segments(&segs);
        let b = WalkForwardSignificance::from_segments(&segs);
        assert_eq!(a.alpha_bootstrap_p_value, b.alpha_bootstrap_p_value);
        assert_eq!(a.probabilistic_sharpe, b.probabilistic_sharpe);
        assert_eq!(a.n_observations, 8);
    }

    #[test]
    fn consistent_positive_alpha_scores_small_p_value() {
        // Alpha positive in all 10 segments with modest spread — the bootstrap
        // should find it very unlikely that the mean alpha ≤ 0.
        let alphas = [2.0, 3.0, 1.5, 2.5, 2.2, 1.8, 2.9, 2.1, 1.6, 2.4];
        let segs: Vec<_> = alphas
            .iter()
            .enumerate()
            .map(|(i, a)| segment(i as u32, 3.0 + *a, *a))
            .collect();
        let sig = WalkForwardSignificance::from_segments(&segs);
        assert!(
            sig.alpha_bootstrap_p_value < 0.01,
            "expected tiny p-value, got {}",
            sig.alpha_bootstrap_p_value
        );
        assert!(sig.probabilistic_sharpe > 0.9);
    }

    #[test]
    fn sign_flipping_alpha_scores_large_p_value() {
        let alphas = [2.0, -2.5, 1.5, -1.8, 2.2, -2.0, 1.6, -1.4];
        let segs: Vec<_> = alphas
            .iter()
            .enumerate()
            .map(|(i, a)| segment(i as u32, *a, *a))
            .collect();
        let sig = WalkForwardSignificance::from_segments(&segs);
        assert!(
            sig.alpha_bootstrap_p_value > 0.2,
            "expected inconclusive p-value, got {}",
            sig.alpha_bootstrap_p_value
        );
    }

    #[test]
    fn validated_requires_majority_oos_positive_alpha_and_robustness() {
        let (label, _) = validation_verdict(72.0, 7, 10, 3.1);
        assert_eq!(label, "Validated");
    }

    #[test]
    fn positive_alpha_but_weak_robustness_is_only_promising() {
        let (label, _) = validation_verdict(50.0, 5, 10, 1.2);
        assert_eq!(label, "Promising");
    }

    #[test]
    fn loses_to_hold_is_likely_no_edge() {
        let (label, _) = validation_verdict(30.0, 2, 10, -1.5);
        assert_eq!(label, "Likely no edge");
    }

    #[test]
    fn thin_evidence_is_unvalidated_not_no_edge() {
        // Beats hold in half the folds (so not "no edge") but with negative
        // alpha and weak robustness (so not "Promising") — genuinely ambiguous.
        let (label, _) = validation_verdict(30.0, 5, 10, -0.2);
        assert_eq!(label, "Unvalidated");
    }

    #[test]
    fn zero_segments_is_unvalidated() {
        let (label, _) = validation_verdict(0.0, 0, 0, 0.0);
        assert_eq!(label, "Unvalidated");
    }
}
