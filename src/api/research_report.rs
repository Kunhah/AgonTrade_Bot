//! Unified research report — the platform's signature artifact.
//!
//! One endpoint runs the full validation battery from a single authoritative
//! config and composes the result into a sectioned, immutable report:
//!
//!   overview → performance → costs → out-of-sample validation (walk-forward
//!   + significance) → tail risk (Monte Carlo) → comparison vs buy & hold →
//!   DECISION (APPROVED / REJECTED / NEEDS MORE DATA, with explicit reasons).
//!
//! Design rules carried from the platform vision:
//!   * Every number comes from the same engines the standalone endpoints use
//!     (`run_strategy_backtest_from_config`, `run_walk_forward_from_config`,
//!     `run_monte_carlo_from_runner_config`) on the same data-loading path —
//!     no metric in the report can disagree with the tools that produced it.
//!   * The decision is a pure function of the evidence (unit-tested); every
//!     check reports pass/warn/fail with a human sentence, so the report
//!     explains WHY, never just a label.
//!   * Non-preview reports are persisted to `validation_runs` immutably. A
//!     strategy report whose walk-forward section passes also writes a
//!     `walk_forward` evidence row, so one APPROVED report is sufficient to
//!     unlock the research → validated transition.

use axum::{
    extract::{Extension, State},
    http::StatusCode,
    response::{IntoResponse, Json, Response},
    Json as JsonBody,
};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::{
    api::backtest::{
        backtest_research_policy_for_tier, err_response, runner_config_from_parameters,
        runner_config_from_saved_bot, truncate_for_user,
    },
    api::strategies::{
        canonical_config_hash, load_strategy_for_run, record_validation_run, NewValidationRun,
        ENGINE_VERSION,
    },
    api::walk_forward::WalkForwardResponse,
    api::AppState,
    brokers::ExecutionCosts,
    research::{
        equity_curve_sigma_per_bar,
        ic::{equal_folds, permutation_ic},
        limit_klines, load_klines_from_runner_config, resolve_costs_from_config,
        run_monte_carlo_from_runner_config, run_strategy_backtest_from_config,
        run_walk_forward_from_config, BacktestReport, MonteCarloReport,
    },
    security::auth::{InternalAdminAccess, UserInfo},
    strategy_lifecycle::PASSING_WALK_FORWARD_VERDICT,
    validation_stats::mean_std,
};

#[derive(Debug, Deserialize)]
pub struct CreateResearchReportRequest {
    /// Report on a strategy entity: uses the STORED config (inline
    /// `parameters` are ignored) and persists the report as a research
    /// artifact for that strategy. Takes precedence over `bot_id`.
    #[serde(default)]
    pub strategy_id: Option<Uuid>,
    /// Report on a saved bot's config.
    #[serde(default)]
    pub bot_id: Option<Uuid>,
    /// Inline runner-config envelope for preview reports (nothing persisted).
    #[serde(default)]
    pub parameters: Value,
    #[serde(default = "default_initial_balance")]
    pub initial_balance: f64,
    /// Walk-forward segments (clamped 3..=12 and by tier policy).
    #[serde(default = "default_segments")]
    pub n_segments: u32,
}

fn default_initial_balance() -> f64 {
    10_000.0
}

fn default_segments() -> u32 {
    6
}

// ─────────────────────────── report sections ───────────────────────────

#[derive(Debug, Serialize)]
pub struct OverviewSection {
    pub name: String,
    /// The strategy's economic rationale, verbatim from its description.
    /// Empty for bot/preview reports — the report can't invent a thesis.
    pub description: Option<String>,
    /// 'alpha' | 'risk_overlay' | null for bot/preview reports.
    pub category: Option<String>,
    pub symbol: String,
    pub timeframe: String,
    pub candles: usize,
    pub window_months: f64,
    pub initial_balance: f64,
}

#[derive(Debug, Serialize)]
pub struct PerformanceSection {
    pub return_pct: f64,
    pub monthly_return_pct: Option<f64>,
    pub cagr_pct: Option<f64>,
    pub sharpe_ratio: Option<f64>,
    pub sortino_ratio: Option<f64>,
    pub calmar_ratio: Option<f64>,
    pub win_rate: f64,
    pub profit_factor: Option<f64>,
    pub expectancy: Option<f64>,
    pub max_drawdown: f64,
    /// Annualized volatility of the strategy's own equity curve, in %.
    pub volatility_annualized_pct: Option<f64>,
    pub total_trades: u32,
    pub round_trips: u32,
    pub winning_trades: u32,
    pub losing_trades: u32,
    pub final_balance: f64,
}

#[derive(Debug, Serialize)]
pub struct CostsSection {
    /// Effective per-side execution cost (fee + slippage) in bps, as resolved
    /// from the config / broker schedule and actually charged in the backtest.
    pub per_side_cost_bps: f64,
    pub gas_cost_quote: f64,
    pub funding_bps_per_day: f64,
    /// Total spread/slippage/fees deducted over the window, in quote.
    pub slippage_paid: f64,
    /// Total funding deducted over the window, in quote.
    pub funding_paid: f64,
    /// (slippage_paid + funding_paid) as % of initial balance — how much of
    /// the account the strategy spent on execution over this window.
    pub cost_drag_pct: f64,
}

#[derive(Debug, Serialize)]
pub struct RiskSection {
    pub max_drawdown: f64,
    pub worst_segment_drawdown: f64,
    pub liquidations: u32,
    pub stop_loss_hits: u32,
    pub take_profit_hits: u32,
    // Monte-Carlo tail metrics (positive loss fractions). None when the MC
    // section could not run.
    pub var_95: Option<f64>,
    pub var_99: Option<f64>,
    pub cvar_95: Option<f64>,
    pub cvar_99: Option<f64>,
    pub mc_loss_probability: Option<f64>,
}

#[derive(Debug, Serialize)]
pub struct ComparisonSection {
    pub buy_hold_return_pct: f64,
    pub buy_hold_final_balance: f64,
    pub alpha_vs_hold_pct: f64,
    pub wf_mean_alpha_pct: f64,
    pub wf_segments_beating_hold: u32,
    pub wf_total_segments: u32,
}

#[derive(Debug, Serialize)]
pub struct CausalitySection {
    /// The structural no-look-ahead guarantees the engine enforces by
    /// construction — stated so the report documents its own methodology.
    pub engine_guarantees: Vec<&'static str>,
    /// Timing-skill permutation test. `None` when not computable (too little
    /// data or near-constant exposure).
    pub permutation: Option<PermutationCausality>,
}

/// Circular-shift permutation test of the strategy's realized market timing.
///
/// The strategy's per-bar exposure is implied from its equity curve
/// (bar P&L ÷ asset bar return) and correlated with the asset's bar returns;
/// the null distribution comes from circularly shifting the exposure series
/// against the returns, which destroys timing while preserving both series'
/// autocorrelation. A small p-value means the strategy's positioning lines up
/// with returns better than a time-shifted version of itself — timing skill
/// that luck plus autocorrelation can't explain.
#[derive(Debug, Clone, Serialize)]
pub struct PermutationCausality {
    pub observed_ic: f64,
    /// Typical |IC| pure noise produces on this data (mean over permutations).
    pub null_mean_abs: f64,
    /// Noise ceiling: 95th percentile |IC| under the null.
    pub null_p95_abs: f64,
    /// Two-sided permutation p-value (Phipson–Smyth +1 correction).
    pub p_value: f64,
    pub n_bars: usize,
    pub n_permutations: usize,
    pub note: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct DecisionCheck {
    /// Stable machine key, e.g. "out_of_sample_robustness".
    pub name: &'static str,
    /// "pass" | "warn" | "fail"
    pub status: &'static str,
    /// One human sentence of evidence.
    pub detail: String,
}

#[derive(Debug, Serialize)]
pub struct DecisionSection {
    /// "APPROVED" | "REJECTED" | "NEEDS_MORE_DATA"
    pub verdict: &'static str,
    /// The sentences that justify the verdict, in order of importance.
    pub reasons: Vec<String>,
    pub checks: Vec<DecisionCheck>,
}

#[derive(Debug, Serialize)]
pub struct ResearchReportResponse {
    /// Persisted research-log id. `None` for preview runs or if the log write
    /// failed.
    pub report_run_id: Option<Uuid>,
    /// Id of the additionally-persisted walk-forward evidence row (strategy
    /// reports whose walk-forward verdict passes). This is what the
    /// research → validated transition checks.
    pub walk_forward_run_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub bot_id: Option<Uuid>,
    pub config_hash: String,
    pub engine_version: &'static str,
    pub generated_at: DateTime<Utc>,
    pub overview: OverviewSection,
    pub performance: PerformanceSection,
    pub costs: CostsSection,
    /// Methodology guarantees + timing-skill permutation test.
    pub causality: CausalitySection,
    /// Full walk-forward result including per-segment table, plain verdict
    /// and the statistical-significance block.
    pub validation: WalkForwardResponse,
    pub risk: RiskSection,
    pub comparison: ComparisonSection,
    /// `None` when Monte Carlo could not run (e.g. too little history); the
    /// decision then treats tail risk as unverified, not as passing.
    pub monte_carlo: Option<MonteCarloReport>,
    pub decision: DecisionSection,
}

// ─────────────────────────── decision logic ───────────────────────────

/// Everything the verdict depends on, extracted so the rule set is a pure,
/// unit-testable function of the evidence.
#[derive(Debug, Clone)]
pub struct DecisionInputs {
    pub wf_verdict: String,
    pub wf_mean_alpha_pct: f64,
    pub alpha_p_value: f64,
    /// Timing-skill permutation p-value; `None` when the test couldn't run.
    pub perm_p_value: Option<f64>,
    pub backtest_alpha_pct: f64,
    pub profit_factor: Option<f64>,
    pub expectancy: Option<f64>,
    pub total_trades: u32,
    pub window_months: f64,
    pub n_segments: u32,
    pub max_drawdown: f64,
    pub mc_cvar_95: Option<f64>,
}

const PASS: &str = "pass";
const WARN: &str = "warn";
const FAIL: &str = "fail";

/// The platform's decision rules. Conservative by design: APPROVED means
/// "every dimension of evidence supports this strategy on this exact config";
/// anything ambiguous is NEEDS_MORE_DATA, and a missing edge is REJECTED.
pub fn decide(i: &DecisionInputs) -> DecisionSection {
    // Checks are ordered most-decisive first — the same order the UI shows
    // them: causal timing, statistical significance, walk-forward, baseline,
    // costs, tail risk, data.
    let mut checks: Vec<DecisionCheck> = Vec::with_capacity(7);

    // 0. Causal timing skill (permutation test). Deliberately never a
    //    REJECTED driver: circular-shift permutation has low power against
    //    low-turnover strategies (a slow trend follower's edge survives
    //    shifting poorly even when real), so the bootstrap + walk-forward
    //    carry the rejection weight. A clearly-luck result (p > 0.5) still
    //    blocks APPROVED.
    checks.push(match i.perm_p_value {
        Some(p) if p < 0.05 => DecisionCheck {
            name: "causal_timing_permutation",
            status: PASS,
            detail: format!(
                "Permutation p-value {p:.3}: the strategy's market timing beats time-shifted copies of itself — skill, not autocorrelation luck."
            ),
        },
        Some(p) if p <= 0.5 => DecisionCheck {
            name: "causal_timing_permutation",
            status: WARN,
            detail: format!(
                "Permutation p-value {p:.3}: timing skill not statistically distinguishable from shifted-copy luck (low power for low-turnover strategies)."
            ),
        },
        Some(p) => DecisionCheck {
            name: "causal_timing_permutation",
            status: FAIL,
            detail: format!(
                "Permutation p-value {p:.3}: the strategy's timing is indistinguishable from randomly shifted exposure."
            ),
        },
        None => DecisionCheck {
            name: "causal_timing_permutation",
            status: WARN,
            detail: "Timing permutation test not computable (too little data or near-constant exposure).".into(),
        },
    });

    // 1. Out-of-sample robustness (walk-forward verdict).
    checks.push(match i.wf_verdict.as_str() {
        "Validated" => DecisionCheck {
            name: "out_of_sample_robustness",
            status: PASS,
            detail: "Walk-forward verdict is Validated: the edge held in a clear majority of unseen periods.".into(),
        },
        "Promising" => DecisionCheck {
            name: "out_of_sample_robustness",
            status: WARN,
            detail: "Walk-forward verdict is only Promising: mixed out-of-sample evidence.".into(),
        },
        "Likely no edge" => DecisionCheck {
            name: "out_of_sample_robustness",
            status: FAIL,
            detail: "Walk-forward verdict is 'Likely no edge': buy & hold was as good or better out-of-sample.".into(),
        },
        other => DecisionCheck {
            name: "out_of_sample_robustness",
            status: WARN,
            detail: format!("Walk-forward verdict is '{other}': not enough out-of-sample evidence either way."),
        },
    });

    // 2. Statistical significance (bootstrap p on per-segment alpha).
    checks.push(if i.alpha_p_value < 0.05 {
        DecisionCheck {
            name: "statistical_significance",
            status: PASS,
            detail: format!(
                "Bootstrap p-value {:.3}: the average out-of-sample alpha is unlikely to be luck.",
                i.alpha_p_value
            ),
        }
    } else if i.alpha_p_value <= 0.35 {
        DecisionCheck {
            name: "statistical_significance",
            status: WARN,
            detail: format!(
                "Bootstrap p-value {:.3}: suggestive but not statistically significant (few out-of-sample segments = low power).",
                i.alpha_p_value
            ),
        }
    } else {
        DecisionCheck {
            name: "statistical_significance",
            status: FAIL,
            detail: format!(
                "Bootstrap p-value {:.3}: the out-of-sample alpha is statistically indistinguishable from zero.",
                i.alpha_p_value
            ),
        }
    });

    // 3. Beats buy & hold — the honest baseline, both in-sample and OOS.
    let bt_beats = i.backtest_alpha_pct > 0.0;
    let wf_beats = i.wf_mean_alpha_pct > 0.0;
    checks.push(match (bt_beats, wf_beats) {
        (true, true) => DecisionCheck {
            name: "beats_buy_and_hold",
            status: PASS,
            detail: format!(
                "Beat buy & hold over the full window ({:+.2}% alpha) and on average out-of-sample ({:+.2}%).",
                i.backtest_alpha_pct, i.wf_mean_alpha_pct
            ),
        },
        (true, false) | (false, true) => DecisionCheck {
            name: "beats_buy_and_hold",
            status: WARN,
            detail: format!(
                "Inconsistent vs buy & hold: {:+.2}% alpha full-window, {:+.2}% average out-of-sample.",
                i.backtest_alpha_pct, i.wf_mean_alpha_pct
            ),
        },
        (false, false) => DecisionCheck {
            name: "beats_buy_and_hold",
            status: FAIL,
            detail: format!(
                "Never beat buy & hold ({:+.2}% full-window alpha, {:+.2}% out-of-sample). Holding would have done better.",
                i.backtest_alpha_pct, i.wf_mean_alpha_pct
            ),
        },
    });

    // 4. Survives costs (fees/slippage/funding already charged in the engine;
    //    this checks the residual per-trade economics).
    checks.push(match (i.profit_factor, i.expectancy) {
        (Some(pf), Some(e)) if pf >= 1.05 && e > 0.0 => DecisionCheck {
            name: "survives_costs",
            status: PASS,
            detail: format!(
                "Profit factor {pf:.2} with {e:+.2} expectancy per closed trade, net of all modeled costs."
            ),
        },
        (Some(pf), _) if pf < 0.95 => DecisionCheck {
            name: "survives_costs",
            status: FAIL,
            detail: format!(
                "Profit factor {pf:.2} after costs: gross losses exceed gross profits."
            ),
        },
        (_, Some(e)) if e < 0.0 => DecisionCheck {
            name: "survives_costs",
            status: FAIL,
            detail: format!("Negative expectancy ({e:+.2} per closed trade) after costs."),
        },
        (Some(pf), _) => DecisionCheck {
            name: "survives_costs",
            status: WARN,
            detail: format!("Profit factor {pf:.2}: barely above break-even after costs."),
        },
        (None, _) => DecisionCheck {
            name: "survives_costs",
            status: WARN,
            detail: "Per-trade economics not computable on this engine path (no closed-trade ledger)."
                .into(),
        },
    });

    // 5. Tail risk (historical max drawdown + Monte-Carlo CVaR).
    let cvar_bad = i.mc_cvar_95.map(|c| c >= 0.5).unwrap_or(false);
    checks.push(if i.max_drawdown < 0.30 && !cvar_bad {
        let mc_note = match i.mc_cvar_95 {
            Some(c) => format!(" Monte-Carlo CVaR95 {:.0}%.", c * 100.0),
            None => " Monte Carlo unavailable — tail risk only partially verified.".to_string(),
        };
        DecisionCheck {
            name: "tail_risk",
            status: if i.mc_cvar_95.is_some() { PASS } else { WARN },
            detail: format!(
                "Max drawdown {:.1}% over the window.{mc_note}",
                i.max_drawdown * 100.0
            ),
        }
    } else if i.max_drawdown < 0.50 && !cvar_bad {
        DecisionCheck {
            name: "tail_risk",
            status: WARN,
            detail: format!(
                "Max drawdown {:.1}% — sizeable; position sizing must account for it.",
                i.max_drawdown * 100.0
            ),
        }
    } else {
        DecisionCheck {
            name: "tail_risk",
            status: FAIL,
            detail: format!(
                "Severe tail risk: max drawdown {:.1}%{}.",
                i.max_drawdown * 100.0,
                i.mc_cvar_95
                    .map(|c| format!(", Monte-Carlo CVaR95 {:.0}%", c * 100.0))
                    .unwrap_or_default()
            ),
        }
    });

    // 6. Data sufficiency — the NEEDS_MORE_DATA driver.
    checks.push(
        if i.window_months >= 12.0 && i.total_trades >= 30 && i.n_segments >= 5 {
            DecisionCheck {
                name: "data_sufficiency",
                status: PASS,
                detail: format!(
                    "{:.1} months of data, {} trades, {} out-of-sample segments.",
                    i.window_months, i.total_trades, i.n_segments
                ),
            }
        } else if i.window_months >= 6.0 && i.total_trades >= 15 {
            DecisionCheck {
                name: "data_sufficiency",
                status: WARN,
                detail: format!(
                    "Thin evidence base: {:.1} months, {} trades, {} segments — roughly one market regime.",
                    i.window_months, i.total_trades, i.n_segments
                ),
            }
        } else {
            DecisionCheck {
                name: "data_sufficiency",
                status: FAIL,
                detail: format!(
                    "Insufficient evidence: {:.1} months of data and {} trades cannot support a deployment decision.",
                    i.window_months, i.total_trades
                ),
            }
        },
    );

    // ── Verdict synthesis ──
    // REJECTED: an edge check failed — the evidence contradicts a deployable
    //   edge (statistical checks can't reject alone; they have low power).
    // APPROVED: every deterministic check passes outright AND no check of any
    //   kind failed. The two low-power statistical tests (bootstrap,
    //   permutation) may sit at "warn" without blocking, but a fail on either
    //   still blocks. Unverified evidence (e.g. Monte Carlo unavailable)
    //   yields a warn and therefore NEEDS_MORE_DATA — approval is never
    //   granted on evidence that wasn't checked.
    let get = |name: &str| checks.iter().find(|c| c.name == name).unwrap().clone();
    let edge_failed = [
        get("out_of_sample_robustness"),
        get("beats_buy_and_hold"),
        get("survives_costs"),
    ]
    .iter()
    .any(|c| c.status == FAIL);
    let any_failed = checks.iter().any(|c| c.status == FAIL);
    let required_pass = [
        "out_of_sample_robustness",
        "beats_buy_and_hold",
        "survives_costs",
        "tail_risk",
        "data_sufficiency",
    ]
    .iter()
    .all(|name| get(name).status == PASS);

    let (verdict, reasons) = if edge_failed {
        let mut reasons: Vec<String> = checks
            .iter()
            .filter(|c| c.status == FAIL)
            .map(|c| c.detail.clone())
            .collect();
        reasons.insert(
            0,
            "The evidence contradicts a deployable edge on this configuration.".to_string(),
        );
        ("REJECTED", reasons)
    } else if required_pass && !any_failed {
        let mut reasons: Vec<String> = checks
            .iter()
            .filter(|c| c.status == PASS)
            .map(|c| c.detail.clone())
            .collect();
        reasons.insert(
            0,
            "All core evidence supports this strategy on this exact configuration. Next step: paper trading — approval is not a guarantee of future returns.".to_string(),
        );
        ("APPROVED", reasons)
    } else {
        let mut reasons: Vec<String> = checks
            .iter()
            .filter(|c| c.status != PASS)
            .map(|c| c.detail.clone())
            .collect();
        reasons.insert(
            0,
            "The evidence is not yet conclusive in either direction. Extend the data window, re-validate, or refine the configuration.".to_string(),
        );
        ("NEEDS_MORE_DATA", reasons)
    };

    DecisionSection {
        verdict,
        reasons,
        checks,
    }
}

// ─────────────────────────── handler ───────────────────────────

pub async fn create_research_report(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Extension(internal_admin): Extension<InternalAdminAccess>,
    JsonBody(request): JsonBody<CreateResearchReportRequest>,
) -> Result<Response, Response> {
    let preview_mode = request.bot_id.is_none() && request.strategy_id.is_none();

    tracing::info!(
        sub = %user.id,
        tier = ?user.tier,
        strategy_id = ?request.strategy_id,
        bot_id = ?request.bot_id,
        preview = preview_mode,
        "create_research_report: handler entered"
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

    // The report is a walk-forward plus extras, so it shares the walk-forward
    // tier policy (access + segment cap).
    let policy = backtest_research_policy_for_tier(&user.tier);
    if !policy.allow_walk_forward && !internal_admin.0 {
        return Err(err_response(
            StatusCode::BAD_REQUEST,
            "Research reports are temporarily unavailable for your account.",
        ));
    }
    let n_segments = if internal_admin.0 {
        request.n_segments.clamp(3, 12) as usize
    } else {
        request
            .n_segments
            .clamp(3, policy.max_walk_forward_segments.min(12)) as usize
    };

    let user_id = Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))?;

    let strategy = match request.strategy_id {
        Some(sid) => Some(load_strategy_for_run(&app_state, user_id, sid).await?),
        None => None,
    };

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

    let mut runner_config =
        runner_config_from_parameters(params_source, symbol, interval, request.initial_balance);
    if runner_config.is_none() && strategy.is_none() {
        if let Some(bot_id) = request.bot_id {
            runner_config = Some(
                runner_config_from_saved_bot(&app_state.cassandra, bot_id, request.initial_balance)
                    .await?,
            );
        }
    }
    let mut runner_config = runner_config.ok_or_else(|| {
        err_response(
            StatusCode::BAD_REQUEST,
            "A research report requires a strategy_id, a saved bot_id, or an inline bot envelope.",
        )
    })?;
    // Tenancy: client-supplied `feature_specs` (inline parameters or a saved
    // bot) resolve to `past_data/user_{id}/…` in the frame builder. Reject any
    // spec naming another user's namespace and rewrite Custom specs onto the
    // caller, so a crafted config can't read another tenant's dataset.
    if let Some(specs) = runner_config
        .bot
        .indicator_config
        .ml_config
        .feature_specs
        .as_deref_mut()
    {
        crate::api::research_data::resolve_spec_tenancy(specs, user_id)?;
    }

    // MC projects from the same balance the report analyzes.
    runner_config.monte_carlo.initial_balance = request.initial_balance;

    let config_hash = match &strategy {
        Some(s) => s.config_hash.clone(),
        None => canonical_config_hash(params_source),
    };
    let strategy_meta = strategy
        .as_ref()
        .map(|s| (s.name.clone(), s.description.clone(), s.category.clone()));

    // ── Run the battery. One blocking task: backtest → causal permutation →
    // walk-forward → MC → compose. ──
    let strategy_id = request.strategy_id;
    let bot_id = request.bot_id;
    let initial_balance = request.initial_balance;
    let compute_config = runner_config.clone();
    let compute_hash = config_hash.clone();
    let mut response = tokio::task::spawn_blocking(move || {
        build_report_blocking(
            &compute_config,
            strategy_id,
            bot_id,
            strategy_meta,
            compute_hash,
            initial_balance,
            n_segments,
        )
    })
    .await
    .map_err(|e| {
        tracing::error!(error = ?e, "create_research_report: blocking task panicked");
        err_response(
            StatusCode::INTERNAL_SERVER_ERROR,
            "Report computation failed (internal panic).",
        )
    })?
    .map_err(|e| {
        tracing::warn!(error = %e, "create_research_report: compute failed");
        err_response(
            StatusCode::BAD_REQUEST,
            &format!(
                "Report computation failed: {}",
                truncate_for_user(&format!("{e:#}"), 400)
            ),
        )
    })?;

    // ── Persist (non-preview): the report itself, plus — when the strategy's
    // walk-forward section passes — a walk_forward evidence row so this
    // report unlocks the research → validated transition. ──
    if !preview_mode {
        let (subject_kind, subject_id) = if let Some(sid) = request.strategy_id {
            ("strategy", sid)
        } else {
            (
                "bot",
                request
                    .bot_id
                    .expect("non-preview report without strategy has a bot_id"),
            )
        };

        if subject_kind == "strategy" && response.validation.verdict == PASSING_WALK_FORWARD_VERDICT
        {
            let wf_json = serde_json::to_string(&response.validation).unwrap_or_default();
            match record_validation_run(
                &app_state.cassandra,
                NewValidationRun {
                    user_id,
                    subject_kind,
                    subject_id,
                    kind: "walk_forward",
                    symbol: &response.validation.symbol,
                    timeframe: &response.validation.timeframe,
                    config_hash: &response.config_hash,
                    data_start_ms: response
                        .validation
                        .segments
                        .first()
                        .map(|s| s.start_time_ms)
                        .unwrap_or(0),
                    data_end_ms: response
                        .validation
                        .segments
                        .last()
                        .map(|s| s.end_time_ms)
                        .unwrap_or(0),
                    verdict: &response.validation.verdict,
                    report: &wf_json,
                },
            )
            .await
            {
                Ok(id) => response.walk_forward_run_id = Some(id),
                Err(e) => {
                    tracing::warn!(user = %user_id, error = ?e, "create_research_report: walk_forward evidence INSERT failed");
                }
            }
        }

        let report_json = serde_json::to_string(&response).unwrap_or_default();
        match record_validation_run(
            &app_state.cassandra,
            NewValidationRun {
                user_id,
                subject_kind,
                subject_id,
                kind: "research_report",
                symbol: &response.overview.symbol,
                timeframe: &response.overview.timeframe,
                config_hash: &response.config_hash,
                data_start_ms: response
                    .validation
                    .segments
                    .first()
                    .map(|s| s.start_time_ms)
                    .unwrap_or(0),
                data_end_ms: response
                    .validation
                    .segments
                    .last()
                    .map(|s| s.end_time_ms)
                    .unwrap_or(0),
                verdict: response.decision.verdict,
                report: &report_json,
            },
        )
        .await
        {
            Ok(id) => response.report_run_id = Some(id),
            Err(e) => {
                tracing::warn!(user = %user_id, error = ?e, "create_research_report: report INSERT failed (result still returned)");
            }
        }

        // Per-member attribution in the org compliance log: teams see who ran
        // which report and what the verdict was. Best-effort.
        crate::api::governance::record_org_events_best_effort(
            &app_state.pg_pool,
            user_id,
            "research.report_created",
            subject_kind,
            serde_json::json!({
                "subject_id": subject_id,
                "report_run_id": response.report_run_id,
                "symbol": response.overview.symbol,
                "verdict": response.decision.verdict,
                "config_hash": response.config_hash,
            }),
        )
        .await;
    }

    Ok((StatusCode::OK, Json(response)).into_response())
}

/// The full battery + composition, synchronous. Shared by the user-facing
/// handler (via spawn_blocking) and the catalog revalidator — one code path,
/// so a catalog badge can never come from different math than a user report.
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_report_blocking(
    runner_config: &crate::research::HistoricalRunnerConfig,
    strategy_id: Option<Uuid>,
    bot_id: Option<Uuid>,
    strategy_meta: Option<(String, Option<String>, String)>,
    config_hash: String,
    initial_balance: f64,
    n_segments: usize,
) -> anyhow::Result<ResearchReportResponse> {
    let backtest = run_strategy_backtest_from_config(runner_config)?;
    // Timing-skill permutation: implied per-bar exposure vs asset bar returns,
    // circular-shift null. Best-effort (None when not computable); uses the
    // same klines the backtest ran on.
    let closes: Vec<f64> = limit_klines(
        load_klines_from_runner_config(runner_config)?,
        runner_config.max_candles,
    )
    .iter()
    .map(|k| {
        use rust_decimal::prelude::ToPrimitive;
        k.close.to_f64().unwrap_or(0.0)
    })
    .collect();
    let permutation = timing_permutation(&backtest.equity_curve, &closes);
    let wf = run_walk_forward_from_config(runner_config, n_segments)?;
    // MC is best-effort: a failed projection degrades the tail-risk check to
    // "unverified", it doesn't destroy the report.
    let mc = run_monte_carlo_from_runner_config(runner_config).ok();
    let validation = WalkForwardResponse::from_report(bot_id, wf);
    let resolved_costs = resolve_costs_from_config(runner_config);
    Ok(compose_report(
        strategy_id,
        bot_id,
        strategy_meta,
        config_hash,
        initial_balance,
        &backtest,
        permutation,
        validation,
        mc,
        &resolved_costs,
    ))
}

#[allow(clippy::too_many_arguments)]
fn compose_report(
    strategy_id: Option<Uuid>,
    bot_id: Option<Uuid>,
    strategy_meta: Option<(String, Option<String>, String)>,
    config_hash: String,
    initial_balance: f64,
    backtest: &BacktestReport,
    permutation: Option<PermutationCausality>,
    validation: WalkForwardResponse,
    monte_carlo: Option<MonteCarloReport>,
    resolved_costs: &ExecutionCosts,
) -> ResearchReportResponse {
    let window_months = if backtest.bars_per_year > 0.0 {
        backtest.candles as f64 / backtest.bars_per_year * 12.0
    } else {
        0.0
    };
    let monthly_return_pct = if window_months >= 1.0 && backtest.return_pct > -100.0 {
        Some(((1.0 + backtest.return_pct / 100.0).powf(1.0 / window_months) - 1.0) * 100.0)
    } else {
        None
    };
    let volatility_annualized_pct = equity_curve_sigma_per_bar(&backtest.equity_curve)
        .map(|s| s * backtest.bars_per_year.max(1.0).sqrt() * 100.0);

    let (name, description, category) = match strategy_meta {
        Some((n, d, c)) => (n, d, Some(c)),
        None => (
            format!("{} {} config", backtest.symbol, backtest.timeframe),
            None,
            None,
        ),
    };

    let worst_segment_drawdown = validation.worst_drawdown_pct;
    let cost_drag_pct = if initial_balance > 0.0 {
        (backtest.slippage_paid + backtest.funding_paid) / initial_balance * 100.0
    } else {
        0.0
    };
    // The exact cost model the engine charged, not an estimate: `rate` is the
    // combined fee+slippage fraction per side.
    let per_side_cost_bps = resolved_costs.rate * 10_000.0;

    let decision = decide(&DecisionInputs {
        wf_verdict: validation.verdict.clone(),
        wf_mean_alpha_pct: validation.mean_alpha_pct,
        alpha_p_value: validation.significance.alpha_bootstrap_p_value,
        perm_p_value: permutation.as_ref().map(|p| p.p_value),
        backtest_alpha_pct: backtest.alpha_vs_hold_pct,
        profit_factor: backtest.profit_factor,
        expectancy: backtest.expectancy,
        total_trades: backtest.total_trades,
        window_months,
        n_segments: validation.n_segments,
        max_drawdown: backtest.max_drawdown,
        mc_cvar_95: monte_carlo.as_ref().and_then(|m| m.cvar_95),
    });

    ResearchReportResponse {
        report_run_id: None,
        walk_forward_run_id: None,
        strategy_id,
        bot_id,
        config_hash,
        engine_version: ENGINE_VERSION,
        generated_at: Utc::now(),
        overview: OverviewSection {
            name,
            description,
            category,
            symbol: backtest.symbol.clone(),
            timeframe: backtest.timeframe.clone(),
            candles: backtest.candles,
            window_months,
            initial_balance,
        },
        performance: PerformanceSection {
            return_pct: backtest.return_pct,
            monthly_return_pct,
            cagr_pct: backtest.cagr_pct,
            sharpe_ratio: backtest.sharpe_ratio,
            sortino_ratio: backtest.sortino_ratio,
            calmar_ratio: backtest.calmar_ratio,
            win_rate: backtest.win_rate,
            profit_factor: backtest.profit_factor,
            expectancy: backtest.expectancy,
            max_drawdown: backtest.max_drawdown,
            volatility_annualized_pct,
            total_trades: backtest.total_trades,
            round_trips: backtest.round_trips,
            winning_trades: backtest.winning_trades,
            losing_trades: backtest.losing_trades,
            final_balance: backtest.final_balance,
        },
        costs: CostsSection {
            per_side_cost_bps,
            gas_cost_quote: resolved_costs.gas_cost_quote,
            funding_bps_per_day: resolved_costs.funding_bps_per_day,
            slippage_paid: backtest.slippage_paid,
            funding_paid: backtest.funding_paid,
            cost_drag_pct,
        },
        causality: CausalitySection {
            engine_guarantees: vec![
                "Indicators and signals are computed only from bars that closed before each decision — no look-ahead by construction.",
                "Walk-forward segments are evaluated out-of-sample with no parameter re-fitting between segments.",
                "All costs (fees, slippage, funding, liquidation) are charged inside the simulation, never adjusted afterwards.",
                "The timing permutation compares the strategy against circularly time-shifted copies of its own exposure, preserving autocorrelation in the null.",
            ],
            permutation,
        },
        risk: RiskSection {
            max_drawdown: backtest.max_drawdown,
            worst_segment_drawdown,
            liquidations: backtest.liquidations,
            stop_loss_hits: backtest.stop_loss_hits,
            take_profit_hits: backtest.take_profit_hits,
            var_95: monte_carlo.as_ref().and_then(|m| m.var_95),
            var_99: monte_carlo.as_ref().and_then(|m| m.var_99),
            cvar_95: monte_carlo.as_ref().and_then(|m| m.cvar_95),
            cvar_99: monte_carlo.as_ref().and_then(|m| m.cvar_99),
            mc_loss_probability: monte_carlo.as_ref().map(|m| m.loss_rate),
        },
        comparison: ComparisonSection {
            buy_hold_return_pct: backtest.buy_hold_return_pct,
            buy_hold_final_balance: backtest.buy_hold_final_balance,
            alpha_vs_hold_pct: backtest.alpha_vs_hold_pct,
            wf_mean_alpha_pct: validation.mean_alpha_pct,
            wf_segments_beating_hold: validation.segments_beating_hold,
            wf_total_segments: validation.total_periods,
        },
        monte_carlo: monte_carlo.map(strip_mc_bulk),
        validation,
        decision,
    }
}

/// Drop the histogram from the embedded MC (it's a projection visual, not
/// evidence) to keep stored artifacts lean. Everything decision-relevant
/// (percentiles, VaR/CVaR, loss rate) stays.
fn strip_mc_bulk(mut mc: MonteCarloReport) -> MonteCarloReport {
    mc.outcome_histogram = Vec::new();
    mc
}

const PERMUTATION_COUNT: usize = 500;
const PERMUTATION_SEED: u64 = 0x0C_A0_5A_11; // fixed: reports are documents, not dice rolls

/// Timing-skill permutation test (see [`PermutationCausality`]). Returns
/// `None` when the equity curve / price series are too short, or when the
/// implied exposure barely varies (nothing to permute — e.g. a hold-forever
/// or never-trades config).
pub fn timing_permutation(equity_curve: &[f64], closes: &[f64]) -> Option<PermutationCausality> {
    let n = equity_curve.len().min(closes.len());
    if n < 200 {
        return None;
    }
    let mut exposure = Vec::with_capacity(n - 1);
    let mut asset = Vec::with_capacity(n - 1);
    for t in 1..n {
        if closes[t - 1] <= 0.0 || closes[t] <= 0.0 || equity_curve[t - 1] <= 0.0 {
            continue;
        }
        let ra = closes[t] / closes[t - 1] - 1.0;
        let rs = equity_curve[t] / equity_curve[t - 1] - 1.0;
        // Skip flat bars: exposure is unidentifiable when the asset didn't move.
        if ra.abs() < 1e-9 {
            continue;
        }
        // Implied exposure this bar: strategy return per unit of asset return.
        // Clamped so a near-zero denominator can't manufacture huge leverage.
        exposure.push((rs / ra).clamp(-3.0, 3.0));
        asset.push(ra);
    }
    if exposure.len() < 100 {
        return None;
    }
    let (_, exposure_std) = mean_std(&exposure);
    if exposure_std < 1e-6 {
        return None;
    }
    let folds = equal_folds(exposure.len(), 4);
    let perm = permutation_ic(
        &exposure,
        &asset,
        &folds,
        25,
        PERMUTATION_COUNT,
        PERMUTATION_SEED,
    );
    Some(PermutationCausality {
        observed_ic: perm.observed_ic,
        null_mean_abs: perm.null_mean_abs,
        null_p95_abs: perm.null_p95_abs,
        p_value: perm.p_value,
        n_bars: exposure.len(),
        n_permutations: PERMUTATION_COUNT,
        note: "Exposure is implied from the equity curve, so fees add noise; low-turnover strategies test with low power. Interpret alongside the walk-forward and bootstrap results.".to_string(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn strong_inputs() -> DecisionInputs {
        DecisionInputs {
            wf_verdict: "Validated".into(),
            wf_mean_alpha_pct: 3.0,
            alpha_p_value: 0.02,
            perm_p_value: Some(0.01),
            backtest_alpha_pct: 12.0,
            profit_factor: Some(1.6),
            expectancy: Some(14.0),
            total_trades: 120,
            window_months: 24.0,
            n_segments: 6,
            max_drawdown: 0.18,
            mc_cvar_95: Some(0.22),
        }
    }

    #[test]
    fn strong_evidence_is_approved() {
        let d = decide(&strong_inputs());
        assert_eq!(d.verdict, "APPROVED");
        assert!(d.checks.iter().all(|c| c.status != "fail"));
        assert!(!d.reasons.is_empty());
    }

    #[test]
    fn no_edge_is_rejected() {
        let mut i = strong_inputs();
        i.wf_verdict = "Likely no edge".into();
        i.wf_mean_alpha_pct = -2.0;
        i.backtest_alpha_pct = -5.0;
        let d = decide(&i);
        assert_eq!(d.verdict, "REJECTED");
        // Rejections must explain themselves.
        assert!(d.reasons.len() >= 2);
    }

    #[test]
    fn losing_to_costs_is_rejected_even_with_gross_edge() {
        let mut i = strong_inputs();
        i.profit_factor = Some(0.85);
        i.expectancy = Some(-3.0);
        let d = decide(&i);
        assert_eq!(d.verdict, "REJECTED");
    }

    #[test]
    fn thin_data_is_needs_more_data_not_approved() {
        let mut i = strong_inputs();
        i.window_months = 4.0;
        i.total_trades = 9;
        let d = decide(&i);
        assert_eq!(d.verdict, "NEEDS_MORE_DATA");
    }

    #[test]
    fn promising_but_insignificant_is_needs_more_data() {
        let mut i = strong_inputs();
        i.wf_verdict = "Promising".into();
        i.alpha_p_value = 0.25;
        let d = decide(&i);
        assert_eq!(d.verdict, "NEEDS_MORE_DATA");
    }

    #[test]
    fn severe_drawdown_blocks_approval() {
        let mut i = strong_inputs();
        i.max_drawdown = 0.65;
        let d = decide(&i);
        // Tail-risk failure isn't an edge failure — the strategy makes money —
        // but it cannot be APPROVED as-is.
        assert_eq!(d.verdict, "NEEDS_MORE_DATA");
        assert!(d
            .checks
            .iter()
            .any(|c| c.name == "tail_risk" && c.status == "fail"));
    }

    #[test]
    fn checks_are_ordered_most_important_first() {
        let d = decide(&strong_inputs());
        let order: Vec<&str> = d.checks.iter().map(|c| c.name).collect();
        assert_eq!(
            order,
            vec![
                "causal_timing_permutation",
                "out_of_sample_robustness",
                "statistical_significance",
                "beats_buy_and_hold",
                "survives_costs",
                "tail_risk",
                "data_sufficiency",
            ]
        );
    }

    #[test]
    fn luck_level_permutation_blocks_approval_but_does_not_reject() {
        let mut i = strong_inputs();
        i.perm_p_value = Some(0.8);
        let d = decide(&i);
        assert_eq!(d.verdict, "NEEDS_MORE_DATA");
        assert!(d
            .checks
            .iter()
            .any(|c| c.name == "causal_timing_permutation" && c.status == "fail"));
    }

    #[test]
    fn uncomputable_permutation_is_a_warning_not_a_blocker_class_of_fail() {
        let mut i = strong_inputs();
        i.perm_p_value = None;
        let d = decide(&i);
        let perm = d
            .checks
            .iter()
            .find(|c| c.name == "causal_timing_permutation")
            .unwrap();
        assert_eq!(perm.status, "warn");
        // The statistical tests are allowed to warn without blocking approval
        // (they have low power); they only block on an outright fail.
        assert_eq!(d.verdict, "APPROVED");
    }

    #[test]
    fn timing_permutation_returns_none_for_constant_exposure() {
        // A hold-forever curve: equity is a constant multiple of price, so the
        // implied exposure never varies — nothing to permute.
        let closes: Vec<f64> = (0..400).map(|i| 100.0 * (1.0 + 0.001 * i as f64)).collect();
        let equity: Vec<f64> = closes.iter().map(|c| c * 10.0).collect();
        assert!(timing_permutation(&equity, &closes).is_none());
    }

    #[test]
    fn timing_permutation_runs_on_varying_exposure() {
        // Deterministic pseudo-random walk + a strategy that is long only on
        // even "days" — exposure varies, so the test must produce a result.
        let mut closes = vec![100.0_f64];
        let mut state = 0x1234_5678_u64;
        for _ in 0..600 {
            state = state
                .wrapping_mul(6364136223846793005)
                .wrapping_add(1442695040888963407);
            let step = ((state >> 33) as f64 / (u32::MAX as f64) - 0.5) * 0.02;
            let last = *closes.last().unwrap();
            closes.push((last * (1.0 + step)).max(1.0));
        }
        let mut equity = vec![10_000.0_f64];
        for t in 1..closes.len() {
            let ra = closes[t] / closes[t - 1] - 1.0;
            let exposure = if t % 2 == 0 { 1.0 } else { 0.0 };
            let last = *equity.last().unwrap();
            equity.push(last * (1.0 + exposure * ra));
        }
        let perm = timing_permutation(&equity, &closes).expect("test should run");
        assert!(perm.p_value > 0.0 && perm.p_value <= 1.0);
        assert_eq!(perm.n_permutations, 500);
    }

    #[test]
    fn missing_monte_carlo_degrades_tail_check_not_verdict_logic() {
        let mut i = strong_inputs();
        i.mc_cvar_95 = None;
        let d = decide(&i);
        let tail = d.checks.iter().find(|c| c.name == "tail_risk").unwrap();
        assert_eq!(tail.status, "warn");
        assert_eq!(d.verdict, "NEEDS_MORE_DATA");
    }
}
