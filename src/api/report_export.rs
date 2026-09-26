//! Client-deliverable research report artifact.
//!
//! Renders a stored unified research report (`validation_runs` rows with
//! kind = 'research_report') as a self-contained, printable HTML document —
//! the evidence document a fund hands to an investor. When an `org_id` is
//! supplied (and the caller is a member), the org's white-label branding
//! (name, logo, colors) is applied; otherwise the artifact carries neutral
//! EpochalQuant styling.
//!
//! The renderer reads the report as loosely-typed JSON so an older stored
//! report (from a previous engine version) still renders — missing fields
//! show as "—", never as an error. What the engine claimed at run time is
//! reproduced verbatim; nothing is recomputed at export time.

use axum::{
    extract::{Extension, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Json, Response},
};
use serde::Deserialize;
use serde_json::Value;
use uuid::Uuid;

use crate::api::backtest::err_response;
use crate::api::strategies::list_validation_runs;
use crate::api::AppState;
use crate::branding::service::{Branding, BrandingService};
use crate::security::auth::{require_org_role, OrgRole, UserInfo};

#[derive(Debug, Deserialize)]
pub struct ExportQuery {
    pub strategy_id: Uuid,
    pub run_id: Uuid,
    /// Render under this org's white-label branding (caller must be a
    /// member). Also required to export a TEAMMATE's report via `owner_id`.
    #[serde(default)]
    pub org_id: Option<Uuid>,
    /// The report owner when exporting a teammate's artifact through the org
    /// research workspace. Defaults to the caller.
    #[serde(default)]
    pub owner_id: Option<Uuid>,
}

/// GET /api/research-report/export — text/html.
pub async fn export_research_report(
    State(app_state): State<AppState>,
    Extension(user): Extension<UserInfo>,
    Query(params): Query<ExportQuery>,
) -> Result<Response, Response> {
    let caller = Uuid::parse_str(&user.id)
        .map_err(|_| err_response(StatusCode::BAD_REQUEST, "Invalid authentication token."))?;

    let owner = params.owner_id.unwrap_or(caller);
    let mut branding: Option<Branding> = None;

    if let Some(org_id) = params.org_id {
        require_org_role(&app_state.pg_pool, org_id, caller, OrgRole::Viewer)
            .await
            .map_err(|_| StatusCode::FORBIDDEN.into_response())?;
        if owner != caller {
            let owner_is_member: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM org_memberships WHERE org_id = $1 AND user_id = $2 AND COALESCE(status, 'active') <> 'suspended')",
            )
            .bind(org_id)
            .bind(owner)
            .fetch_one(app_state.pg_reader())
            .await
            .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())?;
            if !owner_is_member {
                return Err(err_response(
                    StatusCode::NOT_FOUND,
                    "That user is not an active member of this organization.",
                ));
            }
        }
        branding = BrandingService::new(app_state.pg_pool.clone())
            .get(org_id)
            .await
            .unwrap_or_else(|e| {
                tracing::warn!(org = %org_id, error = ?e, "report export: branding lookup failed; rendering neutral");
                None
            });
    } else if owner != caller {
        return Err(err_response(
            StatusCode::FORBIDDEN,
            "Exporting another user's report requires an org_id you share with them.",
        ));
    }

    let runs = list_validation_runs(&app_state.cassandra, owner, "strategy", params.strategy_id)
        .await
        .map_err(|e| {
            tracing::error!(owner = %owner, strategy = %params.strategy_id, error = ?e, "report export: runs lookup failed");
            err_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                "Failed to load the stored report.",
            )
        })?;
    let run = runs
        .into_iter()
        .find(|r| r.run_id == params.run_id)
        .ok_or_else(|| {
            err_response(
                StatusCode::NOT_FOUND,
                "No stored run with that id exists for this strategy.",
            )
        })?;
    if run.kind != "research_report" {
        return Err((
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "error": "not_a_research_report",
                "kind": run.kind,
                "message": "Only unified research reports (kind = 'research_report') can be exported as a client artifact. Run POST /api/research-report on the strategy first.",
            })),
        )
            .into_response());
    }

    let html = render_report_html(&run.report, branding.as_ref(), &run.verdict);
    Ok((
        StatusCode::OK,
        [
            (header::CONTENT_TYPE, "text/html; charset=utf-8"),
            (header::CACHE_CONTROL, "private, no-store"),
        ],
        html,
    )
        .into_response())
}

// ─────────────────────────── rendering ───────────────────────────

fn esc(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
}

fn s<'a>(v: &'a Value, path: &[&str]) -> Option<&'a Value> {
    let mut cur = v;
    for key in path {
        cur = cur.get(key)?;
    }
    Some(cur)
}

fn num(v: &Value, path: &[&str]) -> Option<f64> {
    s(v, path).and_then(Value::as_f64)
}

fn fmt_num(v: Option<f64>, decimals: usize) -> String {
    match v {
        Some(x) => format!("{:.*}", decimals, x),
        None => "—".to_string(),
    }
}

fn fmt_pct(v: Option<f64>) -> String {
    match v {
        Some(x) => format!("{:+.2}%", x),
        None => "—".to_string(),
    }
}

fn text(v: &Value, path: &[&str]) -> String {
    s(v, path)
        .and_then(Value::as_str)
        .map(esc)
        .unwrap_or_else(|| "—".to_string())
}

fn metric_row(label: &str, value: String) -> String {
    format!(
        "<tr><td class=\"k\">{}</td><td class=\"v\">{}</td></tr>",
        label, value
    )
}

/// Build the whole document. Pure function of stored JSON + branding, so a
/// unit test can pin the output against a fixture report.
pub fn render_report_html(report: &Value, branding: Option<&Branding>, verdict: &str) -> String {
    let brand_name = branding
        .and_then(|b| b.brand_name.clone())
        .unwrap_or_else(|| "EpochalQuant".to_string());
    let accent = branding
        .and_then(|b| b.accent_color.clone())
        .unwrap_or_else(|| "#00b685".to_string());
    let secondary = branding
        .and_then(|b| b.secondary_color.clone())
        .unwrap_or_else(|| "#0d1016".to_string());
    let logo_html = branding
        .and_then(|b| b.logo_url.as_deref())
        .map(|url| {
            format!(
                "<img class=\"logo\" src=\"{}\" alt=\"{}\" />",
                esc(url),
                esc(&brand_name)
            )
        })
        .unwrap_or_default();

    let strategy_name = text(report, &["overview", "name"]);
    let symbol = text(report, &["overview", "symbol"]);
    let timeframe = text(report, &["overview", "timeframe"]);
    let description = s(report, &["overview", "description"])
        .and_then(Value::as_str)
        .filter(|d| !d.trim().is_empty())
        .map(esc);
    let window_months = fmt_num(num(report, &["overview", "window_months"]), 1);
    let generated_at = text(report, &["generated_at"]);
    let config_hash = text(report, &["config_hash"]);
    let engine_version = text(report, &["engine_version"]);

    let (verdict_label, verdict_color, verdict_note) = match verdict {
        "APPROVED" => (
            "APPROVED",
            "#0d8a5f",
            "Every dimension of evidence supports this strategy on this exact configuration.",
        ),
        "REJECTED" => (
            "REJECTED",
            "#c0392b",
            "The evidence does not support an edge for this configuration. Published in the research log as institutional memory.",
        ),
        _ => (
            "NEEDS MORE DATA",
            "#b7791f",
            "The evidence is inconclusive — more history or paper trading is required before a decision.",
        ),
    };

    // Performance block
    let performance = format!(
        "<table class=\"metrics\">{}{}{}{}{}{}{}{}{}{}</table>",
        metric_row(
            "Total return",
            fmt_pct(num(report, &["performance", "return_pct"]))
        ),
        metric_row("CAGR", fmt_pct(num(report, &["performance", "cagr_pct"]))),
        metric_row(
            "Sharpe ratio",
            fmt_num(num(report, &["performance", "sharpe_ratio"]), 2)
        ),
        metric_row(
            "Sortino ratio",
            fmt_num(num(report, &["performance", "sortino_ratio"]), 2)
        ),
        metric_row(
            "Calmar ratio",
            fmt_num(num(report, &["performance", "calmar_ratio"]), 2)
        ),
        metric_row(
            "Profit factor",
            fmt_num(num(report, &["performance", "profit_factor"]), 2)
        ),
        metric_row(
            "Win rate",
            fmt_pct(num(report, &["performance", "win_rate"]))
        ),
        metric_row(
            "Max drawdown",
            fmt_pct(num(report, &["performance", "max_drawdown"]).map(|d| -d.abs()))
        ),
        metric_row(
            "Trades (round trips)",
            format!(
                "{} ({})",
                fmt_num(num(report, &["performance", "total_trades"]), 0),
                fmt_num(num(report, &["performance", "round_trips"]), 0)
            ),
        ),
        metric_row(
            "Annualized volatility",
            fmt_pct(num(report, &["performance", "volatility_annualized_pct"]))
        ),
    );

    // Walk-forward block
    let wf_verdict = text(report, &["validation", "verdict"]);
    let wf_summary = text(report, &["validation", "summary"]);
    let mut wf_segments_rows = String::new();
    if let Some(segments) = s(report, &["validation", "segments"]).and_then(Value::as_array) {
        for seg in segments {
            wf_segments_rows.push_str(&format!(
                "<tr><td>{}</td><td>{} → {}</td><td>{}</td><td>{}</td><td>{}</td><td>{}</td></tr>",
                fmt_num(seg.get("segment_index").and_then(Value::as_f64), 0),
                text(seg, &["start_date"]),
                text(seg, &["end_date"]),
                fmt_pct(seg.get("return_pct").and_then(Value::as_f64)),
                fmt_pct(seg.get("buy_hold_return_pct").and_then(Value::as_f64)),
                fmt_pct(seg.get("alpha_vs_hold_pct").and_then(Value::as_f64)),
                fmt_pct(
                    seg.get("max_drawdown")
                        .and_then(Value::as_f64)
                        .map(|d| -d.abs())
                ),
            ));
        }
    }
    let wf_stats = format!(
        "<table class=\"metrics\">{}{}{}{}{}</table>",
        metric_row(
            "Positive segments",
            format!(
                "{} / {}",
                fmt_num(num(report, &["validation", "positive_periods"]), 0),
                fmt_num(num(report, &["validation", "total_periods"]), 0)
            ),
        ),
        metric_row(
            "Mean out-of-sample return",
            fmt_pct(num(report, &["validation", "mean_return_pct"]))
        ),
        metric_row(
            "Mean alpha vs buy & hold",
            fmt_pct(num(report, &["validation", "mean_alpha_pct"]))
        ),
        metric_row(
            "Worst segment return",
            fmt_pct(num(report, &["validation", "worst_return_pct"]))
        ),
        metric_row(
            "Worst segment drawdown",
            fmt_pct(num(report, &["validation", "worst_drawdown_pct"]).map(|d| -d.abs()))
        ),
    );

    // Risk / Monte Carlo block
    let risk = format!(
        "<table class=\"metrics\">{}{}{}{}{}</table>",
        metric_row(
            "VaR 95 (MC)",
            fmt_pct(num(report, &["risk", "var_95"]).map(|x| x * 100.0))
        ),
        metric_row(
            "CVaR 95 (MC)",
            fmt_pct(num(report, &["risk", "cvar_95"]).map(|x| x * 100.0))
        ),
        metric_row(
            "CVaR 99 (MC)",
            fmt_pct(num(report, &["risk", "cvar_99"]).map(|x| x * 100.0))
        ),
        metric_row(
            "Probability of loss (MC)",
            fmt_pct(num(report, &["risk", "mc_loss_probability"]).map(|x| x * 100.0)),
        ),
        metric_row(
            "Liquidations in backtest",
            fmt_num(num(report, &["risk", "liquidations"]), 0)
        ),
    );

    // Costs block
    let costs = format!(
        "<table class=\"metrics\">{}{}{}</table>",
        metric_row(
            "Per-side cost",
            format!(
                "{} bps",
                fmt_num(num(report, &["costs", "per_side_cost_bps"]), 1)
            )
        ),
        metric_row(
            "Funding paid",
            fmt_num(num(report, &["costs", "funding_paid"]), 2)
        ),
        metric_row(
            "Cost drag on account",
            fmt_pct(num(report, &["costs", "cost_drag_pct"]))
        ),
    );

    // Comparison block
    let comparison = format!(
        "<table class=\"metrics\">{}{}{}</table>",
        metric_row(
            "Buy & hold return",
            fmt_pct(num(report, &["comparison", "buy_hold_return_pct"]))
        ),
        metric_row(
            "Alpha vs buy & hold",
            fmt_pct(num(report, &["comparison", "alpha_vs_hold_pct"]))
        ),
        metric_row(
            "Walk-forward segments beating hold",
            format!(
                "{} / {}",
                fmt_num(num(report, &["comparison", "wf_segments_beating_hold"]), 0),
                fmt_num(num(report, &["comparison", "wf_total_segments"]), 0)
            ),
        ),
    );

    // Causality block
    let permutation = s(report, &["causality", "permutation"])
        .filter(|p| !p.is_null())
        .map(|p| {
            format!(
                "<table class=\"metrics\">{}{}{}</table><p class=\"note\">{}</p>",
                metric_row(
                    "Observed timing IC",
                    fmt_num(p.get("observed_ic").and_then(Value::as_f64), 4)
                ),
                metric_row(
                    "Noise ceiling (p95 |IC|)",
                    fmt_num(p.get("null_p95_abs").and_then(Value::as_f64), 4)
                ),
                metric_row(
                    "Permutation p-value",
                    fmt_num(p.get("p_value").and_then(Value::as_f64), 4)
                ),
                text(p, &["note"]),
            )
        })
        .unwrap_or_else(|| {
            "<p class=\"note\">Timing-skill permutation test not computable for this run.</p>"
                .to_string()
        });

    // Decision checks
    let mut checks_html = String::new();
    if let Some(checks) = s(report, &["decision", "checks"]).and_then(Value::as_array) {
        for check in checks {
            let status = check
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("warn");
            let (badge, color) = match status {
                "pass" => ("PASS", "#0d8a5f"),
                "fail" => ("FAIL", "#c0392b"),
                _ => ("WARN", "#b7791f"),
            };
            checks_html.push_str(&format!(
                "<li><span class=\"badge\" style=\"background:{}\">{}</span> <strong>{}</strong> — {}</li>",
                color,
                badge,
                text(check, &["name"]).replace('_', " "),
                text(check, &["detail"]),
            ));
        }
    }
    let mut reasons_html = String::new();
    if let Some(reasons) = s(report, &["decision", "reasons"]).and_then(Value::as_array) {
        for reason in reasons.iter().filter_map(Value::as_str) {
            reasons_html.push_str(&format!("<li>{}</li>", esc(reason)));
        }
    }

    let description_html = description
        .map(|d| {
            format!(
                "<p class=\"thesis\"><strong>Economic rationale:</strong> {}</p>",
                d
            )
        })
        .unwrap_or_default();

    format!(
        r#"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>{strategy_name} — Research Report</title>
<style>
  :root {{ --accent: {accent}; --dark: {secondary}; }}
  * {{ box-sizing: border-box; }}
  body {{ font-family: 'Segoe UI', system-ui, -apple-system, sans-serif; margin: 0; color: #1b2430; background: #f5f6f8; }}
  .page {{ max-width: 860px; margin: 0 auto; background: #fff; }}
  header {{ background: var(--dark); color: #fff; padding: 2rem 2.5rem; display: flex; justify-content: space-between; align-items: center; gap: 1rem; }}
  header h1 {{ margin: 0; font-size: 1.5rem; }}
  header .brand {{ font-size: 0.95rem; opacity: 0.85; }}
  .logo {{ max-height: 44px; max-width: 200px; }}
  .verdict {{ padding: 1rem 2.5rem; color: #fff; font-weight: 700; letter-spacing: 0.05em; background: {verdict_color}; }}
  .verdict small {{ display: block; font-weight: 400; letter-spacing: 0; margin-top: 0.25rem; opacity: 0.95; }}
  main {{ padding: 1.5rem 2.5rem 2.5rem; }}
  h2 {{ font-size: 1.05rem; text-transform: uppercase; letter-spacing: 0.06em; color: var(--dark); border-bottom: 2px solid var(--accent); padding-bottom: 0.35rem; margin: 2rem 0 0.75rem; }}
  table.metrics {{ width: 100%; border-collapse: collapse; }}
  table.metrics td {{ padding: 0.4rem 0.5rem; border-bottom: 1px solid #e7eaef; font-size: 0.95rem; }}
  table.metrics td.k {{ color: #5a6675; width: 55%; }}
  table.metrics td.v {{ font-variant-numeric: tabular-nums; font-weight: 600; }}
  table.segments {{ width: 100%; border-collapse: collapse; font-size: 0.88rem; }}
  table.segments th, table.segments td {{ padding: 0.35rem 0.5rem; border-bottom: 1px solid #e7eaef; text-align: right; }}
  table.segments th:nth-child(2), table.segments td:nth-child(2) {{ text-align: left; }}
  table.segments th {{ color: #5a6675; font-weight: 600; }}
  .badge {{ color: #fff; border-radius: 4px; padding: 0.1rem 0.45rem; font-size: 0.75rem; font-weight: 700; }}
  ul.checks {{ list-style: none; padding: 0; }}
  ul.checks li {{ padding: 0.35rem 0; border-bottom: 1px solid #eef1f5; font-size: 0.92rem; }}
  .note, .thesis {{ color: #5a6675; font-size: 0.92rem; }}
  .meta {{ display: grid; grid-template-columns: repeat(auto-fit, minmax(180px, 1fr)); gap: 0.75rem; margin-top: 0.5rem; }}
  .meta div {{ background: #f5f6f8; border-radius: 8px; padding: 0.6rem 0.8rem; font-size: 0.85rem; }}
  .meta .label {{ color: #5a6675; text-transform: uppercase; font-size: 0.7rem; letter-spacing: 0.06em; }}
  footer {{ padding: 1.5rem 2.5rem 2.5rem; color: #6a7686; font-size: 0.78rem; border-top: 1px solid #e7eaef; }}
  footer code {{ word-break: break-all; }}
  @media print {{ body {{ background: #fff; }} .page {{ max-width: none; }} }}
</style>
</head>
<body>
<div class="page">
  <header>
    <div>
      <h1>{strategy_name}</h1>
      <div class="brand">Quantitative research report · {brand_name}</div>
    </div>
    {logo_html}
  </header>
  <div class="verdict">VERDICT: {verdict_label}<small>{verdict_note}</small></div>
  <main>
    {description_html}
    <div class="meta">
      <div><div class="label">Market</div>{symbol} · {timeframe}</div>
      <div><div class="label">Data window</div>{window_months} months</div>
      <div><div class="label">Generated</div>{generated_at}</div>
      <div><div class="label">Walk-forward verdict</div>{wf_verdict}</div>
    </div>

    <h2>Performance (full-window backtest)</h2>
    {performance}

    <h2>Out-of-sample validation (walk-forward)</h2>
    <p class="note">{wf_summary}</p>
    {wf_stats}
    <table class="segments">
      <thead><tr><th>#</th><th>Window</th><th>Return</th><th>Buy&amp;Hold</th><th>Alpha</th><th>Max DD</th></tr></thead>
      <tbody>{wf_segments_rows}</tbody>
    </table>

    <h2>Timing-skill permutation test</h2>
    {permutation}

    <h2>Tail risk (Monte Carlo)</h2>
    {risk}

    <h2>Execution costs</h2>
    {costs}

    <h2>Benchmark comparison</h2>
    {comparison}

    <h2>Decision</h2>
    <ul class="checks">{reasons_html}</ul>
    <ul class="checks">{checks_html}</ul>
  </main>
  <footer>
    <p>Configuration hash <code>{config_hash}</code> · engine v{engine_version}. This report was produced by an automated validation battery
    (full-window backtest, multi-segment walk-forward, circular-shift timing permutation test, Monte Carlo tail simulation) on the exact
    configuration identified above; evidence is invalidated automatically whenever that configuration changes.</p>
    <p><strong>Disclaimer:</strong> {brand_name} provides software tools for strategy research and automation. This document is generated from
    historical and simulated data; past or simulated performance does not guarantee future results. Nothing in this report is investment
    advice or a solicitation to trade. Trading digital assets involves substantial risk of loss.</p>
  </footer>
</div>
</body>
</html>
"#
    )
}
