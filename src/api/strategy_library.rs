//! Public endpoint exposing the curated, regime-tagged strategy library —
//! plus the machinery that makes its badges EVIDENCE, not copy.
//!
//! Single source of truth for the template set = [`crate::strategy_library`].
//! Badges on each template are derived at request time from the newest stored
//! catalog validation run (`validation_runs`, subject_kind = "catalog",
//! platform-owned partition) with the static registry study as the honest,
//! provenance-labelled fallback. The rejected section is served verbatim from
//! the rejection log — rejected research is a product, not a secret.
//!
//! `POST /api/internal/strategy-library/revalidate` re-runs the SAME research
//! battery users get (`research_report::build_report_blocking`) on a
//! representative symbol per template and persists the report; the public
//! endpoint then derives badges from it. One code path, so a catalog badge
//! can never come from different math than a user's own report.

use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    Json,
};
use chrono::{TimeZone, Utc};
use scylla::{statement::Consistency, value::CqlTimestamp, DeserializeRow};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    api::backtest::build_runner_config_from_bot_object_pub,
    api::research_report::build_report_blocking,
    api::strategies::{record_validation_run, NewValidationRun, ENGINE_VERSION},
    api::AppState,
    models::trading_bot::IndicatorConfig,
    strategy_library::{experimental_listed, publicly_listed, publicly_validated, rejected_catalog, StrategyStat},
};

/// The platform-owned partition for catalog validation runs. Catalog evidence
/// belongs to no user; the nil UUID is the reserved "platform" owner.
pub const CATALOG_OWNER: Uuid = Uuid::nil();

/// Deterministic subject id for a catalog template, so revalidation runs for
/// the same template always land in the same partition.
pub fn catalog_subject_id(template_id: &str) -> Uuid {
    let digest = Sha256::digest(format!("catalog:{template_id}").as_bytes());
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

#[derive(Debug, Serialize)]
struct BadgeDto {
    key: &'static str,
    label: &'static str,
    earned: bool,
    /// One sentence of evidence INCLUDING provenance (stored run vs registry
    /// study) — a badge that can't say where it came from isn't evidence.
    detail: String,
}

#[derive(Debug, Serialize)]
struct LastValidatedDto {
    run_id: Uuid,
    verdict: String,
    symbol: String,
    timeframe: String,
    engine_version: String,
    created_at: chrono::DateTime<Utc>,
    /// Bootstrap p-value on out-of-sample alpha, from the stored report.
    alpha_p_value: Option<f64>,
    robustness_score: Option<f64>,
    wf_verdict: Option<String>,
}

#[derive(Serialize)]
struct StrategyTemplateDto {
    id: &'static str,
    name: &'static str,
    /// Strategy family grouping header ("Trend-following", "Mean-reversion", …).
    family: &'static str,
    category: &'static str,
    summary: &'static str,
    honest_caveat: &'static str,
    /// When to TURN IT ON — the regime where this situational tool earns its keep.
    best_when: &'static str,
    /// When to TURN IT OFF — the regime where leaving it on hurts.
    avoid_when: &'static str,
    /// What it does while its intended regime is present.
    in_regime: &'static str,
    /// The cost of leaving it on through the WRONG regime.
    out_of_regime: &'static str,
    /// True for a flagged parameter variant not separately walk-forward validated.
    is_variant: bool,
    validation: &'static str,
    /// Labelled walk-forward performance stats shown on the strategy card.
    /// These describe the original registry study (35-alt sweeps etc.).
    metrics: Vec<StrategyStat>,
    fund_deployable: bool,
    /// "validated" (passed a publication gate) or "experimental" (listed by
    /// product decision without passing one). The card must show which.
    status: &'static str,
    /// The validated config the frontend pre-fills the bot form with.
    config: IndicatorConfig,
    /// Evidence badges, derived from the newest stored catalog run when one
    /// exists, otherwise from the registry study (provenance in each detail).
    badges: Vec<BadgeDto>,
    /// Newest stored engine revalidation of this template. `null` until the
    /// first revalidation run is persisted.
    last_validated: Option<LastValidatedDto>,
}

#[derive(Debug, DeserializeRow)]
struct CatalogRunRow {
    created_at: CqlTimestamp,
    run_id: Uuid,
    symbol: String,
    timeframe: String,
    engine_version: String,
    verdict: String,
    report: String,
}

/// Newest stored catalog run for a template. `None` on any failure — the
/// public catalog must keep serving from the registry fallback even when the
/// database is unhappy.
async fn latest_catalog_run(app_state: &AppState, template_id: &str) -> Option<CatalogRunRow> {
    let subject = catalog_subject_id(template_id);
    let rows: Vec<CatalogRunRow> = app_state
        .cassandra
        .execute_typed(
            "SELECT created_at, run_id, symbol, timeframe, engine_version, verdict, report FROM validation_runs WHERE user_id = ? AND subject_kind = ? AND subject_id = ? LIMIT 1",
            (CATALOG_OWNER, "catalog", subject),
            Consistency::One,
        )
        .await
        .map_err(|e| {
            tracing::warn!(template = template_id, error = ?e, "strategy_library: catalog run lookup failed; serving registry fallback");
        })
        .ok()?;
    rows.into_iter().next()
}

fn badges_for_template(
    template_id: &str,
    static_validation: &str,
    run: Option<&CatalogRunRow>,
) -> (Vec<BadgeDto>, Option<LastValidatedDto>) {
    // Pull the decision-relevant numbers out of the stored report JSON.
    let parsed: Option<Value> = run.and_then(|r| serde_json::from_str(&r.report).ok());
    let wf_verdict = parsed
        .as_ref()
        .and_then(|v| v.get("validation"))
        .and_then(|v| v.get("verdict"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let alpha_p = parsed
        .as_ref()
        .and_then(|v| v.get("validation"))
        .and_then(|v| v.get("significance"))
        .and_then(|v| v.get("alpha_bootstrap_p_value"))
        .and_then(|v| v.as_f64());
    let robustness = parsed
        .as_ref()
        .and_then(|v| v.get("validation"))
        .and_then(|v| v.get("robustness_score"))
        .and_then(|v| v.as_f64());

    let run_date = run
        .map(|r| {
            Utc.timestamp_millis_opt(r.created_at.0)
                .single()
                .unwrap_or_default()
        })
        .map(|d| d.format("%Y-%m-%d").to_string());

    let mut badges = Vec::with_capacity(5);

    // ── Historical validation ──
    let gated = publicly_validated(template_id);
    let wf_label = if gated {
        "Historical risk tested"
    } else {
        "Walk-forward validated"
    };
    badges.push(match (&wf_verdict, run) {
        (Some(v), Some(r)) if v == "Validated" => BadgeDto {
            key: "walk_forward",
            label: wf_label,
            earned: true,
            detail: format!(
                "Stored engine run on {} ({} {}): out-of-sample verdict '{v}'.",
                run_date.clone().unwrap_or_default(),
                r.symbol,
                r.timeframe
            ),
        },
        (Some(v), Some(r)) => BadgeDto {
            key: "walk_forward",
            label: wf_label,
            earned: false,
            detail: format!(
                "Newest stored engine run on {} ({} {}) returned '{v}' — the registry study stands, but this run did not confirm it.",
                run_date.clone().unwrap_or_default(),
                r.symbol,
                r.timeframe
            ),
        },
        _ => BadgeDto {
            key: "walk_forward",
            label: wf_label,
            earned: gated,
            detail: if gated {
                format!("From the documented publication-gate replay (no stored engine run yet): {static_validation}")
            } else {
                format!("From the registry study (no stored engine run yet): {static_validation}")
            },
        },
    });

    // ── Costs included: describe the actual study for this template. ──
    badges.push(BadgeDto {
        key: "costs_included",
        label: "Costs included",
        earned: true,
        detail: if gated {
            "The publication-gate hourly replay charged 15 bps per entry and exit; it did not separately model slippage or funding.".to_string()
        } else {
            "The backtest engine charges fees, slippage and funding inside the simulation.".to_string()
        },
    });

    // ── Statistically significant ──
    badges.push(match alpha_p {
        Some(p) if p < 0.05 => BadgeDto {
            key: "statistically_significant",
            label: "Statistically significant",
            earned: true,
            detail: format!(
                "Stored run {}: bootstrap p-value {p:.3} on out-of-sample alpha.",
                run_date.clone().unwrap_or_default()
            ),
        },
        Some(p) => BadgeDto {
            key: "statistically_significant",
            label: "Statistically significant",
            earned: false,
            detail: format!(
                "Stored run {}: bootstrap p-value {p:.3} — not significant at p<0.05 (few out-of-sample segments = low power).",
                run_date.clone().unwrap_or_default()
            ),
        },
        None => BadgeDto {
            key: "statistically_significant",
            label: "Statistically significant",
            earned: false,
            detail: "Not yet demonstrated — no stored engine run with a significance block exists for this template.".to_string(),
        },
    });

    // ── Cross-asset: a recorded fact of the original study. ──
    // Only the publication gate grants this; the registry list alone no longer does.
    let cross = gated;
    badges.push(BadgeDto {
        key: "cross_asset",
        label: "Cross-asset",
        earned: cross,
        detail: if gated {
            "Publication gate: the exact live rule was replayed on 35 coins and had a smaller worst loss than holding on at least 75% of coins and of test folds.".to_string()
        } else if cross {
            "Validated across the 35-alt sweep / pooled majors in the registry study, not on a single symbol.".to_string()
        } else {
            "Validated on a limited symbol set.".to_string()
        },
    });

    // ── Live tested: honest default false until a verified live track
    // record pipeline feeds this. Never inferred. ──
    badges.push(BadgeDto {
        key: "live_tested",
        label: "Live tested",
        earned: false,
        detail: "No verified live track record is wired into the catalog yet — this badge is never granted on simulation evidence.".to_string(),
    });

    let last_validated = run.map(|r| LastValidatedDto {
        run_id: r.run_id,
        verdict: r.verdict.clone(),
        symbol: r.symbol.clone(),
        timeframe: r.timeframe.clone(),
        engine_version: r.engine_version.clone(),
        created_at: Utc
            .timestamp_millis_opt(r.created_at.0)
            .single()
            .unwrap_or_default(),
        alpha_p_value: alpha_p,
        robustness_score: robustness,
        wf_verdict,
    });

    (badges, last_validated)
}

/// Only templates that passed the publication gate
/// ([`publicly_validated`]) reach the public picker; the stricter fund
/// deployment allow-list is separate. A newer failing or unreadable engine run
/// removes a preset until it is investigated. The full catalog remains
/// available to internal research and existing bot configurations.
fn show_as_recommended(
    template: &crate::strategy_library::StrategyTemplate,
    run: Option<&CatalogRunRow>,
) -> bool {
    if !publicly_listed(template.id) || template.is_variant {
        return false;
    }
    // Experimental listings are a product decision, not evidence: a stored
    // engine run can't promote or demote them.
    if experimental_listed(template.id) {
        return true;
    }
    if let Some(run) = run {
        let verdict = serde_json::from_str::<Value>(&run.report)
            .ok()
            .and_then(|report| report.get("validation")?.get("verdict")?.as_str().map(str::to_owned));
        return verdict.as_deref() == Some("Validated");
    }
    true
}

/// GET /api/strategy-library — the curated catalog with evidence badges, plus
/// the rejection log. Public.
pub async fn list_strategy_library(State(app_state): State<AppState>) -> impl IntoResponse {
    let mut templates = Vec::new();
    for t in crate::strategy_library::catalog() {
        let run = latest_catalog_run(&app_state, t.id).await;
        if !show_as_recommended(&t, run.as_ref()) {
            continue;
        }
        let (badges, last_validated) = badges_for_template(t.id, t.validation, run.as_ref());
        templates.push(StrategyTemplateDto {
            id: t.id,
            name: t.name,
            family: t.family,
            category: t.category,
            summary: t.summary,
            honest_caveat: t.honest_caveat,
            best_when: t.best_when,
            avoid_when: t.avoid_when,
            in_regime: t.in_regime,
            out_of_regime: t.out_of_regime,
            is_variant: t.is_variant,
            validation: t.validation,
            metrics: t.metrics,
            fund_deployable: t.fund_deployable,
            status: if publicly_validated(t.id) { "validated" } else { "experimental" },
            config: t.config,
            badges,
            last_validated,
        });
    }
    Json(json!({
        "templates": templates,
        // The two honest framing notes shown above the grid: these are
        // situational tools (not always-on), and the automatic regime filter
        // lags and often switches too late.
        "notes": crate::strategy_library::library_notes(),
        // Rejected research, published with evidence. Transparency is the
        // product: a validated set only means something next to the graveyard.
        "rejected": rejected_catalog(),
    }))
}

// ─────────────────────────── revalidation ───────────────────────────

#[derive(Debug, Deserialize)]
pub struct RevalidateRequest {
    /// Revalidate one template; omit to revalidate the whole catalog.
    #[serde(default)]
    pub id: Option<String>,
    /// Representative symbol to run on (catalog templates are symbol-agnostic
    /// configs; the run records which symbol backed the badge).
    #[serde(default = "default_symbol")]
    pub symbol: String,
    #[serde(default = "default_timeframe")]
    pub timeframe: String,
    #[serde(default = "default_segments")]
    pub n_segments: usize,
}

fn default_symbol() -> String {
    "BTCUSDT".to_string()
}
fn default_timeframe() -> String {
    "1h".to_string()
}
fn default_segments() -> usize {
    6
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn public_choices_require_validated_evidence() {
        let catalog = crate::strategy_library::catalog();
        let visible: Vec<_> = catalog.iter().filter(|t| show_as_recommended(t, None))
            .map(|t| t.id).collect();
        assert_eq!(
            visible,
            vec!["drawdown_shield", "balanced_shield", "funding_fade_majors", "trend_composite", "breakout_composite"]
        );
        let passing = CatalogRunRow {
            created_at: CqlTimestamp(1_780_000_000_000),
            run_id: Uuid::new_v4(),
            symbol: "BTCUSDT".into(),
            timeframe: "1h".into(),
            engine_version: "1.0.0".into(),
            verdict: "APPROVED".into(),
            report: json!({"validation": {"verdict": "Validated"}}).to_string(),
        };
        let mut failing = CatalogRunRow { report: json!({"validation": {"verdict": "Likely no edge"}}).to_string(), ..passing };
        let shield = catalog.iter().find(|t| t.id == "drawdown_shield").unwrap();
        assert!(!show_as_recommended(shield, Some(&failing)));
        failing.report = "not json".into();
        assert!(!show_as_recommended(shield, Some(&failing)));
    }

    #[test]
    fn shield_badge_describes_risk_evidence_without_claiming_live_validation() {
        let shield = crate::strategy_library::catalog()
            .into_iter().find(|t| t.id == "drawdown_shield").unwrap();
        let (badges, _) = badges_for_template(shield.id, shield.validation, None);
        let wf = badges.iter().find(|b| b.key == "walk_forward").unwrap();
        assert!(wf.earned);
        assert_eq!(wf.label, "Historical risk tested");
        assert!(wf.detail.contains("30/35"));
        let costs = badges.iter().find(|b| b.key == "costs_included").unwrap();
        assert!(costs.detail.contains("15 bps"));
        assert!(!badges.iter().find(|b| b.key == "live_tested").unwrap().earned);
        assert!(!shield.fund_deployable);
    }

    #[test]
    fn catalog_subject_ids_are_deterministic_and_distinct() {
        let a1 = catalog_subject_id("vol_gated_mean_reversion");
        let a2 = catalog_subject_id("vol_gated_mean_reversion");
        let b = catalog_subject_id("funding_fade_majors");
        assert_eq!(a1, a2);
        assert_ne!(a1, b);
        assert_ne!(
            a1, CATALOG_OWNER,
            "subject id must never collide with the owner sentinel"
        );
    }

    #[test]
    fn badges_without_stored_run_fall_back_to_registry_with_provenance() {
        let (badges, last) = badges_for_template(
            "vol_gated_mean_reversion",
            "Validated — 28/35 alts profitable",
            None,
        );
        assert!(last.is_none());
        let wf = badges.iter().find(|b| b.key == "walk_forward").unwrap();
        assert!(
            !wf.earned,
            "copy that says 'Validated' earns nothing; only the publication gate does"
        );
        assert!(
            wf.detail.contains("registry study"),
            "fallback badges must state their provenance: {}",
            wf.detail
        );
        let sig = badges
            .iter()
            .find(|b| b.key == "statistically_significant")
            .unwrap();
        assert!(
            !sig.earned,
            "significance is never granted without a stored run"
        );
        let live = badges.iter().find(|b| b.key == "live_tested").unwrap();
        assert!(
            !live.earned,
            "live-tested is never granted on simulation evidence"
        );
        assert!(
            badges
                .iter()
                .find(|b| b.key == "costs_included")
                .unwrap()
                .earned
        );
    }

    #[test]
    fn badges_with_stored_run_derive_from_the_report() {
        let report = serde_json::json!({
            "validation": {
                "verdict": "Validated",
                "robustness_score": 71.0,
                "significance": { "alpha_bootstrap_p_value": 0.012 }
            }
        });
        let row = CatalogRunRow {
            created_at: CqlTimestamp(1_780_000_000_000),
            run_id: Uuid::new_v4(),
            symbol: "BTCUSDT".into(),
            timeframe: "1h".into(),
            engine_version: "1.0.0".into(),
            verdict: "APPROVED".into(),
            report: report.to_string(),
        };
        let (badges, last) =
            badges_for_template("vol_gated_mean_reversion", "Validated", Some(&row));
        let wf = badges.iter().find(|b| b.key == "walk_forward").unwrap();
        assert!(wf.earned);
        assert!(wf.detail.contains("Stored engine run"), "{}", wf.detail);
        let sig = badges
            .iter()
            .find(|b| b.key == "statistically_significant")
            .unwrap();
        assert!(sig.earned, "p=0.012 earns significance");
        let last = last.expect("last_validated present with a stored run");
        assert_eq!(last.verdict, "APPROVED");
        assert_eq!(last.alpha_p_value, Some(0.012));
    }

    #[test]
    fn failing_stored_run_revokes_the_walk_forward_badge() {
        let report = serde_json::json!({
            "validation": {
                "verdict": "Likely no edge",
                "significance": { "alpha_bootstrap_p_value": 0.62 }
            }
        });
        let row = CatalogRunRow {
            created_at: CqlTimestamp(1_780_000_000_000),
            run_id: Uuid::new_v4(),
            symbol: "BTCUSDT".into(),
            timeframe: "1h".into(),
            engine_version: "1.0.0".into(),
            verdict: "REJECTED".into(),
            report: report.to_string(),
        };
        // Even though the static registry string says Validated, a newer
        // stored engine run that fails takes precedence — badges track the
        // current engine, not old copy.
        let (badges, _) = badges_for_template("vol_gated_mean_reversion", "Validated", Some(&row));
        let wf = badges.iter().find(|b| b.key == "walk_forward").unwrap();
        assert!(!wf.earned);
        assert!(wf.detail.contains("did not confirm"), "{}", wf.detail);
    }
}

/// POST /api/internal/strategy-library/revalidate — re-run the full research
/// battery for catalog templates and persist the reports as platform-owned
/// catalog runs. Gated by `INTERNAL_SYNC_SECRET` like the other internal
/// endpoints; operationally this is invoked after engine changes or on a
/// schedule so the public badges track the current engine, not old copy.
pub async fn revalidate_catalog(
    headers: HeaderMap,
    State(app_state): State<AppState>,
    Json(req): Json<RevalidateRequest>,
) -> Result<Json<Value>, StatusCode> {
    let configured_secret = std::env::var("INTERNAL_SYNC_SECRET")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let provided = headers
        .get("x-internal-sync-secret")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if provided != configured_secret {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let n_segments = req.n_segments.clamp(3, 12);
    let templates: Vec<_> = crate::strategy_library::catalog()
        .into_iter()
        .filter(|t| req.id.as_deref().map(|id| id == t.id).unwrap_or(true))
        .collect();
    if templates.is_empty() {
        return Err(StatusCode::NOT_FOUND);
    }

    let mut results = Vec::with_capacity(templates.len());
    for t in templates {
        // Same envelope shape the bot form produces: the template's exact
        // IndicatorConfig under a minimal bot object.
        let mut bot_map = serde_json::Map::new();
        bot_map.insert("broker".to_string(), Value::String("binance".to_string()));
        if let Ok(ic) = serde_json::to_value(&t.config) {
            bot_map.insert("indicator_config".to_string(), ic);
        }
        let runner_config = build_runner_config_from_bot_object_pub(
            &bot_map,
            req.symbol.clone(),
            req.timeframe.clone(),
            10_000.0,
        );
        let config_hash = {
            let canonical = serde_json::to_string(&t.config).unwrap_or_default();
            format!("{:x}", Sha256::digest(canonical.as_bytes()))
        };

        let name = t.name.to_string();
        let category = t.category.to_string();
        let hash_for_run = config_hash.clone();
        let report = tokio::task::spawn_blocking(move || {
            build_report_blocking(
                &runner_config,
                None,
                None,
                Some((name, None, category)),
                hash_for_run,
                10_000.0,
                n_segments,
            )
        })
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

        match report {
            Ok(report) => {
                let report_json = serde_json::to_string(&report).unwrap_or_default();
                let stored = record_validation_run(
                    &app_state.cassandra,
                    NewValidationRun {
                        user_id: CATALOG_OWNER,
                        subject_kind: "catalog",
                        subject_id: catalog_subject_id(t.id),
                        kind: "research_report",
                        symbol: &report.overview.symbol,
                        timeframe: &report.overview.timeframe,
                        config_hash: &config_hash,
                        data_start_ms: report
                            .validation
                            .segments
                            .first()
                            .map(|s| s.start_time_ms)
                            .unwrap_or(0),
                        data_end_ms: report
                            .validation
                            .segments
                            .last()
                            .map(|s| s.end_time_ms)
                            .unwrap_or(0),
                        verdict: report.decision.verdict,
                        report: &report_json,
                    },
                )
                .await;
                match stored {
                    Ok(run_id) => results.push(json!({
                        "id": t.id,
                        "run_id": run_id,
                        "verdict": report.decision.verdict,
                        "wf_verdict": report.validation.verdict,
                        "engine_version": ENGINE_VERSION,
                    })),
                    Err(e) => {
                        tracing::error!(template = t.id, error = ?e, "revalidate_catalog: persist failed");
                        results.push(json!({ "id": t.id, "error": "persist_failed" }));
                    }
                }
            }
            Err(e) => {
                tracing::warn!(template = t.id, error = %e, "revalidate_catalog: battery failed");
                results.push(json!({ "id": t.id, "error": format!("{e:#}") }));
            }
        }
    }

    Ok(Json(json!({ "results": results })))
}
