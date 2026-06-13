//! Public endpoint exposing the curated, regime-tagged strategy library.
//!
//! Single source of truth = [`crate::strategy_library`]. The frontend bot-form
//! picker and the fund deploy dropdown both read this so the choices shown — and
//! the config they pre-fill — always match what was validated. Static data, no
//! auth required.

use axum::{response::IntoResponse, Json};
use serde::Serialize;

use crate::models::trading_bot::IndicatorConfig;
use crate::strategy_library::StrategyStat;

#[derive(Serialize)]
struct StrategyTemplateDto {
    id: &'static str,
    name: &'static str,
    category: &'static str,
    summary: &'static str,
    honest_caveat: &'static str,
    validation: &'static str,
    /// Labelled walk-forward performance stats shown on the strategy card.
    metrics: Vec<StrategyStat>,
    fund_deployable: bool,
    /// The validated config the frontend pre-fills the bot form with.
    config: IndicatorConfig,
}

/// GET /api/strategy-library — return the curated catalog.
pub async fn list_strategy_library() -> impl IntoResponse {
    let templates: Vec<StrategyTemplateDto> = crate::strategy_library::catalog()
        .into_iter()
        .map(|t| StrategyTemplateDto {
            id: t.id,
            name: t.name,
            category: t.category,
            summary: t.summary,
            honest_caveat: t.honest_caveat,
            validation: t.validation,
            metrics: t.metrics,
            fund_deployable: t.fund_deployable,
            config: t.config,
        })
        .collect();
    Json(serde_json::json!({ "templates": templates }))
}
