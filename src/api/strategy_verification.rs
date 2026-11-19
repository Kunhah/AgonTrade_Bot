//! Phase 0 — engine-computed strategy verification.
//!
//! Runs the honest rolling walk-forward battery on a marketplace strategy
//! config and persists a verdict to the shared `strategy_verification` table.
//! The Frontend marketplace reads that table to gate paid listings (a strategy
//! can only be sold if its verdict is `live` or `validated`). The Bot is the
//! sole writer — the marketplace never trusts client-supplied numbers.
//!
//! Auth mirrors the other `/api/internal/*` endpoints: a shared
//! `INTERNAL_SYNC_SECRET` header, since the only caller is the Frontend backend
//! (same trust domain, same Postgres database).

use axum::{
    http::{HeaderMap, StatusCode},
    Extension, Json as JsonBody,
};
use serde::Deserialize;
use serde_json::{json, Value};
use uuid::Uuid;

use super::AppState;
use crate::api::backtest::build_runner_config_from_bot_object_pub;
use crate::api::walk_forward::validation_verdict;
use crate::research::run_walk_forward_from_config;

#[derive(Debug, Deserialize)]
pub struct VerifyRequest {
    /// The strategy author / would-be seller (marketplace `author_id`).
    pub author_id: Uuid,
    /// The exact `config_json` string the marketplace stores. Hashed verbatim
    /// (trimmed) so the verdict matches the marketplace's gate lookup.
    pub config_json: String,
    pub symbol: String,
    pub timeframe: String,
    #[serde(default = "default_segments")]
    pub n_segments: usize,
    #[serde(default = "default_balance")]
    pub initial_balance: f64,
    /// Set when the author already runs this exact config live/paper on a real
    /// bot; upgrades a passing verdict from `validated` to `live`.
    #[serde(default)]
    pub has_live_track_record: bool,
}

fn default_segments() -> usize {
    6
}
fn default_balance() -> f64 {
    10_000.0
}

/// FNV-1a over `"{author_id}\n{trimmed_config}"`. MUST stay byte-identical to
/// `MarketplaceService::config_hash` in the Frontend backend — the two are
/// separate crates, so we use an explicit stable hash, not `DefaultHasher`.
pub fn config_hash(author_id: Uuid, config_json: &str) -> String {
    let input = format!("{}\n{}", author_id, config_json.trim());
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325; // FNV offset basis
    for b in input.as_bytes() {
        hash ^= *b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3); // FNV prime
    }
    format!("{hash:016x}")
}

/// Map the walk-forward verdict vocabulary onto the marketplace gate vocabulary.
/// Only a clear out-of-sample winner ("Validated") is sellable; everything else
/// blocks a paid listing. A live track record upgrades it to `live`.
fn gate_verdict(wf_verdict: &str, has_live: bool) -> &'static str {
    match wf_verdict {
        "Validated" => {
            if has_live {
                "live"
            } else {
                "validated"
            }
        }
        "Promising" => "weak",
        _ => "failed", // "Likely no edge" / "Unvalidated" / anything else
    }
}

fn extract_bot_map(config_json: &str) -> serde_json::Map<String, Value> {
    let parsed: Value = serde_json::from_str(config_json.trim()).unwrap_or(Value::Null);
    // Tolerate both a flat bot object and a `{ "bot": { ... } }` wrapper.
    let obj = match &parsed {
        Value::Object(m) => match m.get("bot") {
            Some(Value::Object(inner)) => inner.clone(),
            _ => m.clone(),
        },
        _ => serde_json::Map::new(),
    };
    obj
}

pub async fn verify_strategy(
    headers: HeaderMap,
    Extension(app_state): Extension<AppState>,
    JsonBody(req): JsonBody<VerifyRequest>,
) -> Result<JsonBody<Value>, StatusCode> {
    // Shared-secret gate — same mechanism as the other internal endpoints.
    let configured_secret = std::env::var("INTERNAL_SYNC_SECRET")
        .ok()
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let provided_secret = headers
        .get("x-internal-sync-secret")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    if !crate::security::constant_time_eq(provided_secret.as_bytes(), configured_secret.as_bytes()) {
        return Err(StatusCode::UNAUTHORIZED);
    }

    let hash = config_hash(req.author_id, &req.config_json);
    let bot_map = extract_bot_map(&req.config_json);
    let n_segments = req.n_segments.clamp(3, 12);
    let initial_balance = if req.initial_balance > 0.0 {
        req.initial_balance
    } else {
        10_000.0
    };

    let config = build_runner_config_from_bot_object_pub(
        &bot_map,
        req.symbol.clone(),
        req.timeframe.clone(),
        initial_balance,
    );

    // Walk-forward is CPU-heavy (K backtests); keep it off the async executor.
    let wf = tokio::task::spawn_blocking(move || run_walk_forward_from_config(&config, n_segments))
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;

    let (verdict, report_value) = match wf {
        Ok(report) => {
            let (wf_verdict, detail) = validation_verdict(
                report.robustness_score,
                report.segments_beating_hold,
                report.n_segments,
                report.mean_alpha_pct,
            );
            let verdict = gate_verdict(wf_verdict, req.has_live_track_record);
            let segments: Vec<Value> = report
                .segments
                .iter()
                .map(|s| {
                    json!({
                        "segment_index": s.segment_index,
                        "start_date": s.start_date,
                        "end_date": s.end_date,
                        "return_pct": s.return_pct,
                        "buy_hold_return_pct": s.buy_hold_return_pct,
                        "alpha_vs_hold_pct": s.alpha_vs_hold_pct,
                        "max_drawdown": s.max_drawdown,
                        "sharpe_ratio": s.sharpe_ratio,
                        "total_trades": s.total_trades,
                    })
                })
                .collect();
            let value = json!({
                "symbol": report.symbol,
                "timeframe": report.timeframe,
                "n_segments": report.n_segments,
                "positive_periods": report.positive_periods,
                "total_periods": report.total_periods,
                "positive_pct": report.positive_pct,
                "mean_return_pct": report.mean_return_pct,
                "mean_buy_hold_return_pct": report.mean_buy_hold_return_pct,
                "mean_alpha_pct": report.mean_alpha_pct,
                "segments_beating_hold": report.segments_beating_hold,
                "worst_return_pct": report.worst_return_pct,
                "best_return_pct": report.best_return_pct,
                "worst_drawdown_pct": report.worst_drawdown_pct,
                "mean_sharpe": report.mean_sharpe,
                "robustness_score": report.robustness_score,
                "wf_verdict": wf_verdict,
                "wf_verdict_detail": detail,
                "segments": segments,
            });
            (verdict, value)
        }
        Err(e) => (
            "failed",
            json!({
                "error": format!("walk-forward could not be computed: {e}"),
            }),
        ),
    };

    persist_verification(
        &app_state.pg_pool,
        req.author_id,
        &hash,
        verdict,
        &report_value,
    )
    .await
    .map_err(|e| {
        tracing::error!(author = %req.author_id, error = %e, "persist_verification failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    Ok(JsonBody(json!({
        "author_id": req.author_id,
        "config_hash": hash,
        "verdict": verdict,
        "sellable": matches!(verdict, "live" | "validated"),
        "report": report_value,
    })))
}

/// Upsert a verification row. Idempotent on `(author_id, config_hash)`. Creates
/// the table on first use so the Bot doesn't depend on the marketplace having
/// initialized the shared schema yet. `report_json` is sent as text and cast to
/// `jsonb` so we don't need sqlx's `json` feature on the Bot.
async fn persist_verification(
    pool: &sqlx::PgPool,
    author_id: Uuid,
    config_hash: &str,
    verdict: &str,
    report_json: &Value,
) -> Result<(), sqlx::Error> {
    let _ = sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS strategy_verification (
            id UUID PRIMARY KEY,
            author_id UUID NOT NULL,
            config_hash TEXT NOT NULL,
            verdict TEXT NOT NULL,
            report_json JSONB NOT NULL DEFAULT '{}',
            verified_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
        )
        "#,
    )
    .execute(pool)
    .await;
    let _ = sqlx::query(
        "CREATE UNIQUE INDEX IF NOT EXISTS idx_strategy_verification_key \
         ON strategy_verification(author_id, config_hash)",
    )
    .execute(pool)
    .await;

    let report_text = serde_json::to_string(report_json).unwrap_or_else(|_| "{}".to_string());
    sqlx::query(
        r#"
        INSERT INTO strategy_verification (id, author_id, config_hash, verdict, report_json, verified_at)
        VALUES ($1, $2, $3, $4, $5::jsonb, NOW())
        ON CONFLICT (author_id, config_hash)
        DO UPDATE SET verdict = EXCLUDED.verdict,
                      report_json = EXCLUDED.report_json,
                      verified_at = NOW()
        "#,
    )
    .bind(Uuid::new_v4())
    .bind(author_id)
    .bind(config_hash)
    .bind(verdict)
    .bind(report_text)
    .execute(pool)
    .await?;
    Ok(())
}
