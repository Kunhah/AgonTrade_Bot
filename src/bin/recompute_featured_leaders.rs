//! One-shot CLI: run the featured-leaders recompute exactly once and
//! print what happened per strategy. Use this on the deployed bot host
//! to verify the pipeline works (Cassandra reachable, past_data present,
//! external HTTP reachable) without waiting for the worker's hourly tick.
//!
//! Usage from the EpochalQuant_Bot crate root:
//!   cargo run --bin recompute_featured_leaders
//!
//! Honors the same env vars as the bot's main worker:
//!   CASSANDRA_NODES (default 127.0.0.1:9042)
//!   CASSANDRA_KEYSPACE (default epochalquant)
//!   VALKEY_URL (default redis://127.0.0.1:6379)
//!   EPOCHALQUANT_PAST_DATA_DIR (default <repo>/past_data — must be set
//!     in deployments where the binary runs outside the source tree)

use std::sync::Arc;

use anyhow::Result;
use dotenvy::dotenv;
use tracing::{error, info};
use tracing_subscriber::fmt;

use epochalquant::database::{BotCacheValkey, CassandraClient, ValkeyClient};
use epochalquant::models::featured_leaders::featured_leaders;
use epochalquant::workers::featured_leaders_recompute::{
    compute_metrics_with_ingestion, LeaderStatus, SNAPSHOT_KEY,
};
use epochalquant::workers::WorkerContext;

#[tokio::main]
async fn main() -> Result<()> {
    fmt::init();
    let _ = dotenv();

    let cassandra_nodes = std::env::var("CASSANDRA_NODES")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_string())
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    let cassandra_keyspace =
        std::env::var("CASSANDRA_KEYSPACE").unwrap_or_else(|_| "epochalquant".to_string());

    info!("📦 SNAPSHOT_KEY = {SNAPSHOT_KEY}");
    if let Ok(p) = std::env::var("EPOCHALQUANT_PAST_DATA_DIR") {
        info!("📂 EPOCHALQUANT_PAST_DATA_DIR = {p}");
        if !std::path::Path::new(&p).is_dir() {
            error!("⚠️  past_data directory does not exist at {p}");
        }
    } else {
        info!(
            "📂 EPOCHALQUANT_PAST_DATA_DIR not set; falling back to compile-time path \
             (only valid when running from the source tree)"
        );
    }

    info!("🔌 Connecting to Cassandra at {cassandra_nodes:?}");
    let cassandra = Arc::new(CassandraClient::new(cassandra_nodes, &cassandra_keyspace).await?);
    info!("🔌 Connecting to Valkey");
    let valkey = Arc::new(ValkeyClient::from_env().await?);
    let bot_cache = Arc::new(BotCacheValkey::new(valkey.clone()));
    let context = Arc::new(WorkerContext::new(cassandra.clone(), valkey.clone(), bot_cache));

    let leaders = featured_leaders();
    info!(
        "▶️  Running compute for {} featured leaders (status will print one per row)",
        leaders.len()
    );

    let mut ok = 0usize;
    let mut errored = 0usize;
    let mut not_yet = 0usize;
    for leader in &leaders {
        let row = compute_metrics_with_ingestion(leader).await;
        match row.status {
            LeaderStatus::Ok => {
                ok += 1;
                info!(
                    "✅ {:30} return={:>7} dd={:>5}% win={:>5}% sharpe={:>5} trades={}",
                    leader.id,
                    row.monthly_return_pct
                        .map(|v| format!("{v:+.2}%/mo"))
                        .unwrap_or_else(|| "—".into()),
                    row.max_drawdown_pct
                        .map(|v| format!("{v:.1}"))
                        .unwrap_or_else(|| "—".into()),
                    row.win_rate_pct
                        .map(|v| format!("{v:.0}"))
                        .unwrap_or_else(|| "—".into()),
                    row.sharpe_ratio
                        .map(|v| format!("{v:.2}"))
                        .unwrap_or_else(|| "—".into()),
                    row.total_trades.unwrap_or(0),
                );
            }
            LeaderStatus::NotYetImplemented => {
                not_yet += 1;
                info!("⏸  {:30} not_yet_implemented", leader.id);
            }
            LeaderStatus::Error => {
                errored += 1;
                error!(
                    "❌ {:30} error: {}",
                    leader.id,
                    row.error_message.as_deref().unwrap_or("(no message)"),
                );
            }
        }
        // Persist so the next dashboard fetch sees the row.
        if let Err(e) =
            epochalquant::workers::featured_leaders_recompute::write_row_for_cli(&context, &row)
                .await
        {
            error!("write failed for {}: {e:?}", leader.id);
        }
    }

    info!(
        "\n📊 Summary: ok={ok}, not_yet_implemented={not_yet}, errored={errored} (of {})",
        leaders.len()
    );
    if errored > 0 {
        info!(
            "↪ Most common cause: past_data CSVs not reachable. Set \
             EPOCHALQUANT_PAST_DATA_DIR=/path/to/past_data and re-run."
        );
    }
    Ok(())
}
