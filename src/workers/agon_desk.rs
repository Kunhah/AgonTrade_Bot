//! Agon risk desk worker. One pass a minute, on one replica at a time.
//!
//! Opt-in via `AGON_DESK_ENABLED=1` (default off, like the other monitors).
//! With it on and nothing else configured, the desk runs on free sources only
//! (withdrawal status, status pages, pegs, announcements, RSS, Snapshot) and
//! every user is in shadow mode, so it changes no order until a user opts in.
//! See `crate::agon` for the model and X settings.

use std::sync::Arc;
use std::time::Duration;

use uuid::Uuid;

use super::WorkerContext;
use crate::agon::pipeline::Desk;

/// Fixed lease key so exactly one replica runs the desk each minute.
const LEADER_KEY: Uuid = Uuid::from_u128(0x6167_6f6e_6465_736b_0000_0000_0000_0001);

fn enabled() -> bool {
    std::env::var("AGON_DESK_ENABLED").map(|v| v == "1" || v.eq_ignore_ascii_case("true")).unwrap_or(false)
}

pub async fn run_agon_desk(context: Arc<WorkerContext>) {
    if !enabled() {
        tracing::info!("agon desk disabled (set AGON_DESK_ENABLED=1 to enable)");
        return;
    }
    let pool = match crate::agon::store::shared_pool() {
        Ok(p) => p,
        Err(e) => {
            tracing::error!(error = %e, "agon desk: no Postgres pool; not starting");
            return;
        }
    };
    let mut desk = Desk::new();
    tracing::info!("agon desk started");
    let mut ticker = tokio::time::interval(Duration::from_secs(60));
    loop {
        ticker.tick().await;
        let leader = context.membership.acquire_execution_lease(&LEADER_KEY, 90).await.unwrap_or(false);
        if !leader {
            continue;
        }
        if let Err(e) = desk.tick(&context, &pool).await {
            tracing::warn!(error = %e, "agon desk pass failed");
        }
    }
}
