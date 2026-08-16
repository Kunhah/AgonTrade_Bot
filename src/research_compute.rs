//! Research compute admission control — the honest version of "priority
//! compute".
//!
//! Heavy research endpoints (backtest, walk-forward, Monte Carlo, unified
//! research report) run CPU-bound work on the blocking pool. This module
//! bounds how many run at once and gives Fund/Enterprise a RESERVED lane:
//!
//!   * total concurrent research jobs ≤ `RESEARCH_COMPUTE_CONCURRENCY`
//!     (default 2 × cores clamped to [4, 16]),
//!   * of which `RESEARCH_COMPUTE_RESERVED` slots (default 25%, ≥1) are
//!     usable ONLY by Fund/Enterprise callers.
//!
//! Lower tiers can never occupy the reserved slots, so a burst of retail
//! backtests cannot starve an Enterprise team's validation runs — which is
//! exactly what "priority research compute" is sold as, and nothing more.
//! Everyone still queues fairly within their lane (Tokio semaphores are
//! FIFO), and waiting is bounded: a caller that would wait longer than
//! `QUEUE_TIMEOUT` gets a 503 with an honest message instead of hanging.

use std::sync::OnceLock;
use std::time::Duration;

use tokio::sync::{Semaphore, SemaphorePermit};

use crate::security::auth::UserTier;

const QUEUE_TIMEOUT: Duration = Duration::from_secs(120);

struct Lanes {
    /// Open to every tier.
    general: Semaphore,
    /// Fund/Enterprise only.
    reserved: Semaphore,
}

fn env_usize(name: &str) -> Option<usize> {
    std::env::var(name).ok()?.trim().parse().ok()
}

fn lanes() -> &'static Lanes {
    static LANES: OnceLock<Lanes> = OnceLock::new();
    LANES.get_or_init(|| {
        let cores = std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4);
        let total = env_usize("RESEARCH_COMPUTE_CONCURRENCY")
            .unwrap_or((cores * 2).clamp(4, 16))
            .max(2);
        let reserved = env_usize("RESEARCH_COMPUTE_RESERVED")
            .unwrap_or((total / 4).max(1))
            .min(total - 1);
        tracing::info!(
            total,
            reserved,
            "research compute lanes initialized (reserved = Fund/Enterprise only)"
        );
        Lanes {
            general: Semaphore::new(total - reserved),
            reserved: Semaphore::new(reserved),
        }
    })
}

/// Held for the duration of one research computation. Dropping it frees the
/// slot.
pub struct ComputeSlot {
    _permit: SemaphorePermit<'static>,
}

/// Why a slot could not be handed out. Callers should map this to a 503 with
/// the message shown verbatim.
#[derive(Debug)]
pub struct QueueFull {
    pub message: &'static str,
}

/// Wait for a research compute slot. Fund/Enterprise callers race the
/// reserved lane against the general one and take whichever frees first;
/// everyone else waits on the general lane only.
pub async fn acquire(tier: &UserTier) -> Result<ComputeSlot, QueueFull> {
    let lanes = lanes();
    let priority = matches!(tier, UserTier::Fund | UserTier::Enterprise);
    let permit = if priority {
        tokio::time::timeout(QUEUE_TIMEOUT, async {
            tokio::select! {
                p = lanes.reserved.acquire() => p,
                p = lanes.general.acquire() => p,
            }
        })
        .await
    } else {
        tokio::time::timeout(QUEUE_TIMEOUT, lanes.general.acquire()).await
    };
    match permit {
        Ok(Ok(permit)) => Ok(ComputeSlot { _permit: permit }),
        // Semaphores are never closed; acquire() only errs on close.
        Ok(Err(_)) => Err(QueueFull {
            message: "Research compute is shutting down. Please retry shortly.",
        }),
        Err(_) => Err(QueueFull {
            message: "All research compute slots have been busy for over two minutes. Your request was NOT run — please retry. (Fund/Enterprise tiers have a reserved compute lane.)",
        }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn priority_tier_can_use_reserved_lane() {
        // Drain the general lane completely.
        let lanes = lanes();
        let general_capacity = lanes.general.available_permits();
        let mut held = Vec::new();
        for _ in 0..general_capacity {
            held.push(lanes.general.acquire().await.unwrap());
        }
        assert_eq!(lanes.general.available_permits(), 0);

        // Free tier now cannot get a slot without waiting…
        assert!(lanes.general.try_acquire().is_err());
        // …but Fund still can, via the reserved lane.
        let slot = acquire(&UserTier::Fund).await.expect("reserved lane");
        drop(slot);
        drop(held);
    }
}
