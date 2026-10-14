//! Tokio runtime sized from the container's CPU quota, not the host's core count.
//!
//! `#[tokio::main]` sizes its worker pool with `available_parallelism()`, which
//! on Linux reports the process's CPU *affinity mask*. Docker's `cpus:` limit
//! is not an affinity mask — it is a CFS bandwidth quota (`cpu.max`), and it
//! leaves the mask untouched. So a service pinned to 0.5 CPU on an 8-core host
//! still starts 8 worker threads, and every one of them is eligible to run.
//!
//! That is not free. The scheduler hands the cgroup one core's worth of runtime
//! per period and then throttles it; with eight runnable workers competing for
//! half a core, the process spends its budget migrating between cores, thrashing
//! per-CPU caches, and waking idle workers that immediately park again —
//! overhead that scales with the *gap* between the quota and the thread count.
//! The blocking pool makes it worse: its 512-thread default is sized for a
//! machine, not for a slice of one.
//!
//! Sizing the pool to the quota keeps the same throughput with far less of it
//! spent on the runtime itself. `TOKIO_WORKER_THREADS` still wins when set, so
//! an operator can override this per service without a rebuild.

use std::fs;
use std::time::Duration;

/// How long an idle blocking thread is kept before Tokio retires it. The
/// default is 10 s, which is shorter than the gap between this process's
/// polling bursts — so the same DNS lookups paid thread creation and teardown
/// on every cycle instead of reusing a warm thread.
const BLOCKING_THREAD_KEEP_ALIVE: Duration = Duration::from_secs(60);

/// Worker-thread count for this process: the CPU quota, rounded up, clamped to
/// what the host actually offers.
pub fn worker_threads() -> usize {
    if let Some(explicit) = env_usize("TOKIO_WORKER_THREADS") {
        return explicit.max(1);
    }
    let host = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    match cgroup_cpu_quota() {
        // Round up so a 0.3-CPU service still gets a whole worker, and never
        // claim more workers than the host has cores.
        Some(quota) => (quota.ceil() as usize).clamp(1, host),
        None => host,
    }
}

/// Blocking-pool ceiling. Tokio's 512 default is sized for a whole machine; on
/// a fractional-CPU service those threads are stack allocations and scheduler
/// entries that can never all be useful at once. Scaled off the worker count
/// with a floor high enough for the handful of genuinely blocking calls in the
/// process (DNS resolution, file reads, `spawn_blocking` compute).
pub fn max_blocking_threads() -> usize {
    if let Some(explicit) = env_usize("TOKIO_MAX_BLOCKING_THREADS") {
        return explicit.max(1);
    }
    (worker_threads() * 8).clamp(16, 128)
}

/// Build the process runtime. Prefer this over `#[tokio::main]` in any binary
/// that runs under a CPU limit.
pub fn build() -> std::io::Result<tokio::runtime::Runtime> {
    let workers = worker_threads();
    let blocking = max_blocking_threads();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .max_blocking_threads(blocking)
        .thread_keep_alive(BLOCKING_THREAD_KEEP_ALIVE)
        .thread_name("agon-worker")
        .enable_all()
        .build()?;
    // Logged rather than silent: when a service is CPU-starved the first thing
    // worth knowing is how many workers it decided to run and on what basis.
    tracing::info!(
        worker_threads = workers,
        max_blocking_threads = blocking,
        cpu_quota = ?cgroup_cpu_quota(),
        host_parallelism = std::thread::available_parallelism().map(|n| n.get()).unwrap_or(0),
        "tokio runtime sized from CPU quota"
    );
    Ok(runtime)
}

fn env_usize(key: &str) -> Option<usize> {
    std::env::var(key).ok()?.trim().parse::<usize>().ok()
}

/// The cgroup CPU quota in whole CPUs, or `None` when unlimited / unreadable
/// (bare metal, a non-Linux host, or a container with no limit set).
fn cgroup_cpu_quota() -> Option<f64> {
    cgroup_v2_quota().or_else(cgroup_v1_quota)
}

/// cgroup v2: `cpu.max` holds "<quota> <period>" in microseconds, or
/// "max <period>" when unlimited.
fn cgroup_v2_quota() -> Option<f64> {
    let raw = fs::read_to_string("/sys/fs/cgroup/cpu.max").ok()?;
    let mut parts = raw.split_whitespace();
    let quota = parts.next()?;
    if quota == "max" {
        return None;
    }
    let quota: f64 = quota.parse().ok()?;
    let period: f64 = parts.next()?.parse().ok()?;
    (quota > 0.0 && period > 0.0).then(|| quota / period)
}

/// cgroup v1: quota and period live in two files; a quota of -1 means unlimited.
fn cgroup_v1_quota() -> Option<f64> {
    let quota: f64 = fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_quota_us")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    if quota <= 0.0 {
        return None;
    }
    let period: f64 = fs::read_to_string("/sys/fs/cgroup/cpu/cpu.cfs_period_us")
        .ok()?
        .trim()
        .parse()
        .ok()?;
    (period > 0.0).then(|| quota / period)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_explicit_override_wins_over_the_quota() {
        // SAFETY: single-threaded test, no other thread reads the environment.
        unsafe { std::env::set_var("TOKIO_WORKER_THREADS", "3") };
        assert_eq!(worker_threads(), 3);
        unsafe { std::env::remove_var("TOKIO_WORKER_THREADS") };
    }

    #[test]
    fn the_blocking_pool_stays_within_its_bounds() {
        let n = max_blocking_threads();
        assert!((16..=128).contains(&n), "unexpected blocking pool size: {n}");
    }

    #[test]
    fn there_is_always_at_least_one_worker() {
        assert!(worker_threads() >= 1);
    }
}
