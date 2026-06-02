// Engine SLA / uptime measurement.
//
// We record one row per UTC minute in `engine_heartbeats` whenever the
// engine completes its background loop. Uptime over a window is the
// ratio of minutes with at least one row to the total minutes in the
// window.
//
// "Current status" is a coarser signal derived from the freshness of
// the most recent heartbeat: up if seen in the last 2 minutes,
// degraded if seen in the last 5, down otherwise. Subscribers can
// treat anything other than `up` as a paging condition.

use chrono::{DateTime, Duration as ChronoDuration, DurationRound, Utc};
use serde::Serialize;
use sqlx::PgPool;

/// Default uptime target surfaced as `target` in the API response.
/// Comes from the business page claim. Override at runtime with
/// `SLA_UPTIME_TARGET=0.9999` etc.
pub const DEFAULT_UPTIME_TARGET: f64 = 0.9995;

/// Pre-defined windows reported by the API in one round-trip. Tuned
/// to the standard SLO windows enterprise customers track.
pub const SLA_WINDOWS: &[(&str, i64)] = &[
    ("1h", 60),
    ("24h", 24 * 60),
    ("7d", 7 * 24 * 60),
    ("30d", 30 * 24 * 60),
    ("90d", 90 * 24 * 60),
];

/// Thresholds for the `current_status` enum. A heartbeat is the worker
/// writing a row once per `HEARTBEAT_INTERVAL_SECS`; the up threshold
/// is one full interval plus a margin.
pub const STATUS_UP_THRESHOLD_SECS: i64 = 120;
pub const STATUS_DEGRADED_THRESHOLD_SECS: i64 = 300;

#[derive(Debug, Clone, Copy, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum EngineStatus {
    Up,
    Degraded,
    Down,
}

#[derive(Debug, Clone, Serialize)]
pub struct WindowUptime {
    pub label: String,
    pub window_minutes: i64,
    pub up_minutes: i64,
    pub uptime_ratio: f64,
    pub meets_target: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct SlaReport {
    pub target: f64,
    pub current_status: EngineStatus,
    pub last_heartbeat_at: Option<DateTime<Utc>>,
    pub windows: Vec<WindowUptime>,
}

/// Insert a heartbeat row for the current minute. Idempotent — running
/// this every 30 seconds (or from many replicas at once) yields at most
/// one row per minute.
pub async fn record_heartbeat(pool: &PgPool, source: &str) -> Result<bool, sqlx::Error> {
    let bucket = current_minute_bucket();
    let res = sqlx::query(
        r#"
        INSERT INTO engine_heartbeats (minute_bucket, source, recorded_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (minute_bucket) DO NOTHING
        "#,
    )
    .bind(bucket)
    .bind(source)
    .execute(pool)
    .await?;
    Ok(res.rows_affected() > 0)
}

/// Drop heartbeats older than `keep_days`. Called from the heartbeat
/// worker so the table stays bounded without a separate maintenance
/// job.
pub async fn prune_old_heartbeats(pool: &PgPool, keep_days: i64) -> Result<u64, sqlx::Error> {
    let res = sqlx::query(
        r#"
        DELETE FROM engine_heartbeats
        WHERE minute_bucket < NOW() - ($1 || ' days')::INTERVAL
        "#,
    )
    .bind(keep_days.to_string())
    .execute(pool)
    .await?;
    Ok(res.rows_affected())
}

pub async fn report(pool: &PgPool, target: f64) -> Result<SlaReport, sqlx::Error> {
    let last = last_heartbeat_at(pool).await?;
    let current_status = classify_status(last, Utc::now());

    let mut windows = Vec::with_capacity(SLA_WINDOWS.len());
    for (label, minutes) in SLA_WINDOWS {
        let up = count_buckets_in_last(pool, *minutes).await?;
        windows.push(window_uptime(label, *minutes, up, target));
    }

    Ok(SlaReport {
        target,
        current_status,
        last_heartbeat_at: last,
        windows,
    })
}

async fn last_heartbeat_at(pool: &PgPool) -> Result<Option<DateTime<Utc>>, sqlx::Error> {
    let row: Option<(DateTime<Utc>,)> = sqlx::query_as(
        "SELECT MAX(minute_bucket) AS most_recent FROM engine_heartbeats",
    )
    .fetch_optional(pool)
    .await?;
    Ok(row.and_then(|(v,)| Some(v)))
}

async fn count_buckets_in_last(pool: &PgPool, minutes: i64) -> Result<i64, sqlx::Error> {
    let row: (i64,) = sqlx::query_as(
        r#"
        SELECT COUNT(*) AS up FROM engine_heartbeats
        WHERE minute_bucket >= NOW() - ($1 || ' minutes')::INTERVAL
        "#,
    )
    .bind(minutes.to_string())
    .fetch_one(pool)
    .await?;
    Ok(row.0)
}

fn current_minute_bucket() -> DateTime<Utc> {
    Utc::now()
        .duration_trunc(ChronoDuration::minutes(1))
        .expect("minute truncation never fails")
}

pub(crate) fn classify_status(
    last_heartbeat: Option<DateTime<Utc>>,
    now: DateTime<Utc>,
) -> EngineStatus {
    let Some(last) = last_heartbeat else {
        return EngineStatus::Down;
    };
    let age = (now - last).num_seconds();
    if age <= STATUS_UP_THRESHOLD_SECS {
        EngineStatus::Up
    } else if age <= STATUS_DEGRADED_THRESHOLD_SECS {
        EngineStatus::Degraded
    } else {
        EngineStatus::Down
    }
}

pub(crate) fn window_uptime(
    label: &str,
    window_minutes: i64,
    up_minutes: i64,
    target: f64,
) -> WindowUptime {
    let denom = window_minutes.max(1) as f64;
    let ratio = (up_minutes.max(0) as f64 / denom).clamp(0.0, 1.0);
    WindowUptime {
        label: label.to_string(),
        window_minutes,
        up_minutes,
        uptime_ratio: ratio,
        meets_target: ratio >= target,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_window_is_one_hundred_percent() {
        let w = window_uptime("1h", 60, 60, 0.9995);
        assert_eq!(w.uptime_ratio, 1.0);
        assert!(w.meets_target);
    }

    #[test]
    fn empty_window_is_zero_and_misses_target() {
        let w = window_uptime("1h", 60, 0, 0.9995);
        assert_eq!(w.uptime_ratio, 0.0);
        assert!(!w.meets_target);
    }

    #[test]
    fn over_count_caps_at_one() {
        // If for some reason up_minutes > window (e.g. tz weirdness),
        // we clamp at 1.0 rather than reporting impossible >100%.
        let w = window_uptime("1h", 60, 999, 0.9995);
        assert_eq!(w.uptime_ratio, 1.0);
    }

    #[test]
    fn target_boundary_is_inclusive() {
        // 9 down minutes out of 24*60 = 1440 → 99.375%
        let down = 9;
        let up = 24 * 60 - down;
        let w = window_uptime("24h", 24 * 60, up, 0.99375);
        assert!(w.meets_target, "ratio {} should meet target", w.uptime_ratio);
    }

    #[test]
    fn meets_target_with_99_95_pct() {
        // 24h: tolerate 0.0005 * 1440 = 0.72 down minutes → 0 down minutes ok
        let w = window_uptime("24h", 24 * 60, 24 * 60, 0.9995);
        assert!(w.meets_target);
        let w = window_uptime("24h", 24 * 60, 24 * 60 - 1, 0.9995);
        // 1439/1440 ≈ 0.99930… < 0.9995
        assert!(!w.meets_target);
    }

    #[test]
    fn status_up_within_two_minutes() {
        let now = Utc::now();
        let last = now - ChronoDuration::seconds(STATUS_UP_THRESHOLD_SECS - 1);
        assert_eq!(classify_status(Some(last), now), EngineStatus::Up);
        let last = now - ChronoDuration::seconds(STATUS_UP_THRESHOLD_SECS);
        assert_eq!(classify_status(Some(last), now), EngineStatus::Up);
    }

    #[test]
    fn status_degraded_within_five_minutes() {
        let now = Utc::now();
        let last = now - ChronoDuration::seconds(STATUS_UP_THRESHOLD_SECS + 1);
        assert_eq!(classify_status(Some(last), now), EngineStatus::Degraded);
        let last = now - ChronoDuration::seconds(STATUS_DEGRADED_THRESHOLD_SECS);
        assert_eq!(classify_status(Some(last), now), EngineStatus::Degraded);
    }

    #[test]
    fn status_down_beyond_degraded_threshold() {
        let now = Utc::now();
        let last = now - ChronoDuration::seconds(STATUS_DEGRADED_THRESHOLD_SECS + 1);
        assert_eq!(classify_status(Some(last), now), EngineStatus::Down);
    }

    #[test]
    fn status_down_when_no_heartbeats() {
        let now = Utc::now();
        assert_eq!(classify_status(None, now), EngineStatus::Down);
    }

    #[test]
    fn window_table_is_well_formed() {
        assert!(!SLA_WINDOWS.is_empty());
        for (label, minutes) in SLA_WINDOWS {
            assert!(!label.is_empty(), "empty label");
            assert!(*minutes > 0, "{label} has non-positive minutes");
        }
        let labels: Vec<_> = SLA_WINDOWS.iter().map(|(l, _)| *l).collect();
        let unique: std::collections::HashSet<_> = labels.iter().collect();
        assert_eq!(labels.len(), unique.len(), "duplicate labels");
    }
}
