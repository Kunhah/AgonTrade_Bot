//! Live trading performance analytics.
//!
//! [`performance`] is a *pure* metrics engine: it turns a slice of realized
//! trades ([`performance::TradePoint`]) plus an optional capital base into a
//! rich [`performance::PerformanceMetrics`] (PnL, win rate, profit factor,
//! drawdown, Sharpe/Sortino, and per-month / per-year return breakdowns). It
//! has no database or async dependency so it is reused identically by the
//! per-bot endpoint, the account-wide aggregate, and the rollup worker, and is
//! unit-tested in isolation.

pub mod fleet;
pub mod performance;
pub mod timeseries;
