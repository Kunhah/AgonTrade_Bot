pub mod service;
pub mod exposure;
pub mod correlation;
pub mod circuit_breaker;
pub mod portfolio_limits;
pub mod agon_overlay;

pub use service::*;
pub use exposure::{check_aggregate_exposure, check_correlation_adjusted_exposure, AggregateExposureCheck};
pub use circuit_breaker::{
    evaluate as evaluate_breakers, BreakerLevel, BreakerOutcome, BreakerThresholds, EquitySnapshot,
};
pub use portfolio_limits::{
    check_portfolio_limits, evaluate_portfolio_limits, poll_account, poll_portfolio_equity, AccountSnapshot,
    AccountValuation, PortfolioLimits, PortfolioSnapshot,
};
pub use correlation::{
    compute_correlation_matrix, effective_exposure, CorrelationMatrix,
};
