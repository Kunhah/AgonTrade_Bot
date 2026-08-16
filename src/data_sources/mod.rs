//! External data-source clients used by Phase 2+ strategies in the
//! featured-leaders pipeline. Sibling modules will land here for
//! exchange funding history, sentiment providers, etc.

pub mod defillama;
pub mod binance_funding;
pub mod bybit_funding;
pub mod bybit_open_interest;
