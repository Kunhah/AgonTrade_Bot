//! Official Rust SDK for the Agon Trade Business API.
//!
//! Quickstart:
//! ```no_run
//! use agontrade::AgonTradeClient;
//!
//! # async fn run() -> Result<(), agontrade::Error> {
//! let eq = AgonTradeClient::new(std::env::var("AGON_API_KEY").unwrap())?;
//! let sla = eq.sla().get().await?;
//! println!("status: {:?}", sla.current_status);
//! # Ok(())
//! # }
//! ```

mod client;
pub mod errors;
pub mod resources;
pub mod types;
pub mod webhook_verify;

pub use client::{AgonTradeClient, AgonTradeClientBuilder, HttpClient};
pub use errors::Error;
pub use webhook_verify::{verify_signature, VerifySignatureError};
