//! Official Rust SDK for the EpochalQuant Business API.
//!
//! Quickstart:
//! ```no_run
//! use epochalquant::EpochalQuantClient;
//!
//! # async fn run() -> Result<(), epochalquant::Error> {
//! let eq = EpochalQuantClient::new(std::env::var("EQ_API_KEY").unwrap())?;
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

pub use client::{EpochalQuantClient, EpochalQuantClientBuilder, HttpClient};
pub use errors::Error;
pub use webhook_verify::{verify_signature, VerifySignatureError};
