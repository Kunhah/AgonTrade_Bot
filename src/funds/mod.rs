//! Fund tier → asset-manager product (Phase 1: data model + service).
//!
//! One manager (`funds.manager_user_id`) operates validated strategies across
//! multiple CLIENT accounts (`managed_accounts`). The manager is the legal
//! principal; the platform never takes custody — client funds stay in the
//! client's own exchange account, reached via the client's own trade-only
//! (withdrawal-DISABLED) credential.
//!
//! Phase 1 scope: entities + CRUD for funds and managed accounts, including the
//! consent lifecycle (a managed account is not tradeable until the client has
//! explicitly granted scoped, revocable consent). Strategy deployment, fee
//! accounting, and the delegation auth checks are later phases — but the data
//! model and the "active ⇒ consented" invariant are enforced here and in the DB.
//!
//! See docs/FUND_TIER_ASSET_MANAGER_DESIGN.md.

pub mod accounting;
pub mod service;
pub mod settlement;
pub mod strategies;

pub use service::{
    AccountBotSpec, AccountStatement, ConsentGrant, FeeInvoice, FeeInvoiceLine, FeePayment,
    FeePosition, Fund, FundAccountingEntry, FundDeployment, FundError, FundPerformance,
    FundService, InvestorSummary, InvoiceDetail, ManagedAccount, NewDeployment, NewFund,
    NewManagedAccount, NewPayment, PAYMENT_METHODS,
};
