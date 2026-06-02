// Trading desks: named sub-account buckets within an org.
//
// Bots are assigned to at most one desk via `bot_desk_assignments`.
// Risk limits for a desk are stored as `(org_risk_limits, scope_type
// = 'desk', scope_id = desk_id)` rows — i.e. they reuse the existing
// risk scope machinery rather than adding a parallel table.
//
// The risk service looks up a bot's desk on each pre-trade check
// and merges desk-scoped limits between org-global and org-bot in
// the precedence chain.

pub mod service;
pub mod validation;

pub use service::{
    BotDeskAssignment, Desk, DeskPatch, DeskService, NewDesk,
};
pub use validation::ValidationError;

/// Scope-type string used in `org_risk_limits.scope_type` for
/// desk-scoped risk policies. Exported as a constant so the risk
/// service and API stay in sync.
pub const DESK_RISK_SCOPE: &str = "desk";
