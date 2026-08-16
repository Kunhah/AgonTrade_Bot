// Outbound HTTP webhook delivery for Business customers.
//
// The dispatcher worker consumes events from the Valkey stream
// (`eq:events:bot`) under its own consumer group. For each event with an
// `org_id`, it looks up active `org_webhooks` for that org whose
// `event_types` either include the event type or is empty (= subscribe
// to all). Each match becomes a row in `webhook_deliveries`. A second
// loop scans that table for due rows and POSTs to the destination URL
// with an HMAC-SHA256 signature in the `X-EQ-Signature` header. Failures
// bump `attempt_count` and reschedule `next_attempt_at` per
// `retry_after_for_attempt()` until `max_attempts`, at which point the
// row is parked in 'dead'.

pub mod model;
pub mod service;
pub mod signing;

pub use model::{Webhook, WebhookDelivery, WebhookDeliveryStatus};
pub use service::WebhookService;
pub use signing::{retry_after_for_attempt, sign_payload, verify_signature};
