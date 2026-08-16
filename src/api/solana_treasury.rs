//! Solana treasury indexer + public dashboard endpoint.
//!
//! The Anchor program is asset-agnostic: it can be deployed against any
//! settlement asset (AUDD, USDC, USDT, …). This module is the bot-side
//! surface that turns the program's emitted events into public stats:
//!
//! 1. **Event parsing.** The Anchor program emits `SwapExecuted` and
//!    `Settled` events on every trade. They land in the program logs as
//!    `Program data: <base64>` lines. This module decodes them — without
//!    pulling the program crate — by matching the Anchor event
//!    discriminator (first 8 bytes of `sha256("event:<Name>")`) and
//!    Borsh-deserialising the body.
//!
//! 2. **Aggregation.** A process-wide `TreasuryStats` tracks cumulative
//!    settlement-asset volume settled, settlement-asset fees paid to the
//!    protocol receiver, and counts of swaps and settles. Atomic counters
//!    keep contention low.
//!
//! 3. **HTTP surface.** `GET /api/v1/solana/treasury` returns the stats
//!    as JSON. The values are denominated in the deployment's settlement
//!    asset — for an AUDD-settled deployment they're AUDD, for a USDC-
//!    settled deployment they're USDC.
//!
//! What this module does **not** do (yet):
//!
//! * Persistence. Production should subscribe to the program's log
//!   stream via `solana_client::pubsub_client` and write each parsed
//!   event to Postgres.
//! * Per-user / per-mint breakdowns. Trivial extensions once persistence
//!   is in place.

use axum::response::Json;
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};

/// In-memory cumulative counters. Atomic so the websocket worker and the
/// HTTP handler don't need a lock to read or update. All values are in
/// raw settlement-asset mint units (decimals depend on the deployment;
/// AUDD is 6, USDC is 6, etc.).
#[derive(Debug, Default)]
pub struct TreasuryStats {
    pub swaps_executed: AtomicU64,
    pub settles_executed: AtomicU64,
    pub total_settlement_volume: AtomicU64,
    pub total_settlement_fees: AtomicU64,
    pub total_settlement_profit: AtomicU64,
}

impl TreasuryStats {
    pub fn ingest_swap_executed(&self, _event: &SwapExecutedEvent) {
        self.swaps_executed.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a `Settled` event. Volume is the settlement-asset units
    /// that landed in the user's vault on this trade
    /// (`settlement_balance_after_swap - settlement_balance_before`).
    pub fn ingest_settled(&self, e: &SettledEvent) {
        self.settles_executed.fetch_add(1, Ordering::Relaxed);
        let received = e
            .settlement_balance_after_swap
            .saturating_sub(e.settlement_balance_before);
        self.total_settlement_volume
            .fetch_add(received, Ordering::Relaxed);
        self.total_settlement_fees
            .fetch_add(e.settlement_fee, Ordering::Relaxed);
        self.total_settlement_profit
            .fetch_add(e.settlement_profit, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> TreasuryStatsSnapshot {
        TreasuryStatsSnapshot {
            swaps_executed: self.swaps_executed.load(Ordering::Relaxed),
            settles_executed: self.settles_executed.load(Ordering::Relaxed),
            total_settlement_volume_raw: self.total_settlement_volume.load(Ordering::Relaxed),
            total_settlement_fees_raw: self.total_settlement_fees.load(Ordering::Relaxed),
            total_settlement_profit_raw: self.total_settlement_profit.load(Ordering::Relaxed),
        }
    }
}

pub fn global_stats() -> &'static TreasuryStats {
    static STATS: OnceLock<TreasuryStats> = OnceLock::new();
    STATS.get_or_init(TreasuryStats::default)
}

/// Configured settlement-asset metadata for the running deployment, so
/// the HTTP response can include human-friendly fields without forcing
/// callers to map raw counters themselves. Operators set
/// `SOLANA_SETTLEMENT_SYMBOL` and `SOLANA_SETTLEMENT_DECIMALS`; we
/// default to AUDD's 6 decimals + "AUDD" symbol to match the first
/// production deployment.
pub fn settlement_metadata() -> (String, u8) {
    let symbol = std::env::var("SOLANA_SETTLEMENT_SYMBOL").unwrap_or_else(|_| "AUDD".to_string());
    let decimals: u8 = std::env::var("SOLANA_SETTLEMENT_DECIMALS")
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(6);
    (symbol, decimals)
}

#[derive(Debug, Serialize)]
pub struct TreasuryStatsSnapshot {
    pub swaps_executed: u64,
    pub settles_executed: u64,
    pub total_settlement_volume_raw: u64,
    pub total_settlement_fees_raw: u64,
    pub total_settlement_profit_raw: u64,
}

/// `GET /api/v1/solana/treasury` — public endpoint. Returns counters
/// denominated in the deployment's configured settlement asset.
pub async fn get_solana_treasury() -> Json<Value> {
    let snap = global_stats().snapshot();
    let (symbol, decimals) = settlement_metadata();
    Json(serde_json::json!({
        "settlement_symbol": symbol,
        "settlement_decimals": decimals,
        "swaps_executed": snap.swaps_executed,
        "settles_executed": snap.settles_executed,
        "total_settlement_volume": format_with_decimals(snap.total_settlement_volume_raw, decimals),
        "total_settlement_fees": format_with_decimals(snap.total_settlement_fees_raw, decimals),
        "total_settlement_profit": format_with_decimals(snap.total_settlement_profit_raw, decimals),
        "raw": {
            "total_settlement_volume_raw": snap.total_settlement_volume_raw,
            "total_settlement_fees_raw": snap.total_settlement_fees_raw,
            "total_settlement_profit_raw": snap.total_settlement_profit_raw,
        },
    }))
}

fn format_with_decimals(raw: u64, decimals: u8) -> String {
    if decimals == 0 {
        return raw.to_string();
    }
    let divisor = 10u64.pow(decimals as u32);
    let whole = raw / divisor;
    let frac = raw % divisor;
    format!("{whole}.{frac:0width$}", width = decimals as usize)
}

/* ------------------------------------------------------------------ */
/*                      Anchor event discriminators                    */
/* ------------------------------------------------------------------ */

fn anchor_event_discriminator(name: &str) -> [u8; 8] {
    let mut h = Sha256::new();
    h.update(format!("event:{name}").as_bytes());
    let d = h.finalize();
    let mut out = [0u8; 8];
    out.copy_from_slice(&d[..8]);
    out
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SwapExecutedEvent {
    pub vault: [u8; 32],
    pub user_owner: [u8; 32],
    pub mint_in: [u8; 32],
    pub mint_out: [u8; 32],
    pub amount_in: u64,
    pub amount_out: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledEvent {
    pub vault: [u8; 32],
    pub user_owner: [u8; 32],
    pub mint_in: [u8; 32],
    pub settlement_balance_before: u64,
    pub settlement_balance_after_swap: u64,
    pub settlement_profit: u64,
    pub settlement_fee: u64,
    pub fee_bps: u16,
    pub previous_high_water_mark: u64,
    pub new_high_water_mark: u64,
    pub settlement_usd_price: i64,
    pub settlement_usd_expo: i32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedEvent {
    SwapExecuted(SwapExecutedEvent),
    Settled(SettledEvent),
}

pub fn parse_event_data(b64: &str) -> Option<ParsedEvent> {
    let bytes = base64_decode(b64).ok()?;
    if bytes.len() < 8 {
        return None;
    }
    let (disc, body) = bytes.split_at(8);

    static DISC_SWAP: OnceLock<[u8; 8]> = OnceLock::new();
    static DISC_SETTLED: OnceLock<[u8; 8]> = OnceLock::new();
    let disc_swap = *DISC_SWAP.get_or_init(|| anchor_event_discriminator("SwapExecuted"));
    let disc_settled = *DISC_SETTLED.get_or_init(|| anchor_event_discriminator("Settled"));

    if disc == disc_swap {
        decode_swap_executed(body).map(ParsedEvent::SwapExecuted)
    } else if disc == disc_settled {
        decode_settled(body).map(ParsedEvent::Settled)
    } else {
        None
    }
}

pub fn strip_program_data_prefix(line: &str) -> Option<&str> {
    line.strip_prefix("Program data: ")
}

fn decode_swap_executed(body: &[u8]) -> Option<SwapExecutedEvent> {
    let mut r = ByteReader::new(body);
    Some(SwapExecutedEvent {
        vault: r.take_32()?,
        user_owner: r.take_32()?,
        mint_in: r.take_32()?,
        mint_out: r.take_32()?,
        amount_in: r.take_u64()?,
        amount_out: r.take_u64()?,
    })
}

fn decode_settled(body: &[u8]) -> Option<SettledEvent> {
    let mut r = ByteReader::new(body);
    Some(SettledEvent {
        vault: r.take_32()?,
        user_owner: r.take_32()?,
        mint_in: r.take_32()?,
        settlement_balance_before: r.take_u64()?,
        settlement_balance_after_swap: r.take_u64()?,
        settlement_profit: r.take_u64()?,
        settlement_fee: r.take_u64()?,
        fee_bps: r.take_u16()?,
        previous_high_water_mark: r.take_u64()?,
        new_high_water_mark: r.take_u64()?,
        settlement_usd_price: r.take_i64()?,
        settlement_usd_expo: r.take_i32()?,
    })
}

struct ByteReader<'a> {
    bytes: &'a [u8],
    pos: usize,
}
impl<'a> ByteReader<'a> {
    fn new(b: &'a [u8]) -> Self {
        Self { bytes: b, pos: 0 }
    }
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(n)?;
        if end > self.bytes.len() {
            return None;
        }
        let slice = &self.bytes[self.pos..end];
        self.pos = end;
        Some(slice)
    }
    fn take_32(&mut self) -> Option<[u8; 32]> {
        let s = self.take(32)?;
        let mut out = [0u8; 32];
        out.copy_from_slice(s);
        Some(out)
    }
    fn take_u16(&mut self) -> Option<u16> {
        let s = self.take(2)?;
        Some(u16::from_le_bytes([s[0], s[1]]))
    }
    fn take_u64(&mut self) -> Option<u64> {
        let s = self.take(8)?;
        let mut b = [0u8; 8];
        b.copy_from_slice(s);
        Some(u64::from_le_bytes(b))
    }
    fn take_i64(&mut self) -> Option<i64> {
        let s = self.take(8)?;
        let mut b = [0u8; 8];
        b.copy_from_slice(s);
        Some(i64::from_le_bytes(b))
    }
    fn take_i32(&mut self) -> Option<i32> {
        let s = self.take(4)?;
        Some(i32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }
}

fn base64_decode(s: &str) -> Result<Vec<u8>, base64::DecodeError> {
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    STANDARD.decode(s)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_settled_round_trips_known_layout() {
        let mut buf = Vec::new();
        buf.extend_from_slice(&anchor_event_discriminator("Settled"));
        buf.extend_from_slice(&[1u8; 32]);
        buf.extend_from_slice(&[2u8; 32]);
        buf.extend_from_slice(&[3u8; 32]);
        buf.extend_from_slice(&100u64.to_le_bytes());
        buf.extend_from_slice(&250u64.to_le_bytes());
        buf.extend_from_slice(&100u64.to_le_bytes());
        buf.extend_from_slice(&5u64.to_le_bytes());
        buf.extend_from_slice(&990u16.to_le_bytes());
        buf.extend_from_slice(&50u64.to_le_bytes());
        buf.extend_from_slice(&245u64.to_le_bytes());
        buf.extend_from_slice(&65000000i64.to_le_bytes());
        buf.extend_from_slice(&(-8i32).to_le_bytes());

        let b64 = {
            use base64::{engine::general_purpose::STANDARD, Engine as _};
            STANDARD.encode(&buf)
        };

        let parsed = parse_event_data(&b64).expect("parser accepts the fixture");
        match parsed {
            ParsedEvent::Settled(e) => {
                assert_eq!(e.vault, [1u8; 32]);
                assert_eq!(e.user_owner, [2u8; 32]);
                assert_eq!(e.mint_in, [3u8; 32]);
                assert_eq!(e.settlement_balance_before, 100);
                assert_eq!(e.settlement_balance_after_swap, 250);
                assert_eq!(e.settlement_profit, 100);
                assert_eq!(e.settlement_fee, 5);
                assert_eq!(e.fee_bps, 990);
                assert_eq!(e.previous_high_water_mark, 50);
                assert_eq!(e.new_high_water_mark, 245);
                assert_eq!(e.settlement_usd_price, 65000000);
                assert_eq!(e.settlement_usd_expo, -8);
            }
            other => panic!("expected Settled, got {other:?}"),
        }
    }

    #[test]
    fn ingest_settled_advances_counters() {
        let stats = TreasuryStats::default();
        let e = SettledEvent {
            vault: [0u8; 32],
            user_owner: [0u8; 32],
            mint_in: [0u8; 32],
            settlement_balance_before: 100,
            settlement_balance_after_swap: 250,
            settlement_profit: 100,
            settlement_fee: 5,
            fee_bps: 990,
            previous_high_water_mark: 50,
            new_high_water_mark: 245,
            settlement_usd_price: 65000000,
            settlement_usd_expo: -8,
        };
        stats.ingest_settled(&e);
        let snap = stats.snapshot();
        assert_eq!(snap.settles_executed, 1);
        assert_eq!(snap.total_settlement_volume_raw, 150);
        assert_eq!(snap.total_settlement_fees_raw, 5);
        assert_eq!(snap.total_settlement_profit_raw, 100);
    }

    #[test]
    fn format_with_decimals_renders_six() {
        assert_eq!(format_with_decimals(1_234_567, 6), "1.234567");
        assert_eq!(format_with_decimals(1_000_000, 6), "1.000000");
        assert_eq!(format_with_decimals(0, 6), "0.000000");
        assert_eq!(format_with_decimals(7, 6), "0.000007");
    }

    #[test]
    fn strip_program_data_prefix_matches_real_log_shape() {
        let line = "Program data: ZmFrZQ==";
        assert_eq!(strip_program_data_prefix(line), Some("ZmFrZQ=="));
        assert_eq!(strip_program_data_prefix("Program log: hi"), None);
    }
}
