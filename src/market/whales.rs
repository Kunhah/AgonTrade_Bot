//! Large-participant reads: big prints, concentrated positioning, and on-chain
//! aggregates.
//!
//! "Whale tracking" is the least honest phrase in crypto analytics. Nobody
//! outside an exchange can see who owns a position, and a large print on the
//! tape is not a large participant — it is one aggregated trade, which on
//! Binance's feed may already be several fills merged together. On-chain flows
//! are visible, but a transfer to an exchange is not a sale.
//!
//! So each tool here states the inference it is *not* making:
//!
//! * [`whale_radar`] finds unusually large prints. It says "an unusually large
//!   trade printed", not "a whale bought".
//! * [`position_xray`] combines open interest, the size-weighted large-account
//!   ratio and funding into one positioning picture. Every input is one
//!   venue's public statistic.
//! * [`onchain`] reports chain and protocol aggregates from a public
//!   aggregator, and does not claim to identify anybody.

use serde::{Deserialize, Serialize};

use super::cache::Ttl;
use super::sources::{self, Interval, RatioKind, Venue, fetch_public};
use super::{Coverage, Measure, VenueFailure, now_ms, percentile, z_score};

// ---------------------------------------------------------------------------
// Whale radar
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WhaleRadar {
    pub symbol: String,
    pub venue: String,
    pub generated_at_ms: i64,
    pub trades_scanned: usize,
    /// Notional above which a print counted as large, and how it was chosen.
    pub threshold_usd: Option<f64>,
    pub threshold_basis: String,
    pub prints: Vec<LargePrint>,
    /// Net signed notional of the large prints only.
    pub net_large_notional: f64,
    /// Share of the window's total notional that the large prints represent.
    pub large_share_pct: Option<f64>,
    pub reading: String,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LargePrint {
    pub time_ms: i64,
    pub price: f64,
    pub quantity: f64,
    pub notional: f64,
    /// `buy` when a taker bought, `sell` when a taker sold.
    pub aggressor: String,
    /// How many times the median print's notional this one is.
    pub times_median: f64,
}

/// Unusually large prints on the recent tape.
///
/// The threshold is derived from the window's own distribution rather than
/// fixed: a $100 000 print is enormous on a small altcoin and routine on BTC,
/// and a fixed cut-off would return everything on one and nothing on the other.
pub async fn whale_radar(symbol: &str, venue: Venue, percentile_cut: f64, trade_limit: usize) -> WhaleRadar {
    let percentile_cut = percentile_cut.clamp(50.0, 99.9);
    let mut coverage = Coverage::default();
    let trades = match sources::recent_trades(venue, symbol, trade_limit).await {
        Ok(trades) => {
            coverage.venues_ok.push(venue.as_str().to_string());
            trades
        }
        Err(reason) => {
            coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason });
            coverage.summarise();
            return WhaleRadar {
                symbol: symbol.to_string(),
                venue: venue.as_str().to_string(),
                generated_at_ms: now_ms(),
                trades_scanned: 0,
                threshold_usd: None,
                threshold_basis: THRESHOLD_BASIS.into(),
                prints: Vec::new(),
                net_large_notional: 0.0,
                large_share_pct: None,
                reading: "No trade data was available for this symbol.".into(),
                measures: Vec::new(),
                coverage,
                caveat: RADAR_CAVEAT.into(),
            };
        }
    };

    let mut notionals: Vec<f64> = trades.iter().map(|trade| trade.notional()).filter(|value| *value > 0.0).collect();
    notionals.sort_by(f64::total_cmp);
    let median = percentile(&notionals, 50.0);
    let threshold = (!notionals.is_empty()).then(|| percentile(&notionals, percentile_cut));

    let mut prints: Vec<LargePrint> = trades
        .iter()
        .filter(|trade| threshold.is_some_and(|threshold| trade.notional() >= threshold))
        .map(|trade| LargePrint {
            time_ms: trade.time_ms,
            price: trade.price,
            quantity: trade.quantity,
            notional: trade.notional(),
            aggressor: if trade.buyer_is_maker { "sell".to_string() } else { "buy".to_string() },
            times_median: if median > 0.0 { trade.notional() / median } else { 0.0 },
        })
        .collect();
    prints.sort_by(|left, right| right.notional.total_cmp(&left.notional));
    prints.truncate(50);

    let net_large_notional: f64 = prints
        .iter()
        .map(|print| if print.aggressor == "buy" { print.notional } else { -print.notional })
        .sum();
    let total: f64 = notionals.iter().sum();
    let large_total: f64 = prints.iter().map(|print| print.notional).sum();
    let large_share_pct = (total > 0.0).then(|| large_total / total * 100.0);

    let reading = if prints.is_empty() {
        "No prints stood out from the rest of the window.".to_string()
    } else if net_large_notional > 0.0 {
        format!(
            "{} large prints, net {:.0} in taker buying. That is aggressive size crossing the spread upward — not evidence of who did it.",
            prints.len(),
            net_large_notional
        )
    } else {
        format!(
            "{} large prints, net {:.0} in taker selling. That is aggressive size crossing the spread downward — not evidence of who did it.",
            prints.len(),
            -net_large_notional
        )
    };

    let measures = vec![
        Measure::observed("net_large_print_notional", net_large_notional, "usd"),
        Measure::derived("large_print_share_pct", large_share_pct.unwrap_or(f64::NAN), "pct"),
    ];

    coverage.summarise();
    WhaleRadar {
        symbol: symbol.to_string(),
        venue: venue.as_str().to_string(),
        generated_at_ms: now_ms(),
        trades_scanned: trades.len(),
        threshold_usd: threshold,
        threshold_basis: THRESHOLD_BASIS.into(),
        prints,
        net_large_notional,
        large_share_pct,
        reading,
        measures,
        coverage,
        caveat: RADAR_CAVEAT.into(),
    }
}

const THRESHOLD_BASIS: &str =
    "A percentile of the notionals in this window, so the cut-off scales with the instrument instead of being a fixed dollar figure that returns everything on one symbol and nothing on another.";

const RADAR_CAVEAT: &str = "A large print is one large trade, not one large participant. On aggregated-trade feeds several fills at the same price are merged into a single print, so size here is partly an artefact of the feed. \
Genuinely large participants also work orders in small pieces precisely to avoid appearing here. Nothing in this tool identifies anybody.";

// ---------------------------------------------------------------------------
// Position x-ray
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PositionXray {
    pub symbol: String,
    pub generated_at_ms: i64,
    pub open_interest_usd: Option<f64>,
    pub open_interest_change_24h_pct: Option<f64>,
    pub funding_bps: Option<f64>,
    pub funding_zscore: Option<f64>,
    pub top_trader_long_share: Option<f64>,
    pub all_accounts_long_share: Option<f64>,
    /// A short description of how the book is positioned, built from the
    /// combination rather than any one input.
    pub reading: String,
    /// Each observation that fed the reading, so the description can be
    /// checked against its parts.
    pub signals: Vec<String>,
    pub measures: Vec<Measure>,
    pub coverage: Coverage,
    pub caveat: String,
}

/// Combine open interest, funding and the two positioning ratios into one
/// picture of how the book is leaning.
pub async fn position_xray(symbol: &str, venue: Venue) -> PositionXray {
    let mut coverage = Coverage::default();
    let mut signals: Vec<String> = Vec::new();

    let open_interest_history = sources::open_interest_history(venue, symbol, Interval::OneHour, 30).await;
    let funding_history = sources::funding_history(venue, symbol, 60).await;
    let funding_now = sources::funding_now(venue, symbol).await;
    let top = sources::long_short_ratio(symbol, RatioKind::TopPositions, Interval::OneHour, 2).await;
    let all = sources::long_short_ratio(symbol, RatioKind::GlobalAccounts, Interval::OneHour, 2).await;
    let spot = sources::klines(venue, symbol, Interval::OneHour, 2).await;

    if open_interest_history.is_ok() || funding_now.is_ok() {
        coverage.venues_ok.push(venue.as_str().to_string());
    } else if let Err(reason) = &open_interest_history {
        coverage.venues_failed.push(VenueFailure { venue: venue.as_str().into(), reason: reason.clone() });
    }

    let last_price = spot.ok().and_then(|candles| candles.last().map(|candle| candle.close));
    let open_interest = open_interest_history.ok().unwrap_or_default();
    let open_interest_usd = open_interest.last().and_then(|point| {
        point.value_usd.or_else(|| last_price.map(|price| point.value * price))
    });
    let open_interest_change_24h_pct = match (open_interest.first(), open_interest.last()) {
        (Some(first), Some(last)) if first.value > 0.0 => {
            let change = (last.value / first.value - 1.0) * 100.0;
            signals.push(format!("Open interest {change:+.1}% over the last {} hours.", open_interest.len()));
            Some(change)
        }
        _ => None,
    };

    let funding_bps = funding_now.ok().map(|(point, _)| point.rate * 10_000.0);
    if let Some(value) = funding_bps {
        signals.push(format!(
            "Funding is {value:+.2} bps per settlement — {} are paying.",
            if value > 0.0 { "longs" } else { "shorts" }
        ));
    }
    let funding_zscore = funding_history
        .ok()
        .filter(|history| history.len() >= 10)
        .and_then(|history| z_score(&history.iter().map(|point| point.rate).collect::<Vec<_>>()));
    if let Some(value) = funding_zscore {
        signals.push(format!("That is {value:+.1} standard deviations from this symbol's own recent mean."));
    }

    let top_trader_long_share = top.ok().and_then(|points| points.last().map(|point| point.long_share));
    let all_accounts_long_share = all.ok().and_then(|points| points.last().map(|point| point.long_share));
    if let (Some(top), Some(all)) = (top_trader_long_share, all_accounts_long_share) {
        let gap = (top - all) * 100.0;
        signals.push(format!(
            "Size-weighted large accounts are {gap:+.1} points {} long than all accounts.",
            if gap >= 0.0 { "more" } else { "less" }
        ));
    }

    // The reading is a combination, not a vote: the interesting states are the
    // ones where the inputs point in different directions.
    let reading = match (open_interest_change_24h_pct, funding_bps) {
        (Some(oi), Some(funding)) if oi > 3.0 && funding > 2.0 => {
            "Open interest and funding are both rising: leverage is being added on the long side, and it is being paid for.".to_string()
        }
        (Some(oi), Some(funding)) if oi > 3.0 && funding < -2.0 => {
            "Open interest is rising while funding is negative: leverage is being added on the short side.".to_string()
        }
        (Some(oi), Some(_)) if oi < -3.0 => {
            "Open interest is falling: positions are being closed rather than opened, whichever way price went.".to_string()
        }
        (Some(_), Some(_)) => "Positioning is not changing much on either measure.".to_string(),
        _ => "Not enough of the inputs were available to describe positioning.".to_string(),
    };

    let mut measures = Vec::new();
    if let Some(value) = open_interest_usd {
        measures.push(Measure::observed("open_interest_usd", value, "usd"));
    }
    if let Some(value) = funding_bps {
        measures.push(Measure::observed("funding_bps", value, "bps"));
    }
    if let Some(value) = funding_zscore {
        measures.push(Measure::derived("funding_zscore", value, "sigma"));
    }

    coverage.summarise();
    PositionXray {
        symbol: symbol.to_string(),
        generated_at_ms: now_ms(),
        open_interest_usd,
        open_interest_change_24h_pct,
        funding_bps,
        funding_zscore,
        top_trader_long_share,
        all_accounts_long_share,
        reading,
        signals,
        measures,
        coverage,
        caveat: "Every input is one venue's public statistic about its own book. 'Crowded' is a description of positioning, and crowded positions stay crowded for a long time before they unwind — the state is observable, the timing is not.".into(),
    }
}

// ---------------------------------------------------------------------------
// On-chain
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct OnchainSnapshot {
    pub generated_at_ms: i64,
    pub chains: Vec<ChainTvl>,
    pub total_tvl_usd: Option<f64>,
    pub stablecoin_supply_usd: Option<f64>,
    pub source: String,
    pub coverage: Coverage,
    pub caveat: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ChainTvl {
    pub chain: String,
    pub tvl_usd: f64,
    pub share_pct: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub token_symbol: Option<String>,
}

/// Chain-level value locked and aggregate stablecoin supply.
///
/// These are the on-chain aggregates that are genuinely public and genuinely
/// comparable. Address-level "whale" tracking is not here, because doing it
/// properly needs a labelled address set and an indexer, and doing it
/// improperly means calling every exchange hot wallet a whale.
pub async fn onchain(limit: usize) -> OnchainSnapshot {
    let limit = limit.clamp(5, 60);
    let mut coverage = Coverage::default();
    let mut chains: Vec<ChainTvl> = Vec::new();
    let mut total_tvl_usd = None;

    match fetch_public("https://api.llama.fi/v2/chains", Ttl::Reference).await {
        Ok(body) => match serde_json::from_str::<serde_json::Value>(&body) {
            Ok(value) => {
                coverage.venues_ok.push("defillama".to_string());
                let rows = value.as_array().cloned().unwrap_or_default();
                let mut parsed: Vec<ChainTvl> = rows
                    .iter()
                    .filter_map(|row| {
                        Some(ChainTvl {
                            chain: row.get("name")?.as_str()?.to_string(),
                            tvl_usd: row.get("tvl")?.as_f64()?,
                            share_pct: 0.0,
                            token_symbol: row
                                .get("tokenSymbol")
                                .and_then(|value| value.as_str())
                                .map(str::to_string),
                        })
                    })
                    .filter(|chain| chain.tvl_usd > 0.0)
                    .collect();
                let total: f64 = parsed.iter().map(|chain| chain.tvl_usd).sum();
                total_tvl_usd = (total > 0.0).then_some(total);
                for chain in &mut parsed {
                    chain.share_pct = if total > 0.0 { chain.tvl_usd / total * 100.0 } else { 0.0 };
                }
                parsed.sort_by(|left, right| right.tvl_usd.total_cmp(&left.tvl_usd));
                parsed.truncate(limit);
                chains = parsed;
            }
            Err(error) => coverage
                .venues_failed
                .push(VenueFailure { venue: "defillama".into(), reason: format!("unparseable reply: {error}") }),
        },
        Err(reason) => coverage.venues_failed.push(VenueFailure { venue: "defillama".into(), reason }),
    }

    let stablecoin_supply_usd = match fetch_public("https://stablecoins.llama.fi/stablecoins", Ttl::Reference).await {
        Ok(body) => serde_json::from_str::<serde_json::Value>(&body).ok().and_then(|value| {
            let rows = value.get("peggedAssets")?.as_array()?;
            let total: f64 = rows
                .iter()
                .filter_map(|row| row.get("circulating")?.get("peggedUSD")?.as_f64())
                .sum();
            (total > 0.0).then_some(total)
        }),
        Err(reason) => {
            coverage
                .venues_failed
                .push(VenueFailure { venue: "defillama stablecoins".into(), reason });
            None
        }
    };

    coverage.summarise();
    OnchainSnapshot {
        generated_at_ms: now_ms(),
        chains,
        total_tvl_usd,
        stablecoin_supply_usd,
        source: "DeFiLlama public API".into(),
        coverage,
        caveat: "Value locked is an aggregator's estimate that depends on which protocols it indexes and how it prices their assets; the number moves when a protocol is added, not only when money does. \
Stablecoin supply is issuance, not demand — a mint is a claim on a bank balance, and it can sit unused for months. Neither figure identifies any participant.".into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::market::sources::Trade;

    #[test]
    fn the_threshold_scales_with_the_instrument() {
        // A percentile of the window's own notionals, not a fixed dollar cut.
        let small: Vec<f64> = (1..=100).map(|index| index as f64 * 10.0).collect();
        let large: Vec<f64> = (1..=100).map(|index| index as f64 * 10_000.0).collect();
        assert!(percentile(&small, 95.0) < percentile(&large, 95.0));
        assert!(percentile(&small, 95.0) > percentile(&small, 50.0));
    }

    #[test]
    fn aggressor_labels_follow_the_maker_flag() {
        let taker_buy = Trade { time_ms: 0, price: 100.0, quantity: 1.0, buyer_is_maker: false };
        let taker_sell = Trade { time_ms: 0, price: 100.0, quantity: 1.0, buyer_is_maker: true };
        assert_eq!(if taker_buy.buyer_is_maker { "sell" } else { "buy" }, "buy");
        assert_eq!(if taker_sell.buyer_is_maker { "sell" } else { "buy" }, "sell");
    }

    #[test]
    fn chain_shares_sum_to_a_hundred_before_truncation() {
        let mut chains = vec![
            ChainTvl { chain: "A".into(), tvl_usd: 60.0, share_pct: 0.0, token_symbol: None },
            ChainTvl { chain: "B".into(), tvl_usd: 40.0, share_pct: 0.0, token_symbol: None },
        ];
        let total: f64 = chains.iter().map(|chain| chain.tvl_usd).sum();
        for chain in &mut chains {
            chain.share_pct = chain.tvl_usd / total * 100.0;
        }
        let sum: f64 = chains.iter().map(|chain| chain.share_pct).sum();
        assert!((sum - 100.0).abs() < 1e-9);
    }
}
