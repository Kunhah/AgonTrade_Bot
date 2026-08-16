use crate::config::SymbolConfig;
use crate::domain::{ArbOpportunity, ExchangeId, MarketEvent, PathKey, Quote, Symbol};
use crate::scoring::{PathStats, ScoringConfig};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::HashMap;
use std::time::{Duration, Instant};

#[derive(Debug)]
pub struct Aggregator {
    configs: HashMap<Symbol, RuntimeSymbolConfig>,
    books: HashMap<Symbol, AggregatedBook>,
    cooldowns: HashMap<(Symbol, ExchangeId, ExchangeId), Instant>,
    cooldown: Duration,
}

#[derive(Debug, Default)]
struct AggregatedBook {
    quotes: HashMap<ExchangeId, QuoteLevel>,
}

#[derive(Debug, Clone)]
struct RuntimeSymbolConfig {
    symbol: Symbol,
    min_edge_bps_i64: i64,
    max_quote_age: Duration,
    price_scale: u32,
    trade_size: Decimal,
}

#[derive(Debug, Clone)]
struct QuoteLevel {
    quote: Quote,
    bid_ticks: i64,
    ask_ticks: i64,
}

impl Aggregator {
    pub fn new(configs: Vec<SymbolConfig>) -> Self {
        let configs = configs
            .into_iter()
            .map(|config| {
                let runtime = RuntimeSymbolConfig {
                    symbol: config.symbol.clone(),
                    min_edge_bps_i64: decimal_to_i64(config.min_edge_bps),
                    max_quote_age: config.max_quote_age,
                    price_scale: config.price_scale,
                    trade_size: config.trade_size,
                };
                (runtime.symbol.clone(), runtime)
            })
            .collect();

        Self {
            configs,
            books: HashMap::new(),
            cooldowns: HashMap::new(),
            cooldown: Duration::from_millis(500),
        }
    }

    pub fn on_market_event(
        &mut self,
        event: MarketEvent,
        fees_bps: &HashMap<ExchangeId, i64>,
        path_stats: &HashMap<PathKey, PathStats>,
        scoring: &ScoringConfig,
    ) -> Option<ArbOpportunity> {
        let quote = event.quote;
        let symbol = quote.symbol.clone();
        let exchange = quote.exchange.clone();
        let config = self.configs.get(&symbol)?;
        let book = self.books.entry(symbol.clone()).or_default();

        let level = QuoteLevel {
            bid_ticks: decimal_price_to_ticks(quote.best_bid, config.price_scale)?,
            ask_ticks: decimal_price_to_ticks(quote.best_ask, config.price_scale)?,
            quote,
        };
        book.quotes.insert(exchange.clone(), level);

        let latest = book.quotes.get(&exchange)?;
        if latest.quote.observed_at.elapsed() > config.max_quote_age {
            return None;
        }

        let now = Instant::now();
        let mut best: Option<ArbOpportunity> = None;

        for (other_exchange, other_level) in &book.quotes {
            if other_exchange == &exchange
                || other_level.quote.observed_at.elapsed() > config.max_quote_age
            {
                continue;
            }

            if let Some(candidate) = evaluate_pair(
                latest,
                other_level,
                config,
                fees_bps,
                now,
                path_stats,
                scoring,
            ) {
                if best
                    .as_ref()
                    .map(|current| candidate.net_edge_bps > current.net_edge_bps)
                    .unwrap_or(true)
                {
                    best = Some(candidate);
                }
            }
        }

        let opportunity = best?;
        let cooldown_key = (
            opportunity.symbol.clone(),
            opportunity.buy_exchange.clone(),
            opportunity.sell_exchange.clone(),
        );

        if let Some(last_triggered) = self.cooldowns.get(&cooldown_key) {
            if last_triggered.elapsed() < self.cooldown {
                return None;
            }
        }

        self.cooldowns.insert(cooldown_key, now);
        Some(opportunity)
    }
}

fn evaluate_pair(
    fresh: &QuoteLevel,
    other: &QuoteLevel,
    config: &RuntimeSymbolConfig,
    fees_bps: &HashMap<ExchangeId, i64>,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
) -> Option<ArbOpportunity> {
    let fee_fresh = fees_bps
        .get(&fresh.quote.exchange)
        .copied()
        .unwrap_or_default();
    let fee_other = fees_bps
        .get(&other.quote.exchange)
        .copied()
        .unwrap_or_default();

    let direct = build_opportunity(
        fresh, other, config, fee_fresh, fee_other, now, path_stats, scoring,
    );
    let inverse = build_opportunity(
        other, fresh, config, fee_other, fee_fresh, now, path_stats, scoring,
    );

    match (direct, inverse) {
        (Some(left), Some(right)) => Some(if left.net_edge_bps >= right.net_edge_bps {
            left
        } else {
            right
        }),
        (Some(left), None) => Some(left),
        (None, Some(right)) => Some(right),
        (None, None) => None,
    }
}

fn build_opportunity(
    buy_quote: &QuoteLevel,
    sell_quote: &QuoteLevel,
    config: &RuntimeSymbolConfig,
    buy_fee_bps: i64,
    sell_fee_bps: i64,
    now: Instant,
    path_stats: &HashMap<PathKey, PathStats>,
    scoring: &ScoringConfig,
) -> Option<ArbOpportunity> {
    if buy_quote.ask_ticks <= 0 || sell_quote.bid_ticks <= 0 {
        return None;
    }

    let spread_ticks = sell_quote.bid_ticks - buy_quote.ask_ticks;
    if spread_ticks <= 0 {
        return None;
    }

    let gross_spread_bps_i64 = spread_ticks
        .checked_mul(10_000)?
        .checked_div(buy_quote.ask_ticks)?;
    let net_edge_bps_i64 = gross_spread_bps_i64 - buy_fee_bps - sell_fee_bps;
    if net_edge_bps_i64 < config.min_edge_bps_i64 {
        return None;
    }

    let path_key = PathKey {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
    };

    if let Some(stats) = path_stats.get(&path_key) {
        if stats.attempts >= scoring.warmup_attempts {
            let success_rate = stats.success_rate();
            if success_rate < scoring.min_success_rate {
                return None;
            }

            let expected_edge_bps = (Decimal::from(net_edge_bps_i64) * success_rate)
                - (scoring.miss_penalty_bps
                    * Decimal::from(stats.hedged_failures + stats.hard_failures)
                    / Decimal::from(stats.attempts));

            if expected_edge_bps < scoring.min_expected_edge_bps {
                return None;
            }
        }
    }

    let quantity = config
        .trade_size
        .min(buy_quote.quote.ask_size)
        .min(sell_quote.quote.bid_size);
    if quantity <= Decimal::ZERO {
        return None;
    }

    Some(ArbOpportunity {
        symbol: config.symbol.clone(),
        buy_exchange: buy_quote.quote.exchange.clone(),
        sell_exchange: sell_quote.quote.exchange.clone(),
        buy_price: buy_quote.quote.best_ask,
        sell_price: sell_quote.quote.best_bid,
        quantity,
        gross_spread_bps: Decimal::from(gross_spread_bps_i64),
        net_edge_bps: Decimal::from(net_edge_bps_i64),
        detected_at: now,
    })
}

fn decimal_to_i64(value: Decimal) -> i64 {
    value.round_dp(0).to_i64().unwrap_or_default()
}

fn decimal_price_to_ticks(value: Decimal, price_scale: u32) -> Option<i64> {
    let factor = Decimal::from(10_i64.pow(price_scale));
    (value * factor).round_dp(0).to_i64()
}

#[cfg(test)]
mod tests {
    use super::Aggregator;
    use crate::config::SymbolConfig;
    use crate::domain::{ExchangeId, MarketEvent, Quote, Symbol};
    use crate::scoring::ScoringConfig;
    use rust_decimal::Decimal;
    use rust_decimal_macros::dec;
    use std::collections::HashMap;
    use std::time::{Duration, Instant};

    fn make_event(
        exchange: &str,
        symbol: &Symbol,
        bid: Decimal,
        ask: Decimal,
        size: Decimal,
    ) -> MarketEvent {
        MarketEvent {
            quote: Quote {
                exchange: ExchangeId::new(exchange),
                symbol: symbol.clone(),
                best_bid: bid,
                best_ask: ask,
                bid_size: size,
                ask_size: size,
                observed_at: Instant::now(),
            },
        }
    }

    #[test]
    fn selects_best_cross_venue_edge() {
        let symbol = Symbol::new("WETH/USDC");
        let mut aggregator = Aggregator::new(vec![SymbolConfig {
            symbol: symbol.clone(),
            min_edge_bps: dec!(5),
            max_quote_age: Duration::from_secs(1),
            price_scale: 2,
            trade_size: dec!(1),
        }]);
        let scoring = ScoringConfig {
            min_success_rate: dec!(0.3),
            min_expected_edge_bps: dec!(1),
            miss_penalty_bps: dec!(5),
            warmup_attempts: 3,
        };

        let mut fees = HashMap::new();
        fees.insert(ExchangeId::new("sushi"), 20);
        fees.insert(ExchangeId::new("pancake"), 20);

        assert!(aggregator
            .on_market_event(
                make_event("sushi", &symbol, dec!(3498), dec!(3500), dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .is_none());

        let opportunity = aggregator
            .on_market_event(
                make_event("pancake", &symbol, dec!(3520), dec!(3522), dec!(5)),
                &fees,
                &HashMap::new(),
                &scoring,
            )
            .expect("expected arbitrage edge");

        assert_eq!(opportunity.buy_exchange, ExchangeId::new("sushi"));
        assert_eq!(opportunity.sell_exchange, ExchangeId::new("pancake"));
        assert!(opportunity.net_edge_bps > dec!(5));
    }
}
