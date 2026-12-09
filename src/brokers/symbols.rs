use crate::brokers::traits::{BrokerType, OrderSide, SymbolFilters};
use rust_decimal::{Decimal, RoundingStrategy};

/// Why a quantity can't be sent to the venue after normalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum QuantityError {
    /// Rounding down to the venue's step size left nothing to trade.
    BelowStep { step: Decimal },
    /// Below the venue's minimum order quantity.
    BelowMinQty { qty: Decimal, min_qty: Decimal },
    /// `price * qty` is under the venue's minimum notional.
    BelowMinNotional { notional: Decimal, min: Decimal },
}

impl std::fmt::Display for QuantityError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            QuantityError::BelowStep { step } => write!(
                f,
                "quantity rounded down to zero at the venue's {step} step size"
            ),
            QuantityError::BelowMinQty { qty, min_qty } => write!(
                f,
                "quantity {qty} is below the venue minimum of {min_qty}"
            ),
            QuantityError::BelowMinNotional { notional, min } => write!(
                f,
                "order notional {notional} is below the venue minimum of {min}"
            ),
        }
    }
}

impl std::error::Error for QuantityError {}

/// Snap a computed order quantity to the venue's LOT_SIZE step and validate it
/// against minQty / minNotional, so a dynamically-sized order isn't rejected
/// deterministically by the exchange (Binance `-1013 LOT_SIZE`, `-1013
/// MIN_NOTIONAL`). Rounds the step DOWN (ToZero): rounding up could overshoot
/// the available balance, and full-precision quantities from `notional / price`
/// carry scale-28 digits that also trip the venue's precision filter.
///
/// `reference_price` is the price the notional check uses (mid/last). A filter
/// field left `None` is simply not enforced — never reject-everything.
pub fn normalize_quantity(
    quantity: Decimal,
    reference_price: Decimal,
    filters: &SymbolFilters,
) -> Result<Decimal, QuantityError> {
    let mut qty = quantity;

    if let Some(step) = filters.step_size.filter(|s| *s > Decimal::ZERO) {
        // Round DOWN to the nearest multiple of `step`.
        let steps = (qty / step).round_dp_with_strategy(0, RoundingStrategy::ToZero);
        qty = steps * step;
        // Trim any trailing-precision noise from the multiply back to the
        // step's own scale so the wire value is clean.
        qty = qty.round_dp_with_strategy(step.scale(), RoundingStrategy::ToZero);
        if qty <= Decimal::ZERO {
            return Err(QuantityError::BelowStep { step });
        }
    }

    if let Some(min_qty) = filters.min_qty.filter(|m| *m > Decimal::ZERO) {
        if qty < min_qty {
            return Err(QuantityError::BelowMinQty { qty, min_qty });
        }
    }

    if let Some(min_notional) = filters.min_notional.filter(|m| *m > Decimal::ZERO) {
        if reference_price > Decimal::ZERO {
            let notional = qty * reference_price;
            if notional < min_notional {
                return Err(QuantityError::BelowMinNotional {
                    notional,
                    min: min_notional,
                });
            }
        }
    }

    Ok(qty)
}

/// Whether the order is meant to cross the book (Taker) or sit on it (Maker).
/// Drives the rounding direction in [`round_price_to_tick`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderRole {
    /// Aggressive limit meant to cross — preserve the post-slippage cushion:
    /// buy rounds UP, sell rounds DOWN.
    Taker,
    /// Passive limit posted away from touch (grid, market-making) — keep the
    /// order safely on the resting side: buy rounds DOWN, sell rounds UP.
    Maker,
}

/// Snap `price` to the venue's price tick (`scale` decimal places) without
/// eroding the order's intended placement. Direction depends on side + role
/// so a near-touch limit doesn't accidentally swap sides after rounding.
pub fn round_price_to_tick(
    price: Decimal,
    scale: u32,
    side: OrderSide,
    role: OrderRole,
) -> Decimal {
    let strategy = match (role, side) {
        (OrderRole::Taker, OrderSide::Buy) => RoundingStrategy::ToPositiveInfinity,
        (OrderRole::Taker, OrderSide::Sell) => RoundingStrategy::ToNegativeInfinity,
        (OrderRole::Maker, OrderSide::Buy) => RoundingStrategy::ToNegativeInfinity,
        (OrderRole::Maker, OrderSide::Sell) => RoundingStrategy::ToPositiveInfinity,
    };
    price.round_dp_with_strategy(scale, strategy)
}

/// Compute the LIMIT price that caps slippage at `max_bps` for a market-style
/// order, snapped to the venue tick. Buy caps at `ask × (1 + bps)`, sell floors
/// at `bid × (1 − bps)`. Rounding goes toward the TIGHTER side (buy ceiling
/// rounds down, sell floor rounds up — Maker direction) so a tick of rounding
/// can never let the fill exceed the cap. Returns `None` when inputs are
/// unusable (no tick, non-positive price/bps) — the caller then falls back to a
/// plain MARKET order rather than risk sending an invalid limit.
pub fn slippage_limit_price(
    side: OrderSide,
    bid: Decimal,
    ask: Decimal,
    max_bps: Decimal,
    tick: Decimal,
) -> Option<Decimal> {
    if tick <= Decimal::ZERO || max_bps <= Decimal::ZERO {
        return None;
    }
    let factor = max_bps / Decimal::from(10_000);
    let scale = tick.scale();
    let raw = match side {
        OrderSide::Buy => {
            let reference = if ask > Decimal::ZERO { ask } else { bid };
            if reference <= Decimal::ZERO {
                return None;
            }
            reference * (Decimal::ONE + factor)
        }
        OrderSide::Sell => {
            let reference = if bid > Decimal::ZERO { bid } else { ask };
            if reference <= Decimal::ZERO {
                return None;
            }
            reference * (Decimal::ONE - factor)
        }
    };
    let capped = round_price_to_tick(raw, scale, side, OrderRole::Maker);
    (capped > Decimal::ZERO).then_some(capped)
}

/// Quote tickers we recognise when the user enters a concatenated symbol like
/// `BTCUSDT`. Order matters: longer suffixes are matched before shorter ones so
/// `USDT` wins over `T`. `USD` is intentionally last because it's a substring of
/// every USD-derived stable.
const QUOTE_TICKERS: &[&str] = &[
    "USDT", "USDC", "BUSD", "FDUSD", "TUSD", "DAI", "USDD", "USDP", "EUR", "GBP", "JPY", "BTC",
    "ETH", "USD",
];

/// Split a user-entered symbol into `(base, quote)`, both upper-cased.
///
/// Accepts `BTC/USDT`, `BTC-USDT`, `BTC_USDT`, or concatenated forms like
/// `BTCUSDT`. For concatenated input we strip a known quote suffix; this is the
/// only ambiguous case but covers the realistic CEX universe.
pub fn split_symbol(input: &str) -> Option<(String, String)> {
    let upper = input.trim().to_ascii_uppercase();
    if upper.is_empty() {
        return None;
    }

    for sep in ['/', '-', '_'] {
        if let Some((base, quote)) = upper.split_once(sep) {
            if !base.is_empty() && !quote.is_empty() {
                return Some((base.to_string(), quote.to_string()));
            }
        }
    }

    for quote in QUOTE_TICKERS {
        if upper.len() > quote.len() && upper.ends_with(quote) {
            let base = &upper[..upper.len() - quote.len()];
            return Some((base.to_string(), (*quote).to_string()));
        }
    }

    None
}

/// Convert a canonical pair (any of `BTC/USDT`, `BTC-USDT`, `BTCUSDT`) into the
/// exact symbol string a given broker expects.
///
/// Returns the input unchanged if it can't be split — this preserves backwards
/// compatibility for callers that already pre-formatted the symbol.
pub fn canonical_broker_symbol(broker: BrokerType, input: &str) -> String {
    let Some((base, quote)) = split_symbol(input) else {
        return input.to_string();
    };

    match broker {
        // BTCUSDT — concatenated, no separator.
        BrokerType::BinanceSpot
        | BrokerType::BinanceFutures
        | BrokerType::Bybit
        | BrokerType::Bitget
        | BrokerType::MEXC
        | BrokerType::CoinEx => format!("{base}{quote}"),

        // BTC-USDT — dash separator.
        BrokerType::KuCoin
        | BrokerType::OKX
        | BrokerType::Coinbase
        | BrokerType::BloFin => format!("{base}-{quote}"),

        // BTC_USDT — underscore separator.
        BrokerType::CoinW => format!("{base}_{quote}"),

        // Kraken WS v2 wants BTC/USDT (slash); the REST adapter rewrites this
        // internally to its altname (XBT-style). Keep canonical form here.
        BrokerType::Kraken | BrokerType::KrakenFutures => format!("{base}/{quote}"),

        // DEX/on-chain brokers route by token addresses, not pair strings.
        // Pass through whatever the caller provided.
        BrokerType::PancakeSwap
        | BrokerType::SushiSwap
        | BrokerType::OnChain
        | BrokerType::GmxV2 => input.to_string(),

        // Hyperliquid addresses perps by coin (BTC, kPEPE); everything is USDC-quoted.
        BrokerType::Hyperliquid => crate::brokers::hyperliquid::coin_for_symbol(input),

        // Same idea on Pacifica: markets are named by their base (BTC, kPEPE).
        BrokerType::Pacifica => crate::brokers::pacifica::market_for_symbol(input),
    }
}

/// Kraken REST endpoints want their altname form (no slash, BTC→XBT). Used
/// inside the Kraken adapter to convert from canonical WS form to REST form.
pub fn kraken_rest_symbol(input: &str) -> String {
    let Some((base, quote)) = split_symbol(input) else {
        return input.replace('/', "").replace('-', "").replace('_', "");
    };
    let base = if base == "BTC" { "XBT".to_string() } else { base };
    let quote = if quote == "BTC" {
        "XBT".to_string()
    } else {
        quote
    };
    format!("{base}{quote}")
}

#[cfg(test)]
mod tests {
    use super::*;
    use rust_decimal_macros::dec;

    #[test]
    fn maker_buy_rounds_down_to_tick() {
        // Passive grid buy at $81402.781050 with price_scale=2 must round
        // *down* to $81402.78 — rounding up could place above the offer.
        let snapped = round_price_to_tick(dec!(81402.781050), 2, OrderSide::Buy, OrderRole::Maker);
        assert_eq!(snapped, dec!(81402.78));
    }

    #[test]
    fn maker_sell_rounds_up_to_tick() {
        let snapped =
            round_price_to_tick(dec!(81402.781050), 2, OrderSide::Sell, OrderRole::Maker);
        assert_eq!(snapped, dec!(81402.79));
    }

    #[test]
    fn taker_buy_rounds_up_to_preserve_crossing_cushion() {
        // Aggressive limit: 81362.10 * 1.0005 = 81402.781050; need to still
        // cross the offer, so round *up* to 81402.79.
        let snapped = round_price_to_tick(dec!(81402.781050), 2, OrderSide::Buy, OrderRole::Taker);
        assert_eq!(snapped, dec!(81402.79));
    }

    #[test]
    fn taker_sell_rounds_down_to_preserve_crossing_cushion() {
        let snapped =
            round_price_to_tick(dec!(81402.781050), 2, OrderSide::Sell, OrderRole::Taker);
        assert_eq!(snapped, dec!(81402.78));
    }

    fn filters(step: &str, min_qty: &str, min_notional: &str) -> SymbolFilters {
        SymbolFilters {
            step_size: Some(step.parse().unwrap()),
            min_qty: Some(min_qty.parse().unwrap()),
            min_notional: Some(min_notional.parse().unwrap()),
            tick_size: None,
        }
    }

    #[test]
    fn normalize_rounds_quantity_down_to_step() {
        // BTC LOT_SIZE step 0.00001: a scale-28 quantity from notional/price
        // must snap DOWN to the step and lose its precision tail.
        let f = filters("0.00001", "0.00001", "5");
        let raw = dec!(0.0034567891234567);
        let out = normalize_quantity(raw, dec!(50000), &f).unwrap();
        assert_eq!(out, dec!(0.00345));
        assert!(out.scale() <= 5);
    }

    #[test]
    fn normalize_rejects_below_min_notional() {
        // 0.00002 BTC * $50k = $1 < $5 min notional.
        let f = filters("0.00001", "0.00001", "5");
        let err = normalize_quantity(dec!(0.00002), dec!(50000), &f).unwrap_err();
        assert!(matches!(err, QuantityError::BelowMinNotional { .. }));
    }

    #[test]
    fn normalize_rejects_below_min_qty() {
        let f = filters("0.001", "0.01", "0");
        // 0.004 rounds to 0.004 (>= step) but is below the 0.01 minQty.
        let err = normalize_quantity(dec!(0.004), dec!(50000), &f).unwrap_err();
        assert!(matches!(err, QuantityError::BelowMinQty { .. }));
    }

    #[test]
    fn normalize_rejects_when_step_rounds_to_zero() {
        let f = filters("0.001", "0", "0");
        let err = normalize_quantity(dec!(0.0004), dec!(50000), &f).unwrap_err();
        assert!(matches!(err, QuantityError::BelowStep { .. }));
    }

    #[test]
    fn normalize_is_noop_for_empty_filters() {
        // No published constraints → quantity passes through untouched.
        let f = SymbolFilters::default();
        let raw = dec!(1.2345);
        assert_eq!(normalize_quantity(raw, dec!(50000), &f).unwrap(), raw);
    }

    #[test]
    fn slippage_buy_caps_above_ask_within_bps() {
        // 50 bps over a 20000.00 ask = 20100.00, snapped to the 0.01 tick and
        // never above the cap.
        let px = slippage_limit_price(OrderSide::Buy, dec!(19999), dec!(20000), dec!(50), dec!(0.01)).unwrap();
        assert_eq!(px, dec!(20100.00));
        assert!(px <= dec!(20000) * (dec!(1) + dec!(50) / dec!(10000)));
    }

    #[test]
    fn slippage_sell_floors_below_bid_within_bps() {
        // 50 bps under a 20000 bid = 19900, floor rounds UP to the tick and
        // never below the cap.
        let px = slippage_limit_price(OrderSide::Sell, dec!(20000), dec!(20001), dec!(50), dec!(0.01)).unwrap();
        assert_eq!(px, dec!(19900.00));
        assert!(px >= dec!(20000) * (dec!(1) - dec!(50) / dec!(10000)));
    }

    #[test]
    fn slippage_none_without_tick_or_bps() {
        assert!(slippage_limit_price(OrderSide::Buy, dec!(1), dec!(1), dec!(50), dec!(0)).is_none());
        assert!(slippage_limit_price(OrderSide::Buy, dec!(1), dec!(1), dec!(0), dec!(0.01)).is_none());
        assert!(slippage_limit_price(OrderSide::Buy, dec!(0), dec!(0), dec!(50), dec!(0.01)).is_none());
    }


    #[test]
    fn split_handles_separators() {
        assert_eq!(
            split_symbol("BTC/USDT"),
            Some(("BTC".into(), "USDT".into()))
        );
        assert_eq!(
            split_symbol("btc-usdt"),
            Some(("BTC".into(), "USDT".into()))
        );
        assert_eq!(
            split_symbol("BTC_USDT"),
            Some(("BTC".into(), "USDT".into()))
        );
        assert_eq!(
            split_symbol("BTCUSDT"),
            Some(("BTC".into(), "USDT".into()))
        );
        assert_eq!(split_symbol("ETHBTC"), Some(("ETH".into(), "BTC".into())));
        assert_eq!(split_symbol(""), None);
    }

    #[test]
    fn canonical_per_broker() {
        assert_eq!(
            canonical_broker_symbol(BrokerType::BinanceSpot, "BTC/USDT"),
            "BTCUSDT"
        );
        assert_eq!(
            canonical_broker_symbol(BrokerType::KuCoin, "BTCUSDT"),
            "BTC-USDT"
        );
        assert_eq!(
            canonical_broker_symbol(BrokerType::CoinW, "BTC-USDT"),
            "BTC_USDT"
        );
        assert_eq!(
            canonical_broker_symbol(BrokerType::Kraken, "BTCUSDT"),
            "BTC/USDT"
        );
        assert_eq!(
            canonical_broker_symbol(BrokerType::OKX, "BTC/USDT"),
            "BTC-USDT"
        );
    }

    #[test]
    fn kraken_btc_to_xbt() {
        assert_eq!(kraken_rest_symbol("BTC/USDT"), "XBTUSDT");
        assert_eq!(kraken_rest_symbol("BTC-USD"), "XBTUSD");
        assert_eq!(kraken_rest_symbol("ETH/BTC"), "ETHXBT");
    }
}
