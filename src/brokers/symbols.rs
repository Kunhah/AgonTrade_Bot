use crate::brokers::traits::BrokerType;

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
        | BrokerType::MEXC
        | BrokerType::CoinEx => format!("{base}{quote}"),

        // BTC-USDT — dash separator.
        BrokerType::KuCoin | BrokerType::OKX | BrokerType::Coinbase => format!("{base}-{quote}"),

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
