use regex::Regex;
use once_cell::sync::Lazy;

static EMAIL_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$").unwrap()
});

static USERNAME_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"^[a-zA-Z0-9_]{3,30}$").unwrap()
});

// Accept the broker-canonical concatenated form (BTCUSDT) as well as the three
// common separator forms users naturally type (BTC/USDT, BTC-USDT, BTC_USDT).
// Each broker adapter rewrites whichever form arrives into its own preferred
// shape via `canonical_broker_symbol`, so any of these is equivalent here.
static SYMBOL_REGEX: Lazy<Regex> = Lazy::new(|| {
    Regex::new(r"^[A-Z]{2,10}[/\-_]?USDT?$").unwrap()
});

pub fn validate_email(email: &str) -> bool {
    EMAIL_REGEX.is_match(email)
}

pub fn validate_username(username: &str) -> bool {
    USERNAME_REGEX.is_match(username)
}

pub fn validate_password(password: &str) -> Result<(), String> {
    if password.len() < 8 {
        return Err("Password must be at least 8 characters long".to_string());
    }
    
    if password.len() > 100 {
        return Err("Password must be less than 100 characters long".to_string());
    }
    
    Ok(())
}

pub fn validate_symbol(symbol: &str) -> bool {
    SYMBOL_REGEX.is_match(symbol)
}

pub fn validate_broker(broker: &str) -> bool {
    // Every venue the engine can build is creatable. This list used to be
    // hand-maintained and had fallen behind the broker factory (Bybit, OKX,
    // Bitget, BloFin, MEXC and Hyperliquid bots were all rejected).
    let name = broker.trim().to_ascii_lowercase();
    name == "binance" || crate::brokers::fee_schedules::parse_broker_type(&name).is_some()
}

pub fn validate_order_type(order_type: &str) -> bool {
    matches!(order_type.to_uppercase().as_str(), "BUY" | "SELL")
}

pub fn validate_order_side(order_side: &str) -> bool {
    matches!(
        order_side.to_uppercase().replace('-', "_").as_str(),
        "MARKET" | "LIMIT" | "STOP" | "STOP_LIMIT" | "STOPLIMIT"
    )
}
