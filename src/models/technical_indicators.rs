use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;
use rust_decimal::Decimal;

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct TechnicalIndicators {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub timestamp: DateTime<Utc>,
    
    // Price data
    pub price: Decimal,
    pub volume: Decimal,
    
    // EMA indicators
    pub short_ema: Option<Decimal>,
    pub long_ema: Option<Decimal>,
    
    // Bollinger Bands
    pub upper_band: Option<Decimal>,
    pub lower_band: Option<Decimal>,
    pub middle_band: Option<Decimal>,
    
    // MACD
    pub macd: Option<Decimal>,
    pub signal: Option<Decimal>,
    pub histogram: Option<Decimal>,
    
    // RSI
    pub rsi: Option<Decimal>,
    
    // VWAP
    pub vwap: Option<Decimal>,
    
    // Ichimoku Cloud
    pub tenkan_sen: Option<Decimal>,
    pub kijun_sen: Option<Decimal>,
    pub senkou_span_a: Option<Decimal>,
    pub senkou_span_b: Option<Decimal>,
    pub chikou_span: Option<Decimal>,
}

#[derive(Debug, Serialize)]
pub struct TechnicalIndicatorsWebSocket {
    pub bot_id: Uuid,
    pub symbol: String,
    pub timestamp: DateTime<Utc>,
    pub price: Decimal,
    pub volume: Decimal,
    pub rsi: Option<Decimal>,
    pub vwap: Option<Decimal>,
    pub macd: Option<Decimal>,
    pub signal: Option<Decimal>,
    pub short_ema: Option<Decimal>,
    pub long_ema: Option<Decimal>,
    pub upper_band: Option<Decimal>,
    pub lower_band: Option<Decimal>,
    pub tenkan_sen: Option<Decimal>,
    pub kijun_sen: Option<Decimal>,
    pub senkou_span_a: Option<Decimal>,
    pub senkou_span_b: Option<Decimal>,
    pub buy_signals: Decimal,
    pub sell_signals: Decimal,
    pub recommendation: String, // BUY, SELL, HOLD
}

#[derive(Debug, Clone, Serialize)]
pub struct MarketData {
    pub symbol: String,
    pub price: Decimal,
    pub volume: Decimal,
    pub timestamp: DateTime<Utc>,
    pub change_24h: Option<Decimal>,
    pub change_percent_24h: Option<Decimal>,
}

#[derive(Debug, Clone)]
pub struct IndicatorCalculations {
    pub rsi_values: Vec<Decimal>,
    pub price_history: Vec<Decimal>,
    pub volume_history: Vec<Decimal>,
    pub ema_short_history: Vec<Decimal>,
    pub ema_long_history: Vec<Decimal>,
    pub macd_history: Vec<Decimal>,
    pub signal_history: Vec<Decimal>,
    pub high_history: Vec<Decimal>,
    pub low_history: Vec<Decimal>,
}