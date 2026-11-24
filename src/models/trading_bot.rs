use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::FromRow;
use uuid::Uuid;
use rust_decimal::Decimal;

fn default_position_sizing_mode() -> PositionSizingMode {
    PositionSizingMode::FixedQuantity
}

fn default_buying_exponent_decimal() -> Decimal {
    Decimal::ONE
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum PositionSizingMode {
    #[default]
    FixedQuantity,
    PercentOfEquity,
    RiskPerTrade,
    /// Inverse-volatility sizing: target a constant annualized vol contribution
    /// per position. Required JSON config fields on
    /// [`IndicatorConfig`]: `target_annualized_vol` (e.g. 0.20 for 20%) and
    /// optionally `vol_lookback_bars` (default 30). Realized vol is estimated
    /// from log returns of the bot's timeframe and annualized; quantity is
    /// `(target_vol / realized_vol) * equity / price`. See
    /// [`crate::trading::vol_targeting`] for the math + clamps.
    VolTargeted,
    /// Fixed quote-currency (e.g. USD/USDT) notional per order. The user sets a
    /// dollar amount and the sizer converts to base-asset quantity at fill time:
    /// `quantity = order_notional_usd / price`. The notional rides on the
    /// `indicator_config` JSON blob (`order_notional_usd`) like the other sizing
    /// extras, so there is no Cassandra schema change. On spot sells the quantity
    /// is capped at the free base balance. This is the "fixed amount" option that
    /// sits next to FixedQuantity (a fixed number of base-asset units).
    FixedNotional,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
pub struct IndicatorConfig {
    pub sma_weight: Decimal,
    pub ema_weight: Decimal,
    pub wma_weight: Decimal,
    pub hma_weight: Decimal,
    pub vwma_weight: Decimal,
    pub macd_weight: Decimal,
    pub adx_weight: Decimal,
    pub parabolic_sar_weight: Decimal,
    pub ichimoku_weight: Decimal,
    pub supertrend_weight: Decimal,
    pub rsi_weight: Decimal,
    pub stoch_rsi_weight: Decimal,
    pub mfi_weight: Decimal,
    pub cci_weight: Decimal,
    pub momentum_weight: Decimal,
    pub roc_weight: Decimal,
    pub bollinger_weight: Decimal,
    pub atr_weight: Decimal,
    pub keltner_weight: Decimal,
    pub donchian_weight: Decimal,
    pub obv_weight: Decimal,
    pub vwap_weight: Decimal,
    pub volume_osc_weight: Decimal,
    pub cmf_weight: Decimal,
    pub support_resistance_weight: Decimal,
    pub pivot_points_weight: Decimal,
    pub fibonacci_weight: Decimal,
    pub candles_weight: Decimal,
    pub ml_weight: Decimal,
    /// Weight of the unconditional mean-reversion add in
    /// [crate::trading::strategies::EnhancedTradingStrategy::analyze]. Defaults
    /// to zero so the add is OFF unless explicitly opted in — the always-on
    /// behavior over-fires on trending crypto. Set > 0 to re-enable for chop
    /// / range-bound markets.
    #[serde(default)]
    pub mean_reversion_weight: Decimal,
    /// Position-aware buy-pressure exponent. Mirror of `selling_exponent`:
    /// the backtest/live engines add
    /// `(upper_half_avg / current_price)^buying_exponent` to `buy_strength`
    /// where `upper_half_avg` is the average price of the higher-priced half
    /// of open lots. The greater the gap between price and basis, the
    /// stronger the buy signal — i.e. "average down harder when underwater".
    /// Always-on (default 1.0); set to 0 to disable.
    #[serde(default = "default_buying_exponent_decimal")]
    pub buying_exponent: Decimal,
    /// Trend filter: when `Some(max)`, the mean-reversion scoring engine
    /// suppresses signals on bars where ADX exceeds `max` — i.e. don't fight
    /// strong trends. ADX > 25 is the standard "trending" threshold; in
    /// trending markets the legacy formula's "buy the dip" math gets
    /// repeatedly stopped out as the trend continues. None = no filter.
    #[serde(default)]
    pub adx_filter_max: Option<f64>,
    /// Inverted trend filter: when `Some(min)`, signals are suppressed on
    /// bars where ADX is BELOW `min` — i.e. only trade during strong
    /// directional moves. Useful for assets where mean-reversion catches
    /// the bottom of continuation legs (ETH in 2024). None = no filter.
    /// Mutually orthogonal with `adx_filter_max`; both can be set to define
    /// an ADX window (only trade when min < ADX < max).
    #[serde(default)]
    pub adx_filter_min: Option<f64>,
    /// Strategy mode for the 6 core indicators:
    ///   - `None` or `"mean_reversion"` (default): legacy formula — buy
    ///     dips, sell rips. Works best in choppy / range-bound markets.
    ///   - `"trend_follow"`: inverts EMA / VWAP / Bollinger directions to
    ///     buy strength + breakouts. Works best in directional markets.
    ///   - `"adaptive"`: per-bar switch based on ADX. When ADX is above
    ///     `regime_adx_threshold` (default 25) use trend_follow, otherwise
    ///     mean_reversion. MACD / RSI / Ichimoku stay direction-aligned in
    ///     both modes — they don't need switching.
    #[serde(default)]
    pub strategy_mode: Option<String>,
    /// ADX cutoff used by `strategy_mode = "adaptive"` to decide between
    /// trend-follow and mean-reversion on each bar. None defaults to 25.
    #[serde(default)]
    pub regime_adx_threshold: Option<f64>,

    pub bollinger_stddev: Option<f64>,
    pub macd_fast: Option<usize>,
    pub macd_slow: Option<usize>,
    pub macd_signal: Option<usize>,
    pub rsi_period: Option<usize>,
    /// Core RSI computation mode: "wilder" selects standard Wilder RSI of
    /// length `rsi_period`; any other value (or None) keeps the legacy
    /// full-buffer RSI. Default None = legacy.
    pub rsi_mode: Option<String>,
    pub rsi_overbought: Option<Decimal>,
    pub rsi_oversold: Option<Decimal>,
    pub stoch_rsi_period: Option<usize>,
    pub stoch_overbought: Option<Decimal>,
    pub stoch_oversold: Option<Decimal>,
    pub mfi_period: Option<usize>,
    pub mfi_overbought: Option<Decimal>,
    pub mfi_oversold: Option<Decimal>,
    pub cci_period: Option<usize>,
    pub cci_overbought: Option<Decimal>,
    pub cci_oversold: Option<Decimal>,
    pub momentum_period: Option<usize>,
    pub roc_period: Option<usize>,
    pub adx_period: Option<usize>,
    pub adx_trend_threshold: Option<Decimal>,
    pub supertrend_period: Option<usize>,
    pub supertrend_multiplier: Option<Decimal>,
    pub atr_period: Option<usize>,
    pub keltner_multiplier: Option<Decimal>,
    pub donchian_period: Option<usize>,
    pub volume_osc_short: Option<usize>,
    pub volume_osc_long: Option<usize>,
    pub cmf_period: Option<usize>,
    pub support_resistance_lookback: Option<usize>,
    pub ml_config: Option<MlConfig>,

    /// Bot execution mode. `None` or `Some("signal")` (default) uses the indicator-driven
    /// strategy engine. `Some("grid")` switches the engine to grid-trading mode and
    /// requires `grid_config` to be set. Lives inside `IndicatorConfig` so it rides on the
    /// existing JSON column without a Cassandra schema change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bot_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grid_config: Option<crate::trading::grid::GridConfig>,
    /// Cash-and-carry funding-yield config, required when `bot_type ==
    /// "cash_carry"`. Delta-neutral long-spot / short-perp to harvest funding.
    /// Rides on the `indicator_config` JSON column (no schema change), same as
    /// `grid_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash_carry_config: Option<crate::trading::funding_yield::CashCarryConfig>,
    /// Funding-fade config, required when `bot_type == "funding_fade"`. The
    /// validated contrarian funding-rate fade (directional perp). Rides on the
    /// `indicator_config` JSON column (no schema change), same as `grid_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub funding_fade_config: Option<crate::trading::funding_fade::FundingFadeConfig>,
    /// Market-making config, required when `bot_type == "market_making"`. Places
    /// resting two-sided limit quotes around the last close and manages
    /// inventory. Rides on the `indicator_config` JSON column (no schema
    /// change), same as `grid_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_making_config: Option<crate::trading::market_making::MarketMakingConfig>,
    /// Donchian-breakout config, required when `bot_type == "donchian"`. The
    /// classic Turtle channel breakout, with the optional last-trade dependency
    /// filter. Rides on the `indicator_config` JSON column (no schema change),
    /// same as `grid_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub donchian_config: Option<crate::trading::donchian::DonchianConfig>,
    /// Composite config, required when `bot_type == "composite"`: several
    /// directional strategies vote a 0–100% target and the bot holds their
    /// equal-weight average. Rides on the `indicator_config` JSON column (no
    /// schema change), same as `grid_config`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub composite_config: Option<crate::trading::composite::CompositeConfig>,
    /// Adaptive market-regime filter. Lives inside `IndicatorConfig` so it
    /// rides on the `indicator_config` JSON column without a Cassandra schema
    /// change. `None` (legacy default) → no regime gating; the runtime config
    /// builder unwraps to `RegimeFilterConfig::default()` (which itself has
    /// `enabled: false`), preserving legacy single-config behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub regime_filter: Option<crate::regime::RegimeFilterConfig>,

    /// Fully-settable protective exit (stop-loss / take-profit / trailing /
    /// partial scale-out / break-even / time stop). Bot-type agnostic: rides on
    /// the `indicator_config` JSON column like the other sub-configs, so ANY bot
    /// can carry a live protective stop. `None`/`enabled:false` → no protection
    /// (legacy behavior). Evaluated on the bot's tick and by the stop-loss
    /// monitor worker. See [`crate::trading::protective_exit`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub protective_exit: Option<crate::trading::protective_exit::ProtectiveExitConfig>,

    /// User-settable "only trade when …" market-condition gate: volatility
    /// and/or volume bands the market must sit inside before the bot will open
    /// a NEW position. Exits are unaffected unless `block_exits` is set, and
    /// protective exits always run first. `None`/`enabled:false` (the legacy
    /// default) → no gating. Rides on the `indicator_config` JSON column like
    /// the other sub-configs, and the same evaluator drives the live engine and
    /// the backtest so a filtered backtest matches live behaviour. See
    /// [`crate::trading::market_filter`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub market_filter: Option<crate::trading::market_filter::MarketFilterConfig>,

    /// "Only open new positions while the sentiment index is …" gate. Entries
    /// only, fail-closed by default, live-only (backtests cannot replay it).
    /// See [`crate::trading::sentiment_gate`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sentiment_filter: Option<crate::trading::sentiment_gate::SentimentFilterConfig>,

    /// Multi-indicator risk-off overlay. When its EMA/MACD/VWAP/Ichimoku
    /// confluence confirms a strong downtrend, the live engine exits spot
    /// longs and suppresses new entries until the condition clears. It is a
    /// capital-preservation control, not a directional alpha signal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confluence_risk: Option<crate::trading::confluence_risk::ConfluenceRiskConfig>,

    /// Vol-target sizing: the annualized vol the position should contribute
    /// when `position_sizing_mode = "vol_targeted"`. Expressed as a decimal
    /// (0.20 = 20% annualized). The realized annual vol of the symbol is
    /// computed from log returns over `vol_lookback_bars` and the position is
    /// scaled so that `weight * realized_vol == target_annualized_vol`. Lives
    /// here so we can ship without a Cassandra schema change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_annualized_vol: Option<Decimal>,
    /// Number of bars used to estimate realized vol for vol-targeted sizing.
    /// Defaults to 30 when `None`. Bars are the bot's `timeframe` (1m, 5m,
    /// 15m, 1h, 1d, …). The annualization factor is derived from that
    /// timeframe — see [`crate::trading::vol_targeting::bars_per_year`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vol_lookback_bars: Option<usize>,

    /// Hard cap (quote currency, e.g. USDT) on the *equity base* used by every
    /// dynamic sizing mode (`vol_targeted`, `percent_of_equity`, `risk_per_trade`).
    /// When set, the collateral the sizer treats as available is
    /// `min(actual_wallet_collateral, sizing_equity_cap_usd)` — so the bot never
    /// deploys more capital than allocated, regardless of how much sits in the
    /// wallet. This is how the Fund (asset-manager) tier sizes each client bot to
    /// its `allocation_target_usd` (AUM) rather than the client's whole balance.
    /// `None` (legacy default) → no cap; sizing uses the full wallet balance.
    /// Rides on the `indicator_config` JSON column — no Cassandra schema change.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sizing_equity_cap_usd: Option<Decimal>,

    /// Catalog template this config was built from (`strategy_library` id,
    /// e.g. "drawdown_shield"), stamped by `strategy_library::build_config`.
    /// `None` for hand-built configs. Read by the bot-terminal analytics only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_template_id: Option<String>,

    /// Slow-trend exit-to-cash gate (the validated "Drawdown Shield" mechanism).
    /// When set, it's the lookback in BARS (bot timeframe) of a simple moving
    /// average of close. While `close < SMA(bars)` the asset is in a confirmed
    /// downtrend: the LIVE engine SELLS any open long (exit to cash) and
    /// suppresses new buys, re-entering only once price reclaims the average.
    /// This mirrors the backtest's `BacktestRules.trend_filter_ma_bars` so live
    /// behaviour matches what was walk-forward-validated (cuts crypto max
    /// drawdown ~25–40% net of fees). Reactive risk management, NOT a forecast.
    /// `None` (legacy default) → no gate. Rides on the `indicator_config` JSON
    /// column — no Cassandra schema change. For a 400h filter on 1h bars: 400.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trend_filter_ma_bars: Option<usize>,

    /// Below-trend exposure fraction for the trend gate (the "Balanced Shield"
    /// generalization). Only meaningful with `trend_filter_ma_bars` set. While
    /// price is BELOW the trend MA the bot holds this fraction of a full position
    /// instead of going all the way to cash: `0.0` = the full Drawdown Shield
    /// (cash below trend, the default when absent), `0.5` = stay half-invested
    /// below trend (keeps ~all the market's return while still cutting drawdown),
    /// `1.0` = no de-risk. Above the trend the bot is always fully invested.
    /// Rides on the `indicator_config` JSON column. Range clamped to [0, 1].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trend_below_exposure: Option<f64>,

    /// Fixed quote-currency (USD/USDT) notional per order, used when
    /// `position_sizing_mode = "fixed_notional"`. The live sizer and the
    /// backtest both convert it to a base-asset quantity at fill time
    /// (`order_notional_usd / price`). Rides on the `indicator_config` JSON
    /// column — no Cassandra schema change. `None` (or ≤ 0) with the
    /// `fixed_notional` mode is rejected at order time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_notional_usd: Option<Decimal>,

    /// Automatic risk distributor for multi-pair (watchlist) bots. When
    /// `enabled`, the bot spreads its allocated capital across the active
    /// watchlist pairs (inverse-vol / correlation-adjusted / equal weighting)
    /// instead of putting the full allocation behind every order, and the engine
    /// may hold positions in several pairs concurrently (up to
    /// `max_concurrent_pairs`). `None` (legacy default) → single-allocation,
    /// single-best-signal behavior. Rides on the `indicator_config` JSON column
    /// — no Cassandra schema change. See
    /// [`crate::trading::risk_distributor::RiskDistributionConfig`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_distribution: Option<crate::trading::risk_distributor::RiskDistributionConfig>,
    /// External data series this bot consumes beyond klines (funding, OI,
    /// liquidations, macro, custom uploads), as unified-data-layer specs. The
    /// engine's data service resolves these live with per-kind cadence
    /// caching; research/backtests resolve the same specs from disk. For
    /// ML-enabled bots the effective specs are `ml_config.feature_specs`;
    /// this field is for non-ML strategies that want external gates. Rides on
    /// the `indicator_config` JSON column — no Cassandra schema change, and
    /// the gateway passes it through via its `extra` flatten (do NOT add a
    /// typed mirror field there).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data_requirements: Option<Vec<crate::data::FeatureSpec>>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MlConfig {
    pub enabled: bool,
    /// What the model predicts: `"direction"` (signed next-`horizon` return —
    /// the legacy default) or `"volatility"` (forward realized vol over the next
    /// `horizon` bars). Volatility is the empirically learnable target; direction
    /// is near-unpredictable from price features. `None` ⇒ `"direction"`.
    pub target: Option<String>,
    pub feature_keys: Vec<String>,
    pub data_timeframe: Option<String>,
    pub data_dir: Option<String>,
    pub horizon: Option<usize>,
    pub min_samples: Option<usize>,
    pub epochs: Option<usize>,
    pub learning_rate: Option<f64>,
    pub batch_size: Option<usize>,
    pub l2_regularization: Option<f64>,
    pub validation_split: Option<f64>,
    pub early_stop_patience: Option<usize>,
    pub label_clip: Option<f64>,
    pub prediction_threshold: Option<Decimal>,
    pub signal_weight: Option<Decimal>,
    /// "linear" | "mlp" (default). Picks the model architecture used by
    /// `train_model_for_bot`.
    pub model_type: Option<String>,
    /// Hidden-layer widths for the MLP. `None` ⇒ `[16, 8]` (a deliberately
    /// small net — these features are low-dim and bigger nets overfit).
    pub hidden_layers: Option<Vec<usize>>,
    /// Hidden-layer activation: "relu" (default), "tanh", or "linear".
    pub activation: Option<String>,
    /// Number of chronological walk-forward CV folds to run during training.
    /// `None` or `< 2` skips CV. The deployable model is still refit on the
    /// full training prefix; folds are diagnostic only.
    pub walk_forward_folds: Option<usize>,
    /// When true (default) the trainer computes permutation feature importance
    /// on the held-out validation set and persists it in the snapshot. Set
    /// false to skip — useful on very large feature sets where the extra
    /// `O(features × val_samples)` forward passes are expensive.
    pub feature_importance: Option<bool>,
    /// Unified-data-layer specs backing any `ext:<column>` entries in
    /// `feature_keys` (e.g. `ext:funding_z` needs a `{"kind":"funding"}`
    /// spec). Training resolves them from disk, live inference from the
    /// engine data service — same columns by construction. `ext:` keys
    /// without a covering spec are rejected at validation time.
    pub feature_specs: Option<Vec<crate::data::FeatureSpec>>,
}

impl Default for MlConfig {
    fn default() -> Self {
        Self {
            enabled: false,
            target: None,
            feature_keys: Vec::new(),
            data_timeframe: None,
            data_dir: None,
            horizon: None,
            min_samples: None,
            epochs: None,
            learning_rate: None,
            batch_size: None,
            l2_regularization: None,
            validation_split: None,
            early_stop_patience: None,
            label_clip: None,
            prediction_threshold: None,
            signal_weight: None,
            model_type: None,
            hidden_layers: None,
            activation: None,
            walk_forward_folds: None,
            feature_importance: None,
            feature_specs: None,
        }
    }
}

#[derive(Debug, Clone, FromRow, Serialize, Deserialize)]
pub struct TradingBot {
    pub id: Uuid,
    pub user_id: Uuid,
    pub org_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: bool,
    pub is_active: bool,
    pub is_minimal: bool,
    pub simulation_mode: bool,
    
    // Trading parameters
    pub sensitivity_buy: Decimal,
    pub sensitivity_sell: Decimal,
    pub threshold: Decimal,
    pub quantity: Decimal,
    #[serde(default = "default_position_sizing_mode")]
    pub position_sizing_mode: PositionSizingMode,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    
    // Stop loss parameters
    pub stop_loss_partial: Decimal,
    pub stop_loss_lower_half_average: Decimal,
    pub stop_loss_last: Decimal,
    pub stop_loss_trailing_start: Decimal,
    pub stop_loss_trailing_end: Decimal,
    
    // Take profit parameters
    pub take_profit_partial: Decimal,
    pub take_profit_lower_half_average: Decimal,
    pub take_profit_last: Decimal,
    pub take_profit_trailing_start: Decimal,
    pub take_profit_trailing_end: Decimal,
    
    // Technical indicators periods
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub bollinger_period: i32,
    pub signal_period: i32,
    pub tenkan_period: i32,
    pub kijun_period: i32,
    pub senkou_span_b_period: i32,
    pub chikou_span_period: i32,
    
    // Strategy exponents
    pub ema_exponent: Decimal,
    pub bollinger_exponent: Decimal,
    pub macd_exponent: Decimal,
    pub rsi_exponent: Decimal,
    pub vwap_exponent: Decimal,
    pub ichimoku_exponent: Decimal,
    pub selling_exponent: Decimal,
    
    // API credentials (encrypted)
    pub api_key_encrypted: Option<String>,
    pub secret_key_encrypted: Option<String>,
    pub passphrase_encrypted: Option<String>, // For Coinbase
    
    // Timeframe for klines (1m, 5m, 15m, 1h, etc.)
    pub timeframe: String,
    
    // Futures trading parameters
    pub leverage: Option<i32>,
    pub margin_type: Option<String>, // ISOLATED or CROSSED
    pub position_side: Option<String>, // BOTH, LONG, SHORT
    
    // Performance metrics
    pub profit: Decimal,
    pub total_trades: i32,
    pub winning_trades: i32,
    
    // Instance management for horizontal scaling
    pub instance_id: Option<String>,
    pub heartbeat_at: Option<DateTime<Utc>>,
    pub lease_expires_at: Option<DateTime<Utc>>,
    pub last_signal_at: Option<DateTime<Utc>>,
    
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub indicator_config: Option<IndicatorConfig>,
}

#[derive(Debug, Deserialize)]
pub struct CreateTradingBot {
    // Admin-only override. Non-admin requests must not set this.
    pub target_user_id: Option<Uuid>,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: Option<bool>,
    pub is_minimal: Option<bool>,
    pub simulation_mode: Option<bool>,
    
    // Trading parameters
    pub sensitivity_buy: Option<Decimal>,
    pub sensitivity_sell: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub quantity: Decimal,
    #[serde(default)]
    pub position_sizing_mode: Option<PositionSizingMode>,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    
    // Stop loss parameters (complete set)
    pub stop_loss_partial: Option<Decimal>,
    pub stop_loss_lower_half_average: Option<Decimal>,
    pub stop_loss_last: Option<Decimal>,
    pub stop_loss_trailing_start: Option<Decimal>,
    pub stop_loss_trailing_end: Option<Decimal>,
    
    // Take profit parameters (complete set)
    pub take_profit_partial: Option<Decimal>,
    pub take_profit_lower_half_average: Option<Decimal>,
    pub take_profit_last: Option<Decimal>,
    pub take_profit_trailing_start: Option<Decimal>,
    pub take_profit_trailing_end: Option<Decimal>,
    
    // Technical indicators periods (complete set)
    pub ema_short_period: Option<i32>,
    pub ema_long_period: Option<i32>,
    pub bollinger_period: Option<i32>,
    pub signal_period: Option<i32>,
    pub tenkan_period: Option<i32>,
    pub kijun_period: Option<i32>,
    pub senkou_span_b_period: Option<i32>,
    pub chikou_span_period: Option<i32>,
    
    // Strategy exponents (complete set)
    pub ema_exponent: Option<Decimal>,
    pub bollinger_exponent: Option<Decimal>,
    pub macd_exponent: Option<Decimal>,
    pub rsi_exponent: Option<Decimal>,
    pub vwap_exponent: Option<Decimal>,
    pub ichimoku_exponent: Option<Decimal>,
    pub selling_exponent: Option<Decimal>,
    
    // API credentials
    pub api_key: Option<String>,
    pub secret_key: Option<String>,
    pub passphrase: Option<String>, // For Coinbase
    pub credential_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    
    // Futures trading parameters
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub position_side: Option<String>, // BOTH, LONG, SHORT
    pub timeframe: Option<String>,
    pub indicator_config: Option<IndicatorConfig>,

    /// Adaptive regime filter. Sent as a top-level JSON field by the
    /// frontend; on insert we splice it into `indicator_config.regime_filter`
    /// so it round-trips via the existing JSON column (no schema migration).
    /// `None` = legacy behavior (no regime gating).
    #[serde(default)]
    pub regime_filter: Option<crate::regime::RegimeFilterConfig>,

    /// Live protective exit (stop-loss / take-profit / trailing / partial /
    /// break-even / time). Sent as a top-level JSON field by the frontend and
    /// spliced into `indicator_config.protective_exit` on insert, exactly like
    /// `regime_filter`. Bot-type agnostic. `None` = no protective stop.
    #[serde(default)]
    pub protective_exit: Option<crate::trading::protective_exit::ProtectiveExitConfig>,

    /// Volatility / volume "only trade when …" gate. Sent as a top-level JSON
    /// field by the frontend and spliced into `indicator_config.market_filter`
    /// on insert, exactly like `regime_filter`. `None` = no gating.
    #[serde(default)]
    pub market_filter: Option<crate::trading::market_filter::MarketFilterConfig>,

    /// Sentiment entry gate. Spliced into `indicator_config.sentiment_filter`
    /// on insert, like `market_filter`. `None` = no gating.
    #[serde(default)]
    pub sentiment_filter: Option<crate::trading::sentiment_gate::SentimentFilterConfig>,

    // EVM chain (e.g. "ethereum", "polygon", "bsc") - required for `broker == "onchain"`.
    pub chain: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateTradingBot {
    pub name: Option<String>,
    pub is_active: Option<bool>,
    pub sensitivity_buy: Option<Decimal>,
    pub sensitivity_sell: Option<Decimal>,
    pub threshold: Option<Decimal>,
    pub quantity: Option<Decimal>,
    pub position_sizing_mode: Option<PositionSizingMode>,
    pub balance_allocation_pct: Option<Decimal>,
    pub risk_per_trade_pct: Option<Decimal>,
    pub stop_loss_partial: Option<Decimal>,
    pub api_key: Option<String>,
    pub secret_key: Option<String>,
    pub passphrase: Option<String>,
    pub credential_id: Option<Uuid>,
    pub strategy_id: Option<Uuid>,
    pub org_id: Option<Uuid>,
    pub leverage: Option<i32>,
    pub margin_type: Option<String>,
    pub indicator_config: Option<IndicatorConfig>,
    /// Sent as a top-level JSON field; on update, spliced into
    /// `indicator_config.regime_filter`. Same semantics as `indicator_config`:
    /// supplying it overwrites the persisted regime block — partial updates
    /// must include the full struct.
    #[serde(default)]
    pub regime_filter: Option<crate::regime::RegimeFilterConfig>,
    /// Sent as a top-level JSON field; on update, spliced into
    /// `indicator_config.protective_exit`. Supplying it overwrites the persisted
    /// protective-exit block.
    #[serde(default)]
    pub protective_exit: Option<crate::trading::protective_exit::ProtectiveExitConfig>,
    /// Sent as a top-level JSON field; on update, spliced into
    /// `indicator_config.market_filter`. Supplying it overwrites the persisted
    /// market-filter block.
    #[serde(default)]
    pub market_filter: Option<crate::trading::market_filter::MarketFilterConfig>,
    /// Sent as a top-level JSON field; on update, spliced into
    /// `indicator_config.sentiment_filter`, overwriting the persisted block.
    #[serde(default)]
    pub sentiment_filter: Option<crate::trading::sentiment_gate::SentimentFilterConfig>,
    pub watchlist: Option<Vec<String>>,
    pub only_best_signal: Option<bool>,
    /// Toggle paper trading on/off for an existing bot. Some(true) = simulate,
    /// Some(false) = trade live against the connected broker, None = unchanged.
    #[serde(default)]
    pub simulation_mode: Option<bool>,
}

#[derive(Debug, Serialize)]
pub struct TradingBotSummary {
    pub id: Uuid,
    pub user_id: Uuid,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub is_active: bool,
    pub simulation_mode: bool,
    pub profit: Decimal,
    pub total_trades: i32,
    pub winning_trades: i32,
    pub win_rate: f64,
    pub created_at: DateTime<Utc>,
    /// User-chosen label for the saved API credential this bot is bound to
    /// (e.g. "real binance" vs "test binance"). `None` for legacy bots that
    /// stored encrypted keys inline, or when the credential_vault row was
    /// removed/inaccessible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub credential_label: Option<String>,
}

impl From<TradingBot> for TradingBotSummary {
    fn from(bot: TradingBot) -> Self {
        let win_rate = if bot.total_trades > 0 {
            (bot.winning_trades as f64 / bot.total_trades as f64) * 100.0
        } else {
            0.0
        };

        Self {
            id: bot.id,
            user_id: bot.user_id,
            name: bot.name,
            broker: bot.broker,
            symbol: bot.symbol,
            is_active: bot.is_active,
            simulation_mode: bot.simulation_mode,
            profit: bot.profit,
            total_trades: bot.total_trades,
            winning_trades: bot.winning_trades,
            win_rate,
            created_at: bot.created_at,
            credential_label: None,
        }
    }
}
