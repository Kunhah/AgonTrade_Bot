//! Strategy parameter registry for the dashboard's "featured leaders" showcase.
//!
//! Each `FeaturedLeader` binds a stable id and display metadata to a typed
//! `StrategyKind` carrying the parameters the backtester needs to compute real
//! metrics. Metrics themselves (monthly return / max drawdown / win rate /
//! Sharpe) are not stored here — the recompute job produces them and the
//! featured-leaders endpoint joins them into its response.

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskTier {
    Low,
    Medium,
    High,
}

impl RiskTier {
    pub fn label(self) -> &'static str {
        match self {
            RiskTier::Low => "Low risk",
            RiskTier::Medium => "Medium risk",
            RiskTier::High => "High risk",
        }
    }

    pub fn color(self) -> &'static str {
        match self {
            RiskTier::Low => "#9ef8c7",
            RiskTier::Medium => "#fde68a",
            RiskTier::High => "#fca5a5",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StrategyKind {
    SingleVenueFundingArbitrage(SingleVenueFundingArbParams),
    TrendFollower(TrendFollowerParams),
    MultiAssetSwing(MultiAssetSwingParams),
    BreakoutScalper(BreakoutScalperParams),
    Dca(DcaParams),
    MomentumRotation(MomentumRotationParams),
    MeanReversionRsi(MeanReversionRsiParams),
    Grid(GridStrategyParams),
    CrossExchangeFundingHunter(CrossExchangeFundingHunterParams),
    LeveragedTrend(LeveragedTrendParams),
    SentimentSwing(SentimentSwingParams),
    StablecoinYield(StablecoinYieldParams),
    /// Continuous-ratio scoring (legacy CLI formula ported to the modern
    /// engine). Backed by the same `EnhancedTradingStrategy::analyze` path
    /// used by user-created bots and the copy-trade seeds, so featured
    /// leaders here share the *exact same* engine as the production bots.
    ContinuousRatio(ContinuousRatioParams),
}

/// Parameters for the continuous-ratio (legacy-formula) strategy. Mirrors
/// what `optimize.py` searches over and `pick_archetype.py` evaluates per
/// symbol — each archetype winner (BTC trend_follow, ETH adaptive,
/// DOGE mean_reversion) is a specific instance of this struct.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContinuousRatioParams {
    pub symbol: String,
    pub timeframe: String,
    /// "mean_reversion" | "trend_follow" | "adaptive"
    pub strategy_mode: String,
    pub threshold: f64,
    pub sensitivity_buy: f64,
    pub sensitivity_sell: f64,
    pub buying_exponent: f64,
    pub selling_exponent: f64,
    /// ADX minimum to fire signals. `None` = no filter.
    pub adx_filter_min: Option<f64>,
    /// ADX cutoff used by `strategy_mode = "adaptive"` to decide between
    /// mean_reversion (below) and trend_follow (above).
    pub regime_adx_threshold: f64,
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub quantity: f64,
}

/// What family of broker a strategy needs in order to actually trade.
/// Used by the copy-from-featured-leader flow to pick a saved credential
/// that's compatible with the leader's params (a futures strategy can't
/// run against a Coinbase Spot key, etc.).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BrokerClass {
    /// Centralized spot exchange (Binance Spot, Coinbase, Kraken, KuCoin,
    /// Bybit, MEXC, OKX, CoinEx, CoinW).
    Spot,
    /// Centralized derivatives venue (Binance Futures today; Bybit Futures
    /// when added).
    Futures,
    /// On-chain wallet (PancakeSwap, SushiSwap, GMX V2). Authenticated by
    /// signing with the user's wallet rather than API keys.
    OnChain,
}

impl BrokerClass {
    /// Return true if `broker_slug` (as returned by the brokers gRPC list
    /// and stored on `credential_vault.broker`) belongs to this class.
    /// Single source of truth so the matching logic doesn't drift between
    /// the copy endpoint and any future caller.
    pub fn matches_slug(self, broker_slug: &str) -> bool {
        match self {
            BrokerClass::Spot => matches!(
                broker_slug,
                "binance_spot"
                    | "coinbase"
                    | "kraken"
                    | "kucoin"
                    | "okx"
                    | "bybit"
                    | "mexc"
                    | "coinex"
                    | "coinw"
            ),
            BrokerClass::Futures => matches!(broker_slug, "binance_futures"),
            BrokerClass::OnChain => matches!(broker_slug, "pancakeswap" | "sushiswap" | "gmx_v2"),
        }
    }

    /// Human-readable hint surfaced in the "no compatible broker connected"
    /// error so the dashboard can tell the user what to set up.
    pub fn user_hint(self) -> &'static str {
        match self {
            BrokerClass::Spot => "Connect a spot exchange API key (Binance Spot, Coinbase, Kraken, KuCoin, OKX, Bybit, MEXC, CoinEx or CoinW) to copy this strategy.",
            BrokerClass::Futures => "Connect a futures API key (Binance Futures) to copy this strategy.",
            BrokerClass::OnChain => "Connect an on-chain wallet (PancakeSwap / SushiSwap / GMX V2) to copy this strategy.",
        }
    }
}

impl StrategyKind {
    /// Which broker family the strategy needs. Drives credential matching
    /// in the copy-from-featured-leader endpoint.
    pub fn required_broker_class(&self) -> BrokerClass {
        match self {
            StrategyKind::SingleVenueFundingArbitrage(_)
            | StrategyKind::CrossExchangeFundingHunter(_)
            | StrategyKind::LeveragedTrend(_) => BrokerClass::Futures,
            StrategyKind::StablecoinYield(_) => BrokerClass::OnChain,
            StrategyKind::TrendFollower(_)
            | StrategyKind::MultiAssetSwing(_)
            | StrategyKind::BreakoutScalper(_)
            | StrategyKind::Dca(_)
            | StrategyKind::MomentumRotation(_)
            | StrategyKind::MeanReversionRsi(_)
            | StrategyKind::Grid(_)
            | StrategyKind::SentimentSwing(_)
            | StrategyKind::ContinuousRatio(_) => BrokerClass::Spot,
        }
    }

    /// The primary trading symbol the new copy-bot should mirror. For
    /// multi-asset strategies this is the first symbol — the rest go into
    /// `watchlist` via `trading_symbols()`. The pairs the dashboard card
    /// advertises (`symbol_label`) come from the leader registry; this
    /// returns what actually gets stored on the bot row.
    pub fn primary_symbol(&self) -> &str {
        match self {
            StrategyKind::SingleVenueFundingArbitrage(p) => &p.symbol,
            StrategyKind::TrendFollower(p) => &p.symbol,
            StrategyKind::MultiAssetSwing(p) => p.symbols.first().map(|s| s.as_str()).unwrap_or("BTCUSDT"),
            StrategyKind::BreakoutScalper(p) => &p.symbol,
            StrategyKind::Dca(p) => p.symbols.first().map(|s| s.as_str()).unwrap_or("BTCUSDT"),
            StrategyKind::MomentumRotation(p) => p.universe.first().map(|s| s.as_str()).unwrap_or("BTCUSDT"),
            StrategyKind::MeanReversionRsi(p) => &p.symbol,
            StrategyKind::Grid(p) => &p.symbol,
            StrategyKind::CrossExchangeFundingHunter(p) => &p.symbol,
            StrategyKind::LeveragedTrend(p) => &p.symbol,
            StrategyKind::SentimentSwing(p) => &p.symbol,
            StrategyKind::ContinuousRatio(p) => &p.symbol,
            StrategyKind::StablecoinYield(_) => "USDC",
        }
    }

    /// Full symbol list to populate `trading_bots.watchlist` so the bot
    /// engine can run any rotation/multi-asset logic without losing the
    /// strategy's universe.
    pub fn trading_symbols(&self) -> Vec<String> {
        match self {
            StrategyKind::MultiAssetSwing(p) => p.symbols.clone(),
            StrategyKind::Dca(p) => p.symbols.clone(),
            StrategyKind::MomentumRotation(p) => p.universe.clone(),
            other => vec![other.primary_symbol().to_string()],
        }
    }

    /// Candle timeframe to use for the bot's main signal. Defaults to "1h"
    /// for strategies whose params don't carry a timeframe (DCA picks a
    /// daily bar, momentum rotation rebalances on a multi-day cadence).
    pub fn primary_timeframe(&self) -> &str {
        match self {
            StrategyKind::TrendFollower(p) => &p.timeframe,
            StrategyKind::MultiAssetSwing(p) => &p.timeframe,
            StrategyKind::BreakoutScalper(p) => &p.timeframe,
            StrategyKind::MeanReversionRsi(p) => &p.timeframe,
            StrategyKind::Grid(p) => &p.timeframe,
            StrategyKind::LeveragedTrend(p) => &p.timeframe,
            StrategyKind::SentimentSwing(p) => &p.timeframe,
            StrategyKind::ContinuousRatio(p) => &p.timeframe,
            StrategyKind::Dca(_) => "1d",
            StrategyKind::MomentumRotation(_) => "1d",
            StrategyKind::SingleVenueFundingArbitrage(_)
            | StrategyKind::CrossExchangeFundingHunter(_) => "8h",
            StrategyKind::StablecoinYield(_) => "1d",
        }
    }

    /// EMA periods to seed the bot's signal generator with. Strategies that
    /// already specify EMAs use those; the rest get defaults that match the
    /// strategy's broad style (slower for DCA, faster for scalpers).
    pub fn primary_ema_periods(&self) -> (i32, i32) {
        match self {
            StrategyKind::TrendFollower(p) => (p.ema_short_period, p.ema_long_period),
            StrategyKind::MultiAssetSwing(p) => (p.ema_short_period, p.ema_long_period),
            StrategyKind::LeveragedTrend(p) => (p.ema_short_period, p.ema_long_period),
            StrategyKind::Dca(p) => (50, p.trend_filter_ma_period.unwrap_or(200)),
            StrategyKind::BreakoutScalper(_) => (5, 20),
            StrategyKind::MomentumRotation(_) => (20, 50),
            StrategyKind::MeanReversionRsi(_) => (10, 30),
            StrategyKind::Grid(_) => (12, 26),
            StrategyKind::SentimentSwing(_) => (12, 50),
            StrategyKind::ContinuousRatio(p) => (p.ema_short_period, p.ema_long_period),
            StrategyKind::SingleVenueFundingArbitrage(_)
            | StrategyKind::CrossExchangeFundingHunter(_)
            | StrategyKind::StablecoinYield(_) => (12, 26),
        }
    }

    /// Optional leverage knob — only futures strategies request leverage,
    /// the rest default to None so the bot row stores spot semantics.
    pub fn leverage(&self) -> Option<i32> {
        match self {
            StrategyKind::LeveragedTrend(p) => Some(p.leverage),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SingleVenueFundingArbParams {
    pub symbol: String,
    pub venue: String,
    pub hedge_ratio: f64,
    pub min_funding_bps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TrendFollowerParams {
    pub symbol: String,
    pub timeframe: String,
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub atr_period: i32,
    pub atr_stop_mult: f64,
}

/// How to size positions when multiple symbols are eligible to be held at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AllocationMode {
    /// Each open position gets 1/N of equity at entry.
    Equal,
    /// Each open position is sized inversely to recent realized volatility,
    /// so risk per slot is roughly equalized.
    InverseVol,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MultiAssetSwingParams {
    pub symbols: Vec<String>,
    pub timeframe: String,
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub max_concurrent_positions: usize,
    pub allocation: AllocationMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BreakoutScalperParams {
    pub symbol: String,
    pub timeframe: String,
    pub breakout_lookback: i32,
    pub atr_period: i32,
    pub atr_stop_mult: f64,
    pub time_stop_bars: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DcaParams {
    pub symbols: Vec<String>,
    pub interval_days: i32,
    pub trend_filter_ma_period: Option<i32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MomentumRotationParams {
    pub universe: Vec<String>,
    pub lookback_days: i32,
    pub top_n: usize,
    pub rebalance_days: i32,
    pub allocation: AllocationMode,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MeanReversionRsiParams {
    pub symbol: String,
    pub timeframe: String,
    pub rsi_period: i32,
    pub oversold_threshold: f64,
    pub overbought_threshold: f64,
    pub size_scale_levels: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct GridStrategyParams {
    pub symbol: String,
    pub timeframe: String,
    pub lower_price: f64,
    pub upper_price: f64,
    pub grid_levels: i32,
    pub adaptive_band_atr_mult: Option<f64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CrossExchangeFundingHunterParams {
    pub symbol: String,
    pub venues: Vec<String>,
    pub spread_threshold_bps: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeveragedTrendParams {
    pub symbol: String,
    pub timeframe: String,
    pub ema_short_period: i32,
    pub ema_long_period: i32,
    pub leverage: i32,
    pub drawdown_circuit_breaker_pct: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SentimentSwingParams {
    pub symbol: String,
    pub timeframe: String,
    pub sentiment_threshold: f64,
    pub confirmation_period: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StablecoinYieldParams {
    pub pool: String,
    pub target_apr_bps: f64,
    pub funding_capture_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeaturedLeader {
    pub id: String,
    pub name: String,
    pub symbol_label: String,
    pub style: String,
    pub risk_tier: RiskTier,
    pub params: StrategyKind,
}

pub fn featured_leaders() -> Vec<FeaturedLeader> {
    vec![
        // Removed: BTC Funding Arbitrage — funding-rate data ingestion not
        // wired in; backtest yields meaningless metrics (3 trades, Sharpe
        // -325). Re-list when the funding pipeline ships.
        // Removed: BTC Trend Follower (1h EMA 12/26 + ATR stop) — backtested
        // to ~-1.92%/mo with 56% max drawdown on 2024 BTC. Simple MA
        // crossover loses to chop; the continuous-ratio Trend bots cover
        // BTC-style behaviour with better numbers.
        FeaturedLeader {
            id: "eth_multi_pair_swing".to_string(),
            name: "ETH Multi-pair Swing".to_string(),
            symbol_label: "ETH + majors".to_string(),
            style: "Mid-term swing on ETH and top alts".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::MultiAssetSwing(MultiAssetSwingParams {
                symbols: vec![
                    "ETHUSDT".to_string(),
                    "BTCUSDT".to_string(),
                    "SOLUSDT".to_string(),
                    "BNBUSDT".to_string(),
                ],
                timeframe: "4h".to_string(),
                ema_short_period: 20,
                ema_long_period: 50,
                max_concurrent_positions: 3,
                allocation: AllocationMode::Equal,
            }),
        },
        // Removed: SOL Scalper (5m breakout) — backtested to -0.01%/mo with
        // 100% max drawdown on 2024 SOL. The breakout-scalp logic chases
        // false breakouts in choppy 5m bars.
        FeaturedLeader {
            id: "conservative_dca".to_string(),
            name: "Conservative DCA".to_string(),
            symbol_label: "BTC + ETH".to_string(),
            style: "Weekly DCA with trend filter".to_string(),
            risk_tier: RiskTier::Low,
            params: StrategyKind::Dca(DcaParams {
                symbols: vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()],
                interval_days: 7,
                trend_filter_ma_period: Some(200),
            }),
        },
        FeaturedLeader {
            id: "altcoin_momentum".to_string(),
            name: "Altcoin Momentum".to_string(),
            symbol_label: "Top 20 alts".to_string(),
            style: "Weekly rotation into top performers".to_string(),
            risk_tier: RiskTier::High,
            params: StrategyKind::MomentumRotation(MomentumRotationParams {
                universe: vec![
                    "ADAUSDT".to_string(),
                    "ATAUSDT".to_string(),
                    "AVAXUSDT".to_string(),
                    "BNBUSDT".to_string(),
                    "DOGEUSDT".to_string(),
                    "DOTUSDT".to_string(),
                    "LINKUSDT".to_string(),
                    "LTCUSDT".to_string(),
                    "SOLUSDT".to_string(),
                    "XRPUSDT".to_string(),
                ],
                lookback_days: 30,
                top_n: 3,
                rebalance_days: 7,
                allocation: AllocationMode::Equal,
            }),
        },
        // Removed: BTC Mean Reversion (RSI-2 1d) — backtested to ~-2.2%/mo
        // with a 68% max drawdown on 2024 BTC. The legacy/short-period RSI
        // formula performed catastrophically against 2024's trended tape;
        // replaced below by the validated continuous-ratio archetypes
        // (SOL trend / DOGE pyramid / ETH adaptive / DOT trend) which are
        // measured to be profitable on the same data.

        // Quantities scaled for the featured-leaders worker's $10k initial
        // balance (vs the $200k used in the optimizer sweep) — each per-lot
        // notional kept around $5-$30 so ~100 lots fit comfortably within
        // initial capital. Without this scaling the pyramid can't enter
        // (single lot ≥ entire balance) and the bot reports 0% return.
        // Removed: SOL Trend Pro — at $10k initial it turned negative
        // (Sharpe -0.83) despite the +30% backtest on $200k. The MAX_LOTS
        // cap clips the pyramid differently at smaller capital. Need its
        // own per-scale optimizer run before re-listing.
        FeaturedLeader {
            id: "doge_pyramid_continuous".to_string(),
            name: "DOGE Pyramid Pro".to_string(),
            symbol_label: "DOGEUSDT".to_string(),
            style: "Continuous-ratio mean-reversion with aggressive buy-pyramid".to_string(),
            risk_tier: RiskTier::High,
            params: StrategyKind::ContinuousRatio(ContinuousRatioParams {
                symbol: "DOGEUSDT".to_string(),
                timeframe: "5m".to_string(),
                strategy_mode: "mean_reversion".to_string(),
                threshold: 0.40,
                sensitivity_buy: 1.65,
                sensitivity_sell: 2.50,
                buying_exponent: 7.45,
                selling_exponent: 2.67,
                adx_filter_min: Some(15.0),
                regime_adx_threshold: 20.0,
                ema_short_period: 128,
                ema_long_period: 500,
                // Bumped from 130 → 400. Bench showed Sharpe 1.43 with the
                // smaller size but absolute return rounded to 0.00% — each
                // lot was only $26 notional. Larger lots scale the
                // realized P&L without changing the risk profile much.
                quantity: 400.0,
            }),
        },
        FeaturedLeader {
            id: "eth_adaptive_continuous".to_string(),
            name: "ETH Adaptive Pro".to_string(),
            symbol_label: "ETHUSDT".to_string(),
            style: "Per-bar regime swap between mean-reversion and trend-follow".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::ContinuousRatio(ContinuousRatioParams {
                symbol: "ETHUSDT".to_string(),
                timeframe: "5m".to_string(),
                strategy_mode: "adaptive".to_string(),
                threshold: 0.40,
                sensitivity_buy: 1.00,
                sensitivity_sell: 0.95,
                buying_exponent: 1.09,
                selling_exponent: 3.82,
                adx_filter_min: None,
                regime_adx_threshold: 15.0,
                ema_short_period: 128,
                ema_long_period: 500,
                // Bumped from 0.014 → 0.04. Sharpe was 0.47 at small size;
                // larger quantity scales the absolute number into a
                // meaningful copy-trade signal.
                quantity: 0.04,
            }),
        },
        FeaturedLeader {
            id: "dot_trend_continuous".to_string(),
            name: "DOT Trend Pro".to_string(),
            symbol_label: "DOTUSDT".to_string(),
            style: "Continuous-ratio trend-follow with ADX filter (Polkadot)".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::ContinuousRatio(ContinuousRatioParams {
                symbol: "DOTUSDT".to_string(),
                timeframe: "5m".to_string(),
                strategy_mode: "trend_follow".to_string(),
                threshold: 0.40,
                sensitivity_buy: 0.66,
                sensitivity_sell: 1.67,
                buying_exponent: 7.62,
                selling_exponent: 4.32,
                adx_filter_min: Some(20.0),
                regime_adx_threshold: 25.0,
                ema_short_period: 128,
                ema_long_period: 500,
                // Bumped from 5 → 15. Sharpe 1.61 at smaller size; bigger
                // lots scale the absolute P&L proportionally.
                quantity: 15.0,
            }),
        },
        FeaturedLeader {
            id: "eth_grid".to_string(),
            name: "ETH Grid Bot".to_string(),
            symbol_label: "ETHUSDT".to_string(),
            style: "Range-bound grid with adaptive bands".to_string(),
            risk_tier: RiskTier::Low,
            params: StrategyKind::Grid(GridStrategyParams {
                symbol: "ETHUSDT".to_string(),
                timeframe: "1h".to_string(),
                lower_price: 2500.0,
                upper_price: 4500.0,
                grid_levels: 20,
                adaptive_band_atr_mult: Some(2.0),
            }),
        },
        // Removed: Perp Funding Hunter, Leverage Trend Pro, News-Driven
        // Swing, Stablecoin Yield.
        //   - Funding Hunter + News-Driven Swing + Stablecoin Yield need
        //     data ingestion (funding rates / sentiment feeds / on-chain
        //     APR) that's not wired in yet — they were Phase-2 stubs
        //     reporting zero metrics, which looks like "this bot just
        //     doesn't trade" in the UI.
        //   - Leverage Trend Pro (3x on 1h EMA crossover) backtested to
        //     -0.53%/mo on 2024 BTC — 3x leverage in choppy tape amplifies
        //     drawdown without capturing extra trend.
        // Re-list each when the underlying data / strategy is rewired.
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_has_unique_ids() {
        let leaders = featured_leaders();
        // Count is now dynamic (we add validated winners as the optimizer
        // sweep discovers them, and drop losers when the recompute worker
        // shows them underwater). Lock the uniqueness invariant instead.
        let mut ids: Vec<String> = leaders.iter().map(|l| l.id.clone()).collect();
        let total = ids.len();
        assert!(total >= 8, "expected at least 8 featured leaders, got {total}");
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), total, "all featured leader ids must be unique");
    }

    #[test]
    fn risk_tier_palette_matches_dashboard() {
        assert_eq!(RiskTier::Low.color(), "#9ef8c7");
        assert_eq!(RiskTier::Medium.color(), "#fde68a");
        assert_eq!(RiskTier::High.color(), "#fca5a5");
    }

    #[test]
    fn momentum_rotation_universe_subset_of_past_data() {
        // Backtest job loads CSVs from past_data/. Symbols not present there
        // would silently skip — fail loudly here instead.
        let available = [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
            "DOGEUSDT", "DOTUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT", "ATAUSDT",
        ];
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "altcoin_momentum")
            .expect("altcoin_momentum must be registered");
        match leader.params {
            StrategyKind::MomentumRotation(p) => {
                for s in &p.universe {
                    assert!(
                        available.contains(&s.as_str()),
                        "momentum rotation references {s} which is not in past_data/"
                    );
                }
            }
            other => panic!("expected MomentumRotation, got {other:?}"),
        }
    }

    #[test]
    fn multi_asset_swing_universe_subset_of_past_data() {
        let available = [
            "BTCUSDT", "ETHUSDT", "SOLUSDT", "BNBUSDT", "XRPUSDT", "ADAUSDT",
            "DOGEUSDT", "DOTUSDT", "AVAXUSDT", "LINKUSDT", "LTCUSDT", "ATAUSDT",
        ];
        let leader = featured_leaders()
            .into_iter()
            .find(|l| l.id == "eth_multi_pair_swing")
            .expect("eth_multi_pair_swing must be registered");
        match leader.params {
            StrategyKind::MultiAssetSwing(p) => {
                for s in &p.symbols {
                    assert!(
                        available.contains(&s.as_str()),
                        "multi-pair swing references {s} which is not in past_data/"
                    );
                }
            }
            other => panic!("expected MultiAssetSwing, got {other:?}"),
        }
    }
}
