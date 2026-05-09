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
        FeaturedLeader {
            id: "btc_funding_arb".to_string(),
            name: "BTC Funding Arbitrage".to_string(),
            symbol_label: "BTCUSDT perp".to_string(),
            style: "Delta-neutral funding capture".to_string(),
            risk_tier: RiskTier::Low,
            params: StrategyKind::SingleVenueFundingArbitrage(SingleVenueFundingArbParams {
                symbol: "BTCUSDT".to_string(),
                venue: "binance_futures".to_string(),
                hedge_ratio: 1.0,
                min_funding_bps: 1.0,
            }),
        },
        FeaturedLeader {
            id: "btc_trend_follower".to_string(),
            name: "BTC Trend Follower".to_string(),
            symbol_label: "BTCUSDT spot".to_string(),
            style: "1h EMA crossover with ATR stop".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::TrendFollower(TrendFollowerParams {
                symbol: "BTCUSDT".to_string(),
                timeframe: "1h".to_string(),
                ema_short_period: 12,
                ema_long_period: 26,
                atr_period: 14,
                atr_stop_mult: 2.0,
            }),
        },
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
        FeaturedLeader {
            id: "sol_scalper".to_string(),
            name: "SOL Scalper".to_string(),
            symbol_label: "SOLUSDT".to_string(),
            style: "5m breakout scalp with tight exits".to_string(),
            risk_tier: RiskTier::High,
            params: StrategyKind::BreakoutScalper(BreakoutScalperParams {
                symbol: "SOLUSDT".to_string(),
                timeframe: "5m".to_string(),
                breakout_lookback: 20,
                atr_period: 14,
                atr_stop_mult: 1.5,
                time_stop_bars: 12,
            }),
        },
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
        FeaturedLeader {
            id: "btc_mean_reversion".to_string(),
            name: "BTC Mean Reversion".to_string(),
            symbol_label: "BTCUSDT".to_string(),
            style: "RSI-2 mean reversion with size scaling".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::MeanReversionRsi(MeanReversionRsiParams {
                symbol: "BTCUSDT".to_string(),
                timeframe: "1d".to_string(),
                rsi_period: 2,
                oversold_threshold: 10.0,
                overbought_threshold: 70.0,
                size_scale_levels: 4,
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
        FeaturedLeader {
            id: "perp_funding_hunter".to_string(),
            name: "Perp Funding Hunter".to_string(),
            symbol_label: "Multi-perp".to_string(),
            style: "Cross-exchange funding spread arbitrage".to_string(),
            risk_tier: RiskTier::Low,
            params: StrategyKind::CrossExchangeFundingHunter(CrossExchangeFundingHunterParams {
                symbol: "BTCUSDT".to_string(),
                venues: vec![
                    "binance".to_string(),
                    "bybit".to_string(),
                    "okx".to_string(),
                ],
                spread_threshold_bps: 5.0,
            }),
        },
        FeaturedLeader {
            id: "leverage_trend_pro".to_string(),
            name: "Leverage Trend Pro".to_string(),
            symbol_label: "BTC/ETH perp 3x".to_string(),
            style: "3x leveraged trend with circuit breakers".to_string(),
            risk_tier: RiskTier::High,
            params: StrategyKind::LeveragedTrend(LeveragedTrendParams {
                symbol: "BTCUSDT".to_string(),
                timeframe: "1h".to_string(),
                ema_short_period: 12,
                ema_long_period: 26,
                leverage: 3,
                drawdown_circuit_breaker_pct: 0.10,
            }),
        },
        FeaturedLeader {
            id: "news_driven_swing".to_string(),
            name: "News-Driven Swing".to_string(),
            symbol_label: "BTC + sentiment".to_string(),
            style: "Sentiment + price action swing trades".to_string(),
            risk_tier: RiskTier::Medium,
            params: StrategyKind::SentimentSwing(SentimentSwingParams {
                symbol: "BTCUSDT".to_string(),
                timeframe: "4h".to_string(),
                sentiment_threshold: 0.6,
                confirmation_period: 4,
            }),
        },
        FeaturedLeader {
            id: "stablecoin_yield".to_string(),
            name: "Stablecoin Yield".to_string(),
            symbol_label: "USDC/USDT".to_string(),
            style: "On-chain liquidity provision + funding".to_string(),
            risk_tier: RiskTier::Low,
            params: StrategyKind::StablecoinYield(StablecoinYieldParams {
                pool: "curve_3pool".to_string(),
                target_apr_bps: 160.0,
                funding_capture_enabled: true,
            }),
        },
    ]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_has_twelve_unique_ids() {
        let leaders = featured_leaders();
        assert_eq!(leaders.len(), 12, "expected 12 featured leaders");
        let mut ids: Vec<String> = leaders.iter().map(|l| l.id.clone()).collect();
        ids.sort();
        ids.dedup();
        assert_eq!(ids.len(), 12, "all featured leader ids must be unique");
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
