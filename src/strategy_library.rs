//! Curated, market-regime-tagged strategy library — the single source of truth
//! for the named strategy "choices" shown in the frontend (bot-creation form and
//! fund deployment).
//!
//! Every template here maps to LIVE behaviour that survived honest validation
//! (rolling multi-fold walk-forward + the multiple-testing guard — see
//! saved_results/STRATEGY_REGISTRY.md), OR is honestly flagged as a not-fully-
//! guarded middle ground. We deliberately do NOT surface directional indicator
//! timing (EMA/MACD/RSI/Bollinger/Ichimoku) as a curated choice: 160k configs
//! across 8 symbols proved it has no durable edge. Users can still hand-build
//! anything in the raw bot form — this library is the *honest recommended set*.
//!
//! The two validated mechanisms underneath every template:
//!   * vol-gated mean-reversion — buy dips only in the high-vol regime where the
//!     edge lives (engine honours `adx_filter_*`), inverse-vol sizing.
//!   * the regime filter — the LIVE engine sits in cash during the regimes a
//!     template opts out of (engine.rs suppresses non-trading regimes).
//!
//! Honest framing baked into the copy: NOTHING here beats buy-and-hold in a
//! sustained bull market. The "Trend participation" template rides uptrends and
//! steps aside when the trend breaks — that is risk management, not a bull edge.

use rust_decimal::prelude::FromPrimitive;
use rust_decimal::Decimal;
use serde::Serialize;

use crate::models::trading_bot::IndicatorConfig;
use crate::regime::RegimeFilterConfig;

/// One labelled performance stat from the walk-forward tests, shown on the
/// strategy card so users see how each strategy actually did before choosing.
#[derive(Debug, Clone, Serialize)]
pub struct StrategyStat {
    pub label: &'static str,
    pub value: &'static str,
}

const fn stat(label: &'static str, value: &'static str) -> StrategyStat {
    StrategyStat { label, value }
}

/// Metadata for one curated strategy, plus the concrete validated config the
/// frontend pre-fills / the deployer builds. `config` is the exact
/// `IndicatorConfig` whose live behaviour matches what was validated.
#[derive(Debug, Clone, Serialize)]
pub struct StrategyTemplate {
    /// Stable id used by the API + bot/fund config (e.g. "vol_gated_mean_reversion").
    pub id: &'static str,
    /// Human label shown in the picker.
    pub name: &'static str,
    /// Market-regime grouping header, e.g. "Bull / trending up".
    pub category: &'static str,
    /// One-line "what it does + when it wins".
    pub summary: &'static str,
    /// The honest downside / when it lags. Always shown next to the choice.
    pub honest_caveat: &'static str,
    /// Validation status string for the badge.
    pub validation: &'static str,
    /// Labelled performance stats from the walk-forward tests (shown on the
    /// card so users see how it performed before choosing).
    pub metrics: Vec<StrategyStat>,
    /// Whether a fund may deploy this onto client money (closed to the
    /// walk-forward-validated set; not-fully-guarded templates are bot-only).
    pub fund_deployable: bool,
    /// The resolved validated config (defaults applied). Lets the frontend
    /// pre-fill the form and the fund deployer build the bot from one source.
    pub config: IndicatorConfig,
}

/// The curated catalog. Order = display order within each category.
pub fn catalog() -> Vec<StrategyTemplate> {
    let empty = serde_json::Value::Null;
    vec![
        StrategyTemplate {
            id: "vol_gated_mean_reversion",
            name: "Volatility-Gated Dip Buyer",
            category: "Choppy / high-volatility",
            summary: "What it does: waits for the market to get choppy and volatile, then \
                      buys the dips and sells back into the bounces — but ONLY while \
                      volatility is high, which is the one regime where buying fear \
                      historically paid. In calm or trending markets it does nothing and \
                      holds cash. What it's trying to do: harvest the panic-and-rebound \
                      swings of a sideways, scary market while staying flat the rest of \
                      the time. In our walk-forward tests it made money through drawdowns \
                      where simply holding lost 50–80% — past results, not a promise.",
            honest_caveat: "Lags in a strong bull run and is not \"safe\" — individual \
                            periods still draw down. It's a downside-managed strategy, \
                            not a beat-the-market one.",
            validation: "Validated — 28/35 alts profitable in ≥4/5 unseen walk-forward folds (Tier-1)",
            metrics: vec![
                stat("Tested on", "35 alts · 5-fold walk-forward · ≥25bps costs"),
                stat("Profitable", "28 / 35 alts in ≥4 of 5 unseen folds"),
                stat("Best in", "choppy & falling markets"),
                stat("Trade-off", "lags in a strong bull run"),
            ],
            fund_deployable: true,
            config: vol_gated_mean_reversion(&empty),
        },
        StrategyTemplate {
            id: "trend_participation",
            name: "Trend Rider (exits when the trend breaks)",
            category: "Bull / trending up",
            summary: "What it does: stays invested while the asset is in a confirmed \
                      uptrend, then moves to cash the moment the trend rolls over, \
                      stepping back in when a new uptrend confirms. What it's trying to \
                      do: capture most of the upside of a bull run while sidestepping the \
                      deep give-back when the trend ends — a holder-overlay that reduced \
                      drawdown across nearly all alts. It's risk management on top of a \
                      long, not a way to out-gain a clean bull market.",
            honest_caveat: "In a sustained bull market plain buy-and-hold still wins — \
                            no strategy we tested beats holding when the asset only goes \
                            up. Its value comes from exiting before the trend rolls over.",
            validation: "Validated drawdown overlay (Tier-1) — reduces drawdown on nearly all of 35 alts; does NOT reliably beat holding",
            metrics: vec![
                stat("Tested on", "35 alts · walk-forward"),
                stat("Drawdown", "reduced on nearly all alts"),
                stat("vs. buy & hold", "matched or beat on only ~half (18/35) — no reliable edge"),
                stat("Trade-off", "plain holding still wins a steady bull"),
            ],
            fund_deployable: true,
            config: trend_participation(&empty),
        },
        StrategyTemplate {
            id: "regime_defensive",
            name: "All-Weather Capital Preserver",
            category: "Bear & downturns (capital preservation)",
            summary: "What it does: classifies the market into four regimes and only \
                      trades the two safe ones — confirmed bull trends and calm ranges — \
                      while sitting 100% in cash during bear trends and volatile chop. \
                      What it's trying to do: keep capital intact across a full market \
                      cycle by being absent for the worst conditions, accepting smaller \
                      gains in exchange for far shallower drawdowns. Capital preservation \
                      first, growth second.",
            honest_caveat: "Gives up upside by staying out of volatile pushes; will \
                            under-perform a pure long in a fast, volatile rally.",
            validation: "Validated defensive profile, confirmed 3 independent ways (Tier-1)",
            metrics: vec![
                stat("Tested on", "35 alts · multi-fold walk-forward"),
                stat("Confirmed", "defensive edge, 3 independent ways"),
                stat("In cash during", "bear trends + volatile chop"),
                stat("Goal", "preserve capital across a full cycle"),
            ],
            fund_deployable: true,
            config: regime_defensive(&empty),
        },
        StrategyTemplate {
            id: "drawdown_shield",
            name: "Drawdown Shield (hold the trend, cash the rest)",
            category: "Capital preservation (lowest drawdown)",
            summary: "What it does: holds the asset while it's above its long-term trend \
                      (the 400-hour moving average), sized by volatility, and the moment \
                      price drops below the trend it SELLS TO CASH — buying back only when \
                      price reclaims the trend. It does nothing else; it just rides the \
                      trend and steps aside in downturns. What it's trying to do: take the \
                      deepest drawdowns out of simply holding crypto. In testing it cut the \
                      typical worst drawdown from ~67% to ~39% and reduced drawdown on 94% \
                      of 35 coins, net of fees.",
            honest_caveat: "It is a drawdown tool, not a return engine: it does NOT improve \
                            risk-adjusted return (Sharpe) on average — cash days and whipsaws \
                            around the trend cost you — and it lags a clean bull market. Use \
                            it to reduce drawdown in crashes, not to exceed holding's returns.",
            validation: "Walk-forward validated (35 assets): cuts max drawdown on ~95% of coins, median ~40-58% of buy&hold's drawdown. Live two-sided trend gate + the offline backtest both run the same pure-hold rule (verified end-to-end).",
            metrics: vec![
                stat("Tested on", "35 coins · 6 walk-forward folds · net of fees"),
                stat("Max drawdown", "~67% → ~39% (median)"),
                stat("Cut drawdown on", "~95% of coins"),
                stat("Return kept (bull)", "~46% of buy & hold"),
                stat("Trade-off", "biggest protection, gives up the most upside"),
            ],
            // Fully validated for client money: the LIVE two-sided gate (engine.rs
            // trend_gate_action) and the offline backtest (research.rs pure-hold
            // override) run the IDENTICAL rule — hold above the MA / cash below,
            // vol-target sized — and a cross-asset backtest reproduced the
            // drawdown cut (10/10 coins, median DD ratio 0.42). Honest caveat in
            // the copy above: it reduces drawdown, it does NOT improve Sharpe and
            // lags a clean bull.
            fund_deployable: true,
            config: drawdown_shield(&empty),
        },
        StrategyTemplate {
            id: "balanced_shield",
            name: "Balanced Shield (keep the upside, trim the crashes)",
            category: "Lower drawdown, near-market return",
            summary: "What it does: holds the asset fully while it's above its long-term \
                      trend (the 800-hour ≈ 33-day moving average), and stays HALF-invested \
                      (not all-cash) when it dips below — automatically re-investing when \
                      the trend recovers. What it's trying to do: keep essentially all of \
                      buy-and-hold's return while clipping the worst of the drawdowns. In \
                      testing it kept ~100% of the market's return and cut max drawdown ~18% \
                      on 97% of 35 coins, net of fees — the closest thing to a free lunch we \
                      found (and there isn't one; see the heads-up).",
            honest_caveat: "Milder protection than the full Drawdown Shield by design — it \
                            stays partly invested in downturns, so it still takes real \
                            drawdowns, just shallower ones. There's a genuine trade-off: more \
                            drawdown protection always costs some upside.",
            validation: "Walk-forward (35 assets × 6 folds): kept ~100% of bull-market return, cut drawdown ~18% on 97% of coins. Live rebalances to target exposure on trend crossings. Bot-only for now (offline-backtest parity for partial exposure pending → not fund-deployable yet).",
            metrics: vec![
                stat("Tested on", "35 coins · 6 walk-forward folds · net of fees"),
                stat("Return kept", "~100% of buy & hold"),
                stat("Drawdown cut", "~18% (median)"),
                stat("Cut drawdown on", "97% of coins"),
                stat("Trade-off", "milder protection; still takes real drawdowns"),
            ],
            // Live path validated (frontier search + live rebalancer). Bot-only:
            // the offline backtest's pure-hold override is full/cash only; teaching
            // it fractional target weights (so a manager's backtest matches this
            // bot) is the remaining step before fund_deployable.
            fund_deployable: false,
            config: balanced_shield(&empty),
        },
        StrategyTemplate {
            id: "balanced_growth",
            name: "Active Balanced Growth",
            category: "Balanced / all-weather",
            summary: "What it does: trades in every regime except confirmed bear trends — \
                      bull trends, calm ranges AND volatile chop — only going to cash when \
                      the market is clearly falling. What it's trying to do: stay active \
                      and capture more upside than the defensive templates by also working \
                      the volatile-chop swings, accepting more risk and more trades in \
                      return. The most aggressive of the four.",
            honest_caveat: "NOT yet run through the full multiple-testing guard — offered \
                            as a tunable middle ground, not a walk-forward-proven edge. \
                            Trading volatile chop adds risk. Bot-only (not fund-deployable).",
            validation: "Promising in spot-checks; not fully guarded",
            metrics: vec![
                stat("Tested on", "spot-checks only — NOT the full guard"),
                stat("Status", "experimental / not yet validated"),
                stat("Trade-off", "trades volatile chop → more risk"),
            ],
            fund_deployable: false,
            config: balanced_growth(&empty),
        },
        StrategyTemplate {
            id: "funding_fade_majors",
            name: "Funding Fade (BTC + ETH)",
            category: "Market-neutral / non-price edge",
            summary: "What it does: ignores price indicators entirely and trades the ONE \
                      non-price edge that survived honest validation — crowded perpetual \
                      funding. When the funding rate gets extreme (one side is paying a lot \
                      to hold its position) it fades the crowd: shorts when longs are \
                      over-crowded, longs when shorts are, on BTC and ETH only, holding \
                      ~24h. What it's trying to do: harvest the small, repeatable reversion \
                      that follows over-crowded positioning — an edge independent of whether \
                      the market goes up or down. This is the 'diversify your information' \
                      lesson made concrete: a signal orthogonal to every price indicator.",
            honest_caveat: "Majors only (BTC/ETH) — the signal is noise on smaller alts. \
                            It's a small, steady edge, NOT a market-beater: over a bull run plain \
                            buy-and-hold still out-returns it. Its value is being direction-agnostic \
                            (makes money up or down) and uncorrelated to holding. Includes the \
                            recommended order-flow divergence filter (only fade when live flow \
                            opposes the crowd). A 'Live' bot runs as PAPER until the operator \
                            enables live perpetual orders (FUNDING_FADE_LIVE_ENABLED).",
            validation: "Validated NON-PRICE edge — pooled BTC+ETH walk-forward t≈3.36, net of 10bps taker (Tier-1)",
            metrics: vec![
                stat("Tested on", "BTC + ETH · walk-forward · 10bps taker round-trip"),
                stat("Net Sharpe", "≈1.15 (pooled majors, after costs)"),
                stat("Signal", "fade top-50% |funding z|, 24h holds, order-flow divergence filter"),
                stat("vs. buy & hold", "does NOT beat it in a bull; direction-agnostic + uncorrelated"),
            ],
            fund_deployable: false,
            config: funding_fade_majors(&empty),
        },
        StrategyTemplate {
            id: "diversified_book",
            name: "Diversified Book (Fade + Yield + Shield)",
            category: "Diversified / risk-managed book",
            summary: "What it is: NOT one bot but the recommended COMBINATION of three \
                      validated strategies run together at roughly equal capital — the \
                      Funding Fade (direction-agnostic), the Funding-Yield cash-and-carry \
                      (market-neutral), and the Drawdown Shield (risk-managed long). In \
                      testing these three were essentially UNCORRELATED with each other, so \
                      combining them produced a much smoother book (Sharpe ≈1, max drawdown \
                      ~22%) than any of them alone — a better RIDE, from diversification and \
                      risk management rather than from prediction. How to use it: clicking \
                      below sets up sleeve 1 of 3 (the Funding Fade). Then create a \
                      'Funding Yield — cash & carry' bot and a 'Drawdown Shield' bot with \
                      similar capital for the full book.",
            honest_caveat: "This is the most honest, SELLABLE product here — but it is NOT a \
                            market-beater: over a sustained bull run, simply holding still \
                            out-returns it (book ~+14%/yr vs BTC-hold ~+34% over the test \
                            window). Its value is a far smoother ride (drawdown ~22% vs \
                            holding's ~75%) and returns uncorrelated with the market. Equal \
                            weight is the recommended allocation; don't over-weight the \
                            cash-and-carry sleeve (its backtested smoothness understates real \
                            basis risk).",
            validation: "Validated combination — 3 uncorrelated validated sleeves; equal-weight book Sharpe ≈1, maxDD ~22% (Tier-1 components)",
            metrics: vec![
                stat("Sleeves", "Funding Fade + Cash-and-Carry + Drawdown Shield (equal weight)"),
                stat("Diversification", "the three are ~uncorrelated (|corr| ≤ 0.10)"),
                stat("Book Sharpe / maxDD", "≈1.0 / ~22% (smoother than any sleeve alone)"),
                stat("vs. buy & hold", "does NOT beat it; far lower drawdown + uncorrelated"),
            ],
            fund_deployable: false,
            config: funding_fade_majors(&empty),
        },
    ]
}

/// Look up a single template by id.
pub fn get(id: &str) -> Option<StrategyTemplate> {
    catalog().into_iter().find(|t| t.id == id)
}

/// Build the validated `IndicatorConfig` for a template id, applying any
/// per-asset overrides from `params`. Errors if the id isn't in the catalog.
pub fn build_config(id: &str, params: &serde_json::Value) -> Result<IndicatorConfig, String> {
    match id {
        "vol_gated_mean_reversion" => Ok(vol_gated_mean_reversion(params)),
        "regime_defensive" => Ok(regime_defensive(params)),
        "trend_participation" => Ok(trend_participation(params)),
        "drawdown_shield" => Ok(drawdown_shield(params)),
        "balanced_shield" => Ok(balanced_shield(params)),
        "balanced_growth" => Ok(balanced_growth(params)),
        "funding_fade_majors" => Ok(funding_fade_majors(params)),
        // The diversified book's "Use" applies its anchor sleeve (the funding fade);
        // the card copy explains the other two sleeves to deploy alongside it.
        "diversified_book" => Ok(funding_fade_majors(params)),
        other => Err(format!("strategy template '{other}' is not in the curated library")),
    }
}

/// True if a fund may deploy this template onto client money.
pub fn is_fund_deployable(id: &str) -> bool {
    catalog().iter().any(|t| t.id == id && t.fund_deployable)
}

// ── Config builders (one per template) ───────────────────────────────────────

/// Vol-gated mean-reversion: buy dips, ADX vol-gate suppresses signals outside
/// the high-vol regime; inverse-vol sizing for risk parity.
fn vol_gated_mean_reversion(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("mean_reversion".to_string());
    cfg.adx_filter_min = params.get("adx_filter_min").and_then(|v| v.as_f64()).or(Some(0.0));
    cfg.adx_filter_max = params.get("adx_filter_max").and_then(|v| v.as_f64()).or(Some(22.0));
    cfg.target_annualized_vol = params
        .get("target_annualized_vol")
        .and_then(|v| v.as_f64())
        .and_then(Decimal::from_f64)
        .or_else(|| Decimal::from_f64(0.20));
    cfg.vol_lookback_bars = params
        .get("vol_lookback_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(30));
    cfg
}

/// Trend participation (holder overlay): in during confirmed uptrends, cash
/// otherwise. Regime filter trades ONLY the bull-trending regime.
fn trend_participation(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: false, volatile_chop: false },
    ));
    // Vol-target sizing materially deepens the drawdown reduction on top of the
    // trend gate (research 2026-06-11). Smaller in high vol, larger when calm.
    cfg.target_annualized_vol = params
        .get("target_annualized_vol")
        .and_then(|v| v.as_f64())
        .and_then(Decimal::from_f64)
        .or_else(|| Decimal::from_f64(0.70));
    cfg.vol_lookback_bars = params
        .get("vol_lookback_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(168));
    cfg
}

/// Drawdown Shield: hold while above the slow trend MA, EXIT TO CASH below it
/// (the live `trend_filter_ma_bars` gate), sized by volatility target. The
/// strongest drawdown reducer found (2026-06-11): cut max DD on 100% of 35 alts,
/// fee-robust with daily rebalance. `strategy_mode = trend_follow` keeps it long
/// in uptrends; the gate handles exits.
fn drawdown_shield(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("trend_follow".to_string());
    cfg.trend_filter_ma_bars = params
        .get("trend_filter_ma_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(400));
    cfg.target_annualized_vol = params
        .get("target_annualized_vol")
        .and_then(|v| v.as_f64())
        .and_then(Decimal::from_f64)
        .or_else(|| Decimal::from_f64(0.70));
    cfg.vol_lookback_bars = params
        .get("vol_lookback_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(168));
    cfg
}

/// Funding-Fade (majors): the single deployable NON-PRICE edge we found. Not an
/// IndicatorConfig strategy — it rides the dedicated `funding_fade` bot type
/// (own engine handler), so the config only carries `bot_type` plus a validated
/// default `FundingFadeConfig`. Fade |funding_z| in the top half, 24h
/// non-overlapping holds, pooled across BTC + ETH, net of 10bps taker
/// (walk-forward t≈3.36, Sharpe≈1.15). Majors only — funding_z is noise on
/// smaller alts. Live order placement additionally requires the operator flag
/// `FUNDING_FADE_LIVE_ENABLED`; until then a "live" bot runs as paper.
fn funding_fade_majors(params: &serde_json::Value) -> IndicatorConfig {
    use crate::trading::funding_fade::FundingFadeConfig;
    let total_quote = params
        .get("total_quote")
        .and_then(|v| v.as_f64())
        .and_then(Decimal::from_f64)
        .unwrap_or_else(|| Decimal::from(1000));
    let symbols = params
        .get("symbols")
        .and_then(|v| v.as_array())
        .map(|a| a.iter().filter_map(|s| s.as_str().map(String::from)).collect::<Vec<_>>())
        .filter(|v| !v.is_empty())
        .unwrap_or_else(|| vec!["BTCUSDT".to_string(), "ETHUSDT".to_string()]);
    let mut cfg = IndicatorConfig::default();
    cfg.bot_type = Some("funding_fade".to_string());
    cfg.funding_fade_config = Some(FundingFadeConfig {
        symbols,
        total_quote,
        z_window: None,            // → 30 settlements (validated)
        gate_quantile: None,       // → 0.50 top-half conviction gate (validated)
        hold_hours: None,          // → 24h non-overlapping holds (validated)
        quantity_scale: None,      // → 3dp (BTC/ETH USDT-perp lot size)
        // Default the recommended order-flow divergence filter ON (research
        // `--ofilter`: only fade when live flow opposes the crowd — turned the
        // worst year from ~−74% to ~−9%). Callers can override to false.
        ofi_divergence_filter: Some(
            params
                .get("ofi_divergence_filter")
                .and_then(|v| v.as_bool())
                .unwrap_or(true),
        ),
    });
    cfg
}

/// All-weather defensive: participate in bull + calm chop, sit out bear + volatile
/// chop. (Backwards-compatible default used by existing fund deployments.)
fn regime_defensive(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: true, volatile_chop: false },
    ));
    cfg
}

/// Balanced Shield: hold above the slow trend (800h MA), and stay PARTIALLY
/// invested below it (default 50%) instead of going all to cash. The live engine
/// rebalances to the target exposure on trend crossings. Keeps ~all of the
/// market's return while still cutting drawdown ~18% (frontier search 2026-06-11).
fn balanced_shield(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("trend_follow".to_string()); // ignored — gate-driven
    cfg.trend_filter_ma_bars = params
        .get("trend_filter_ma_bars")
        .and_then(|v| v.as_u64())
        .map(|v| v as usize)
        .or(Some(800));
    cfg.trend_below_exposure = params
        .get("trend_below_exposure")
        .and_then(|v| v.as_f64())
        .or(Some(0.5));
    cfg
}

/// Balanced growth: more active — bull + both chop types on, only bear off.
fn balanced_growth(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = IndicatorConfig::default();
    cfg.strategy_mode = Some("adaptive".to_string());
    cfg.regime_filter = Some(regime_filter(
        params,
        RegimeToggles { bull: true, bear: false, calm_chop: true, volatile_chop: true },
    ));
    cfg
}

struct RegimeToggles {
    bull: bool,
    bear: bool,
    calm_chop: bool,
    volatile_chop: bool,
}

/// Build a RegimeFilterConfig with validated classification defaults + the given
/// per-regime trade toggles; allow per-asset overrides via `params`.
fn regime_filter(params: &serde_json::Value, t: RegimeToggles) -> RegimeFilterConfig {
    let getf = |k: &str, d: f64| params.get(k).and_then(|v| v.as_f64()).unwrap_or(d);
    let getu = |k: &str, d: u32| params.get(k).and_then(|v| v.as_u64()).unwrap_or(d as u64) as u32;
    let getb = |k: &str, d: bool| params.get(k).and_then(|v| v.as_bool()).unwrap_or(d);
    RegimeFilterConfig {
        enabled: true,
        hysteresis_days: getu("hysteresis_days", 2),
        adx_trending_threshold: getf("adx_trending_threshold", 24.0),
        vol_high_threshold: getf("vol_high_threshold", 0.85),
        classification_window_bars: getu("classification_window_bars", 84),
        trade_bull_trending: getb("trade_bull_trending", t.bull),
        trade_bear_trending: getb("trade_bear_trending", t.bear),
        trade_choppy_low_vol: getb("trade_choppy_low_vol", t.calm_chop),
        trade_choppy_high_vol: getb("trade_choppy_high_vol", t.volatile_chop),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_ids_unique_and_buildable() {
        let cat = catalog();
        let mut ids: Vec<&str> = cat.iter().map(|t| t.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), cat.len(), "template ids must be unique");
        for t in &cat {
            assert!(build_config(t.id, &serde_json::Value::Null).is_ok(), "{} must build", t.id);
        }
    }

    #[test]
    fn fund_deployable_set_is_the_validated_ones() {
        let deployable: Vec<&str> =
            catalog().iter().filter(|t| t.fund_deployable).map(|t| t.id).collect();
        assert!(deployable.contains(&"vol_gated_mean_reversion"));
        assert!(deployable.contains(&"trend_participation"));
        assert!(deployable.contains(&"regime_defensive"));
        // drawdown_shield is fund-deployable: live gate + backtest both run the
        // identical pure-hold rule, drawdown cut verified end-to-end.
        assert!(deployable.contains(&"drawdown_shield"));
        // balanced_growth is NOT fund-deployable (not fully guarded).
        assert!(!is_fund_deployable("balanced_growth"));
    }

    #[test]
    fn balanced_shield_uses_partial_below_exposure() {
        let cfg = balanced_shield(&serde_json::Value::Null);
        assert_eq!(cfg.trend_filter_ma_bars, Some(800));
        assert_eq!(cfg.trend_below_exposure, Some(0.5));
    }

    #[test]
    fn drawdown_shield_uses_trend_gate_and_vol_target() {
        let cfg = drawdown_shield(&serde_json::Value::Null);
        assert_eq!(cfg.trend_filter_ma_bars, Some(400));
        assert!(cfg.target_annualized_vol.is_some());
        assert_eq!(cfg.strategy_mode.as_deref(), Some("trend_follow"));
    }

    #[test]
    fn trend_participation_trades_only_bull() {
        let cfg = trend_participation(&serde_json::Value::Null);
        let rf = cfg.regime_filter.unwrap();
        assert!(rf.trade_bull_trending);
        assert!(!rf.trade_bear_trending);
        assert!(!rf.trade_choppy_low_vol);
        assert!(!rf.trade_choppy_high_vol);
    }

    #[test]
    fn vol_gated_uses_mean_reversion_and_vol_gate() {
        let cfg = vol_gated_mean_reversion(&serde_json::Value::Null);
        assert_eq!(cfg.strategy_mode.as_deref(), Some("mean_reversion"));
        assert_eq!(cfg.adx_filter_max, Some(22.0));
        assert!(cfg.target_annualized_vol.is_some());
    }
}
