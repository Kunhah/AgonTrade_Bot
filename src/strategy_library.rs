//! Curated, market-regime-tagged strategy library — the single source of truth
//! for the named strategy "choices" shown in the frontend (bot-creation form and
//! fund deployment).
//!
//! Research candidates and their executable configs live here. A template is
//! shown to users only if its exact executed rule passed the publication gate
//! ([`publicly_validated`]); everything else stays hidden from the picker and
//! from the AI strategist. Fund deployment is a separate, stricter allow-list
//! that is still empty. The earlier registry studies
//! often tested a related mechanism rather than the catalog config. Users may
//! still build custom bots, but no candidate should inherit another rule's
//! validated label.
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

/// Two honest, always-shown notes that frame the whole library. Surfaced above
/// the preset grid so nobody reads a card as an always-on money machine.
#[derive(Debug, Clone, Serialize)]
pub struct LibraryNotes {
    /// The situational disclaimer: these are tools, not always-on edges, and
    /// choosing WHEN to run each is the user's job.
    pub situational: &'static str,
    /// The regime-filter honesty note: the automatic classifier lags and very
    /// often flips too late.
    pub regime_filter: &'static str,
}

/// The framing notes shown at the top of the library. Kept here (next to the
/// catalog) so the disclaimer and the strategies never drift apart.
pub fn library_notes() -> LibraryNotes {
    LibraryNotes {
        situational:
            "The Drawdown Shield is a situational risk tool: it may reduce losses in a downturn \
             and can lag badly in a bull market. The current AI assistant may explain when \
             it fits, but no automatic strategy-switching policy has passed walk-forward \
             validation. Choose your risk goal and test on paper before using it live.",
        regime_filter:
            "The automatic regime classifier can lag and switch late. Historical results \
             for a strategy inside a named regime do not prove that an AI can identify \
             the regime early enough to profit after switching costs. Automatic selection \
             remains a research candidate.",
    }
}

/// Metadata for one research candidate and the concrete config used by the
/// frontend. Validation status applies to this config only when the evidence
/// actually tests its executed rule.
#[derive(Debug, Clone, Serialize)]
pub struct StrategyTemplate {
    /// Stable id used by the API + bot/fund config (e.g. "vol_gated_mean_reversion").
    pub id: &'static str,
    /// Human label shown in the picker.
    pub name: &'static str,
    /// Strategy FAMILY grouping header (e.g. "Trend-following", "Mean-reversion").
    /// Several presets share one family; the card groups by it so users can see
    /// the variants of a mechanism side by side.
    pub family: &'static str,
    /// Market-regime grouping header, e.g. "Bull / trending up".
    pub category: &'static str,
    /// One-line "what it does + when it wins".
    pub summary: &'static str,
    /// The honest downside / when it lags. Always shown next to the choice.
    pub honest_caveat: &'static str,
    /// When to TURN IT ON — the specific regime/conditions where it earns its
    /// keep. These strategies are situational; this is the headline, not a gain
    /// number, because none of them is meant to run always-on.
    pub best_when: &'static str,
    /// When to TURN IT OFF — the regime/conditions where leaving it on hurts.
    pub avoid_when: &'static str,
    /// What it does while its intended regime is present (the payoff you pay for).
    pub in_regime: &'static str,
    /// The cost of leaving it on THROUGH THE WRONG regime — the honest downside
    /// of treating a situational tool as always-on.
    pub out_of_regime: &'static str,
    /// True for a parameter VARIANT of a validated mechanism that was NOT itself
    /// separately walk-forward validated (same edge, different speed/selectivity).
    /// Variants are bot-only and carry an explicit "not separately validated" flag.
    pub is_variant: bool,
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

/// A strategy family we tested and REJECTED, published with the evidence.
/// Rejected research is a first-class product: it's how users know the
/// validated set means something. Entries are permanent — a rejection is a
/// research result, not an embarrassment to hide.
#[derive(Debug, Clone, Serialize)]
pub struct RejectedStrategy {
    pub id: &'static str,
    pub name: &'static str,
    pub what_was_tested: &'static str,
    /// Always "REJECTED" — kept explicit so the API shape matches reports.
    pub verdict: &'static str,
    /// The one-line reason a user reads first.
    pub reason: &'static str,
    /// The evidence behind the reason (sample sizes, folds, statistics).
    pub evidence: &'static str,
    /// When the study concluded (YYYY-MM).
    pub tested_at: &'static str,
    /// What the idea became, when a rejection led somewhere useful.
    pub pivot: Option<&'static str>,
}

/// The rejection log — real studies run on this platform's engines, published
/// with their evidence. See saved_results/STRATEGY_REGISTRY.md for the full
/// write-ups.
pub fn rejected_catalog() -> Vec<RejectedStrategy> {
    vec![
        RejectedStrategy {
            id: "indicator_timing",
            name: "Directional indicator timing (EMA / MACD / RSI / Bollinger / Ichimoku)",
            what_was_tested: "Classic indicator crossover/threshold entries as a directional edge, swept across ~160,000 parameter configurations on 8 symbols.",
            verdict: "REJECTED",
            reason: "No configuration was profitable in a majority of unseen walk-forward folds. What looks like an edge in a single backtest is parameter luck.",
            evidence: "160k configs × 8 symbols, rolling 5-fold walk-forward net of fees; multiple-testing (deflated Sharpe) guard applied. Zero configs passed.",
            tested_at: "2026-06",
            pivot: Some("Indicators survive as regime/volatility GATES (when to allow trading), not as directional signals — that's what the validated catalog uses them for."),
        },
        RejectedStrategy {
            id: "xsectional_momentum",
            name: "Cross-sectional momentum rotation",
            what_was_tested: "Weekly rotation into the strongest-performing alts (classic momentum ranking, multiple lookbacks and skip windows).",
            verdict: "REJECTED",
            reason: "The apparent +15% edge was entirely one-week continuation at skip=0; overall Sharpe was indistinguishable from just holding BTC.",
            evidence: "Full-history cross-sectional backtest across the alt universe; robustness sweep over lookback/skip; edge concentrated in a single fragile parameter cell.",
            tested_at: "2026-06",
            pivot: None,
        },
        RejectedStrategy {
            id: "ofi_standalone",
            name: "Order-flow imbalance as a standalone signal",
            what_was_tested: "Fading (and following) taker buy/sell imbalance as an entry signal on majors.",
            verdict: "REJECTED",
            reason: "The standalone signal is real but too small: it does not clear taker fees at any tested holding period.",
            evidence: "Sub-cost at every horizon in the standalone sweep, net of ≥10bps costs.",
            tested_at: "2026-06",
            pivot: Some("Reborn as the OFI DIVERGENCE filter on the funding fade: trading only when live flow opposes the crowded side lifted the pooled t-stat to 2.75 with 6/6 positive folds — that filter shipped."),
        },
        RejectedStrategy {
            id: "basis_signal",
            name: "Spot-perp basis as an independent signal",
            what_was_tested: "Basis level and basis momentum as predictors, standalone and alongside funding.",
            verdict: "REJECTED",
            reason: "Basis is a weaker echo of the funding signal we already trade — it added nothing once funding was in the model, and standalone it is sub-cost.",
            evidence: "IC screen + walk-forward: best variant (basis momentum) below cost threshold; redundant with funding z-score.",
            tested_at: "2026-06",
            pivot: None,
        },
        RejectedStrategy {
            id: "macro_timing",
            name: "Macro next-day timing (stocks, dollar, rates, VIX)",
            what_was_tested: "FRED macro series (equity indices, DXY, yields, VIX) as next-day crypto direction predictors.",
            verdict: "REJECTED",
            reason: "The correlations are contemporaneous, not predictive — macro moves WITH crypto, it doesn't lead it at daily horizon.",
            evidence: "IC screen with permutation p-values across all series and lags; no significant lead-lag relationship survived.",
            tested_at: "2026-06",
            pivot: None,
        },
        RejectedStrategy {
            id: "ml_direction",
            name: "Machine-learned direction prediction",
            what_was_tested: "Gradient models predicting next-bar/next-day direction from price, volume and indicator features.",
            verdict: "REJECTED",
            reason: "Out-of-sample directional accuracy is a coin flip. The models learn noise.",
            evidence: "Walk-forward validated training pipeline; direction target unlearnable across configurations.",
            tested_at: "2026-05",
            pivot: Some("The same pipeline DOES forecast volatility (walk-forward R² ≈ 0.3) — used for analytics, never for live position sizing."),
        },
    ]
}

/// Which templates were validated across many assets (the 35-alt sweeps or
/// the pooled BTC+ETH funding book) rather than on a single symbol. This is
/// a fact of the original registry study, recorded here so the badge can't
/// silently drift from the evidence.
pub fn cross_asset_validated(id: &str) -> bool {
    matches!(
        id,
        "vol_gated_mean_reversion"
            | "trend_participation"
            | "regime_defensive"
            | "drawdown_shield"
            | "balanced_shield"
            | "balanced_growth"
            | "funding_fade_majors"
            | "diversified_book"
    )
}

/// The publication gate: the ONLY templates shown to users (strategy picker, AI
/// strategist menu, beginner guide). A template is listed here only after its
/// exact executed rule passed all three pre-registered tests in
/// `scripts/research/buy_and_hold_study/catalog_gate.py`
/// (docs/STRATEGIES_VS_BUY_AND_HOLD.md, Part 3):
///   G1 smaller worst loss than holding on >= 75% of 35 coins,
///   G2 smaller worst loss in >= 75% of coin x fold cells,
///   G3 drawdown timing better than random timing with the same exposure,
///      trades and costs (Bonferroni-adjusted p < 0.10).
/// Passing means "validated as a drawdown tool", never "beats buy-and-hold":
/// no rule passed the SPA return test (doc Part 2). Everything else stays
/// hidden but keeps running for existing bots.
/// Round 1 (2026-11-22, catalog_gate.py): drawdown_shield and balanced_shield
/// pass; drawdown_shield_fast fails G1 (26/35).
/// Round 2 (2026-11-22, catalog_gate_round2.py, Bonferroni count 9): the
/// composite bot (default config) and its Donchian and bull-regime members
/// alone pass; the spot grid at ±10/20/40% fails G3 (its smaller drawdowns
/// come from holding ~25% inventory, not from timing).
/// Round 3 (2026-11-22, catalog_gate_round3.py, Bonferroni count 15): daily
/// close vs 50/100/200-day average, with and without a 2-day wait, all fail G3
/// (their drawdown cuts come from time in cash, not timing). Counting all 15
/// tests, bull_regime_composite's G3 p rises to 0.135 and it is hidden;
/// balanced_shield sits at 0.09.
/// Templates the replay cannot reproduce (regime filter presets, ADX, funding)
/// are untested by the gate and therefore hidden.
pub fn publicly_validated(id: &str) -> bool {
    matches!(id, "drawdown_shield" | "balanced_shield" | "trend_composite" | "breakout_composite")
}

/// Templates shown to users WITHOUT having passed a gate, at the product
/// owner's explicit decision (2026-11-22): Funding Fade failed the profit gate
/// (doc §25) but is listed as an experimental crisis strategy. These never earn
/// validation badges, are never AI switch targets, and are never fund-deployable;
/// the API marks them `status: "experimental"` so the card says so.
pub fn experimental_listed(id: &str) -> bool {
    matches!(id, "funding_fade_majors")
}

/// Everything users can pick from the strategy picker.
pub fn publicly_listed(id: &str) -> bool {
    publicly_validated(id) || experimental_listed(id)
}

/// Whether the AI strategist may switch a bot onto this template. Gate-passing
/// templates that run on the plain signal engine only: moving a bot onto a
/// different bot type (e.g. composite) is a separate execution path that has
/// no switching record yet, so it stays a manual choice.
pub fn ai_switchable(id: &str) -> bool {
    publicly_validated(id) && get(id).is_some_and(|t| t.config.bot_type.is_none())
}

/// The curated catalog. Order = display order; presets are grouped by `family`
/// (Mean-reversion, Trend-following, Defensive, Market-neutral, Diversified) so
/// the variants of one mechanism sit together. Each card LEADS with when-to-turn-
/// on / when-to-turn-off (`best_when` / `avoid_when`) rather than a gain number —
/// these are situational tools, not always-on edges. See [`library_notes`].
pub fn catalog() -> Vec<StrategyTemplate> {
    let empty = serde_json::Value::Null;
    vec![
        // ── Mean-reversion ──────────────────────────────────────────────────
        StrategyTemplate {
            id: "vol_gated_mean_reversion",
            name: "Volatility-Gated Dip Buyer",
            family: "Mean-reversion",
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
            best_when: "The market is going sideways-to-down and FEARFUL — high volatility, \
                        sharp panic dips and bounces, no clean trend. This is the one regime \
                        where buying fear has historically paid.",
            avoid_when: "A calm, low-volatility grind, or a strong sustained bull. It will \
                         either sit in cash (calm) or keep selling into strength and lagging \
                         a simple hold (bull).",
            in_regime: "Buys the panic dips and sells the rebounds, sized inverse to \
                        volatility; it made money through crashes where buy-and-hold lost \
                        50–80%.",
            out_of_regime: "In a bull it fades the rally and underperforms holding; in a \
                            calm range there's nothing to harvest, so it mostly holds cash \
                            and earns nothing.",
            is_variant: false,
            validation: "Research mechanism passed walk-forward; this ADX-gated live preset has NOT been validated against that study.",
            metrics: vec![
                stat("Tested on", "35 alts · 5-fold walk-forward · ≥25bps costs"),
                stat("Profitable", "28 / 35 alts in ≥4 of 5 unseen folds"),
                stat("vs. buy & hold", "defensive in downturns; lags a strong bull"),
            ],
            // The cited study used a trailing-volatility gate, whereas this
            // live config uses an ADX ceiling. Exact-rule validation is owed.
            fund_deployable: false,
            config: vol_gated_mean_reversion(&empty),
        },
        StrategyTemplate {
            id: "vol_gated_mean_reversion_wide",
            name: "Wide-Gate Dip Buyer (variant — trades more)",
            family: "Mean-reversion",
            category: "Choppy / moderate-to-high volatility",
            summary: "What it is: the SAME mechanism as the Volatility-Gated Dip Buyer, but \
                      with a WIDER volatility gate — it also trades the moderate-volatility \
                      middle, not just the high-vol extreme. More time in the market, more \
                      dips bought, more trades. The idea is to catch mean-reversion earlier \
                      and more often; the cost is trading in conditions where the dip-buying \
                      edge is thinner and less proven.",
            honest_caveat: "This is a VARIANT, not a separately validated strategy. Loosening \
                            the gate means trading where the edge is weaker, so expect more \
                            whipsaw and more false dips than the tight-gate original. Bot-only.",
            best_when: "You believe the choppy, mean-reverting regime is present but the \
                        strict high-vol gate is keeping you out too much, and you want more \
                        participation — with your eyes open to the weaker edge.",
            avoid_when: "A trending market (up OR down) — a wider gate lets more trend-day \
                         dips through, and buying dips in a real downtrend is how mean \
                         reversion blows up. Also avoid if you want only the proven config.",
            in_regime: "Same buy-the-dip / sell-the-bounce behaviour as the original, just \
                        active across more of the volatility range, so it takes more trades.",
            out_of_regime: "The wider gate makes wrong-regime damage WORSE than the original: \
                            more fee drag in calm ranges and more losses buying dips that keep \
                            falling in a downtrend.",
            is_variant: true,
            validation: "Variant of a Tier-1 mechanism — NOT separately walk-forward validated. Same engine as the validated Dip Buyer with a looser vol gate.",
            metrics: vec![
                stat("Based on", "the validated Volatility-Gated Dip Buyer"),
                stat("Change", "wider vol gate (trades moderate vol too)"),
                stat("Status", "variant — not separately validated"),
                stat("Trade-off", "more trades, thinner/less-proven edge"),
            ],
            fund_deployable: false,
            config: vol_gated_mean_reversion_wide(&empty),
        },
        // ── Trend-following ─────────────────────────────────────────────────
        StrategyTemplate {
            id: "trend_participation",
            name: "Trend Rider (exits when the trend breaks)",
            family: "Trend-following",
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
            best_when: "There's a clear, confirmed UPTREND you want to ride but you're afraid \
                        of the give-back when it ends. It participates in the up-move and \
                        steps aside when the trend rolls over.",
            avoid_when: "A choppy, directionless range. With no real trend to follow it gets \
                         chopped in and out on false breakouts, paying fees each flip. Also \
                         redundant in a clean one-way bull, where plain holding just wins.",
            in_regime: "Stays invested through the uptrend, then goes to cash when the trend \
                        breaks — capturing most of the upside while dodging the deep top.",
            out_of_regime: "In a range it whipsaws: the trend gate flips repeatedly, entering \
                            late and exiting late (see the note on the regime filter), so you \
                            pay fees for round-trips that go nowhere.",
            is_variant: false,
            validation: "Research MA overlay reduced drawdown; this regime-classifier preset has NOT been validated as the same rule.",
            metrics: vec![
                stat("Tested on", "35 alts · walk-forward"),
                stat("Drawdown", "reduced on nearly all alts"),
                stat("vs. buy & hold", "matched or beat on only ~half (18/35) — no reliable edge"),
                stat("Trade-off", "plain holding still wins a steady bull"),
            ],
            // The holder-overlay study used an MA gate; this preset uses the
            // regime classifier and has no matching execution-faithful study.
            fund_deployable: false,
            config: trend_participation(&empty),
        },
        // ── Defensive / all-weather ─────────────────────────────────────────
        StrategyTemplate {
            id: "regime_defensive",
            name: "All-Weather Capital Preserver",
            family: "Defensive / all-weather",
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
            best_when: "You want a single hands-off default that stays out of the worst \
                        conditions across a whole cycle — trades only confirmed bull trends \
                        and calm ranges, sits in cash otherwise.",
            avoid_when: "A fast, volatile rally you want to be fully in — it treats volatile \
                         chop as a no-trade regime and will sit out pushes a plain long would \
                         ride. Leans hardest on the (lagging) regime filter, so mind that note.",
            in_regime: "In bull trends and calm ranges it participates; in bear trends and \
                        volatile chop it holds 100% cash — trading the safe two of four \
                        regimes.",
            out_of_regime: "Its whole job is to be OUT during the bad regimes, so the \
                            downside is opportunity cost: it gives up the upside of any move \
                            that happens while it's sitting in cash.",
            is_variant: false,
            validation: "Defensive mechanisms have research support; this exact bull-plus-calm-chop live rule has NOT been validated.",
            metrics: vec![
                stat("Tested on", "35 alts · multi-fold walk-forward"),
                stat("Confirmed", "defensive edge, 3 independent ways"),
                stat("vs. buy & hold", "less downside exposure; not a bull return edge"),
            ],
            // The three defensive studies do not validate this exact live
            // bull-plus-calm-chop classifier configuration.
            fund_deployable: false,
            config: regime_defensive(&empty),
        },
        StrategyTemplate {
            id: "drawdown_shield",
            name: "Drawdown Shield (hold the trend, cash the rest)",
            family: "Trend-following",
            category: "Capital preservation (lowest drawdown)",
            summary: "What it does: holds the asset while it's above its long-term trend \
                      (the 400-hour moving average), sized by volatility, and the moment \
                      price drops below the trend it SELLS TO CASH — buying back only when \
                      price reclaims the trend. It does nothing else; it just rides the \
                      trend and steps aside in downturns. What it's trying to do: take the \
                      deepest drawdowns out of simply holding crypto. In the latest replay \
                      it had a smaller worst loss than holding on 30 of 35 coins, net of fees.",
            honest_caveat: "It is a drawdown tool, not a return engine: it does NOT improve \
                            risk-adjusted return (Sharpe) on average — cash days and whipsaws \
                            around the trend cost you — and it lags a clean bull market. Use \
                            it to reduce drawdown in crashes, not to exceed holding's returns.",
            best_when: "You want to HOLD an asset for the long run but cannot stomach the \
                        50–80% crashes. Best going into, or through, uncertain/bear conditions \
                        where cutting the deepest drawdowns matters more than squeezing out \
                        the last of the upside.",
            avoid_when: "A clean, steady bull. The slow 400h gate keeps you mostly invested \
                         anyway, but every dip below it forces a cash round-trip that costs \
                         fees and can sell the bottom of a shakeout — so it lags plain \
                         holding when the trend never really breaks.",
            in_regime: "Holds while price is above its long-term trend, sells to cash the \
                        moment it drops below, buys back on reclaim. It had a smaller \
                        worst loss in 155 of 175 test periods, but not on every coin.",
            out_of_regime: "In a choppy market that keeps crossing the trend line it whipsaws: \
                            it sells after the drop and buys back after the recovery (the gate \
                            lags), so you repeatedly lock in the round-trip cost.",
            is_variant: false,
            validation: "Passed the publication gate (2026-11-22) as a DRAWDOWN tool: exact hourly replay on 35 coins 2022-01→2026-03, 15 bps per leg — smaller worst loss on 30/35 coins and 155/175 folds, and better drawdown timing than random (adjusted p=0.015 over all 15 gate tests). Not a return claim: it lagged holding BTC. AI timing and live performance are unvalidated.",
            metrics: vec![
                stat("Tested on", "35 coins · 5 folds each · 15 bps per leg"),
                stat("Smaller worst loss", "30/35 coins; 155/175 folds"),
                stat("Median worst loss", "75% vs 94% holding (2022 bear included)"),
                stat("vs. buy & hold", "BTC −5.4%/yr vs +12.0%/yr holding; does NOT beat holding"),
                stat("Limit", "~200 trend crossings a year; no untouched holdout"),
            ],
            // Research-supported defensive tool, but not cleared for fund money:
            // the latest independent replay did not reproduce the older 95%
            // cross-asset claim and the spot sizing/live path needs parity work.
            fund_deployable: false,
            config: drawdown_shield(&empty),
        },
        StrategyTemplate {
            id: "drawdown_shield_fast",
            name: "Fast Drawdown Shield (variant — quicker exits)",
            family: "Trend-following",
            category: "Capital preservation (faster, more whipsaw)",
            summary: "What it is: the SAME hold-above-trend / cash-below-trend rule as the \
                      Drawdown Shield, but using a FASTER 200-hour trend line instead of the \
                      400-hour one. It reacts to breakdowns sooner — cutting losses earlier \
                      in a sharp crash — at the price of many more false exits when price \
                      wobbles around the faster line. Speed vs. whipsaw, nothing more.",
            honest_caveat: "This is a VARIANT, not a separately validated strategy. A faster \
                            gate means MORE whipsaw: more cash round-trips, more selling into \
                            shakeouts that immediately recover. It exits crashes sooner but \
                            costs more in fees and bad timing the rest of the time. Bot-only.",
            best_when: "You expect FAST, violent breakdowns and would rather be out too early \
                        than too late — and you accept extra whipsaw as the price of quicker \
                        protection.",
            avoid_when: "Choppy or slowly-grinding markets, where the 200h line gets crossed \
                         constantly and you churn in and out for nothing. Prefer the standard \
                         400h Shield if you want the validated behaviour.",
            in_regime: "Same hold/cash trend rule, just quicker to flip to cash on a \
                        breakdown and quicker to buy back on a reclaim.",
            out_of_regime: "The faster line makes wrong-regime whipsaw WORSE than the \
                            standard Shield — expect noticeably more round-trip fees and \
                            sold-the-bottom moments in anything but a decisive trend.",
            is_variant: true,
            validation: "Variant of the Tier-1 Drawdown Shield — NOT separately walk-forward validated. Same live two-sided trend gate, faster (200h) trend line.",
            metrics: vec![
                stat("Based on", "the validated Drawdown Shield (400h)"),
                stat("Change", "faster 200h trend gate"),
                stat("Status", "variant — not separately validated"),
                stat("Trade-off", "exits sooner, whipsaws more"),
            ],
            fund_deployable: false,
            config: drawdown_shield_fast(&empty),
        },
        StrategyTemplate {
            id: "balanced_shield",
            name: "Balanced Shield (keep the upside, trim the crashes)",
            family: "Trend-following",
            category: "Lower drawdown, near-market return",
            summary: "What it does: holds the asset fully while it's above its long-term \
                      trend (the 800-hour ≈ 33-day moving average), and stays HALF-invested \
                      (not all-cash) when it dips below — automatically re-investing when \
                      the trend recovers. What it's trying to do: stay mostly invested while \
                      clipping the worst of the drawdowns. In an exact replay on 35 coins it \
                      had a smaller worst loss than holding on 32 of them, net of fees. It is \
                      not a free lunch: on BTC it earned a bit less than simply holding.",
            honest_caveat: "Milder protection than the full Drawdown Shield by design — it \
                            stays partly invested in downturns, so it still takes real \
                            drawdowns, just shallower ones. There's a genuine trade-off: more \
                            drawdown protection always costs some upside.",
            best_when: "You want to stay essentially long-term invested for the upside but \
                        shave the worst of the crashes — the closest-to-always-on of the \
                        trend family, for when you don't want to fully step aside in \
                        downturns.",
            avoid_when: "You need maximum crash protection — it stays half-invested below the \
                         trend by design, so it still takes real (if shallower) drawdowns. \
                         Use the full Drawdown Shield if capital preservation comes first.",
            in_regime: "Holds fully above its 800h trend, trims to ~50% invested below it, \
                        re-investing on recovery — on BTC it kept most of holding's return \
                        (12.8%/yr vs 15.9%/yr) with a smaller worst loss (55% vs 67%).",
            out_of_regime: "Because it never fully exits, a deep sustained bear still hits it \
                            — softer than holding, but it does not protect capital the way a \
                            full cash exit does.",
            is_variant: false,
            validation: "Passed the publication gate (2026-11-22) as a DRAWDOWN tool: exact hourly replay on 35 coins 2022-01→2026-03, 15 bps per leg — smaller worst loss on 32/35 coins and 165/175 folds, and better drawdown timing than random (adjusted p=0.09 over all 15 gate tests, the thinnest margin of the passing presets). Not a return claim. Bot-only (offline-backtest parity for partial exposure pending → not fund-deployable).",
            metrics: vec![
                stat("Tested on", "35 coins · 5 folds each · 15 bps per leg"),
                stat("Smaller worst loss", "32/35 coins; 165/175 folds"),
                stat("Median worst loss", "83% vs 93% holding (2022 bear included)"),
                stat("vs. buy & hold", "BTC +12.8%/yr vs +15.9%/yr holding; does NOT beat holding"),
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
            family: "Defensive / all-weather",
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
            best_when: "You want the defensive framework but MORE participation — happy to \
                        also work volatile-chop swings for extra upside, accepting more risk \
                        and more trades, and only sitting out confirmed bear trends.",
            avoid_when: "You want a proven edge or a calm ride — trading volatile chop adds \
                         real risk and this one is NOT walk-forward validated. Use the \
                         All-Weather Preserver if capital preservation is the point.",
            in_regime: "Active in bull, calm range AND volatile chop, only flat in confirmed \
                        bear — more time in the market than the defensive preset.",
            out_of_regime: "Trading volatile chop is exactly where the edge is least proven, \
                            so wrong-regime risk is highest here; and it only steps aside once \
                            a bear is CONFIRMED, which the lagging filter does late.",
            is_variant: false,
            validation: "Promising in spot-checks; not fully guarded",
            metrics: vec![
                stat("Tested on", "spot-checks only — NOT the full guard"),
                stat("Status", "experimental / not yet validated"),
                stat("Trade-off", "trades volatile chop → more risk"),
            ],
            fund_deployable: false,
            config: balanced_growth(&empty),
        },
        // ── Market-neutral ──────────────────────────────────────────────────
        StrategyTemplate {
            id: "funding_fade_majors",
            name: "Funding Fade (BTC + ETH) — experimental",
            family: "Market-neutral",
            category: "Experimental / crisis strategy",
            summary: "What it does: ignores price charts and trades crowded perpetual funding \
                      on BTC and ETH. When funding is unusually high (longs are crowded and \
                      paying) it goes short for 24 hours; when it is unusually low it goes \
                      long. What it's trying to do: profit when a crowded side gets squeezed. \
                      In a replay of these exact rules from 2022 to March 2026 it made about \
                      16% a year, mostly in falling and volatile markets.",
            honest_caveat: "EXPERIMENTAL — it did not pass our profit test. The 16% a year was \
                            not statistically significant (one in five times luck would do as \
                            well), it lost money in 2024–25 and at double fees, and its worst \
                            drawdown was 59%. It is a 1x long-or-short bet on BTC and ETH, not \
                            a safe or steady income. It runs on paper until live perpetual \
                            orders are enabled for your account.",
            best_when: "Falling, volatile, panicky markets. In the replay it averaged about \
                        +81% a year while BTC was below its 200-day average and +70% a year \
                        in high volatility.",
            avoid_when: "A calm or steadily rising market. In the replay it averaged about \
                         −26% a year while BTC was above its 200-day average and −38% a \
                         year in low volatility, because it keeps betting against a trend \
                         that doesn't reverse.",
            in_regime: "In panics and sell-offs, crowded positions unwind and fading them \
                        pays: 2022 +52%, 2023 +29% in the replay.",
            out_of_regime: "In a calm bull it keeps fading a crowd that is right: 2025 −32% in \
                            the replay. Nobody, including our AI, has a proven way to tell \
                            in advance which kind of market is coming.",
            is_variant: false,
            validation: "NOT CONFIRMED — the 2026-11-22 execution-faithful replay of the live rule (BTC+ETH, 2022-02→2026-03, 10 bps round trip plus perp funding) made ~+16%/yr but failed the profit gate: bootstrap p=0.20, negative at double fees, 59% worst drawdown. The earlier pooled t≈3.36 is not reproduced.",
            metrics: vec![
                stat("Tested on", "BTC + ETH · 2022-02 to 2026-03 · 10bps round trip + funding"),
                stat("Yearly return", "+15.9% (not significant, p=0.20)"),
                stat("Worst drawdown", "59%"),
                stat("By year", "2022 +52% · 2023 +29% · 2024 +10% · 2025 −32%"),
                stat("vs. buy & hold", "BTC held: +27%/yr arithmetic; does NOT beat holding"),
            ],
            fund_deployable: false,
            config: funding_fade_majors(&empty),
        },
        // ── Diversified book ────────────────────────────────────────────────
        StrategyTemplate {
            id: "diversified_book",
            name: "Diversified Book (Fade + Yield + Shield)",
            family: "Diversified book",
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
            best_when: "You want the SMOOTHEST all-weather ride and can accept lagging a bull \
                        for far lower drawdown — the closest thing here to a \
                        run-it-and-leave-it book, because its three sleeves cover different \
                        regimes so it's less dependent on you timing any one.",
            avoid_when: "You're trying to MAXIMISE returns in a bull — simply holding \
                         out-returns it there. It's built to lower drawdown and decorrelate, \
                         not to win a rally.",
            in_regime: "Runs three ~uncorrelated sleeves together (fade + carry + shield), so \
                        whichever regime shows up, at least one sleeve is in its element — a \
                        book Sharpe ≈1 with max drawdown ~22%.",
            out_of_regime: "The main risk is under-diversifying it: over-weighting the \
                            cash-and-carry sleeve (whose backtest understates real basis risk) \
                            removes the smoothness the equal-weight book is built on.",
            is_variant: false,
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
        // ── Composite (several trend signals, one position) ─────────────────
        // bot_type "composite" (trading/composite.rs). Passed the round-2
        // publication gate on 2026-11-22; see publicly_validated().
        StrategyTemplate {
            id: "trend_composite",
            name: "Trend Composite (four trend signals, one position)",
            family: "Composite",
            category: "Capital preservation (lowest drawdown)",
            summary: "What it does: four trend signals vote on one position. They are a 400-hour \
                      trend line, a 200-hour trend line, a bull-market detector and a 20-day \
                      breakout. The bot holds the average of their votes, scaled down when the \
                      market is very volatile. When all four say cash, it is fully in cash. What \
                      it's trying to do: take the deepest crashes out of holding crypto without \
                      betting everything on one signal. In an exact replay on 35 coins its worst \
                      loss was smaller than holding on 34 of them, net of fees.",
            honest_caveat: "It is a drawdown tool, not a return engine. It was invested only about \
                            a quarter of the time, so it misses much of a bull run: on Bitcoin it \
                            lost 6% a year while holding made 16% a year.",
            best_when: "You want crypto exposure but your priority is avoiding a 70–90% crash, and \
                        you accept missing a large part of the upside to get that.",
            avoid_when: "A steady bull market. It steps aside on every wobble and lags simply \
                         holding, sometimes by a lot.",
            in_regime: "In a sustained downtrend all four signals drop to cash. In the 2022–2026 \
                        test the median coin's worst loss was 52% against 93% for holding.",
            out_of_regime: "In a strong but choppy bull it keeps cutting and rebuilding the \
                            position, paying fees and lagging holding.",
            is_variant: false,
            validation: "Passed the publication gate (2026-11-22, round 2) as a DRAWDOWN tool: the live composite decision code replayed on 35 coins 2022-01→2026-03, 15 bps per unit traded — smaller worst loss on 34/35 coins and 172/175 folds, and better drawdown timing than random (adjusted p=0.015 over all 15 gate tests). Not a return claim: it lagged holding BTC.",
            metrics: vec![
                stat("Tested on", "35 coins · 5 folds each · 15 bps per unit traded"),
                stat("Smaller worst loss", "34/35 coins; 172/175 folds"),
                stat("Median worst loss", "52% vs 93% holding (2022 bear included)"),
                stat("vs. buy & hold", "BTC −6.2%/yr vs +15.9%/yr holding; does NOT beat holding"),
                stat("Time invested", "~26% on the median coin"),
            ],
            fund_deployable: false,
            config: trend_composite(&empty),
        },
        StrategyTemplate {
            id: "breakout_composite",
            name: "Breakout Rider (20-day high in, 10-day low out)",
            family: "Composite",
            category: "Lower drawdown, trend participation",
            summary: "What it does: buys when the price closes above its highest point of the \
                      last 20 days and goes back to cash when it closes below its lowest point of \
                      the last 10 days, sized down when volatility is high. What it's trying to \
                      do: be in the market during strong moves up and out of it during long \
                      falls. In an exact replay on 35 coins its worst loss was smaller than \
                      holding on all 35, net of fees.",
            honest_caveat: "It does not beat holding a rising coin: on Bitcoin it made 7.6% a year \
                            while holding made 15.9% a year. Breakouts often fail, so expect many \
                            small losing trades between the big winners.",
            best_when: "Markets that make long, clear moves (up or down) rather than drifting \
                        sideways.",
            avoid_when: "A sideways market full of false breakouts. Each one costs a round trip.",
            in_regime: "Rides a breakout until the price makes a 10-day low. In the 2022–2026 test \
                        the median coin's worst loss was 53% against 93% for holding.",
            out_of_regime: "In a range it buys near the top of each false breakout and sells near \
                            the bottom.",
            is_variant: false,
            validation: "Passed the publication gate (2026-11-22, round 2) as a DRAWDOWN tool: the live composite decision code (one Donchian 480/240h member) replayed on 35 coins 2022-01→2026-03, 15 bps per unit traded — smaller worst loss on 35/35 coins and 173/175 folds, and better drawdown timing than random (adjusted p=0.015 over all 15 gate tests). Not a return claim: it lagged holding BTC.",
            metrics: vec![
                stat("Tested on", "35 coins · 5 folds each · 15 bps per unit traded"),
                stat("Smaller worst loss", "35/35 coins; 173/175 folds"),
                stat("Median worst loss", "53% vs 93% holding (2022 bear included)"),
                stat("vs. buy & hold", "BTC +7.6%/yr vs +15.9%/yr holding; does NOT beat holding"),
                stat("Time invested", "~23% on the median coin"),
            ],
            fund_deployable: false,
            config: breakout_composite(&empty),
        },
        StrategyTemplate {
            id: "bull_regime_composite",
            name: "Bull-Market Only (in during confirmed uptrends)",
            family: "Composite",
            category: "Capital preservation (lowest drawdown)",
            summary: "What it does: holds the coin only while a market-regime detector says it is \
                      in a confirmed, steady uptrend, and sits in cash the rest of the time, sized \
                      down when volatility is high. What it's trying to do: avoid bear markets and \
                      violent chop entirely. In an exact replay on 35 coins its worst loss was \
                      smaller than holding on all 35, net of fees.",
            honest_caveat: "It was invested only about 12% of the time, so it misses most of every \
                            rally: on Bitcoin it made 1.4% a year while holding made 15.9% a year. \
                            Its edge over random timing was the thinnest of the passing \
                            strategies.",
            best_when: "Capital preservation comes first and you are fine sitting in cash most of \
                        the time.",
            avoid_when: "You want to capture bull markets. The detector confirms an uptrend late \
                         and leaves early.",
            in_regime: "Holds through confirmed steady uptrends only. In the 2022–2026 test the \
                        median coin's worst loss was 45% against 93% for holding.",
            out_of_regime: "In fast rallies or recoveries it is usually still in cash.",
            is_variant: false,
            validation: "Passed the publication gate (2026-11-22, round 2) as a DRAWDOWN tool: the live composite decision code (one bull-regime member) replayed on 35 coins 2022-01→2026-03, 15 bps per unit traded — smaller worst loss on 35/35 coins and 175/175 folds, and better drawdown timing than random (adjusted p=0.081, the thinnest margin of the passing strategies). Not a return claim.",
            metrics: vec![
                stat("Tested on", "35 coins · 5 folds each · 15 bps per unit traded"),
                stat("Smaller worst loss", "35/35 coins; 175/175 folds"),
                stat("Median worst loss", "45% vs 93% holding (2022 bear included)"),
                stat("vs. buy & hold", "BTC +1.4%/yr vs +15.9%/yr holding; does NOT beat holding"),
                stat("Time invested", "~12% on the median coin"),
            ],
            fund_deployable: false,
            config: bull_regime_composite(&empty),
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
    let mut cfg = build_template_config(id, params)?;
    // Stamp the template so analytics can tell which catalog strategy a bot
    // runs (the strategy x pair matrix outlines the cells a user has live).
    cfg.strategy_template_id = Some(id.to_string());
    Ok(cfg)
}

fn build_template_config(id: &str, params: &serde_json::Value) -> Result<IndicatorConfig, String> {
    match id {
        "vol_gated_mean_reversion" => Ok(vol_gated_mean_reversion(params)),
        "vol_gated_mean_reversion_wide" => Ok(vol_gated_mean_reversion_wide(params)),
        "regime_defensive" => Ok(regime_defensive(params)),
        "trend_participation" => Ok(trend_participation(params)),
        "drawdown_shield" => Ok(drawdown_shield(params)),
        "drawdown_shield_fast" => Ok(drawdown_shield_fast(params)),
        "balanced_shield" => Ok(balanced_shield(params)),
        "balanced_growth" => Ok(balanced_growth(params)),
        "funding_fade_majors" => Ok(funding_fade_majors(params)),
        // The diversified book's "Use" applies its anchor sleeve (the funding fade);
        // the card copy explains the other two sleeves to deploy alongside it.
        "diversified_book" => Ok(funding_fade_majors(params)),
        "trend_composite" => Ok(trend_composite(params)),
        "breakout_composite" => Ok(breakout_composite(params)),
        "bull_regime_composite" => Ok(bull_regime_composite(params)),
        other => Err(format!("strategy template '{other}' is not in the curated library")),
    }
}

/// True if a fund may deploy this template onto client money.
pub fn is_fund_deployable(id: &str) -> bool {
    catalog().iter().any(|t| t.id == id && t.fund_deployable)
}

// ── Config builders (one per template) ───────────────────────────────────────

/// A `bot_type == "composite"` config. Composite presets take no per-asset
/// overrides: the gate validated these exact members and settings.
fn composite(members: Option<Vec<crate::trading::composite::MemberSpec>>) -> IndicatorConfig {
    let mut c = crate::trading::composite::CompositeConfig::default();
    if let Some(m) = members {
        c.members = m;
    }
    let mut cfg = IndicatorConfig::default();
    cfg.bot_type = Some("composite".to_string());
    cfg.composite_config = Some(c);
    cfg
}

/// The default composite: 400h trend, 200h trend, bull regime, Donchian 480/240.
fn trend_composite(_params: &serde_json::Value) -> IndicatorConfig {
    composite(None)
}

/// The default composite's Donchian member on its own (480h entry / 240h exit).
fn breakout_composite(_params: &serde_json::Value) -> IndicatorConfig {
    use crate::trading::composite::MemberSpec;
    let member = crate::trading::composite::CompositeConfig::default()
        .members
        .into_iter()
        .find(|m| matches!(m, MemberSpec::Donchian { .. }));
    composite(member.map(|m| vec![m]))
}

/// The default composite's bull-regime member on its own.
fn bull_regime_composite(_params: &serde_json::Value) -> IndicatorConfig {
    use crate::trading::composite::MemberSpec;
    let member = crate::trading::composite::CompositeConfig::default()
        .members
        .into_iter()
        .find(|m| matches!(m, MemberSpec::RegimeBull { .. }));
    composite(member.map(|m| vec![m]))
}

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

/// VARIANT of the vol-gated dip buyer with a WIDER volatility gate — the same
/// mean-reversion engine, but the ADX no-trade ceiling is loosened (22 → 30) so
/// it also trades the moderate-vol middle, not just the high-vol extreme. NOT
/// separately validated: more participation, thinner edge. Bot-only.
fn vol_gated_mean_reversion_wide(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = vol_gated_mean_reversion(params);
    // Only widen the default ceiling; an explicit caller override still wins.
    if params.get("adx_filter_max").and_then(|v| v.as_f64()).is_none() {
        cfg.adx_filter_max = Some(30.0);
    }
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

/// VARIANT of the Drawdown Shield with a FASTER trend gate (200h vs 400h). Same
/// hold-above / cash-below rule and live two-sided gate; only the trend-line
/// length changes, so it exits breakdowns sooner but whipsaws more. NOT
/// separately validated. Bot-only.
fn drawdown_shield_fast(params: &serde_json::Value) -> IndicatorConfig {
    let mut cfg = drawdown_shield(params);
    // Only shorten the default gate; an explicit caller override still wins.
    if params.get("trend_filter_ma_bars").and_then(|v| v.as_u64()).is_none() {
        cfg.trend_filter_ma_bars = Some(200);
    }
    cfg
}

/// Funding-Fade (majors): our best non-price CANDIDATE, not a confirmed edge.
/// Not an IndicatorConfig strategy — it rides the dedicated `funding_fade` bot
/// type (own engine handler), so the config only carries `bot_type` plus a
/// default `FundingFadeConfig`. Fade |funding_z| in the top half, 24h
/// non-overlapping holds, pooled across BTC + ETH, net of 10bps taker
/// (walk-forward t≈3.36, Sharpe≈1.15 — figures from the harness under re-audit
/// since 2026-08-08; see STRATEGY_RESEARCH_FINDINGS.md §2.3b). Majors only —
/// funding_z is noise on smaller alts. Live order placement additionally
/// requires the operator flag `FUNDING_FADE_LIVE_ENABLED`; until then a "live"
/// bot runs as paper.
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
        // The order-flow divergence filter was REMOVED 2026-08-08 (its supporting
        // result did not survive an execution-faithful re-audit). An
        // `ofi_divergence_filter` key in `params` is now ignored.
        // Defaulted OFF 2026-08-08. It was validated by the same fold-boundary
        // sampling harness that manufactured the withdrawn OFI result and has
        // NOT been re-audited (STRATEGY_RESEARCH_FINDINGS.md §2.3b), so shipping
        // it enabled would apply unverified evidence by default. Opt in
        // explicitly with `persistence_filter: true` until the re-audit lands.
        persistence_filter: Some(
            params
                .get("persistence_filter")
                .and_then(|v| v.as_bool())
                .unwrap_or(false),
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
    fn public_set_is_gate_passing_non_variant_catalog_templates() {
        let catalog = catalog();
        let public: Vec<&str> = catalog.iter().filter(|t| publicly_validated(t.id)).map(|t| t.id).collect();
        assert_eq!(
            public,
            vec!["drawdown_shield", "balanced_shield", "trend_composite", "breakout_composite"]
        );
        assert!(!publicly_validated("bull_regime_composite"), "G3 p=0.135 once all 15 gate tests are counted");
        for t in catalog.iter().filter(|t| publicly_validated(t.id)) {
            assert!(!t.is_variant, "{}: variants are never public", t.id);
            assert!(t.validation.starts_with("Passed the publication gate"), "{}: badge must cite the gate", t.id);
            assert!(t.metrics.iter().any(|m| m.value.contains("does NOT beat holding")), "{}: no return claim", t.id);
        }
        assert!(!publicly_validated("drawdown_shield_fast"), "failed G1 in the 2026-11-22 gate run");
        assert!(!publicly_validated("indicator_timing"), "rejected research is never public");
        for id in ["trend_composite", "breakout_composite", "bull_regime_composite"] {
            let cfg = build_config(id, &serde_json::Value::Null).unwrap();
            assert_eq!(cfg.bot_type.as_deref(), Some("composite"));
            cfg.composite_config.as_ref().unwrap().validate().unwrap();
            assert!(!ai_switchable(id), "{id}: bot-type changes are not AI switch targets");
        }
        assert_eq!(build_config("breakout_composite", &serde_json::Value::Null).unwrap().composite_config.unwrap().members.len(), 1);
        assert!(ai_switchable("balanced_shield"));
        assert!(publicly_listed("funding_fade_majors") && !publicly_validated("funding_fade_majors"));
        assert!(!ai_switchable("funding_fade_majors"), "experimental listings are never AI switch targets");
        let fade = get("funding_fade_majors").unwrap();
        assert!(!fade.fund_deployable);
        assert!(fade.honest_caveat.starts_with("EXPERIMENTAL"));
    }

    #[test]
    fn rejected_catalog_is_nonempty_with_unique_ids_and_evidence() {
        let rejected = rejected_catalog();
        assert!(rejected.len() >= 4, "the rejection log is a product; keep it populated");
        let mut ids: Vec<&str> = rejected.iter().map(|r| r.id).collect();
        ids.sort_unstable();
        ids.dedup();
        assert_eq!(ids.len(), rejected.len(), "rejected ids must be unique");
        for r in &rejected {
            assert_eq!(r.verdict, "REJECTED");
            assert!(!r.reason.is_empty(), "{}: a rejection must explain itself", r.id);
            assert!(!r.evidence.is_empty(), "{}: a rejection must carry evidence", r.id);
        }
    }

    #[test]
    fn rejected_ids_do_not_collide_with_catalog_ids() {
        let cat = catalog();
        for r in rejected_catalog() {
            assert!(
                cat.iter().all(|t| t.id != r.id),
                "{} appears in both the validated catalog and the rejection log",
                r.id
            );
        }
    }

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
    fn every_template_has_situational_framing_and_family() {
        // The whole point of this library is that presets are situational, not
        // always-on. Enforce that each says when to turn ON and when to turn OFF,
        // and belongs to a family the card can group by.
        for t in catalog() {
            assert!(!t.family.is_empty(), "{}: needs a family", t.id);
            assert!(!t.best_when.is_empty(), "{}: needs a 'best when' (turn ON)", t.id);
            assert!(!t.avoid_when.is_empty(), "{}: needs an 'avoid when' (turn OFF)", t.id);
            assert!(!t.in_regime.is_empty(), "{}: needs in-regime behaviour", t.id);
            assert!(!t.out_of_regime.is_empty(), "{}: needs out-of-regime cost", t.id);
        }
    }

    #[test]
    fn named_families_have_multiple_presets() {
        // "Multiple presets per family" for the two headline families the user
        // asked for (trend follow, mean reversion).
        let cat = catalog();
        let count = |fam: &str| cat.iter().filter(|t| t.family == fam).count();
        assert!(count("Mean-reversion") >= 2, "mean-reversion needs variants");
        assert!(count("Trend-following") >= 2, "trend-following needs variants");
    }

    #[test]
    fn variants_are_flagged_bot_only_and_not_cross_asset() {
        // A variant is honest only if it says so: never fund-deployable, never
        // claiming the cross-asset badge, and explicitly flagged.
        for t in catalog().iter().filter(|t| t.is_variant) {
            assert!(!t.fund_deployable, "{}: a variant must not be fund-deployable", t.id);
            assert!(!cross_asset_validated(t.id), "{}: a variant must not claim cross-asset", t.id);
        }
        assert!(catalog().iter().any(|t| t.id == "vol_gated_mean_reversion_wide" && t.is_variant));
        assert!(catalog().iter().any(|t| t.id == "drawdown_shield_fast" && t.is_variant));
    }

    #[test]
    fn library_notes_cover_situational_and_regime_lag() {
        let n = library_notes();
        assert!(!n.situational.is_empty());
        let rf = n.regime_filter.to_lowercase();
        assert!(rf.contains("lag"), "regime note must state it lags");
        assert!(rf.contains("late"), "regime note must state it switches too late");
    }

    #[test]
    fn fast_shield_is_a_faster_gate_of_the_same_rule() {
        let base = drawdown_shield(&serde_json::Value::Null);
        let fast = drawdown_shield_fast(&serde_json::Value::Null);
        assert_eq!(fast.trend_filter_ma_bars, Some(200));
        assert_eq!(fast.strategy_mode, base.strategy_mode, "same rule, faster gate");
        assert_eq!(fast.target_annualized_vol, base.target_annualized_vol);
    }

    #[test]
    fn wide_gate_dip_buyer_loosens_the_vol_ceiling() {
        let base = vol_gated_mean_reversion(&serde_json::Value::Null);
        let wide = vol_gated_mean_reversion_wide(&serde_json::Value::Null);
        assert_eq!(base.adx_filter_max, Some(22.0));
        assert_eq!(wide.adx_filter_max, Some(30.0), "variant widens the gate");
        assert_eq!(wide.strategy_mode.as_deref(), Some("mean_reversion"));
    }

    #[test]
    fn fund_deployable_set_requires_exact_rule_evidence() {
        let deployable: Vec<&str> =
            catalog().iter().filter(|t| t.fund_deployable).map(|t| t.id).collect();
        assert!(!deployable.contains(&"vol_gated_mean_reversion"));
        assert!(!deployable.contains(&"trend_participation"));
        assert!(!deployable.contains(&"regime_defensive"));
        assert!(!deployable.contains(&"drawdown_shield"));
        assert!(deployable.is_empty(), "no exact-rule preset currently clears the evidence gate");
        // balanced_growth is NOT fund-deployable (not fully guarded).
        assert!(!is_fund_deployable("balanced_growth"));
        // Variants are never fund-deployable.
        assert!(!is_fund_deployable("drawdown_shield_fast"));
        assert!(!is_fund_deployable("vol_gated_mean_reversion_wide"));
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
