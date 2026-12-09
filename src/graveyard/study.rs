//! The Graveyard Test: one cohort of Solana pools, every pool counted (dead or alive),
//! compared with the survivors-only view most backtests use.

use super::coingecko::{Client, PoolMeta};
use super::engine::{self, max_dd, Costs, Rule, Series};
use super::gate::{self, GateResult, PlaceboInput};
use anyhow::Result;
use serde::Serialize;

#[derive(Clone, Debug, Serialize)]
pub struct Config {
    pub timeframe: String,
    pub end_ts: i64,
    pub dead_after_days: f64,
    /// Dead = less than this much USD volume over the final `dead_after_days`.
    pub dead_volume_usd: f64,
    pub min_eval_days: f64,
    pub costs: Costs,
    pub runs: usize,
    pub prior_tests: usize,
    pub seed: u64,
}

impl Config {
    pub fn step(&self) -> i64 {
        if self.timeframe == "day" { 86_400 } else { 3_600 }
    }
    fn bars_per_hour(&self) -> f64 {
        3_600.0 / self.step() as f64
    }
    /// Common start for every rule: the longest warm-up of the rules under test.
    pub fn start_bar(&self, rules: &[Rule]) -> usize {
        rules.iter().map(|r| r.warmup(self.bars_per_hour())).max().unwrap_or(0)
    }
}

pub struct PoolData {
    pub meta: PoolMeta,
    pub series: Option<Series>,
}

pub async fn load(client: &Client, pools: Vec<PoolMeta>, cfg: &Config) -> Result<Vec<PoolData>> {
    let mut out = Vec::with_capacity(pools.len());
    let total = pools.len();
    for (i, meta) in pools.into_iter().enumerate() {
        let candles = client.ohlcv(&meta.address, &cfg.timeframe, Some(cfg.end_ts)).await?;
        let series = Series::build(&candles, cfg.step(), cfg.end_ts, (cfg.dead_after_days * 86_400.0) as i64, cfg.dead_volume_usd);
        eprintln!("[{}/{}] {} {} bars{}", i + 1, total, meta.name, series.as_ref().map_or(0, |s| s.len()),
            if series.as_ref().is_some_and(|s| s.dead) { " (dead)" } else { "" });
        out.push(PoolData { meta, series });
    }
    Ok(out)
}

#[derive(Debug, Serialize, Default, Clone)]
pub struct Stats {
    pub pools: usize,
    /// Equal-weight portfolio: $1 in every pool.
    pub portfolio_return: f64,
    pub median_return: f64,
    pub median_max_dd: f64,
    pub share_lost_90pct: f64,
    pub mean_costs_paid: f64,
}

fn stats(rows: &[(f64, f64, f64)]) -> Stats {
    // (final equity, max dd, costs)
    if rows.is_empty() {
        return Stats::default();
    }
    let n = rows.len() as f64;
    let mut rets: Vec<f64> = rows.iter().map(|r| r.0 - 1.0).collect();
    let mut dds: Vec<f64> = rows.iter().map(|r| r.1).collect();
    Stats {
        pools: rows.len(),
        portfolio_return: rets.iter().sum::<f64>() / n,
        median_return: median(&mut rets),
        median_max_dd: median(&mut dds),
        share_lost_90pct: rows.iter().filter(|r| r.0 <= 0.10).count() as f64 / n,
        mean_costs_paid: rows.iter().map(|r| r.2).sum::<f64>() / n,
    }
}

fn median(v: &mut [f64]) -> f64 {
    v.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    if v.is_empty() { f64::NAN } else { v[v.len() / 2] }
}

#[derive(Debug, Serialize)]
pub struct SetSummary {
    pub set: &'static str,
    pub pools: usize,
    pub hold_from_launch: Stats,
    pub hold_from_rule_start: Stats,
    pub rules: Vec<(String, Stats)>,
}

#[derive(Debug, Serialize)]
pub struct RuleGate {
    pub rule: String,
    pub label: String,
    pub all_pools: GateResult,
    pub survivors_only: GateResult,
}

#[derive(Debug, Serialize)]
pub struct PoolRow {
    pub address: String,
    pub name: String,
    pub dex: String,
    pub created_at: String,
    pub bars: usize,
    pub bad_prints_dropped: usize,
    pub dead: bool,
    pub died_before_rules_could_trade: bool,
    pub too_young_to_judge: bool,
    pub hold_from_launch_return: Option<f64>,
    /// (first bar, last bar a holder could sell at), unix seconds
    pub traded_from_to: (i64, i64),
    /// (rule, return, max drawdown, fills)
    pub rule_returns: Vec<(String, f64, f64, usize)>,
}

#[derive(Debug, Serialize)]
pub struct Report {
    pub title: &'static str,
    pub data_source: String,
    pub config: Config,
    pub rule_start_days: f64,
    pub cohort_pools: usize,
    pub pools_with_data: usize,
    pub dead_at_end: usize,
    pub died_before_rules_could_trade: usize,
    pub too_young_to_judge: usize,
    /// (days since launch, share of pools old enough to tell that were dead by then)
    pub dead_within: Vec<(u32, f64, usize)>,
    pub sets: Vec<SetSummary>,
    pub gate: Vec<RuleGate>,
    pub pools: Vec<PoolRow>,
}

pub fn analyze(data: &[PoolData], cfg: &Config, source: String) -> Report {
    let rules = engine::rules();
    let start = cfg.start_bar(&rules);
    let bars_per_day = 86_400.0 / cfg.step() as f64;
    let min_eval = (cfg.min_eval_days * bars_per_day) as usize;
    let costs = &cfg.costs;
    let hold = Rule::hold();

    struct Eval {
        survivor: bool,
        launch: (f64, f64, f64),
        from_start: (f64, f64, f64),
        rules: Vec<(f64, f64, f64)>,
        gate: Option<(Vec<f64>, Vec<(Vec<f64>, PlaceboInput)>)>,
    }

    let mut evals = Vec::new();
    let mut rows = Vec::new();
    for pd in data {
        let Some(s) = &pd.series else { continue };
        let launch = engine::replay(&hold, s, 0, costs);
        let launch_t = (*launch.eq.last().unwrap(), max_dd(&launch.eq), launch.costs_paid);
        let died_early = s.dead && s.last_exit < start;
        let too_young = !died_early && s.len() <= start;
        let alive_at_start = !died_early && !too_young;
        let mut row = PoolRow {
            address: pd.meta.address.clone(),
            name: pd.meta.name.clone(),
            dex: pd.meta.dex.clone(),
            created_at: pd.meta.created_at.clone(),
            bars: s.len(),
            bad_prints_dropped: s.bad_prints,
            dead: s.dead,
            died_before_rules_could_trade: died_early,
            too_young_to_judge: too_young,
            hold_from_launch_return: Some(launch_t.0 - 1.0),
            traded_from_to: (s.ts[0], s.ts[s.last_exit]),
            rule_returns: vec![],
        };
        if too_young {
            // Alive but younger than the rules' warm-up: nothing to judge yet. Left out of every set.
            rows.push(row);
            continue;
        }
        // A pool that died before the rules could decide was never bought by them: cash, 0%.
        let cash = (1.0, 0.0, 0.0);
        let (from_start, rule_rows, gate_in) = if alive_at_start {
            let h = engine::replay(&hold, s, start, costs);
            let h_t = (*h.eq.last().unwrap(), max_dd(&h.eq), h.costs_paid);
            let r: Vec<f64> = (start..s.len())
                .map(|t| if t == start { 0.0 } else {
                    let (a, b) = (s.mark(t - 1, costs.recovery), s.mark(t, costs.recovery));
                    if a > 0.0 { b / a - 1.0 } else { 0.0 }
                })
                .collect();
            let mut rr = Vec::new();
            let mut gi = Vec::new();
            for rule in &rules {
                let run = engine::replay(rule, s, start, costs);
                let t = (*run.eq.last().unwrap(), max_dd(&run.eq), run.costs_paid);
                row.rule_returns.push((rule.id.to_string(), t.0 - 1.0, t.1, run.fills));
                rr.push(t);
                gi.push((run.eq.clone(), PlaceboInput { r: r.clone(), state: run.state, weight: run.weight }));
            }
            let enough = s.len() - start >= min_eval;
            (h_t, rr, if enough { Some((h.eq, gi)) } else { None })
        } else {
            (cash, vec![cash; rules.len()], None)
        };
        evals.push(Eval { survivor: !s.dead, launch: launch_t, from_start, rules: rule_rows, gate: gate_in });
        rows.push(row);
    }

    let summarize = |set: &'static str, keep: &dyn Fn(&Eval) -> bool| -> SetSummary {
        let sel: Vec<&Eval> = evals.iter().filter(|e| keep(e)).collect();
        SetSummary {
            set,
            pools: sel.len(),
            hold_from_launch: stats(&sel.iter().map(|e| e.launch).collect::<Vec<_>>()),
            hold_from_rule_start: stats(&sel.iter().map(|e| e.from_start).collect::<Vec<_>>()),
            rules: rules
                .iter()
                .enumerate()
                .map(|(i, r)| (r.id.to_string(), stats(&sel.iter().map(|e| e.rules[i]).collect::<Vec<_>>())))
                .collect(),
        }
    };
    let sets = vec![summarize("survivors_only", &|e| e.survivor), summarize("all_pools", &|_| true)];

    let tests = cfg.prior_tests + 2 * rules.len();
    let mut gates = Vec::new();
    for (i, rule) in rules.iter().enumerate() {
        let run_gate = |survivors_only: bool, salt: u64| -> GateResult {
            let mut pairs = Vec::new();
            let mut plac = Vec::new();
            for e in evals.iter().filter(|e| !survivors_only || e.survivor) {
                if let Some((hold_eq, gi)) = &e.gate {
                    let (eq, p) = &gi[i];
                    pairs.push((eq.clone(), hold_eq.clone()));
                    plac.push(PlaceboInput { r: p.r.clone(), state: p.state.clone(), weight: p.weight.clone() });
                }
            }
            gate::evaluate(&pairs, plac, cfg.runs, costs.fee, tests, cfg.seed ^ salt ^ (i as u64) << 8)
        };
        gates.push(RuleGate {
            rule: rule.id.to_string(),
            label: rule.label.to_string(),
            all_pools: run_gate(false, 1),
            survivors_only: run_gate(true, 2),
        });
    }

    // How fast do pools die? Only pools old enough to tell are counted for each horizon.
    let dead_within = [1u32, 7, 30, 90, 180]
        .iter()
        .map(|&d| {
            let need = (d as f64 * bars_per_day) as usize;
            let mut eligible = 0;
            let mut dead = 0;
            for pd in data {
                let Some(s) = &pd.series else { continue };
                let dead_after = (cfg.dead_after_days * bars_per_day) as usize;
                if s.len() < need + dead_after {
                    continue;
                }
                eligible += 1;
                if s.dead && s.last_exit < need {
                    dead += 1;
                }
            }
            (d, if eligible > 0 { dead as f64 / eligible as f64 } else { f64::NAN }, eligible)
        })
        .collect();

    Report {
        title: "AgonTrade Graveyard Test",
        data_source: source,
        config: cfg.clone(),
        rule_start_days: start as f64 / bars_per_day,
        cohort_pools: data.len(),
        pools_with_data: evals.len(),
        dead_at_end: evals.iter().filter(|e| !e.survivor).count(),
        died_before_rules_could_trade: rows.iter().filter(|r| r.died_before_rules_could_trade).count(),
        too_young_to_judge: rows.iter().filter(|r| r.too_young_to_judge).count(),
        dead_within,
        sets,
        gate: gates,
        pools: rows,
    }
}

pub fn print(rep: &Report) {
    let pct = |x: f64| if x.is_finite() { format!("{:+.1}%", x * 100.0) } else { "n/a".into() };
    let p = |x: f64| if x.is_finite() { format!("{:.1}%", x * 100.0) } else { "n/a".into() };
    println!("\n{} — {}", rep.title, rep.data_source);
    println!("Cohort: {} pools, {} judged ({} younger than the rules' {:.1}-day warm-up are left out)",
        rep.cohort_pools, rep.pools_with_data, rep.too_young_to_judge, rep.rule_start_days);
    println!("  {} dead by the end (less than ${:.0} traded in the final {:.0} days), {} of them before the rules could trade",
        rep.dead_at_end, rep.config.dead_volume_usd, rep.config.dead_after_days, rep.died_before_rules_could_trade);
    for (d, share, n) in &rep.dead_within {
        if *n > 0 {
            println!("  dead within {d:>3} days of launch: {} (of {n} pools old enough to tell)", p(*share));
        }
    }
    println!("\nCosts: {:.2}% pool fee per fill + impact {:.2}×√(order/24h volume) on a ${:.0} account; positions stuck in a dead pool keep {:.0}% of the last price.",
        rep.config.costs.fee * 100.0, rep.config.costs.impact_k, rep.config.costs.capital_usd, rep.config.costs.recovery * 100.0);
    for s in &rep.sets {
        println!("\n== {} ({} pools) ==", s.set.replace('_', " "), s.pools);
        println!("  {:<44} {:>11} {:>9} {:>9} {:>10} {:>8}", "", "$1 in each", "median", "med. DD", "lost ≥90%", "costs");
        let line = |name: &str, st: &Stats| {
            println!("  {:<44} {:>11} {:>9} {:>9} {:>10} {:>8}", name, pct(st.portfolio_return), pct(st.median_return),
                p(st.median_max_dd), p(st.share_lost_90pct), p(st.mean_costs_paid));
        };
        line("Hold from launch", &s.hold_from_launch);
        line(&format!("Hold from day {:.0} (when the rules start)", rep.rule_start_days), &s.hold_from_rule_start);
        for (id, st) in &s.rules {
            line(id, st);
        }
    }
    println!("\n== Gate (all pools decide; survivors-only shown for contrast). Bonferroni count: {} ==",
        rep.gate.first().map_or(0, |g| g.all_pools.tests_counted));
    for g in &rep.gate {
        let row = |tag: &str, r: &GateResult| {
            println!("  {:<16} {:<14} G1 {:>6} {}  G2 {:>6} {}  G3 p={:.3} {}  → {}  ({} tokens)",
                g.rule, tag, p(r.g1), mark(r.pass_g1), p(r.g2), mark(r.pass_g2), r.p_adj, mark(r.pass_g3),
                if r.pass { "PASS" } else { "fail" }, r.tokens);
        };
        row("all pools", &g.all_pools);
        row("survivors only", &g.survivors_only);
    }
    println!("\nPassing means the rule cut drawdowns more reliably than random timing. It never means it beats holding.");
}

fn mark(b: bool) -> &'static str {
    if b { "✓" } else { "✗" }
}
