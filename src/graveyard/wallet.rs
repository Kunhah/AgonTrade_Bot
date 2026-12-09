//! "Test my wallet": read a wallet's SPL tokens from Solana, find each token's top pool on
//! Coingecko, and run the rules on that token alone.
//!
//! A single token can't pass the cohort gate (G1 needs many tokens), so the per-token check
//! uses G2 (drawdown cut in >= 75% of 5 time folds) and G3 (random-timing placebo,
//! Bonferroni-adjusted for the rules tested). It's a weaker check and is labelled as such.

use super::coingecko::Client;
use super::engine::{self, max_dd, Rule, Series};
use super::gate::{self, PlaceboInput};
use super::study::Config;
use anyhow::{bail, Context, Result};
use serde::Serialize;
use serde_json::{json, Value};

const TOKEN_PROGRAM: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const TOKEN_2022_PROGRAM: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const WSOL: &str = "So11111111111111111111111111111111111111112";
const STABLES: [&str; 2] = [
    "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v", // USDC
    "Es9vMFrzaCERmJfrF4H2FYD4KCoNkY5ZQ5QvgXuECx9r", // USDT
];
const MAX_TOKENS: usize = 12;

pub fn is_pubkey(s: &str) -> bool {
    (32..=44).contains(&s.len())
        && s.chars().all(|c| c.is_ascii_alphanumeric() && !matches!(c, '0' | 'O' | 'I' | 'l'))
}

#[derive(Debug, Serialize)]
pub struct RuleCheck {
    pub rule: String,
    pub label: String,
    pub return_rule: f64,
    pub return_hold: f64,
    pub max_dd_rule: f64,
    pub max_dd_hold: f64,
    pub folds_cut: f64,
    pub p_adj: f64,
    pub pass: bool,
}

#[derive(Debug, Serialize)]
pub struct TokenVerdict {
    pub mint: String,
    pub symbol: String,
    pub amount: f64,
    pub pool: Option<String>,
    pub pool_name: Option<String>,
    pub history_days: f64,
    /// "pass", "fail", "not_enough_history", "no_pool", "stablecoin", "dead"
    pub verdict: String,
    pub summary: String,
    pub rules: Vec<RuleCheck>,
}

#[derive(Debug, Serialize)]
pub struct WalletReport {
    pub owner: String,
    pub tokens: Vec<TokenVerdict>,
    pub note: &'static str,
}

async fn rpc(http: &reqwest::Client, url: &str, method: &str, params: Value) -> Result<Value> {
    let v: Value = http
        .post(url)
        .json(&json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params}))
        .send()
        .await
        .with_context(|| format!("Solana RPC {method}"))?
        .json()
        .await?;
    if let Some(e) = v.get("error") {
        bail!("Solana RPC {method} error: {e}");
    }
    Ok(v["result"].clone())
}

/// (mint, ui amount) for every non-zero token account, plus native SOL as wSOL.
pub async fn holdings(rpc_url: &str, owner: &str) -> Result<Vec<(String, f64)>> {
    if !is_pubkey(owner) {
        bail!("not a Solana address: {owner}");
    }
    let http = reqwest::Client::new();
    let mut out: Vec<(String, f64)> = Vec::new();
    let lamports = rpc(&http, rpc_url, "getBalance", json!([owner])).await?["value"].as_f64().unwrap_or(0.0);
    if lamports > 1e7 {
        out.push((WSOL.to_string(), lamports / 1e9));
    }
    for program in [TOKEN_PROGRAM, TOKEN_2022_PROGRAM] {
        let res = rpc(&http, rpc_url, "getTokenAccountsByOwner",
            json!([owner, {"programId": program}, {"encoding": "jsonParsed"}])).await?;
        for acc in res["value"].as_array().cloned().unwrap_or_default() {
            let info = &acc["account"]["data"]["parsed"]["info"];
            let (Some(mint), Some(amt)) = (info["mint"].as_str(), info["tokenAmount"]["uiAmount"].as_f64()) else { continue };
            if amt > 0.0 && is_pubkey(mint) {
                match out.iter_mut().find(|(m, _)| m == mint) {
                    Some(e) => e.1 += amt,
                    None => out.push((mint.to_string(), amt)),
                }
            }
        }
    }
    Ok(out)
}

pub async fn check_wallet(client: &Client, rpc_url: &str, owner: &str, cfg: &Config) -> Result<WalletReport> {
    let held = holdings(rpc_url, owner).await?;
    let mut tokens = Vec::new();
    for (mint, amount) in held.into_iter().take(MAX_TOKENS) {
        tokens.push(check_token(client, &mint, amount, cfg).await?);
    }
    Ok(WalletReport {
        owner: owner.to_string(),
        tokens,
        note: "Per-token check: drawdown cut in at least 75% of 5 time folds, and better than random timing \
               (Bonferroni-adjusted p < 0.10). Weaker than the cohort gate. A pass means a drawdown tool, not higher returns.",
    })
}

pub async fn check_token(client: &Client, mint: &str, amount: f64, cfg: &Config) -> Result<TokenVerdict> {
    let mut v = TokenVerdict {
        mint: mint.to_string(),
        symbol: if mint == WSOL { "SOL".into() } else { mint[..6].to_string() },
        amount,
        pool: None,
        pool_name: None,
        history_days: 0.0,
        verdict: String::new(),
        summary: String::new(),
        rules: vec![],
    };
    if STABLES.contains(&mint) {
        v.symbol = if mint == STABLES[0] { "USDC".into() } else { "USDT".into() };
        v.verdict = "stablecoin".into();
        v.summary = "Stablecoin: nothing to time.".into();
        return Ok(v);
    }
    let Some(pool) = client.top_pool_for_token(mint).await? else {
        v.verdict = "no_pool".into();
        v.summary = "Coingecko has no pool for this token.".into();
        return Ok(v);
    };
    v.symbol = if mint == WSOL { "SOL".into() } else { pool.name.split(" / ").next().unwrap_or(&v.symbol).to_string() };
    v.pool = Some(pool.address.clone());
    v.pool_name = Some(pool.name.clone());
    let candles = client.ohlcv(&pool.address, &cfg.timeframe, Some(cfg.end_ts)).await?;
    let Some(s) = Series::build(&candles, cfg.step(), cfg.end_ts, (cfg.dead_after_days * 86_400.0) as i64, cfg.dead_volume_usd) else {
        v.verdict = "not_enough_history".into();
        v.summary = "No price history yet.".into();
        return Ok(v);
    };
    let bars_per_day = 86_400.0 / cfg.step() as f64;
    v.history_days = s.len() as f64 / bars_per_day;
    if s.dead {
        v.verdict = "dead".into();
        v.summary = format!("Its top pool is dead: less than ${:.0} traded in the last {:.0} days, so a position this size couldn't be sold.",
            cfg.dead_volume_usd, cfg.dead_after_days);
        return Ok(v);
    }
    let rules = engine::rules();
    let start = cfg.start_bar(&rules);
    let min_bars = start + (cfg.min_eval_days * bars_per_day) as usize;
    if s.len() < min_bars {
        v.verdict = "not_enough_history".into();
        v.summary = format!(
            "Only {:.0} days of history; the rules need {:.0} days before they can be judged.",
            v.history_days, min_bars as f64 / bars_per_day
        );
        return Ok(v);
    }
    let costs = &cfg.costs;
    let hold = engine::replay(&Rule::hold(), &s, start, costs);
    let r: Vec<f64> = (start..s.len())
        .map(|t| if t == start { 0.0 } else {
            let (a, b) = (s.mark(t - 1, costs.recovery), s.mark(t, costs.recovery));
            if a > 0.0 { b / a - 1.0 } else { 0.0 }
        })
        .collect();
    for (i, rule) in rules.iter().enumerate() {
        let run = engine::replay(rule, &s, start, costs);
        let g = gate::evaluate(
            &[(run.eq.clone(), hold.eq.clone())],
            vec![PlaceboInput { r: r.clone(), state: run.state.clone(), weight: run.weight.clone() }],
            cfg.runs,
            costs.fee,
            rules.len(),
            cfg.seed ^ i as u64,
        );
        let (dd_r, dd_h) = (max_dd(&run.eq), max_dd(&hold.eq));
        v.rules.push(RuleCheck {
            rule: rule.id.into(),
            label: rule.label.into(),
            return_rule: run.eq.last().unwrap() - 1.0,
            return_hold: hold.eq.last().unwrap() - 1.0,
            max_dd_rule: dd_r,
            max_dd_hold: dd_h,
            folds_cut: g.g2,
            p_adj: g.p_adj,
            pass: dd_r < dd_h && g.pass_g2 && g.pass_g3,
        });
    }
    let best = v.rules.iter().filter(|c| c.pass).min_by(|a, b| a.max_dd_rule.partial_cmp(&b.max_dd_rule).unwrap());
    match best {
        Some(c) => {
            v.verdict = "pass".into();
            v.summary = format!("{} passes: worst drop {:.0}% instead of {:.0}% holding, over {:.0} days.",
                c.label, c.max_dd_rule * 100.0, c.max_dd_hold * 100.0, v.history_days);
        }
        None => {
            v.verdict = "fail".into();
            let why: Vec<String> = v.rules.iter().map(|c| {
                if c.max_dd_rule >= c.max_dd_hold { format!("{}: no smaller worst drop", c.rule) }
                else if c.folds_cut < gate::G2_MIN { format!("{}: helped in only {:.0}% of periods", c.rule, c.folds_cut * 100.0) }
                else { format!("{}: no better than random timing (p={:.2})", c.rule, c.p_adj) }
            }).collect();
            v.summary = format!("No rule passes. {}.", why.join("; "));
        }
    }
    Ok(v)
}
