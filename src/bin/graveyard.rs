//! Graveyard Test CLI: survivorship-free strategy gate for Solana tokens (Coingecko onchain data).
//!
//!   cargo run --release --bin graveyard -- check
//!   cargo run --release --bin graveyard -- cohort --age-days-min 365 --age-days-max 372 --max-pools 500
//!   cargo run --release --bin graveyard -- study
//!   cargo run --release --bin graveyard -- token <MINT>
//!   cargo run --release --bin graveyard -- wallet <ADDRESS>
//!
//! Keys come from the environment or AgonTrade_Bot/.env: COINGECKO_PRO_API_KEY (Analyst plan
//! and above) or COINGECKO_DEMO_API_KEY. See docs/GRAVEYARD_TEST.md.

use agontrade::graveyard::{self, coingecko, study, wallet};
use anyhow::{anyhow, bail, Result};
use std::collections::HashMap;
use std::path::PathBuf;

const HELP: &str = "\
graveyard <command> [options]

Commands:
  check [POOL]      What this API key can see: megafilter access, history depth
  cohort            Every Solana pool created in an age window, dead or alive (Analyst plan)
                      --age-days-min 365 --age-days-max 372 --max-pools 500 --out <file>
  study             Run the test on a cohort and write the report
                      --pools <cohort.json or address list> --out <file>
  token MINT        Test one token
  wallet ADDRESS    Test every token in a Solana wallet
  serve             Serve the /api/graveyard routes locally (--port 8092)

Options (all commands):
  --timeframe hour|day    bar size (default hour, matching the live presets)
  --end UNIX              end of the window (default now)
  --fee 0.0025            pool fee per fill
  --impact-k 0.1          impact = k * sqrt(order / 24h volume)
  --capital 1000          account size in USD
  --recovery 0            share of the last price recovered from a dead pool
  --dead-after-days 7     a pool is dead if, over the final N days...
  --dead-volume-usd 1000  ...less than this traded
  --min-eval-days 30      history after warm-up needed to enter the gate
  --runs 1000             random-timing paths for G3
  --prior-tests 0         gate tests run elsewhere, added to the Bonferroni count
  --seed 7
  --refresh               ignore the response cache
";

fn parse(args: &[String]) -> Result<(Vec<String>, HashMap<String, String>)> {
    let mut pos = Vec::new();
    let mut opts = HashMap::new();
    let mut i = 0;
    while i < args.len() {
        let a = &args[i];
        if let Some(name) = a.strip_prefix("--") {
            if name == "refresh" || name == "help" {
                opts.insert(name.to_string(), "true".to_string());
            } else {
                let v = args.get(i + 1).ok_or_else(|| anyhow!("--{name} needs a value"))?;
                opts.insert(name.to_string(), v.clone());
                i += 1;
            }
        } else {
            pos.push(a.clone());
        }
        i += 1;
    }
    Ok((pos, opts))
}

fn num<T: std::str::FromStr>(opts: &HashMap<String, String>, name: &str, default: T) -> Result<T> {
    match opts.get(name) {
        Some(v) => v.parse().map_err(|_| anyhow!("--{name}: not a number: {v}")),
        None => Ok(default),
    }
}

fn config(opts: &HashMap<String, String>) -> Result<study::Config> {
    let mut c = graveyard::default_config();
    if let Some(tf) = opts.get("timeframe") {
        if tf != "hour" && tf != "day" {
            bail!("--timeframe must be hour or day");
        }
        c.timeframe = tf.clone();
    }
    c.end_ts = num(opts, "end", c.end_ts)?;
    c.costs.fee = num(opts, "fee", c.costs.fee)?;
    c.costs.impact_k = num(opts, "impact-k", c.costs.impact_k)?;
    c.costs.capital_usd = num(opts, "capital", c.costs.capital_usd)?;
    c.costs.recovery = num(opts, "recovery", c.costs.recovery)?;
    c.dead_after_days = num(opts, "dead-after-days", c.dead_after_days)?;
    c.dead_volume_usd = num(opts, "dead-volume-usd", c.dead_volume_usd)?;
    c.min_eval_days = num(opts, "min-eval-days", c.min_eval_days)?;
    c.runs = num(opts, "runs", c.runs)?;
    c.prior_tests = num(opts, "prior-tests", c.prior_tests)?;
    c.seed = num(opts, "seed", c.seed)?;
    Ok(c)
}

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (pos, opts) = parse(&args)?;
    let Some(cmd) = pos.first().map(String::as_str) else {
        print!("{HELP}");
        return Ok(());
    };
    if opts.contains_key("help") {
        print!("{HELP}");
        return Ok(());
    }
    let mut client = coingecko::Client::from_env(graveyard::cache_dir())?;
    client.refresh = opts.contains_key("refresh");
    let cfg = config(&opts)?;

    match cmd {
        "check" => {
            let pool = pos.get(1).map(String::as_str).unwrap_or("58oQChx4yWmvKdwLLZzBi4ChoCc2fqCUWBkwMihLYQo2");
            println!("Access: {}", graveyard::source_label(&client));
            match client.cohort(24 * 365, 24 * 366, 20).await {
                Ok(p) => println!("Megafilter: OK, {} pools created ~1 year ago on page 1", p.len()),
                Err(e) => println!("Megafilter: not available ({e})"),
            }
            let candles = client.ohlcv(pool, "day", None).await?;
            match (candles.first(), candles.last()) {
                (Some(a), Some(b)) => println!(
                    "Pool {pool}: {} daily candles, {} days back",
                    candles.len(),
                    ((b[0] - a[0]) / 86_400.0).round()
                ),
                _ => println!("Pool {pool}: no candles"),
            }
        }
        "cohort" => {
            let lo: u32 = num(&opts, "age-days-min", 365)?;
            let hi: u32 = num(&opts, "age-days-max", 372)?;
            let max: usize = num(&opts, "max-pools", 500)?;
            let out = PathBuf::from(opts.get("out").map(String::as_str).unwrap_or(graveyard::DEFAULT_COHORT));
            let pools = client.cohort(lo * 24, hi * 24, max).await?;
            graveyard::write_json(&out, &pools)?;
            println!("{} pools created {lo}–{hi} days ago → {}", pools.len(), out.display());
        }
        "study" => {
            let pools = PathBuf::from(opts.get("pools").map(String::as_str).unwrap_or(graveyard::DEFAULT_COHORT));
            let out = opts.get("out").map(PathBuf::from).unwrap_or_else(graveyard::report_path);
            let metas = graveyard::read_pools(&client, &pools).await?;
            let data = study::load(&client, metas, &cfg).await?;
            let rep = study::analyze(&data, &cfg, graveyard::source_label(&client));
            graveyard::write_json(&out, &rep)?;
            study::print(&rep);
            println!("\nReport written to {}", out.display());
        }
        "token" => {
            let mint = pos.get(1).ok_or_else(|| anyhow!("usage: graveyard token <MINT>"))?;
            if !wallet::is_pubkey(mint) {
                bail!("not a Solana address: {mint}");
            }
            let t = wallet::check_token(&client, mint, 0.0, &cfg).await?;
            println!("{} ({}) — {}: {}", t.symbol, t.pool_name.as_deref().unwrap_or("no pool"), t.verdict, t.summary);
            for r in &t.rules {
                println!(
                    "  {:<16} return {:+.1}% vs hold {:+.1}%   worst drop {:.1}% vs {:.1}%   periods cut {:.0}%   p={:.3}   {}",
                    r.rule, r.return_rule * 100.0, r.return_hold * 100.0, r.max_dd_rule * 100.0, r.max_dd_hold * 100.0,
                    r.folds_cut * 100.0, r.p_adj, if r.pass { "PASS" } else { "fail" }
                );
            }
        }
        "wallet" => {
            let owner = pos.get(1).ok_or_else(|| anyhow!("usage: graveyard wallet <ADDRESS>"))?;
            let rep = wallet::check_wallet(&client, &graveyard::rpc_url(), owner, &cfg).await?;
            for t in &rep.tokens {
                println!("{:<10} {:<20} {}", t.symbol, t.verdict, t.summary);
            }
            println!("\n{}", rep.note);
        }
        "serve" => {
            // The three read-only /api/graveyard routes on their own, for a
            // local demo without the rest of the bot's services.
            let port: u16 = num(&opts, "port", 8092)?;
            let app = axum::Router::new()
                .route("/api/graveyard/report", axum::routing::get(agontrade::api::graveyard::get_report))
                .route("/api/graveyard/token/{mint}", axum::routing::get(agontrade::api::graveyard::get_token))
                .route("/api/graveyard/wallet/{owner}", axum::routing::get(agontrade::api::graveyard::get_wallet))
                .route("/api/graveyard/study", axum::routing::post(agontrade::api::graveyard::run_study));
            let listener = tokio::net::TcpListener::bind(("127.0.0.1", port)).await?;
            println!("Graveyard API on http://127.0.0.1:{port}");
            axum::serve(listener, app).await?;
        }
        other => bail!("unknown command: {other}\n\n{HELP}"),
    }
    Ok(())
}
