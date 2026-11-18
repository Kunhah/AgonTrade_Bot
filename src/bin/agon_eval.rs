//! Agon risk desk eval: runs the classifier and the decision desk against
//! `config/agon_eval.json` (real past incidents and look-alike non-events) and
//! reports accuracy, tokens and cost. Uses the same configuration as the desk
//! (`AGON_ANTHROPIC_API_KEY`, model and effort settings). No database.
//!
//!     cargo run --bin agon_eval              # both stages
//!     cargo run --bin agon_eval -- classifier
//!     cargo run --bin agon_eval -- desk
//!
//! Spends real money: roughly a few cents per full run on Haiku + Sonnet.

use std::sync::atomic::Ordering::Relaxed;

use agontrade::agon::classifier;
use agontrade::agon::desk::{self, DeskContext};
use agontrade::agon::event::{EventKind, Evidence, RiskEvent, Scope, SourceKind};
use agontrade::agon::llm::{self, LlmConfig, Role};
use agontrade::agon::store::{self, SoftItemRow, StoredEvent};
use chrono::{Duration, Utc};
use serde_json::Value;
use uuid::Uuid;

fn parse_scope(s: &str) -> Scope {
    let parts: Vec<&str> = s.split(':').collect();
    match parts.as_slice() {
        ["exchange", e] => Scope::Exchange { exchange: e.to_string() },
        ["asset", a] => Scope::Asset { asset: a.to_uppercase() },
        ["exchange_asset", e, a] => Scope::ExchangeAsset { exchange: e.to_string(), asset: a.to_uppercase() },
        _ => Scope::Market,
    }
}

fn source(s: &str) -> SourceKind {
    serde_json::from_value(Value::String(s.into())).unwrap_or(SourceKind::Social)
}

async fn run_classifier(cfg: &LlmConfig, cases: &[Value]) -> (usize, usize) {
    let now = Utc::now();
    let items: Vec<SoftItemRow> = cases
        .iter()
        .enumerate()
        .map(|(i, c)| SoftItemRow {
            dedupe_key: format!("eval:{i}"),
            source: source(c["source"].as_str().unwrap_or("news_wire")),
            origin: "eval".into(),
            url: None,
            text: c["text"].as_str().unwrap_or("").into(),
            hint_exchange: c["hint_exchange"].as_str().map(str::to_owned),
            published_at: Some(now - Duration::minutes(30)),
            observed_at: now,
        })
        .collect();
    let mut pass = 0;
    for (chunk_i, chunk) in items.chunks(classifier::BATCH).enumerate() {
        let verdicts = match classifier::classify(None, cfg, chunk, &[]).await {
            Ok(v) => v,
            Err(e) => {
                println!("  batch {chunk_i} failed: {e}");
                vec![None; chunk.len()]
            }
        };
        for (j, verdict) in verdicts.into_iter().enumerate() {
            let case = &cases[chunk_i * classifier::BATCH + j];
            let want_rel = case["relevant"].as_bool().unwrap_or(false);
            let (ok, got) = match (&verdict, want_rel) {
                (Some(None), false) => (true, "not relevant".to_string()),
                (Some(Some(c)), true) => {
                    let kind_ok = store::kind_str(c.kind) == case["kind"].as_str().unwrap_or("");
                    let scope_ok = case["scope"]
                        .as_array()
                        .map(|a| a.iter().any(|s| s.as_str() == Some(store::scope_key(&c.scope).as_str())))
                        .unwrap_or(false);
                    (kind_ok && scope_ok, format!("{} / {}", store::kind_str(c.kind), store::scope_key(&c.scope)))
                }
                (Some(Some(c)), false) => (false, format!("RELEVANT {} / {}", store::kind_str(c.kind), store::scope_key(&c.scope))),
                (Some(None), true) => (false, "not relevant".into()),
                (None, _) => (false, "unreadable".into()),
            };
            if ok {
                pass += 1;
            }
            println!("  {} {:<70} → {got}", if ok { "✓" } else { "✗" }, case["text"].as_str().unwrap_or("").chars().take(70).collect::<String>());
        }
    }
    (pass, cases.len())
}

async fn run_desk(cfg: &LlmConfig, cases: &[Value]) -> (usize, usize) {
    let now = Utc::now();
    let mut pass = 0;
    for c in cases {
        let evidence: Vec<Evidence> = c["evidence"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|e| Evidence {
                source: source(e["source"].as_str().unwrap_or("social")),
                origin: e["origin"].as_str().unwrap_or("").into(),
                url: None,
                published_at: None,
                observed_at: now - Duration::minutes(e["minutes_ago"].as_i64().unwrap_or(10)),
                summary: e["summary"].as_str().unwrap_or("").into(),
            })
            .collect();
        let kind: EventKind = serde_json::from_value(c["kind"].clone()).unwrap_or(EventKind::Other);
        let stored = StoredEvent {
            event: RiskEvent { id: Uuid::new_v4(), kind, scope: parse_scope(c["scope"].as_str().unwrap_or("")), evidence },
            title: c["name"].as_str().unwrap_or("").into(),
            first_observed_at: now - Duration::minutes(60),
            resolved_at: None,
        };
        let ctx = DeskContext { exposed_bots: Some(12), market: c["market"].as_str().map(str::to_owned), track_record: vec![] };
        let (lo, hi) = (c["expect_min"].as_i64().unwrap_or(1), c["expect_max"].as_i64().unwrap_or(5));
        let name = c["name"].as_str().unwrap_or("");
        match desk::model_proposal(None, cfg, &stored, &ctx, now).await {
            Ok(p) => {
                let level = p.level as i64;
                let ok = (lo..=hi).contains(&level);
                if ok {
                    pass += 1;
                }
                println!("  {} {name}: level {level} (want {lo}–{hi})", if ok { "✓" } else { "✗" });
                println!("      why: {}", p.rationale.chars().take(240).collect::<String>());
                if let Some(sk) = p.skeptic_case {
                    println!("      skeptic: {}", sk.chars().take(200).collect::<String>());
                }
            }
            Err(e) => println!("  ✗ {name}: {e}"),
        }
    }
    (pass, cases.len())
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let Some(cfg) = LlmConfig::from_env() else {
        eprintln!("No model configured: set AGON_ANTHROPIC_API_KEY (or AGON_LLM_API_KEY with AGON_LLM_FAST_MODEL and AGON_LLM_STRONG_MODEL).");
        std::process::exit(2);
    };
    let which = std::env::args().nth(1).unwrap_or_default();
    let path = std::env::var("AGON_EVAL_FILE").unwrap_or_else(|_| "config/agon_eval.json".into());
    let data: Value = serde_json::from_str(&std::fs::read_to_string(&path)?)?;
    println!("Models: fast {} ({}), strong {} ({})\n", cfg.fast_model, cfg.fast_effort, cfg.strong_model, cfg.strong_effort);

    if which.is_empty() || which == "classifier" {
        println!("Classifier");
        let (p, n) = run_classifier(&cfg, data["classifier"].as_array().map(Vec::as_slice).unwrap_or(&[])).await;
        println!("  → {p}/{n} correct\n");
    }
    if which.is_empty() || which == "desk" {
        println!("Decision desk");
        let (p, n) = run_desk(&cfg, data["desk"].as_array().map(Vec::as_slice).unwrap_or(&[])).await;
        println!("  → {p}/{n} within the expected range\n");
    }

    let t: Vec<i64> = llm::TOKENS.iter().map(|a| a.load(Relaxed)).collect();
    let (fi, fo) = cfg.price(Role::Fast);
    let (si, so) = cfg.price(Role::Strong);
    let fast_cost = (t[0] as f64 * fi + t[1] as f64 * fo) / 1e6;
    let strong_cost = (t[2] as f64 * si + t[3] as f64 * so) / 1e6;
    println!("Tokens: fast {} in / {} out (${fast_cost:.4}); strong {} in / {} out (${strong_cost:.4})", t[0], t[1], t[2], t[3]);
    let n_items = data["classifier"].as_array().map(|a| a.len()).unwrap_or(0).max(1) as f64;
    let n_events = data["desk"].as_array().map(|a| a.len()).unwrap_or(0).max(1) as f64;
    println!(
        "Per unit: ${:.5} per classified item, ${:.4} per desk decision",
        fast_cost / n_items,
        strong_cost / n_events
    );
    Ok(())
}
