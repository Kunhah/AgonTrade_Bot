//! End-to-end tests of Agon against a real Postgres. Skipped unless
//! `AGON_TEST_DATABASE_URL` points at a throwaway database:
//!
//!     AGON_TEST_DATABASE_URL=postgres://agon@localhost:55432/agontest \
//!       cargo test --lib agon::integration_tests -- --ignored --test-threads=1
//!
//! Every test wipes the Agon tables first.

use chrono::{Duration, Utc};
use rust_decimal_macros::dec;
use sqlx::{PgPool, Row};
use uuid::Uuid;

use super::collectors::withdrawals::{observations_for, StatusVenue};
use super::collectors::Observation;
use super::event::{EventKind, Evidence, Scope, SourceKind};
use super::policy::{AgonRiskPrefs, Level};
use super::settlement::{Settlement, Verdict};
use super::{desk, notify, pipeline, scorecard, store, strategist};
use crate::risk::agon_overlay;

async fn db() -> Option<PgPool> {
    let url = std::env::var("AGON_TEST_DATABASE_URL").ok()?;
    // The overlay and notify use the process-wide pool from this variable.
    unsafe { std::env::set_var("POSTGRES_DATABASE_URL", &url) };
    let pool = PgPool::connect(&url).await.expect("connect to test database");
    store::ensure_schema(&pool).await.expect("schema");
    for t in [
        "agon_reductions", "agon_settlements", "agon_proposals", "agon_evidence", "agon_events", "agon_soft_items",
        "agon_user_prefs", "agon_user_alerts", "agon_alerts_sent", "agon_user_rulings", "agon_x_accounts",
        "agon_x_usage", "agon_llm_usage", "agon_strategy_prefs", "agon_strategy_reviews", "agon_strategy_calls",
        "agon_trader_prefs", "agon_entry_checks", "agon_trader_bots", "agon_trader_decisions",
        "agon_bot_ai_costs", "agon_value_reports", "agon_mode_status",
    ] {
        sqlx::query(&format!("TRUNCATE {t} CASCADE")).execute(&pool).await.expect("truncate");
    }
    Some(pool)
}

macro_rules! need_db {
    () => {
        match db().await {
            Some(p) => p,
            None => {
                eprintln!("AGON_TEST_DATABASE_URL not set; skipping");
                return;
            }
        }
    };
}

#[tokio::test]
#[ignore]
async fn schema_is_idempotent() {
    let pool = need_db!();
    store::ensure_schema(&pool).await.expect("second run must not fail");
    store::ensure_schema(&pool).await.expect("third run must not fail");
}

/// One incident, start to finish: halt seen → event → rules proposal →
/// per-user rulings → published table the arbitrage service reads → cleared.
#[tokio::test]
#[ignore]
async fn withdrawal_halt_end_to_end() {
    let pool = need_db!();
    let now = Utc::now();

    // 1. The collector saw USDT and BTC halt on KuCoin.
    let halted = ["USDT".to_string(), "BTC".to_string()].into_iter().collect();
    let obs = observations_for(StatusVenue::Kucoin, &halted, &Default::default(), now);
    assert_eq!(obs.len(), 3, "USDT plus another coin halting reads as venue-wide too");
    pipeline::apply_observations(&pool, &obs).await.unwrap();
    // Same pass repeated: deduplicated.
    pipeline::apply_observations(&pool, &obs).await.unwrap();
    let n: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agon_evidence").fetch_one(&pool).await.unwrap().get("n");
    assert_eq!(n, 3, "repeat observations in the same 5-minute bucket are not stored twice");

    // 2. The desk proposes by rules, no model.
    let dirty = store::take_dirty_events(&pool, 20).await.unwrap();
    assert_eq!(dirty.len(), 3);
    let mut levels = Vec::new();
    for id in &dirty {
        let p = desk::propose(&pool, None, *id, None, now).await.unwrap().expect("rules proposal");
        assert_eq!(p.evidence_level, Level::Flatten, "one hard source supports any level");
        assert_eq!(p.proposer, "rules");
        levels.push(p.level);
    }
    levels.sort();
    assert_eq!(levels, vec![Level::BlockEntries, Level::BlockEntries, Level::ReducePositions]);
    assert!(store::take_dirty_events(&pool, 20).await.unwrap().is_empty(), "dirty flag cleared");

    // Proposing again at the same level extends instead of duplicating.
    desk::propose(&pool, None, dirty[0], None, now + Duration::minutes(5)).await.unwrap();
    let rows: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agon_proposals").fetch_one(&pool).await.unwrap().get("n");
    assert_eq!(rows, 3);

    let active = store::active_proposals(&pool, now).await.unwrap();
    assert_eq!(active.len(), 3);
    assert!(active.iter().all(|p| p.settle_symbol.is_some()), "USDT on a venue is scored on the venue token now");

    // 3. What users get. Default user: shadow, nothing applied.
    let set = agon_overlay::active_set().await.unwrap();
    assert_eq!(set.len(), 3);
    let shadow = agon_overlay::verdict_for(&set, &AgonRiskPrefs::default(), "kucoin_spot", "ETHUSDT", now);
    assert_eq!(shadow, agon_overlay::AgonVerdict::Pass);
    let live = AgonRiskPrefs { shadow_only: false, ..Default::default() };
    assert!(matches!(
        agon_overlay::verdict_for(&set, &live, "kucoin_spot", "ETHUSDT", now),
        agon_overlay::AgonVerdict::Block { .. }
    ), "USDT scope holds every USDT-quoted pair on KuCoin");
    assert_eq!(agon_overlay::verdict_for(&set, &live, "binance_spot", "ETHUSDT", now), agon_overlay::AgonVerdict::Pass);

    // 4. Published rulings: only live users get rows (what the arbitrage service reads).
    let live_user = Uuid::new_v4();
    let shadow_user = Uuid::new_v4();
    store::save_prefs(&pool, live_user, &live).await.unwrap();
    store::save_prefs(&pool, shadow_user, &AgonRiskPrefs::default()).await.unwrap();
    notify::publish_user_rulings(&pool, now).await.unwrap();
    let rows = sqlx::query(
        "SELECT exchange, asset, level, title FROM public.agon_user_rulings WHERE user_id::text = $1 AND expires_at > NOW()",
    )
    .bind(live_user.to_string())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 3, "the arbitrage query returns every ruling for the live user");
    assert!(rows.iter().all(|r| r.get::<Option<String>, _>("exchange").as_deref() == Some("kucoin")));
    assert!(rows.iter().all(|r| r.get::<i16, _>("level") == 3), "the default ceiling (3) caps the venue-wide level 4");
    let shadow_rows: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agon_user_rulings WHERE user_id = $1")
        .bind(shadow_user)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get("n");
    assert_eq!(shadow_rows, 0, "shadow users never get rows another service could act on");

    // 5. Withdrawals resume: events resolve and stop applying.
    let resumed = ["USDT".to_string(), "BTC".to_string()].into_iter().collect();
    let cleared = observations_for(StatusVenue::Kucoin, &Default::default(), &resumed, now + Duration::minutes(10));
    pipeline::apply_observations(&pool, &cleared).await.unwrap();
    assert!(store::active_proposals(&pool, now + Duration::minutes(10)).await.unwrap().is_empty());
}

#[tokio::test]
#[ignore]
async fn venue_wide_halt_proposes_level_4() {
    let pool = need_db!();
    let now = Utc::now();
    let halted = ["USDT", "BTC", "ETH"].iter().map(|s| s.to_string()).collect();
    pipeline::apply_observations(&pool, &observations_for(StatusVenue::Gate, &halted, &Default::default(), now)).await.unwrap();
    let mut levels = Vec::new();
    for id in store::take_dirty_events(&pool, 20).await.unwrap() {
        levels.push(desk::propose(&pool, None, id, None, now).await.unwrap().unwrap().level);
    }
    levels.sort();
    assert_eq!(levels, vec![Level::BlockEntries, Level::BlockEntries, Level::BlockEntries, Level::ReducePositions]);
    let venue = store::active_proposals(&pool, now).await.unwrap().into_iter().find(|p| p.level == Level::ReducePositions).unwrap();
    assert_eq!(venue.settle_symbol.as_deref(), Some("GTUSDT"), "venue-wide events are scored on the venue token");
}

#[tokio::test]
#[ignore]
async fn soft_items_queue_and_event_attachment() {
    let pool = need_db!();
    let now = Utc::now();
    let item = store::SoftItemRow {
        dedupe_key: "rss:https://x/1".into(),
        source: SourceKind::NewsWire,
        origin: "coindesk.com".into(),
        url: Some("https://x/1".into()),
        text: "Exchange halts withdrawals".into(),
        hint_exchange: None,
        published_at: Some(now),
        observed_at: now,
    };
    assert!(store::enqueue_soft_item(&pool, &item).await.unwrap());
    assert!(!store::enqueue_soft_item(&pool, &item).await.unwrap(), "duplicate items are not queued twice");
    assert_eq!(store::pending_soft_items(&pool, 10).await.unwrap().len(), 1);

    // A first report opens an event; a second report attaches to it by id.
    let ev = |origin: &str| Evidence {
        source: SourceKind::NewsWire,
        origin: origin.into(),
        url: None,
        published_at: Some(now),
        observed_at: now,
        summary: "withdrawals halted".into(),
    };
    let scope = Scope::Exchange { exchange: "mexc".into() };
    let (id, new) = store::record_evidence(&pool, EventKind::WithdrawalsHalted, &scope, "MEXC halts withdrawals", &ev("coindesk.com"), "k1").await.unwrap();
    assert!(new);
    let menu = store::open_events(&pool, now - Duration::hours(24), 40).await.unwrap();
    assert_eq!(menu.len(), 1);
    assert!(store::record_evidence_to_event(&pool, menu[0].id, &ev("theblock.co"), "k2").await.unwrap());
    let e = store::load_event(&pool, id).await.unwrap().unwrap();
    assert_eq!(e.event.soft_origins(now), 2);

    store::mark_classified(&pool, "rss:https://x/1", "relevant:withdrawals_halted").await.unwrap();
    assert!(store::pending_soft_items(&pool, 10).await.unwrap().is_empty());

    // Without a model, soft-only events get no proposal (nothing hard to rule on).
    store::take_dirty_events(&pool, 10).await.unwrap();
    assert!(desk::propose(&pool, None, id, None, now).await.unwrap().is_none());
}

#[tokio::test]
#[ignore]
async fn settlement_scorecard_and_track_record() {
    let pool = need_db!();
    let now = Utc::now();
    let halted = ["USDT", "BTC", "ETH"].iter().map(|s| s.to_string()).collect();
    pipeline::apply_observations(&pool, &observations_for(StatusVenue::Gate, &halted, &Default::default(), now - Duration::days(2))).await.unwrap();
    for id in store::take_dirty_events(&pool, 20).await.unwrap() {
        desk::propose(&pool, None, id, None, now - Duration::days(2)).await.unwrap();
    }
    let due = store::proposals_due_for_settlement(&pool, Duration::hours(24), now, 25).await.unwrap();
    assert_eq!(due.len(), 4, "every proposal older than 24h is due, USDT included (venue token)");
    let s = Settlement {
        horizon: Duration::hours(24),
        entry_price: dec!(10),
        exit_price: dec!(8),
        price_return: dec!(-0.2),
        worst_adverse: dec!(-0.25),
        effect: dec!(0.199),
        verdict: Verdict::Helped,
    };
    for p in &due {
        store::insert_settlement(&pool, p.id, &s).await.unwrap();
    }
    assert!(store::proposals_due_for_settlement(&pool, Duration::hours(24), now, 25).await.unwrap().is_empty());
    let rows = store::settled_rows(&pool).await.unwrap();
    assert_eq!(rows.len(), 4);
    let card = scorecard::build_with(&rows, true, 1, 0.6);
    assert_eq!(card.position_calls[1].settled, 1, "only the venue-wide level-4 call counts toward unlocking");
    assert!(card.position_calls_by_basis.iter().any(|(b, _)| b == "venue_token"));
    let track = store::track_record(&pool, EventKind::WithdrawalsHalted, 5).await.unwrap();
    assert_eq!(track.len(), 4);
}

#[tokio::test]
#[ignore]
async fn usage_budget_x_and_reductions() {
    let pool = need_db!();
    super::llm::record_usage(&pool, "claude-haiku-5-5", 1000, 500, 0.00035).await.unwrap();
    super::llm::record_usage(&pool, "claude-haiku-5-5", 1000, 500, 0.00035).await.unwrap();
    let spend = super::llm::month_spend(&pool).await.unwrap();
    assert!((spend - 0.0007).abs() < 1e-9);
    let usage = super::llm::month_usage(&pool).await.unwrap();
    assert_eq!(usage[0].calls, 2);

    let month = super::collectors::x::month_key(Utc::now());
    store::add_x_usage(&pool, &month, 120, 3).await.unwrap();
    store::add_x_usage(&pool, &month, 30, 0).await.unwrap();
    assert_eq!(store::x_usage(&pool, &month).await.unwrap(), (150, 3));
    store::sync_x_handles(&pool, &["ZachXBT".into()]).await.unwrap();
    store::set_x_user_id(&pool, "zachxbt", Some("123")).await.unwrap();
    store::set_x_cursor(&pool, "zachxbt", Some("999"), Utc::now()).await.unwrap();
    let acct = &store::x_accounts(&pool).await.unwrap()[0];
    assert_eq!((acct.x_user_id.as_deref(), acct.since_id.as_deref()), (Some("123"), Some("999")));

    let (p, b, u) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
    assert!(store::claim_reduction(&pool, p, b, u, dec!(0.5), "shadow", "locked").await.unwrap());
    assert!(!store::claim_reduction(&pool, p, b, u, dec!(0.5), "shadow", "locked").await.unwrap(), "each (proposal, bot) once");
    store::update_reduction(&pool, p, b, "acted", "paper: simulated").await.unwrap();
    let r = store::reductions_for_user(&pool, u, 10).await.unwrap();
    assert_eq!(r[0].mode, "acted");
}

#[tokio::test]
#[ignore]
async fn alert_channel_roundtrip_is_encrypted() {
    let pool = need_db!();
    let user = Uuid::new_v4();
    let target = "https://discord.com/api/webhooks/1/secretpart";
    notify::save_alert(&pool, user, notify::Channel::Discord, target, notify::AlertScope::All, Level::CutSize).await.unwrap();
    let stored: String = sqlx::query("SELECT target_encrypted FROM agon_user_alerts WHERE user_id = $1")
        .bind(user)
        .fetch_one(&pool)
        .await
        .unwrap()
        .get("target_encrypted");
    assert!(!stored.contains("secretpart"), "the webhook URL is not stored in clear text");
    let cfg = notify::load_alert(&pool, user).await.unwrap().unwrap();
    assert_eq!(cfg.target, target);
    assert_eq!(cfg.min_level, Level::CutSize);
    notify::delete_alert(&pool, user).await.unwrap();
    assert!(notify::load_alert(&pool, user).await.unwrap().is_none());
}

#[tokio::test]
#[ignore]
async fn strategist_storage_and_scorecard() {
    let pool = need_db!();
    let user = Uuid::new_v4();
    let prefs = strategist::StrategistPrefs { mode: strategist::StrategistMode::Auto, ..Default::default() };
    strategist::save_prefs(&pool, user, &prefs).await.unwrap();
    assert_eq!(strategist::load_prefs(&pool, user).await.unwrap(), prefs);

    let bot = Uuid::new_v4();
    let mk = |status: &str, verdict: Option<&str>, hours_ago: i64| strategist::StrategyCall {
        id: Uuid::new_v4(),
        bot_id: bot,
        user_id: user,
        symbol: "BTCUSDT".into(),
        timeframe: "1h".into(),
        simulation: true,
        from_template: Some("drawdown_shield".into()),
        to_template: "vol_gated_mean_reversion".into(),
        decision: "switch".into(),
        conviction: "medium".into(),
        rationale: "r".into(),
        change_mind: "c".into(),
        regime: Some("bear_trending".into()),
        mode: "auto".into(),
        status: status.into(),
        blocked_reason: None,
        prev_config: Some("{}".into()),
        created_at: Utc::now() - Duration::hours(hours_ago),
        applied_at: Some(Utc::now() - Duration::hours(hours_ago)),
        effect_7d: None,
        effect_30d: verdict.map(|_| dec!(0.02)),
        verdict_30d: verdict.map(str::to_owned),
    };
    let a = mk("applied", None, 1);
    strategist::insert_call(&pool, &a).await.unwrap();
    strategist::insert_call(&pool, &mk("applied", Some("helped"), 800)).await.unwrap();
    let hist = strategist::calls_for_bot(&pool, bot, 10).await.unwrap();
    assert_eq!(hist.len(), 2);
    assert_eq!(hist[0].id, a.id, "newest first");
    strategist::set_status(&pool, a.id, "reverted", None, None, None).await.unwrap();
    assert_eq!(strategist::get_call(&pool, a.id).await.unwrap().unwrap().status, "reverted");
    assert_eq!(strategist::calls_for_user(&pool, user, 10).await.unwrap().len(), 2);
    let card = strategist::scorecard(&pool).await.unwrap();
    assert_eq!((card.graded, card.helped), (1, 1));
    assert!(!card.record_passes, "one graded switch is far from enough");
}

/// Real collectors → real database → rules desk, on whatever is happening
/// today. Prints what it found.
#[tokio::test]
#[ignore]
async fn live_collectors_into_database() {
    use super::collectors::{announcements, governance, peg, rss, status_pages, withdrawals::WithdrawalMonitor};
    let pool = need_db!();
    let now = Utc::now();
    let mut obs = peg::poll(now).await;
    obs.extend(status_pages::poll(now).await);
    let mut wd = WithdrawalMonitor::default();
    obs.extend(wd.poll(now).await);
    let seen = obs.iter().filter(|o| matches!(o, Observation::Seen { .. })).count();
    println!("hard observations: {} ({} problems, {} all-clear)", obs.len(), seen, obs.len() - seen);
    pipeline::apply_observations(&pool, &obs).await.unwrap();

    let mut soft = announcements::poll(now).await;
    soft.extend(rss::poll(now).await);
    soft.extend(governance::poll(now).await);
    let mut queued = 0;
    for item in &soft {
        if store::enqueue_soft_item(&pool, item).await.unwrap() {
            queued += 1;
        }
    }
    println!("soft items queued for the AI: {queued}");

    for id in store::take_dirty_events(&pool, 50).await.unwrap() {
        let e = store::load_event(&pool, id).await.unwrap().unwrap();
        let p = desk::propose(&pool, None, id, None, now).await.unwrap();
        println!(
            "event: {} → {}",
            e.title,
            p.map(|p| format!("level {} ({})", p.level as u8, p.proposer)).unwrap_or_else(|| "no proposal".into())
        );
    }
}

/// The AI stages end to end with a replay model (Claude Code answering the
/// request files). Real news in, real parsing, rules and database out.
///
///     AGON_LLM_PROVIDER=replay AGON_REPLAY_DIR=/tmp/agon-replay AGON_REPLAY_WAIT_SECS=1800 \
///     AGON_TEST_DATABASE_URL=... cargo test --lib agon::integration_tests::replay_ai_end_to_end -- --ignored --nocapture
#[tokio::test]
#[ignore]
async fn replay_ai_end_to_end() {
    use super::collectors::{announcements, governance, rss};
    use super::{classifier, strategist};
    let pool = need_db!();
    let Some(cfg) = super::llm::LlmConfig::from_env() else {
        eprintln!("set AGON_LLM_PROVIDER=replay and AGON_REPLAY_DIR");
        return;
    };
    let now = Utc::now();

    // 1. Real soft items from today's feeds.
    let mut soft = announcements::poll(now).await;
    soft.extend(rss::poll(now).await);
    soft.extend(governance::poll(now).await);
    for item in &soft {
        store::enqueue_soft_item(&pool, item).await.unwrap();
    }
    println!("REPLAY: {} real items queued", soft.len());

    // 2. Classifier.
    let added = classifier::run(&pool, &cfg, 5).await.unwrap();
    let outcomes = sqlx::query("SELECT outcome, COUNT(*) AS n FROM agon_soft_items GROUP BY outcome ORDER BY outcome")
        .fetch_all(&pool)
        .await
        .unwrap();
    println!("REPLAY: classifier added {added} pieces of evidence");
    for r in outcomes {
        println!("REPLAY:   {:?}: {}", r.get::<Option<String>, _>("outcome"), r.get::<i64, _>("n"));
    }

    // 3. Desk on every event the classifier opened.
    for id in store::take_dirty_events(&pool, 50).await.unwrap() {
        let e = store::load_event(&pool, id).await.unwrap().unwrap();
        match desk::propose(&pool, Some(&cfg), id, None, now).await.unwrap() {
            Some(p) => {
                println!("REPLAY: EVENT {} [{}] → level {} by {}", e.title, store::scope_key(&e.event.scope), p.level as u8, p.proposer);
                println!("REPLAY:   why: {}", p.rationale);
                if let Some(sk) = p.skeptic_case.clone() {
                    println!("REPLAY:   skeptic: {sk}");
                }
                let ruling = agon_overlay::rulings(
                    &[(p.clone(), e.clone())],
                    &AgonRiskPrefs { shadow_only: false, max_level: Level::Flatten, ..Default::default() },
                );
                println!("REPLAY:   granted by the policy gate: {:?} ({:?})", ruling[0].granted, ruling[0].reasons);
            }
            None => println!("REPLAY: EVENT {} → no proposal", e.title),
        }
    }

    // 4. Strategist on a paper BTC bot running the Drawdown Shield.
    let cfg_json = serde_json::to_string(&crate::strategy_library::build_config("drawdown_shield", &serde_json::json!({})).unwrap()).unwrap();
    let bot = strategist::BotInfo {
        bot_id: Uuid::new_v4(),
        user_id: Uuid::new_v4(),
        symbol: "BTCUSDT".into(),
        broker: "binance_spot".into(),
        timeframe: "1h".into(),
        simulation: true,
        is_active: true,
        indicator_config: Some(cfg_json),
    };
    match strategist::review(&pool, None, &cfg, &bot, &strategist::StrategistPrefs::default(), now).await {
        Ok((rec, regime)) => {
            println!("REPLAY: STRATEGIST {} → {} {} ({}), regime {:?}", "drawdown_shield", rec.decision, rec.template_id, rec.conviction, regime);
            println!("REPLAY:   why: {}", rec.rationale);
            println!("REPLAY:   would change its mind if: {}", rec.change_mind);
        }
        Err(e) => println!("REPLAY: strategist failed: {e}"),
    }
}


#[tokio::test]
#[ignore]
async fn trader_storage_and_real_price_grading() {
    use super::trader;
    let pool = need_db!();
    let user = Uuid::new_v4();
    let prefs = trader::TraderPrefs { entry_check: trader::EntryCheckMode::AllBots, ..Default::default() };
    trader::save_prefs(&pool, user, &prefs).await.unwrap();
    assert_eq!(trader::load_prefs(&pool, user).await.unwrap(), prefs);

    // Graded against real Binance prices: an entry skipped and a decision made 30h ago.
    let at = Utc::now() - Duration::hours(30);
    let bot = Uuid::new_v4();
    sqlx::query("INSERT INTO agon_entry_checks (id, bot_id, user_id, symbol, side, price, decision, size_mult, applied, rationale, created_at) \
                 VALUES ($1, $2, $3, 'BTCUSDT', 'buy', 0, 'skip', 0, TRUE, 'test', $4)")
        .bind(Uuid::new_v4()).bind(bot).bind(user).bind(at).execute(&pool).await.unwrap();
    sqlx::query("INSERT INTO agon_trader_decisions (id, bot_id, user_id, symbol, price, prev_weight, target_weight, mode, conviction, rationale, change_mind, created_at) \
                 VALUES ($1, $2, $3, 'ETHUSDT', 0, 1.0, 0.5, 'paper', 'medium', 'test', 'test', $4)")
        .bind(Uuid::new_v4()).bind(bot).bind(user).bind(at).execute(&pool).await.unwrap();
    // The AI trader decision is graded on the real 24h price path. The entry
    // check is not: entry checks are graded over the whole trade from the
    // bot's trade history (`value::settle_entry_checks`, needs Cassandra).
    let graded = trader::settle(&pool, Utc::now()).await.unwrap();
    assert_eq!(graded, 1, "the decision is graded from the real 24h price path");
    let ungraded: Option<String> = sqlx::query("SELECT verdict FROM agon_entry_checks").fetch_one(&pool).await.unwrap().get("verdict");
    assert!(ungraded.is_none(), "entry checks wait for the trade to close");
    let row = sqlx::query("SELECT value_24h, verdict FROM agon_trader_decisions").fetch_one(&pool).await.unwrap();
    println!("ETH 100%→50% 30h ago: {} ({})", row.get::<rust_decimal::Decimal, _>("value_24h"), row.get::<String, _>("verdict"));
    let card = trader::scorecard(&pool).await.unwrap();
    assert_eq!(card.ai_trader.graded, 1);
    assert!(!card.ai_trader.passes);
}

/// Replay: one entry check and one AI trader decision on today's BTC.
#[tokio::test]
#[ignore]
async fn replay_buy_decisions() {
    use super::trader;
    let pool = need_db!();
    let Some(cfg) = super::llm::LlmConfig::from_env() else { return };
    let now = Utc::now();
    let user = Uuid::new_v4();
    let bot_id = Uuid::new_v4();
    trader::save_prefs(&pool, user, &trader::TraderPrefs { entry_check: trader::EntryCheckMode::AllBots, ..Default::default() }).await.unwrap();
    let cfg_json = serde_json::to_string(&crate::strategy_library::build_config("vol_gated_mean_reversion", &serde_json::json!({})).unwrap()).unwrap();
    let v = trader::entry_check(user, bot_id, "binance_spot", "BTCUSDT", true, true, rust_decimal::Decimal::new(64000, 0), Some(&cfg_json))
        .await
        .expect("entry check ran");
    println!("REPLAY: ENTRY CHECK (paper, mean reversion wants to buy BTC) → {} x{} applied={}", v.decision, v.size_mult, v.applied);
    println!("REPLAY:   why: {}", v.rationale);
    let n: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agon_entry_checks").fetch_one(&pool).await.unwrap().get("n");
    assert_eq!(n, 1, "the check is recorded for grading");

    let bot = super::strategist::BotInfo {
        bot_id,
        user_id: user,
        symbol: "BTCUSDT".into(),
        broker: "binance_spot".into(),
        timeframe: "1h".into(),
        simulation: true,
        is_active: true,
        indicator_config: Some(r#"{"bot_type":"agon_ai"}"#.into()),
    };
    let prefs = trader::TraderPrefs { max_weight: 0.75, ..Default::default() };
    let (w, reply) = trader::decide(&pool, &cfg, &bot, &prefs, now).await.expect("decision");
    println!("REPLAY: AI TRADER (paper BTC, max 75%) → hold {:.0}% ({})", w * 100.0, reply["conviction"]);
    println!("REPLAY:   why: {}", reply["rationale"]);
    println!("REPLAY:   would change its mind if: {}", reply["what_would_change_my_mind"]);
    assert!(w <= 0.75, "the user's maximum caps the AI");
}


async fn seed_ai_bot(pool: &PgPool) -> (Uuid, Uuid) {
    let (bot, user) = (Uuid::new_v4(), Uuid::new_v4());
    let now = Utc::now();
    sqlx::query("INSERT INTO agon_trader_bots (bot_id, user_id, prev_config, enabled_at, active) VALUES ($1, $2, '{}', $3, TRUE)")
        .bind(bot).bind(user).bind(now - Duration::days(3)).execute(pool).await.unwrap();
    for (w, days) in [(0.25, 3), (0.5, 2), (0.0, 1)] {
        sqlx::query(
            "INSERT INTO agon_trader_decisions (id, bot_id, user_id, symbol, price, prev_weight, target_weight, mode, conviction, rationale, change_mind, created_at) \
             VALUES ($1, $2, $3, 'BTCUSDT', 0, 0, $4, 'paper', 'low', 'test', 'test', $5)",
        )
        .bind(Uuid::new_v4()).bind(bot).bind(user).bind(w).bind(now - Duration::days(days) + Duration::minutes(5))
        .execute(pool).await.unwrap();
    }
    for c in [0.03, 0.04] {
        sqlx::query("INSERT INTO agon_bot_ai_costs (bot_id, user_id, feature, cost_usd, at) VALUES ($1, $2, 'ai_trader', $3, $4)")
            .bind(bot).bind(user).bind(rust_decimal::Decimal::from_f64_retain(c).unwrap()).bind(now - Duration::days(2))
            .execute(pool).await.unwrap();
    }
    (bot, user)
}

#[tokio::test]
#[ignore]
async fn value_report_against_real_prices() {
    use super::value;
    let pool = need_db!();
    let (bot, _) = seed_ai_bot(&pool).await;
    let r = value::bot_report(&pool, bot, Utc::now()).await.unwrap().expect("report");
    assert!(r.days >= 2, "days {}", r.days);
    assert_eq!(r.decisions, 3);
    assert!((r.ai_cost_usd - 0.07).abs() < 1e-6, "cost {}", r.ai_cost_usd);
    assert!(r.drawdown_shield.is_some(), "shield twin needs warm-up bars");
    assert!(!r.daily.is_empty());
    assert!(r.label.contains("not a forecast"));
    println!(
        "BTC REPORT: days {} ai {:+.3}% (dd {:.3}%) hold {:+.3}% (dd {:.3}%) shield {:+.3}% | ai cost {:.4}% | net vs hold {:+.3} pts, vs shield {:+.3} pts",
        r.days, r.ai.return_pct, r.ai.max_drawdown_pct, r.buy_and_hold.return_pct, r.buy_and_hold.max_drawdown_pct,
        r.drawdown_shield.as_ref().unwrap().return_pct, r.ai_cost_pct, r.net_vs_hold_pts, r.net_vs_shield_pts.unwrap()
    );
    println!("LABEL: {}", r.label);
}

#[tokio::test]
#[ignore]
async fn evaluate_stores_verdicts() {
    use super::value;
    let pool = need_db!();
    let (_, user) = seed_ai_bot(&pool).await;
    value::evaluate(&pool, Utc::now()).await.unwrap();
    let rows = sqlx::query("SELECT mode, verdict FROM agon_mode_status").fetch_all(&pool).await.unwrap();
    assert_eq!(rows.len(), 3);
    let ai = rows.iter().find(|r| r.get::<String, _>("mode") == "ai_trader").unwrap();
    assert_eq!(ai.get::<String, _>("verdict"), "collecting", "3 days is far below the 28-day rule");
    let n: i64 = sqlx::query("SELECT COUNT(*) AS n FROM agon_value_reports").fetch_one(&pool).await.unwrap().get("n");
    assert_eq!(n, 1);
    assert_eq!(value::statuses(&pool).await.unwrap().len(), 3);
    assert_eq!(value::reports_for_user(&pool, user).await.unwrap().len(), 1);
}

#[tokio::test]
#[ignore]
async fn no_value_triggers_shadow_fallback() {
    use super::value::{self, Mode, Verdict};
    let pool = need_db!();
    let now = Utc::now();
    for i in 0..60 {
        sqlx::query(
            "INSERT INTO agon_entry_checks (id, bot_id, user_id, symbol, side, price, decision, size_mult, applied, rationale, created_at, effect_trade, verdict) \
             VALUES ($1, $2, $3, 'BTCUSDT', 'buy', 64000, 'skip', 0, TRUE, 'test', $4, -0.01, 'hurt')",
        )
        .bind(Uuid::new_v4()).bind(Uuid::new_v4()).bind(Uuid::new_v4()).bind(now - Duration::hours(i * 8))
        .execute(&pool).await.unwrap();
    }
    value::evaluate(&pool, now).await.unwrap();
    let v: String = sqlx::query("SELECT verdict FROM agon_mode_status WHERE mode = 'entry_check'").fetch_one(&pool).await.unwrap().get("verdict");
    assert_eq!(v, "no_value");
    assert_eq!(value::verdict(&pool, Mode::EntryCheck).await, Verdict::NoValue, "the fallback sees the verdict at once");
}
