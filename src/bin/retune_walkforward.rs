//! Tests the hypothesis: "if you CONSTANTLY re-tune the indicator bot to fit the
//! current market, it becomes profitable."
//!
//! Method (honest, causal): walk forward in fixed steps. At each step, sweep
//! `trials` random configs over the TRAILING `train_bars` window, pick the best
//! by in-sample return, then TRADE the next `test_bars` (unseen) with that exact
//! config. Roll the account forward. This simulates an operator who re-optimizes
//! every period to the recent market — the strongest version of the claim.
//!
//! If the compounded out-of-sample equity beats buy-and-hold (and is positive),
//! constant re-tuning works. If it doesn't, re-tuning indicators can't manufacture
//! edge — the in-sample winner each step fails on the very next unseen period.
//!
//! Usage: retune_walkforward --symbol ETHUSDT --quantity 0.05 [--trials 3000]
//!        [--train-bars 2160] [--test-bars 720] [--data-dir ./past_data]
//!   (1h bars: 2160 = 90d train, 720 = 30d test → re-tune monthly on trailing 3mo)

use std::env;
use anyhow::{Context, Result, anyhow};
use rand::SeedableRng;
use rand::rngs::StdRng;
use rayon::prelude::*;
use rust_decimal::prelude::ToPrimitive;

use epochalquant::brokers::Kline;
use epochalquant::research::{HistoricalRunnerConfig, load_klines_from_runner_config};
use epochalquant::walk_forward_kernel::{BacktestEnv, run_segment, sample_config};

fn arrays(klines: &[Kline]) -> (Vec<f64>,Vec<f64>,Vec<f64>,Vec<f64>,Vec<f64>) {
    let mut o=vec![];let mut h=vec![];let mut l=vec![];let mut c=vec![];let mut v=vec![];
    for k in klines {
        o.push(k.open.to_f64().unwrap_or(0.0)); h.push(k.high.to_f64().unwrap_or(0.0));
        l.push(k.low.to_f64().unwrap_or(0.0)); c.push(k.close.to_f64().unwrap_or(0.0));
        v.push(k.volume.to_f64().unwrap_or(0.0));
    }
    (o,h,l,c,v)
}

fn main() -> Result<()> {
    let mut symbol="ETHUSDT".to_string(); let mut quantity=0.05;
    let mut trials=3000usize; let mut train_bars=2160usize; let mut test_bars=720usize;
    let mut data_dir=format!("{}/past_data", env::var("CARGO_MANIFEST_DIR").unwrap_or_default());
    let mut a=env::args().skip(1);
    while let Some(x)=a.next() { match x.as_str() {
        "--symbol"=>symbol=a.next().unwrap(),
        "--quantity"=>quantity=a.next().and_then(|s|s.parse().ok()).unwrap_or(quantity),
        "--trials"=>trials=a.next().and_then(|s|s.parse().ok()).unwrap_or(trials),
        "--train-bars"=>train_bars=a.next().and_then(|s|s.parse().ok()).unwrap_or(train_bars),
        "--test-bars"=>test_bars=a.next().and_then(|s|s.parse().ok()).unwrap_or(test_bars),
        "--data-dir"=>data_dir=a.next().unwrap(),
        o=>return Err(anyhow!("unknown arg {o}")),
    }}
    let mut runner=HistoricalRunnerConfig::default();
    runner.data_dir=data_dir; runner.symbol=symbol.clone();
    runner.timeframe="1h".into(); runner.data_timeframe=Some("5m".into());
    runner.max_candles=Some(60000);
    let klines=load_klines_from_runner_config(&runner).with_context(||format!("load {symbol}"))?;
    let (o,h,l,c,v)=arrays(&klines);
    let n=c.len();
    let env=BacktestEnv{initial_balance:10_000.0,broker_fee_bps:6.0,slippage_bps:10.0,
        quantity_per_lot:quantity,max_lots_cap:200,allow_short:false};

    println!("{} : {} 1h bars. Re-tune every {}d on trailing {}d, {} trials/step.",
        symbol, n, test_bars/24, train_bars/24, trials);

    // Walk forward: each step optimize on [s-train, s], trade [s, s+test].
    let mut equity=10_000.0;
    let mut bh_equity=10_000.0;
    let mut step_rets=vec![];
    let mut start=train_bars;
    let mut steps=0; let mut wins=0;
    while start+test_bars<=n {
        // optimize on trailing window (parallel random search, score = return)
        let train_lo=start-train_bars; let train_hi=start;
        let best=(0..trials).into_par_iter().map(|i|{
            let mut rng=StdRng::seed_from_u64(0xA11CE ^ (start as u64).wrapping_mul(2654435761) ^ i as u64);
            let cfg=sample_config(&mut rng);
            let r=run_segment(&o,&h,&l,&c,&v,train_lo,train_hi,&cfg,&env);
            (r.return_pct, cfg)
        }).reduce(|| (f64::NEG_INFINITY, sample_config(&mut StdRng::seed_from_u64(0))),
                  |x,y| if y.0>x.0 {y} else {x});
        // trade the NEXT unseen window with the best config, starting from current equity
        let mut tenv=env; tenv.initial_balance=equity;
        let res=run_segment(&o,&h,&l,&c,&v,start,start+test_bars,&best.1,&tenv);
        let step_ret=(res.final_balance/equity-1.0)*100.0;
        equity=res.final_balance;
        // buy-and-hold over same test window
        let bh_ret=if c[start]>0.0 {c[start+test_bars-1]/c[start]-1.0} else {0.0};
        bh_equity*= 1.0+bh_ret;
        step_rets.push((step_ret, bh_ret*100.0));
        if step_ret>0.0 {wins+=1;}
        steps+=1;
        start+=test_bars;
    }
    let tot=(equity/10_000.0-1.0)*100.0;
    let bh_tot=(bh_equity/10_000.0-1.0)*100.0;
    println!("\nRE-TUNED (optimize-then-trade-next) compounded: {:+.1}%   over {} steps",tot,steps);
    println!("BUY & HOLD same period:                          {:+.1}%",bh_tot);
    println!("positive steps: {}/{}", wins, steps);
    println!("\nper-step  retuned% / B&H%:");
    for (i,(s,b)) in step_rets.iter().enumerate() {
        println!("  step {:2}: {:+7.1}% / {:+7.1}%", i+1, s, b);
    }
    println!("\nVERDICT: {}", if tot>bh_tot && tot>0.0
        {"re-tuning BEATS buy-and-hold AND is positive — friend's claim supported"}
        else if tot>0.0 {"positive but does NOT beat buy-and-hold"}
        else {"re-tuning does NOT produce profit — in-sample winners fail next period"});
    Ok(())
}
