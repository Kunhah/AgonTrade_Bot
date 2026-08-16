import json, subprocess, re, itertools, statistics, os, csv, glob

CHK="/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/cpu_param_search"
# Use the directional honest sweep (CPU) per fold: tune on train, test on holdout.
# We replicate the rigor by: sweep train -> pick best (blind) -> rerun that exact
# config's params on the test fold via a single-config sweep is awkward; instead
# reuse regime_eq_check? No — these are ALWAYS-ON directional bots, not regime.
# Simplest faithful path: run honest_seed_search-style sweep on each fold's TRAIN
# dir (holdout inside train picks blind), then read the winner and re-run it on
# the fold's TEST dir using historical_console for the true OOS number.
HC="/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/historical_console"
SWEEP="/home/kunhah/Code/EpochalQuant/EpochalQuant_Bot/target-local/release/cpu_param_search"

QTY={"NEARUSDT":105.0,"UNIUSDT":106.0,"ETCUSDT":38.0,"ATOMUSDT":161.0,"FILUSDT":322.0,
     "AAVEUSDT":4.0,"VETUSDT":53267.0,"ICPUSDT":95.0,"ARBUSDT":3195.0}
FOLDS=["f1_test2024H1","f2_test2024H2","f3_test2025H1","f4_test2025H2","f5_test2026Q1"]

def sweep_train(sym, train_dir):
    # sweep the train fold; top config is blind-selected by the binary's own
    # min(IS,OOS) ranking. Returns the rank-1 config row (dict of params).
    out=f"/tmp/wfa_{sym}.csv"
    subprocess.run([SWEEP,"--symbol",sym,"--quantity",str(QTY[sym]),"--trials","8000",
        "--segments","6","--holdout-segments","2","--timeframe","1h","--max-candles","400000",
        "--top","1","--seed","0","--data-dir",train_dir,"--out",out,"--workers","12"],
        capture_output=True,text=True)
    try:
        row=next(csv.DictReader(open(out)))
        return row
    except Exception:
        return None

def build_cfg(sym, data_dir, r):
    f=lambda k: float(r[k]); i=lambda k:int(float(r[k]))
    ic={"rsi_period":14,"macd_fast":i("ema_short_period"),"macd_slow":i("ema_long_period"),
        "macd_signal":i("signal_period"),"adx_period":i("adx_period"),"bollinger_stddev":2.0,
        "strategy_mode":r["strategy_mode"],"buying_exponent":f("buying_exponent"),
        "regime_adx_threshold":f("regime_adx_threshold"),"donchian_period":i("donchian_period")}
    if f("adx_filter_min")>0: ic["adx_filter_min"]=f("adx_filter_min")
    if f("adx_filter_max")>0: ic["adx_filter_max"]=f("adx_filter_max")
    return {"data_dir":data_dir,"symbol":sym,"timeframe":"1h","data_timeframe":"5m","max_candles":400000,
      "bot":{"name":sym,"broker":"binance_spot","watchlist":[sym],"only_best_signal":False,"is_minimal":False,
        "simulation_mode":True,"sensitivity_buy":f("sensitivity_buy"),"sensitivity_sell":f("sensitivity_sell"),
        "threshold":f("threshold"),"quantity":QTY[sym],"position_sizing_mode":"fixed_quantity",
        "balance_allocation_pct":None,"risk_per_trade_pct":None,"stop_loss_partial":0.0,
        "stop_loss_lower_half_average":0.0,"stop_loss_last":0.0,"stop_loss_trailing_start":0.0,
        "stop_loss_trailing_end":0.0,"take_profit_partial":0.0,"take_profit_lower_half_average":0.0,
        "take_profit_last":0.0,"take_profit_trailing_start":0.0,"take_profit_trailing_end":0.0,
        "ema_short_period":i("ema_short_period"),"ema_long_period":i("ema_long_period"),
        "bollinger_period":i("bollinger_period"),"signal_period":i("signal_period"),
        "tenkan_period":i("tenkan_period"),"kijun_period":i("kijun_period"),
        "senkou_span_b_period":i("senkou_span_b_period"),"chikou_span_period":60,
        "ema_exponent":f("ema_exponent"),"bollinger_exponent":f("bollinger_exponent"),
        "macd_exponent":f("macd_exponent"),"rsi_exponent":f("rsi_exponent"),"vwap_exponent":f("vwap_exponent"),
        "ichimoku_exponent":f("ichimoku_exponent"),"selling_exponent":f("selling_exponent"),"indicator_config":ic},
      "backtest":{"initial_balance":10000.0,"broker_fee_bps":6.0,"slippage_bps":10.0},
      "monte_carlo":{"initial_balance":10000.0,"iterations":200,"horizon_steps":2000,"broker_fee_bps":6.0,"slippage_bps":10.0,"trades_per_step":0.05}}

def test_oos(sym, test_dir, r):
    cfg=build_cfg(sym,test_dir,r); p=f"/tmp/wfat_{sym}.json"; json.dump(cfg,open(p,"w"))
    o=subprocess.run([HC,p],capture_output=True,text=True).stdout
    g=lambda pat:(float(re.search(pat,o).group(1)) if re.search(pat,o) else None)
    ret=g(r"net profit/loss:\s+\$[\-0-9.]+\s+\(([\-+0-9.]+)%\)")
    dd=g(r"max drawdown:\s+([\-0-9.]+)%")
    # B&H over test window
    closes=[]
    for fp in sorted(glob.glob(f"{test_dir}/{sym}/5m/*.csv")):
        for line in open(fp):
            pp=line.split(',')
            if len(pp)>4:
                try: closes.append(float(pp[4]))
                except: pass
    bh=(closes[-1]/closes[0]-1)*100 if len(closes)>1 else 0.0
    return ret,dd,bh

print(f"{'symbol':9} | beats B&H | profitable | avg testRet | per-fold (ret/bh)")
for sym in QTY:
    rows=[]
    for fold in FOLDS:
        tr=f"/tmp/eq_wf/{fold}/train"; te=f"/tmp/eq_wf/{fold}/test"
        if not os.path.isdir(f"{tr}/{sym}/5m") or not os.listdir(f"{tr}/{sym}/5m"): continue
        r=sweep_train(sym,tr)
        if not r: continue
        ret,dd,bh=test_oos(sym,te,r)
        if ret is None: continue
        rows.append((ret,bh))
    if not rows: print(f"{sym:9} | (no folds)",flush=True); continue
    nb=sum(1 for ret,bh in rows if ret>bh); npf=sum(1 for ret,bh in rows if ret>1)
    avg=statistics.mean(ret for ret,_ in rows)
    detail=" ".join(f"{ret:+.0f}/{bh:+.0f}" for ret,bh in rows)
    import sys; print(f"[done {sym}]",file=sys.stderr,flush=True); print(f"{sym:9} | {nb}/{len(rows):>3}    | {npf}/{len(rows):>3}     | {avg:+6.1f}%    | {detail}")
