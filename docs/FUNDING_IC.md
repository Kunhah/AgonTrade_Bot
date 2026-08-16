# Feature Information-Coefficient (IC) screening + funding model

The "think like a quant" workflow: before training anything, measure whether each
candidate variable carries *any* predictive information about forward returns —
per walk-forward fold, so a feature only counts if its edge is stable across
unseen time. Then, only for features that survive, fit a small model and check it
*net of costs*.

## Tooling

- `src/research/ic.rs` — Spearman rank IC, per-fold rolling IC stats
  (`mean / std / IR / sign-stability / t-stat`), and causal funding alignment
  (`funding`, `funding_z`, `funding_cum`).
- `trading::ml::build_dataset_from_candles_indexed` — same dataset as
  `build_dataset_from_candles` but also returns the source candle index per
  retained sample, so external time-series (funding) join by timestamp.
- `bin/funding_backfill` — paginates Binance funding history over each symbol's
  full candle window into `past_data/{SYM}/funding/{SYM}-funding.csv`.
- `ml_test --ic` — per-fold IC table over price indicators **and** funding features.
- `ml_test --fmodel` — walk-forward ridge on `[funding_z, bollinger_pct, momentum]`
  with a net-of-cost, non-overlapping trade simulation.

## Reproduce

```sh
# 1. Backfill funding (REQUIRED — the live endpoint's recent tail does NOT
#    overlap the 2022+ past_data candles, so without this funding is NaN).
cargo run --release --bin funding_backfill --target-dir target-local -- \
    BTCUSDT ETHUSDT SOLUSDT DOGEUSDT ADAUSDT

# 2. IC screen (which variables carry stable signal vs forward return?)
cargo run --release --bin ml_test --target-dir target-local -- \
    BTCUSDT ETHUSDT --ic --timeframe 1h --horizon 24

# 3. Funding model (does combining help, and does it survive costs?)
cargo run --release --bin ml_test --target-dir target-local -- \
    BTCUSDT ETHUSDT --fmodel --timeframe 5m --candles 200000
```

## How to read it

- `mean_IC` — average per-fold rank correlation with the forward return. In
  crypto, a **stable** `|IC| ≳ 0.02` is notable; `|IC| > 0.1` is almost always a
  bug or look-ahead leak.
- `sign_st` — fraction of folds where the IC kept the same sign. Low = the
  "edge" flips between regimes (i.e. it isn't one).
- `t_stat` — significance of the mean IC across folds.
- Verdict `level? (...)` — raw price-LEVEL features (price/ema_short/ema_long/vwap)
  are non-stationary; their IC is usually a trend artifact, so they're never
  promoted to STABLE.

## Findings (2026-06)

- **`funding_z` is the strongest non-artifact feature on BTC/ETH** (IC ≈ −0.05 to
  −0.06, 88% sign-stable, t ≈ −3.5), beating every price oscillator. Negative
  sign = crowded longs → lower forward returns (contrarian). It carries signal
  the price indicators don't.
- **Majors-only**: funding_z collapses to noise on SOL/DOGE/ADA.
- **Combining doesn't beat funding_z alone** — funding_z and price-reversion are
  correlated, not independent axes.
- **Costs eat it**: at 24h taker holds (10 bps round trip) BTC/ETH are
  gross-positive but net-negative (Sharpe ≈ −0.1 to −0.3). The constraint is
  execution/turnover, not the signal. Honest next step: maker-fill cost model +
  longer holds, majors only.
