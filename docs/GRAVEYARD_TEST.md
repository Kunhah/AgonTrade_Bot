# Graveyard Test

**A Solana strategy backtester that keeps the dead tokens.**

Most backtests of Solana tokens use the tokens that are still trading today. The ones that went to zero are missing, so results look better than anyone could have achieved. The Graveyard Test takes *every* Solana pool launched in a time window from Coingecko's onchain data, including the dead ones, and runs AgonTrade's strategies on all of them. Then it puts each strategy through the same three-check gate AgonTrade uses before calling a strategy "validated".

Built for the [Long Tail: Coingecko API Hackathon on Solana](https://superteam.fun/earn/hackathon/long-tail), Trading & Financial Markets track.

## What it shows

1. **Survivors vs. everyone.** The same strategies on survivors only and on all pools, side by side. The gap is the survivorship bias.
2. **How fast pools die.** The share of pools that no longer have enough trading to sell a position, at 1, 7, 30, 90 and 180 days after launch.
3. **The gate.** Whether each strategy reduces drawdowns more reliably than random timing (details below).
4. **Test my wallet.** Connect Phantom or paste an address. The tool reads the wallet's tokens from Solana, finds each token's main pool on Coingecko, and runs the same rules with a per-token version of the gate.

The track asks for numbers that are right, not for profits. The test can report "this strategy fails", and often does.

## Running it

Code: `src/graveyard/` (engine, gate, Coingecko client, study, wallet check), CLI `src/bin/graveyard.rs`,
API `src/api/graveyard.rs`. Run from `AgonTrade_Bot/`.

Put one key in `AgonTrade_Bot/.env` (git-ignored) or the environment:

```bash
COINGECKO_PRO_API_KEY=...    # Analyst plan or above: cohorts + history since 2021
COINGECKO_DEMO_API_KEY=...   # Demo plan: last 180 days, no cohorts
# Optional: GRAVEYARD_SOLANA_RPC_URL, GRAVEYARD_CACHE_DIR (default past_data/coingecko),
#           GRAVEYARD_REPORT (default saved_results/graveyard/report.json)
```

Without a key the public GeckoTerminal API is used (last 180 days, no cohorts).

```bash
cargo build --release --bin graveyard
./target-local/release/graveyard check                       # what your key can see
./target-local/release/graveyard cohort --age-days-min 365 --age-days-max 372 --max-pools 500
./target-local/release/graveyard study                       # fetch, test, write saved_results/graveyard/report.json
./target-local/release/graveyard token <MINT>                # one token
./target-local/release/graveyard wallet <ADDRESS>            # every token in a wallet
./target-local/release/graveyard --help                      # all options
```

Development set without the Analyst plan (hand-picked, so **not** an unbiased cohort):

```bash
./target-local/release/graveyard study --pools config/graveyard_test_pools.txt --out saved_results/graveyard/test-report.json
```

API (public, read-only, registered next to `/api/evm/pool-check`):

| Route | Returns |
|---|---|
| `GET /api/graveyard/report` | The latest report from `graveyard study` |
| `GET /api/graveyard/token/{mint}` | Rules and per-token gate for one token |
| `GET /api/graveyard/wallet/{owner}` | The same for each token in a wallet |

Token and wallet answers are cached for 10 minutes; at most two checks run at once (extra requests get 429).
API responses from Coingecko are cached on disk, so a second run costs no API calls. Keys are sent in a
header only and never reach the cache or logs.

## Coingecko's role

Coingecko data drives every number:

| Endpoint | Used for |
|---|---|
| `/onchain/pools/megafilter` (sorted by creation time, filtered by pool age) | The cohort: every Solana pool created in the window, dead or alive. No filter on today's volume or liquidity, which would bring survivorship bias back |
| `/onchain/networks/solana/pools/{pool}/ohlcv/hour` | Hourly prices and USD volume from each pool's launch, paged back with `before_timestamp` |
| `/onchain/networks/solana/tokens/{mint}/pools` | The main pool for each token in a wallet |
| `/onchain/networks/solana/pools/{pool}` | Pool details for address lists |

## Solana's role

- Every pool and price series is Solana onchain data: Raydium, Orca, Meteora, Pump.fun and other DEX pools, via Coingecko.
- **Test my wallet** (`/api/graveyard/wallet/{owner}`) reads a wallet's SPL and Token-2022 balances directly from Solana RPC (`getTokenAccountsByOwner`, `getBalance`). Phantom is used only to get the address: nothing is signed and no funds move.

## Method

**The strategies** are AgonTrade's published presets, replayed the way AgonTrade's live engine runs them, plus one common long-tail rule:

| Strategy | Rule |
|---|---|
| Drawdown Shield | Long while the price is above its 400-hour average, sized at min(1, 70% / realized volatility); cash below |
| Balanced Shield | 100% above the 800-hour average, 50% below |
| Breakout | Buy a new 20-day closing high, sell a new 10-day closing low |

**Long-tail realism:**
- **Fills:** orders fill only in hours that had real swaps. Otherwise they wait for the next one.
- **Costs:** each fill pays the pool fee (default 0.25%) plus price impact = 0.1 × √(order size / 24h volume), capped at 50%, for a $1,000 account. All three are options.
- **Death:** a pool is dead when less than the account size traded over the final 7 days, so dust trades don't count as alive. A position still held at the last moment it could be sold is valued at the recovery rate, 0% by default.
- **Bad prints:** a candle that jumps more than 50% and comes back to within 15% within 3 candles is dropped, so no rule can trade at it. The count is in the report.
- **No look-ahead:** every decision uses the bar's close and earlier data. A unit test checks that changing future prices never changes past equity.
- **Warm-up:** the strategies need 33 days of history before their first decision. Pools that died before then were never bought by them, so they count as cash. "Hold from day 33" is the fair comparison; "Hold from launch" shows what buying at launch did.

**The gate** (ported from AgonTrade's research code). A strategy must pass all three:

- **G1:** smaller worst drop than holding the same token on ≥ 75% of tokens.
- **G2:** smaller worst drop than holding in ≥ 75% of token × period cells (5 periods per token).
- **G3:** smarter than random timing. We shuffle the strategy's own in-market and out-of-market spells (same trades, same time invested, same sizes) 1,000 times per token. The strategy's average worst drop must beat the shuffles with Bonferroni-adjusted p < 0.10. The Bonferroni count covers every test in the report.

A pass means "drawdown tool". It never means "beats holding". AgonTrade's own research found no strategy family that beats buy-and-hold on returns after correcting for data snooping.

**Per-token check (wallet):** G1 needs many tokens, so a single token gets G2 and G3 only. This is a weaker test, and the page says so.

## What's new for the hackathon

Built from 1 December 2026 for the Long Tail hackathon, as a new and clearly separate feature of
AgonTrade's bot. AgonTrade already had:
- the shield presets
- the gate methodology (written in Python, for centralized-exchange data)

New in this feature:
- `src/graveyard/` and its tests
- the Coingecko onchain client
- cohort building with dead pools
- death and fill modelling for long-tail pools
- the bad-print filter
- the survivors-vs-all report
- the Solana wallet check
- the `graveyard` CLI
- the `/api/graveyard/*` routes

## Limitations

- Price impact is estimated from volume, because historical pool reserves aren't available. Treat costs as an estimate and change `--impact-k` to see how sensitive the results are.
- A token's "main pool" for the wallet check is Coingecko's top pool today, which may not be where the token traded in the past.
- Results depend on the cohort window. Run several windows before drawing conclusions, and raise `--prior-tests` when you do, so the Bonferroni count stays honest.

## Tests

```bash
cargo test --lib graveyard
```

The tests cover: dead pools trapping a holder, no look-ahead, orders waiting for a traded bar, the bad-print filter, and a random-timing strategy failing G3.

