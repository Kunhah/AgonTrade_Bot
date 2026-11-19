//! Agon risk desk: an AI that watches the outside world (exchange status,
//! stablecoin pegs, news, governance, social) and may only ever *reduce* risk.
//!
//! The layout borrows the role split from TradingAgents
//! (github.com/TauricResearch/TradingAgents, Apache-2.0): parallel analysts,
//! an adversarial debate, a manager, and settlement of every past decision
//! against a do-nothing benchmark. It changes the two parts that conflict with
//! this platform's research and principles:
//!
//! * **No Buy/Sell output.** TradingAgents ends in a Buy/Overweight/Hold/
//!   Underweight/Sell rating. Here the strongest output is "close this
//!   position", and nothing here can open, enlarge or re-lever a position.
//!   Directional timing passed 0 of 400 tests in our own research.
//! * **The last word is code, not a model.** TradingAgents lets the Portfolio
//!   Manager LLM approve the trade. Here the manager LLM only *proposes*;
//!   [`policy::rule`] decides what is granted from the evidence actually on
//!   file, the user's opt-in level and fixed corroboration rules. A model that
//!   reads a forged post, or text written to manipulate it, still cannot reach
//!   past what the evidence and the user allow.
//!
//! Pipeline (one pass a minute, `workers::agon_desk` → [`pipeline::Desk`]):
//!
//! ```text
//! hard collectors (no model)              soft collectors (text)
//!   withdrawals: KuCoin/Bitget/HTX/Gate     announcements: OKX, Bybit
//!   status pages: Kraken, Coinbase          RSS news, Snapshot/Tally, X
//!   pegs: Kraken USD + Binance/Bybit                 │ looks_risky() prefilter
//!          │                                         ▼
//!          │                              classifier (fast model, batches of 20)
//!          ▼                                         │
//!      store: events + evidence  ◀───────────────────┘
//!          │
//!          ▼
//!      desk: rules (machine evidence) or manager → skeptic → manager (strong model)
//!          │                                                   → store::StoredProposal
//!          ▼
//!      policy::rule per user (deterministic, can only lower)
//!          │
//!   ┌──────┴───────────────────────────────┬───────────────────────────────┐
//!   ▼                                      ▼                               ▼
//! risk::agon_overlay (levels 1–3)   pipeline reducer (levels 4–5)    settlement (1h/24h/7d)
//! entry gate + size cut              shadow rows until scorecard       → scorecard, which
//!                                    unlocks + operator flag             unlocks levels 4–5
//! ```
//!
//! Point-in-time: every piece of evidence carries `observed_at`, the moment
//! *we* first saw it. A ruling made at `t` only counts evidence observed at or
//! before `t`, so a replay of the journal cannot leak later information.
//!
//! # Configuration
//!
//! | Variable | Default | Effect |
//! |---|---|---|
//! | `AGON_DESK_ENABLED` | off | Runs the desk worker. |
//! | `AGON_ANTHROPIC_API_KEY` (or `ANTHROPIC_API_KEY`) | none | Turns on the classifier and model desk on Claude (recommended), and the dashboard's AI news brief (`market::ai_news`, fast model, cached 30 min). |
//! | `AGON_LLM_FAST_MODEL`, `AGON_LLM_STRONG_MODEL` | `claude-haiku-5-5`, `claude-sonnet-5-5` | Model ids. |
//! | `AGON_LLM_FAST_EFFORT`, `AGON_LLM_STRONG_EFFORT` | `low`, `high` | Thinking depth per role. |
//! | `AGON_LLM_MONTHLY_BUDGET_USD` | 150 | AI spend cap; hard sources keep running past it. |
//! | `AGON_LLM_PROVIDER=openai_compatible` + `AGON_LLM_API_KEY`, `AGON_LLM_BASE_URL` | OpenRouter | Alternative provider; both model ids then required. See `llm`. |
//! | `X_BEARER_TOKEN` | none | Turns on the X collector. |
//! | `AGON_X_MONTHLY_POST_BUDGET` | 60000 | Hard monthly cap on posts read (~$300). |
//! | `AGON_X_POLL_MINUTES` | 10 | Per-account poll interval. |
//! | `AGON_X_ACCOUNTS_FILE` | built-in `config/agon_x_accounts.txt` | Curated handles. |
//! | `AGON_BINANCE_API_KEY`/`_SECRET`, `AGON_BYBIT_API_KEY`/`_SECRET`, `AGON_OKX_API_KEY`/`_SECRET`/`_PASSPHRASE` | none | Read-only platform keys for withdrawal status on those venues. |
//! | `AGON_WATCHED_ASSETS` | USDT,USDC,BTC,ETH,SOL,XRP,DOGE,TRX | Withdrawal-status assets. |
//! | `AGON_PEG_THRESHOLD` | 0.01 | Depeg threshold (fraction of $1). |
//! | `AGON_STATUS_PAGES` | Kraken, Coinbase | `name=url,...` Statuspage summaries. |
//! | `AGON_SNAPSHOT_SPACES` | 8 major DAOs | Snapshot spaces. |
//! | `TALLY_API_KEY`, `AGON_TALLY_ORGS` | none | Tally proposals. |
//! | `AGON_ALLOW_POSITION_ACTIONS` | off | Operator half of the level 4–5 unlock. |
//! | `AGON_READY_MIN_SAMPLES`, `AGON_READY_MIN_HIT_RATE` | 30, 0.6 | Record half of the unlock. |
//!
//! Live position closes additionally go through the protective-exit path, so
//! a non-simulation bot only sends an order when `STOP_LOSS_LIVE_ENABLED` is set.

pub mod classifier;
pub mod collectors;
pub mod desk;
pub mod event;
pub mod llm;
pub mod notify;
pub mod pipeline;
pub mod policy;
pub mod scorecard;
pub mod settlement;
pub mod store;
pub mod strategist;
pub mod trader;
pub mod value;

#[cfg(test)]
mod integration_tests;
