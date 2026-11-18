use anyhow::{Context, Result};
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::deserialize::row::DeserializeRow;
use scylla::serialize::row::SerializeRow;
use scylla::statement::Consistency;
use scylla::statement::prepared::PreparedStatement;
use scylla::value::Row;
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;
use tracing::{info, warn};

pub struct CassandraClient {
    session: Arc<Session>,
    prepared_cache: Arc<RwLock<HashMap<String, PreparedStatement>>>,
}

impl Clone for CassandraClient {
    fn clone(&self) -> Self {
        Self {
            session: Arc::clone(&self.session),
            prepared_cache: Arc::clone(&self.prepared_cache),
        }
    }
}

impl CassandraClient {
    pub async fn new(nodes: Vec<String>, keyspace: &str) -> Result<Self> {
        info!("🔌 Connecting to Cassandra cluster: {:?}", nodes);
        validate_keyspace(keyspace)?;

        let mut session_builder = SessionBuilder::new();
        for node in nodes {
            session_builder = session_builder.known_node(node);
        }

        let session = session_builder
            .build()
            .await
            .context("Failed to connect to Cassandra")?;

        info!("✅ Connected to Cassandra cluster");

        let client = CassandraClient {
            session: Arc::new(session),
            prepared_cache: Arc::new(RwLock::new(HashMap::new())),
        };

        client.initialize_keyspace(keyspace).await?;
        client.initialize_schema().await?;

        Ok(client)
    }

    /// Optional helper to clear all bot performance counters.
    /// Useful when you can't rely on TTLs (counters don't support them) but want a fresh start.
    pub async fn truncate_bot_counters(&self) -> Result<()> {
        self.session
            .query_unpaged("TRUNCATE bot_performance_counters", &[])
            .await
            .context("Failed to truncate bot_performance_counters")?;
        Ok(())
    }

    pub async fn from_env() -> Result<Self> {
        let nodes_str =
            std::env::var("CASSANDRA_NODES").unwrap_or_else(|_| "127.0.0.1:9042".to_string());
        let nodes: Vec<String> = nodes_str.split(',').map(|s| s.to_string()).collect();
        let keyspace =
            std::env::var("CASSANDRA_KEYSPACE").unwrap_or_else(|_| "agontrade".to_string());

        Self::new(nodes, &keyspace).await
    }

    async fn initialize_keyspace(&self, keyspace: &str) -> Result<()> {
        info!("🔧 Initializing Cassandra keyspace: {}", keyspace);

        // IMPORTANT: Replication factor 3 is the default for production-ready deployments
        // This ensures data durability and availability with QUORUM consistency
        let replication_factor = std::env::var("CASSANDRA_REPLICATION_FACTOR")
            .ok()
            .and_then(|v| v.parse::<u32>().ok())
            .unwrap_or(3); // Default to RF=3 for production

        let create_keyspace_query = format!(
            "CREATE KEYSPACE IF NOT EXISTS {} WITH replication = {{\
                'class': 'SimpleStrategy', 'replication_factor': {}\
            }} AND durable_writes = true",
            keyspace, replication_factor
        );

        self.session
            .query_unpaged(create_keyspace_query, &[])
            .await
            .context("Failed to create keyspace")?;

        self.session
            .use_keyspace(keyspace, false)
            .await
            .context("Failed to use keyspace")?;

        info!(
            "✅ Keyspace {} initialized (replication_factor={})",
            keyspace, replication_factor
        );
        Ok(())
    }

    async fn initialize_schema(&self) -> Result<()> {
        info!("📊 Initializing Cassandra schema for trading data and analytics");

        // Legacy cleanup: limit_orders is canonical in Postgres.
        self.session
            .query_unpaged("DROP TABLE IF EXISTS limit_orders", &[])
            .await
            .context("Failed dropping legacy Cassandra limit_orders table")?;

        let schema_queries = vec![
            // Trading bots table - partitioned by user_id for efficient user queries
            // CRITICAL: Uses QUORUM consistency for bot configuration to ensure data safety
            // COMPLETE SCHEMA: Includes ALL fields from PostgreSQL TradingBot model
            r#"
            CREATE TABLE IF NOT EXISTS trading_bots (
                id uuid,
                user_id uuid,
                bot_id uuid,
                name text,
                broker text,
                symbol text,
                watchlist list<text>,
                only_best_signal boolean,
                timeframe text,
                is_active boolean,
                is_minimal boolean,
                simulation_mode boolean,
                
                -- Instance coordination (horizontal scaling)
                instance_id text,
                heartbeat_at timestamp,
                lease_expires_at timestamp,
                last_signal_at timestamp,
                
                -- Trading parameters
                sensitivity_buy decimal,
                sensitivity_sell decimal,
                threshold decimal,
                quantity decimal,
                position_sizing_mode text,
                balance_allocation_pct decimal,
                risk_per_trade_pct decimal,
                
                -- Stop loss parameters
                stop_loss_partial decimal,
                stop_loss_lower_half_average decimal,
                stop_loss_last decimal,
                stop_loss_trailing_start decimal,
                stop_loss_trailing_end decimal,
                
                -- Take profit parameters
                take_profit_partial decimal,
                take_profit_lower_half_average decimal,
                take_profit_last decimal,
                take_profit_trailing_start decimal,
                take_profit_trailing_end decimal,
                
                -- Technical indicators periods
                ema_short_period int,
                ema_long_period int,
                bollinger_period int,
                signal_period int,
                tenkan_period int,
                kijun_period int,
                senkou_span_b_period int,
                chikou_span_period int,
                
                -- Strategy exponents
                ema_exponent decimal,
                bollinger_exponent decimal,
                macd_exponent decimal,
                rsi_exponent decimal,
                vwap_exponent decimal,
                ichimoku_exponent decimal,
                selling_exponent decimal,
                
                -- API credentials (encrypted)
                api_key_encrypted text,
                secret_key_encrypted text,
                passphrase_encrypted text,
                
                -- Futures trading parameters (Binance Futures, etc.)
                leverage int,
                margin_type text,  -- ISOLATED or CROSSED
                position_side text,  -- BOTH, LONG, SHORT
                indicator_config text,
                ml_model text,
                
                -- Performance metrics
                profit decimal,
                total_trades int,
                winning_trades int,
                
                created_at timestamp,
                updated_at timestamp,

                isVolumeBased boolean,
                
                PRIMARY KEY (user_id, bot_id)
            ) WITH CLUSTERING ORDER BY (bot_id ASC)
              AND comment = 'Trading bots configuration and performance data - QUORUM consistency'
            "#,
            // Trading history table - time-series data partitioned by bot_id
            r#"
            CREATE TABLE IF NOT EXISTS trading_history (
                bot_id uuid,
                timestamp timestamp,
                trade_id uuid,
                order_type text,
                quantity decimal,
                price decimal,
                total_amount decimal,
                profit_loss decimal,
                quoted_price decimal,
                execution_fee_cost decimal,
                network_cost decimal,
                status text,
                error_message text,

                PRIMARY KEY (bot_id, timestamp, trade_id)
            ) WITH CLUSTERING ORDER BY (timestamp DESC, trade_id ASC)
              AND comment = 'Time-series trading history for analytical queries'
              AND default_time_to_live = 7776000
            "#,
            // Options order log — append-only fills per user (time-series).
            r#"
            CREATE TABLE IF NOT EXISTS option_orders (
                user_id text,
                timestamp timestamp,
                order_id text,
                instrument_name text,
                underlying text,
                side text,
                quantity decimal,
                price decimal,
                paper boolean,
                strategy text,

                PRIMARY KEY (user_id, timestamp, order_id)
            ) WITH CLUSTERING ORDER BY (timestamp DESC, order_id ASC)
              AND comment = 'Time-series options fills per user'
            "#,
            // Options net positions — average-cost accounting per user+instrument.
            r#"
            CREATE TABLE IF NOT EXISTS option_positions (
                user_id text,
                instrument_name text,
                underlying text,
                net_quantity decimal,
                avg_entry_price decimal,
                realized_pnl decimal,
                updated_at timestamp,

                PRIMARY KEY (user_id, instrument_name)
            ) WITH CLUSTERING ORDER BY (instrument_name ASC)
              AND comment = 'Net options positions with realized PnL, average-cost basis'
            "#,
            r#"
            CREATE TABLE IF NOT EXISTS bot_performance_counters (
            bot_id uuid PRIMARY KEY,
            total_trades counter,
            winning_trades counter
            )
            "#,
            r#"
            CREATE TABLE IF NOT EXISTS bot_performance_metrics (
            bot_id uuid PRIMARY KEY,
            total_profit_loss double,   -- use double (or decimal if you prefer)
            max_profit double,
            max_loss double,
            updated_at timestamp
            )
            "#,
            // Technical indicators table - time-series data partitioned by bot_id
            r#"
            CREATE TABLE IF NOT EXISTS technical_indicators (
                bot_id uuid,
                timestamp timestamp,
                
                -- Price data
                price decimal,
                volume decimal,
                
                -- EMA indicators
                short_ema decimal,
                long_ema decimal,
                
                -- Bollinger Bands
                upper_band decimal,
                lower_band decimal,
                middle_band decimal,
                
                -- MACD
                macd decimal,
                signal decimal,
                histogram decimal,
                
                -- RSI
                rsi decimal,
                
                -- VWAP
                vwap decimal,
                
                -- Ichimoku Cloud
                tenkan_sen decimal,
                kijun_sen decimal,
                senkou_span_a decimal,
                senkou_span_b decimal,
                chikou_span decimal,
                
                PRIMARY KEY (bot_id, timestamp)
            ) WITH CLUSTERING ORDER BY (timestamp DESC)
              AND comment = 'Time-series technical indicators for trading analysis'
              AND default_time_to_live = 7776000
            "#,
            // Decision journal — a per-evaluation record of what the engine
            // decided each bar and WHY, for EVERY bot type (not just trades).
            // This is what makes a bot "show its work": a bot that is holding,
            // warming up, or being gated still writes a row here, so the user
            // never sees a silent, empty bot. Trades go to Postgres
            // `trading_history`; this table is the human-readable activity feed.
            // Long HOLD/WARMUP runs are collapsed to a heartbeat by the engine
            // (see `record_decision`) so volume stays bounded; 90-day TTL caps
            // it like technical_indicators.
            r#"
            CREATE TABLE IF NOT EXISTS bot_decision_log (
                bot_id uuid,
                timestamp timestamp,

                -- What the engine did this bar and why.
                action text,        -- WARMUP | HOLD | ENTER | EXIT | REBALANCE | TRADE | SUPPRESSED | REGIME_HOLD | FILTER_HOLD | NO_SIGNAL | ERROR
                reason text,        -- plain-language explanation shown to the user
                symbol text,
                price decimal,

                -- Strategy signal context (null for pure gate-driven bots).
                recommendation text,
                confidence decimal,

                -- Indicator snapshot at decision time (null when not computed,
                -- e.g. gate-driven bots that never run the indicator strategy).
                rsi decimal,
                macd decimal,
                short_ema decimal,
                vwap decimal,

                -- Trend-gate context (null for non-gated bots).
                trend_ma decimal,
                above_trend boolean,

                PRIMARY KEY (bot_id, timestamp)
            ) WITH CLUSTERING ORDER BY (timestamp DESC)
              AND comment = 'Per-evaluation decision journal — every bot shows its work'
              AND default_time_to_live = 7776000
            "#,
            // Monte Carlo simulation results - partitioned by user_id
            r#"
            CREATE TABLE IF NOT EXISTS monte_carlo_simulations (
                user_id uuid,
                bot_id uuid,
                simulation_id uuid,
                simulation_name text,
                iterations int,
                initial_balance decimal,
                final_balance_avg decimal,
                final_balance_std decimal,
                max_drawdown decimal,
                win_rate decimal,
                sharpe_ratio decimal,
                parameters text,  // JSON string
                created_at timestamp,
                
                PRIMARY KEY (user_id, bot_id, simulation_id)
            ) WITH CLUSTERING ORDER BY (bot_id ASC, simulation_id DESC)
              AND comment = 'Monte Carlo simulation results for strategy validation'
            "#,
            // Backtest results - partitioned by user_id
            r#"
            CREATE TABLE IF NOT EXISTS backtest_results (
                user_id uuid,
                bot_id uuid,
                backtest_id uuid,
                backtest_name text,
                start_date timestamp,
                end_date timestamp,
                initial_balance decimal,
                final_balance decimal,
                total_trades int,
                winning_trades int,
                losing_trades int,
                win_rate decimal,
                profit_loss decimal,
                max_drawdown decimal,
                sharpe_ratio decimal,
                parameters text,  // JSON string
                created_at timestamp,
                
                PRIMARY KEY (user_id, bot_id, backtest_id)
            ) WITH CLUSTERING ORDER BY (bot_id ASC, backtest_id DESC)
              AND comment = 'Historical backtest results for strategy analysis'
            "#,
            // ── Strategy entity: the research-platform spine. A strategy is a
            // first-class research object (not a bot instance) that moves
            // through the lifecycle research → validated → paper → live →
            // deprecated. Transitions are enforced server-side (see
            // strategy_lifecycle.rs); a strategy can NEVER go straight from a
            // backtest state to live, and editing its config resets it to
            // research (evidence is only valid for the exact config hash it
            // was produced from). No TTL, no hard delete: deprecated
            // strategies and their history stay queryable forever.
            r#"
            CREATE TABLE IF NOT EXISTS strategies (
                user_id uuid,
                strategy_id uuid,
                name text,
                description text,
                category text,       -- 'alpha' | 'risk_overlay'
                status text,         -- research|validated|paper|live|deprecated
                config text,         -- runner-config JSON envelope (same shape as /api/backtests parameters)
                config_hash text,    -- sha256 of the canonical config JSON
                engine_version text, -- crate version that created/last edited it
                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (user_id, strategy_id)
            ) WITH comment = 'Strategy entities with lifecycle status - research platform spine'
            "#,
            // Append-only audit trail of every strategy status transition —
            // who moved it, from what to what, why, and which validation run
            // was the evidence. A strategy never silently changes state.
            r#"
            CREATE TABLE IF NOT EXISTS strategy_status_events (
                user_id uuid,
                strategy_id uuid,
                created_at timestamp,
                event_id uuid,
                from_status text,
                to_status text,
                reason text,
                evidence_run_id uuid, -- validation_runs row backing the transition (null when none required)
                actor text,           -- 'user' | 'system' | 'admin'

                PRIMARY KEY ((user_id, strategy_id), created_at, event_id)
            ) WITH CLUSTERING ORDER BY (created_at DESC, event_id ASC)
              AND comment = 'Append-only strategy lifecycle audit trail'
            "#,
            // Immutable research artifacts: every persisted validation run
            // (walk-forward today; backtest/monte-carlo/report composites
            // later) with the exact config hash, data window and engine
            // version that produced it — the reproducibility record. Subject
            // is either a strategy or a bot. No TTL: rejected research is
            // valuable and reports must outlive the strategies they judged.
            r#"
            CREATE TABLE IF NOT EXISTS validation_runs (
                user_id uuid,
                subject_kind text,   -- 'strategy' | 'bot'
                subject_id uuid,
                created_at timestamp,
                run_id uuid,
                kind text,           -- 'walk_forward' | 'backtest' | 'monte_carlo'
                symbol text,
                timeframe text,
                config_hash text,
                engine_version text,
                data_start_ms bigint,
                data_end_ms bigint,
                verdict text,        -- e.g. Validated | Promising | Unvalidated | Likely no edge
                report text,         -- full response JSON, immutable

                PRIMARY KEY ((user_id, subject_kind, subject_id), created_at, run_id)
            ) WITH CLUSTERING ORDER BY (created_at DESC, run_id ASC)
              AND comment = 'Immutable validation-run artifacts - reproducible research log'
            "#,
            // User monthly analytics - partitioned by user_id
            r#"
            CREATE TABLE IF NOT EXISTS user_monthly_analytics (
                user_id uuid,
                month timestamp,  // First day of month (e.g., 2025-10-01)
                
                -- Trading metrics
                total_trades int,
                winning_trades int,
                losing_trades int,
                win_rate decimal,
                
                -- Profit/Loss
                total_profit decimal,
                total_loss decimal,
                net_profit_loss decimal,
                profit_percentage decimal,
                
                -- Volume metrics
                total_volume_traded decimal,
                average_trade_size decimal,
                
                -- Risk metrics
                max_drawdown decimal,
                sharpe_ratio decimal,
                
                -- Bot activity
                active_bots int,
                total_bot_hours decimal,
                
                -- Additional analytics
                best_performing_symbol text,
                worst_performing_symbol text,
                total_fees_paid decimal,
                
                updated_at timestamp,
                
                PRIMARY KEY (user_id, month)
            ) WITH CLUSTERING ORDER BY (month DESC)
              AND comment = 'Monthly aggregated analytics per user for performance tracking'
            "#,
            // Bot daily performance - partitioned by bot_id for granular tracking
            r#"
            CREATE TABLE IF NOT EXISTS bot_daily_performance (
                bot_id uuid,
                date date,
                
                -- Daily metrics
                trades_count int,
                winning_trades int,
                losing_trades int,
                win_rate decimal,
                daily_profit_loss decimal,
                daily_volume decimal,
                
                -- Intraday metrics
                max_drawdown decimal,
                peak_profit decimal,
                hours_active decimal,
                
                -- Market conditions
                average_spread decimal,
                average_price decimal,
                volatility decimal,
                
                updated_at timestamp,
                
                PRIMARY KEY (bot_id, date)
            ) WITH CLUSTERING ORDER BY (date DESC)
              AND comment = 'Daily performance metrics per bot for detailed analytics'
              AND default_time_to_live = 31536000
            "#,
            // Copy Trading Configurations - track wallets to replicate
            r#"
            CREATE TABLE IF NOT EXISTS copy_trading_configs (
                user_id uuid,
                config_id uuid,
                bot_id uuid,
                broker text,
                source_bot_id uuid,
                source_strategy_id uuid,
                wallet_address text,
                chain text,
                is_active boolean,
                
                -- Copy parameters
                copy_percentage decimal,
                max_amount_per_trade decimal,
                min_amount_per_trade decimal,
                slippage_tolerance decimal,
                
                -- Filters
                include_tokens text,
                exclude_tokens text,
                
                -- Statistics
                total_trades_copied int,
                successful_copies int,
                failed_copies int,
                total_profit_loss decimal,
                last_copied_at timestamp,
                last_source_trade_at timestamp,
                
                created_at timestamp,
                updated_at timestamp,
                
                PRIMARY KEY (user_id, config_id)
            ) WITH comment = 'Copy trading wallet configurations with filters and stats'
            "#,
            // DCA Strategies - dollar-cost averaging schedules
            r#"
            CREATE TABLE IF NOT EXISTS dca_strategies (
                user_id uuid,
                strategy_id uuid,
                bot_id uuid,
                broker text,
                symbol text,
                is_active boolean,
                
                -- Schedule parameters
                interval_type text,
                interval_value int,
                next_execution_at timestamp,
                
                -- Investment parameters
                amount_per_execution decimal,
                total_budget decimal,
                remaining_budget decimal,
                
                -- Execution tracking
                total_executions int,
                successful_executions int,
                failed_executions int,
                total_invested decimal,
                average_buy_price decimal,
                last_error text,
                
                created_at timestamp,
                last_execution_at timestamp,
                updated_at timestamp,
                expires_at timestamp,
                
                PRIMARY KEY (user_id, strategy_id)
            ) WITH comment = 'Dollar-cost averaging strategies with interval scheduling'
            "#,
            // Sniper Configurations - new token launch sniping
            r#"
            CREATE TABLE IF NOT EXISTS sniper_configs (
                user_id uuid,
                sniper_id uuid,
                bot_id uuid,
                broker text,
                chain text,
                dex text,
                is_active boolean,
                
                -- Snipe parameters
                max_market_cap decimal,
                buy_amount decimal,
                min_liquidity decimal,
                max_buy_tax decimal,
                max_sell_tax decimal,
                max_slippage decimal,
                gas_limit bigint,
                gas_priority_fee decimal,
                gas_max_fee decimal,
                gas_price_multiplier decimal,
                
                -- Auto-sell parameters
                auto_sell boolean,
                take_profit_percentage decimal,
                stop_loss_percentage decimal,
                trailing_stop_percentage decimal,
                
                -- Behavior parameters
                max_retries int,
                retry_delay_ms int,
                snipe_delay_ms int,
                
                -- Statistics
                total_snipes int,
                successful_snipes int,
                failed_snipes int,
                total_profit_loss decimal,
                last_snipe_at timestamp,
                
                created_at timestamp,
                updated_at timestamp,
                
                PRIMARY KEY (user_id, sniper_id)
            ) WITH comment = 'Sniper configurations for new token launches with safety filters'
            "#,
            // Portfolio Holdings - aggregate multi-source holdings
            r#"
            CREATE TABLE IF NOT EXISTS portfolio_holdings (
                user_id uuid,
                holding_id uuid,
                source_type text,
                source_id text,
                chain text,
                symbol text,
                token_address text,
                
                -- Holdings data
                quantity decimal,
                average_buy_price decimal,
                current_price decimal,
                total_value_usd decimal,
                
                -- PNL tracking
                unrealized_pnl decimal,
                unrealized_pnl_percentage decimal,
                realized_pnl decimal,
                
                -- Source metadata
                wallet_address text,
                exchange_name text,
                protocol_name text,
                
                last_synced_at timestamp,
                created_at timestamp,
                updated_at timestamp,
                
                PRIMARY KEY (user_id, source_type, source_id, symbol)
            ) WITH comment = 'Portfolio holdings aggregated from CEX, DEX, DeFi with PNL tracking'
            "#,
            // Portfolio Sources - track portfolio data sources (wallets, exchanges, protocols)
            r#"
            CREATE TABLE IF NOT EXISTS portfolio_sources (
                user_id uuid,
                source_id text,
                source_type text,
                chain text,
                wallet_address text,
                exchange_name text,
                protocol_name text,
                api_key text,
                api_secret text,
                last_synced_at timestamp,
                created_at timestamp,
                updated_at timestamp,
                
                PRIMARY KEY (user_id, source_id)
            ) WITH comment = 'Portfolio sources for sync and aggregation'
            "#,
            // On-chain Investments - user-managed tracking of on-chain positions
            r#"
            CREATE TABLE IF NOT EXISTS portfolio_onchain_investments (
                user_id uuid,
                investment_id uuid,
                chain text,
                protocol_name text,
                investment_type text,
                protocol_position_id text,
                asset_symbol text,
                token_address text,
                amount decimal,
                amount_usd decimal,
                current_value_usd decimal,
                rewards_earned_usd decimal,
                estimated_apy decimal,
                collateral_usd decimal,
                debt_usd decimal,
                liquidation_threshold decimal,
                liquidation_price_usd decimal,
                health_factor decimal,
                status text,
                wallet_address text,
                tx_hash text,
                notes text,
                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (user_id, investment_id)
            ) WITH comment = 'On-chain investments for portfolio tracking'
            "#,
            // Portfolio Holding Overrides - per-user notes / hidden flag for holdings
            // (sourced holdings get re-upserted on sync, so user-attached metadata
            // lives in this side table to survive sync writes).
            r#"
            CREATE TABLE IF NOT EXISTS portfolio_holding_overrides (
                user_id uuid,
                holding_id uuid,
                notes text,
                hidden boolean,
                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (user_id, holding_id)
            ) WITH comment = 'User-attached metadata for portfolio holdings (notes, hidden flag)'
            "#,
            // User Wallets - links a user to the EVM wallet they have approved on each chain.
            // The on-chain bot uses (user_id, chain) -> wallet_address as the `swap.sender`
            // when calling the per-chain Swap contract.
            r#"
            CREATE TABLE IF NOT EXISTS user_wallets (
                user_id uuid,
                chain text,
                wallet_address text,
                linked_at timestamp,
                PRIMARY KEY (user_id, chain)
            ) WITH comment = 'Per-chain EVM wallet linked to a user for on-chain trading'
            "#,
            // Copy Trading Execution History
            r#"
            CREATE TABLE IF NOT EXISTS copy_trade_executions (
                config_id uuid,
                execution_id uuid,
                wallet_address text,
                
                -- Trade details
                token_symbol text,
                side text,
                original_quantity decimal,
                copied_quantity decimal,
                original_price decimal,
                executed_price decimal,
                
                -- Results
                profit_loss decimal,
                timestamp timestamp,
                
                PRIMARY KEY (config_id, execution_id)
            ) WITH CLUSTERING ORDER BY (execution_id DESC)
              AND comment = 'Execution history for copy trading'
              AND default_time_to_live = 7776000
            "#,
            // Copy Trading Signals - ingested wallet trade events to replicate
            r#"
            CREATE TABLE IF NOT EXISTS copy_trade_signals (
                config_id uuid,
                signal_id uuid,
                user_id uuid,
                bot_id uuid,
                symbol text,
                side text,
                quantity decimal,
                created_at timestamp,
                processed boolean,
                
                PRIMARY KEY (config_id, signal_id)
            ) WITH CLUSTERING ORDER BY (signal_id DESC)
              AND comment = 'Incoming copy trading signals for execution'
            "#,
            // Sniper Signals - ingested launch events to execute
            r#"
            CREATE TABLE IF NOT EXISTS sniper_signals (
                sniper_id uuid,
                signal_id uuid,
                user_id uuid,
                bot_id uuid,
                symbol text,
                side text,
                quantity decimal,
                created_at timestamp,
                processed boolean,
                
                PRIMARY KEY (sniper_id, signal_id)
            ) WITH CLUSTERING ORDER BY (signal_id DESC)
              AND comment = 'Incoming sniper signals for execution'
            "#,
            // Trade Task Queue - execution queue for workers
            r#"
            CREATE TABLE IF NOT EXISTS trade_tasks (
                task_id uuid,
                user_id uuid,
                bot_id uuid,
                source_type text,
                source_id uuid,
                symbol text,
                side text,
                quantity decimal,
                status text,
                error_message text,
                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (task_id)
            ) WITH comment = 'Trade execution tasks'
            "#,
            // Rebalance plans - dynamic portfolio reallocation across multiple symbols
            r#"
            CREATE TABLE IF NOT EXISTS rebalance_plans (
                user_id uuid,
                plan_id uuid,
                bot_id uuid,
                name text,
                quote_asset text,
                targets text,
                drift_threshold decimal,
                min_trade_value decimal,
                cooldown_seconds int,
                is_active boolean,
                last_rebalanced_at timestamp,
                last_check_at timestamp,
                last_error text,
                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (user_id, plan_id)
            ) WITH comment = 'Dynamic portfolio rebalance plans (multi-symbol target weights)'
            "#,
            // Rebalance event history - one row per check/execute, descending in time
            r#"
            CREATE TABLE IF NOT EXISTS rebalance_events (
                plan_id uuid,
                created_at timestamp,
                event_id uuid,
                user_id uuid,
                event_type text,
                total_value decimal,
                drift text,
                orders text,
                error text,

                PRIMARY KEY (plan_id, created_at, event_id)
            ) WITH CLUSTERING ORDER BY (created_at DESC, event_id DESC)
              AND comment = 'Rebalance plan execution history (drift snapshot + per-symbol orders)'
            "#,
            // Lead profile for registered users (score snapshot + engagement counters)
            r#"
            CREATE TABLE IF NOT EXISTS lead_user_metrics (
                user_id uuid PRIMARY KEY,
                email text,
                tier text,
                newsletter_subscribed boolean,
                account_created_at timestamp,
                first_login_at timestamp,
                last_login_at timestamp,
                login_count int,
                free_tier_enrolled boolean,
                free_trial_started boolean,
                free_trial_started_at timestamp,
                pricing_page_views int,
                business_requests int,
                bots_created int,
                backtests_created int,
                monte_carlo_runs int,
                limit_orders_created int,
                dca_strategies_created int,
                copy_trading_configs_created int,
                sniper_configs_created int,
                trades_executed int,
                api_actions_30d int,
                last_activity_at timestamp,
                lead_score int,
                lead_bucket text,
                updated_at timestamp
            ) WITH comment = 'Lead profile and score for registered users'
            "#,
            // Bucketed score index for seller targeting (registered users)
            r#"
            CREATE TABLE IF NOT EXISTS lead_user_scores_by_bucket (
                lead_bucket text,
                lead_score int,
                user_id uuid,
                email text,
                tier text,
                last_activity_at timestamp,
                updated_at timestamp,
                PRIMARY KEY ((lead_bucket), lead_score, user_id)
            ) WITH CLUSTERING ORDER BY (lead_score DESC, user_id ASC)
              AND comment = 'Lead score index by bucket for seller targeting'
            "#,
            // Event stream for registered user lead activity
            r#"
            CREATE TABLE IF NOT EXISTS lead_events_by_user (
                user_id uuid,
                event_date text,  -- YYYY-MM-DD
                event_id uuid,
                event_type text,
                source text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY ((user_id, event_date), event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Lead events for registered users'
            "#,
            // Lead profile for email-only prospects (newsletter/pre-signup)
            r#"
            CREATE TABLE IF NOT EXISTS lead_email_metrics (
                email text PRIMARY KEY,
                newsletter_subscribed boolean,
                newsletter_subscribed_at timestamp,
                free_trial_started boolean,
                free_trial_started_at timestamp,
                pricing_page_views int,
                business_requests int,
                last_activity_at timestamp,
                lead_score int,
                lead_bucket text,
                updated_at timestamp
            ) WITH comment = 'Lead profile and score for email-only prospects'
            "#,
            // Bucketed score index for email-only prospects
            r#"
            CREATE TABLE IF NOT EXISTS lead_email_scores_by_bucket (
                lead_bucket text,
                lead_score int,
                email text,
                last_activity_at timestamp,
                newsletter_subscribed boolean,
                free_trial_started boolean,
                business_requests int,
                updated_at timestamp,
                PRIMARY KEY ((lead_bucket), lead_score, email)
            ) WITH CLUSTERING ORDER BY (lead_score DESC, email ASC)
              AND comment = 'Lead score index by bucket for email-only prospects'
            "#,
            // Event stream for email-only prospect activity
            r#"
            CREATE TABLE IF NOT EXISTS lead_events_by_email (
                email text,
                event_date text,  -- YYYY-MM-DD
                event_id uuid,
                event_type text,
                source text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY ((email, event_date), event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Lead events for email-only prospects'
            "#,
            // Featured leader metrics - global showcase backtested by the
            // featured_leaders_recompute worker. Single-partition design
            // (snapshot = "v1") so the Frontend backend reads all 12 rows
            // with a single CQL request.
            r#"
            CREATE TABLE IF NOT EXISTS featured_leader_metrics (
                snapshot text,
                leader_id text,
                name text,
                symbol_label text,
                style text,
                risk_tier text,
                monthly_return_pct double,
                max_drawdown_pct double,
                win_rate_pct double,
                sharpe_ratio double,
                total_trades int,
                backtest_window_start timestamp,
                backtest_window_end timestamp,
                status text,
                error_message text,
                computed_at timestamp,
                mc_iterations int,
                mc_expected_monthly_return_pct double,
                mc_max_drawdown_pct double,
                mc_win_rate_pct double,
                mc_sharpe_ratio double,
                mc_final_balance_p05 double,
                mc_final_balance_p50 double,
                mc_final_balance_p95 double,
                PRIMARY KEY (snapshot, leader_id)
            ) WITH CLUSTERING ORDER BY (leader_id ASC)
              AND comment = 'Featured leader strategy backtest + Monte Carlo metrics, recomputed periodically'
            "#,
            // Strategy x pair backtest grid (bot terminal). One row per
            // snapshot key holding the whole grid as JSON, rewritten by the
            // strategy_matrix worker; served by GET /api/strategy-matrix.
            r#"
            CREATE TABLE IF NOT EXISTS strategy_pair_matrix (
                snapshot text PRIMARY KEY,
                computed_at timestamp,
                payload text
            ) WITH comment = 'Catalog strategy x pair backtest grid, recomputed periodically'
            "#,
            // Real copy-trading: ranked cache of exchange lead traders
            // (OKX / Bitget / etc), refreshed by the copy_leaderboard_ingestor
            // worker. Partitioned by exchange so the leaders endpoint reads one
            // partition and sorts in-app.
            r#"
            CREATE TABLE IF NOT EXISTS lead_traders (
                exchange text,
                leader_uid text,
                display_name text,
                instrument_type text,
                roi_pct double,
                pnl_usd double,
                win_rate_pct double,
                aum_usd double,
                followers int,
                trade_days int,
                max_drawdown_pct double,
                symbols text,
                profile_url text,
                raw text,
                rank int,
                snapshot_at timestamp,
                PRIMARY KEY (exchange, leader_uid)
            ) WITH comment = 'Ranked cache of exchange lead traders for real copy trading'
            "#,
            // Latest open-position snapshot per followed leader, used by the
            // mirror engine to diff against the previous snapshot and derive
            // deltas. One row per (exchange, leader) + symbol.
            r#"
            CREATE TABLE IF NOT EXISTS lead_trader_positions (
                exchange text,
                leader_uid text,
                symbol text,
                pos_side text,
                size decimal,
                entry_price decimal,
                mark_price decimal,
                leverage int,
                updated_at timestamp,
                PRIMARY KEY ((exchange, leader_uid), symbol)
            ) WITH comment = 'Latest open positions per followed lead trader (mirror-engine diff source)'
            "#,
            // A user's subscription to a real exchange lead trader. The mirror
            // engine replays the leader's position deltas into the user's own
            // account via their Vault credential, scaled + capped per these
            // settings. Starts in simulation_mode by default.
            r#"
            CREATE TABLE IF NOT EXISTS copy_subscriptions (
                user_id uuid,
                sub_id uuid,
                exchange text,
                leader_uid text,
                leader_name text,
                follower_credential_id uuid,
                follower_broker text,

                -- Sizing + risk caps
                copy_mode text,
                allocation decimal,
                max_notional_per_trade decimal,
                max_open_positions int,
                leverage_cap int,
                include_symbols text,
                exclude_symbols text,

                simulation_mode boolean,
                is_active boolean,

                -- Statistics
                total_mirrored int,
                successful_mirrors int,
                failed_mirrors int,
                total_profit_loss decimal,
                last_mirrored_at timestamp,
                last_leader_event_at timestamp,

                created_at timestamp,
                updated_at timestamp,

                PRIMARY KEY (user_id, sub_id)
            ) WITH comment = 'User subscriptions to real exchange lead traders (real copy trading)'
            "#,
        ];

        for query in schema_queries {
            self.session
                .query_unpaged(query, &[])
                .await
                .context("Failed to create table")?;
        }

        // Ensure the id column exists for indexed lookups (older deployments may miss it).
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD id uuid", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name id because it conflicts")
                || msg.contains("Column id was already defined");
            if !already_exists {
                return Err(err).context("Failed to add id column to trading_bots");
            }
            info!("trading_bots.id column already exists, skipping alter");
        }

        // Ensure indicator_config column exists for storing serialized indicator settings.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD indicator_config text", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name indicator_config because it conflicts")
                || msg.contains("Column indicator_config was already defined");
            if !already_exists {
                return Err(err).context("Failed to add indicator_config column to trading_bots");
            }
            info!("trading_bots.indicator_config column already exists, skipping alter");
        }

        for (column_name, cql_type) in [
            ("position_sizing_mode", "text"),
            ("balance_allocation_pct", "decimal"),
            ("risk_per_trade_pct", "decimal"),
        ] {
            let alter = format!("ALTER TABLE trading_bots ADD {} {}", column_name, cql_type);
            if let Err(err) = self.session.query_unpaged(alter, &[]).await {
                let msg = err.to_string();
                let already_exists = msg.contains("already exists")
                    || msg.contains(&format!(
                        "Invalid column name {} because it conflicts",
                        column_name
                    ))
                    || msg.contains(&format!("Column {} was already defined", column_name));
                if !already_exists {
                    return Err(err).with_context(|| {
                        format!("Failed to add {} column to trading_bots", column_name)
                    });
                }
                info!("trading_bots.{} column already exists, skipping alter", column_name);
            }
        }

        for (column_name, cql_type) in [
            ("quoted_price", "decimal"),
            ("execution_fee_cost", "decimal"),
            ("network_cost", "decimal"),
            // status: 'FILLED' for confirmed fills, 'FAILED' for rejected/aborted
            // attempts. error_message: the broker/risk rejection reason on a
            // FAILED row so the dashboard can show *why* a trade didn't go through.
            // Older rows predate these columns and read back as NULL → treated as
            // a successful fill by every reader (see status filtering helpers).
            ("status", "text"),
            ("error_message", "text"),
        ] {
            let alter = format!("ALTER TABLE trading_history ADD {} {}", column_name, cql_type);
            if let Err(err) = self.session.query_unpaged(alter, &[]).await {
                let msg = err.to_string();
                let already_exists = msg.contains("already exists")
                    || msg.contains(&format!(
                        "Invalid column name {} because it conflicts",
                        column_name
                    ))
                    || msg.contains(&format!("Column {} was already defined", column_name));
                if !already_exists {
                    return Err(err).with_context(|| {
                        format!("Failed to add {} column to trading_history", column_name)
                    });
                }
                info!("trading_history.{} column already exists, skipping alter", column_name);
            }
        }

        // Ensure ml_model column exists for storing serialized ML model snapshots.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD ml_model text", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name ml_model because it conflicts")
                || msg.contains("Column ml_model was already defined");
            if !already_exists {
                return Err(err).context("Failed to add ml_model column to trading_bots");
            }
            info!("trading_bots.ml_model column already exists, skipping alter");
        }

        // Ensure credential_id column exists for vault-based credentials.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD credential_id uuid", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name credential_id because it conflicts")
                || msg.contains("Column credential_id was already defined");
            if !already_exists {
                return Err(err).context("Failed to add credential_id column to trading_bots");
            }
            info!("trading_bots.credential_id column already exists, skipping alter");
        }

        // Ensure strategy_id column exists for per-strategy risk controls.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD strategy_id uuid", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name strategy_id because it conflicts")
                || msg.contains("Column strategy_id was already defined");
            if !already_exists {
                return Err(err).context("Failed to add strategy_id column to trading_bots");
            }
            info!("trading_bots.strategy_id column already exists, skipping alter");
        }

        // Ensure org_id column exists for multi-tenant scoping.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD org_id uuid", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name org_id because it conflicts")
                || msg.contains("Column org_id was already defined");
            if !already_exists {
                return Err(err).context("Failed to add org_id column to trading_bots");
            }
            info!("trading_bots.org_id column already exists, skipping alter");
        }

        // Ensure watchlist column exists for multi-symbol selection.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD watchlist list<text>", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name watchlist because it conflicts")
                || msg.contains("Column watchlist was already defined");
            if !already_exists {
                return Err(err).context("Failed to add watchlist column to trading_bots");
            }
            info!("trading_bots.watchlist column already exists, skipping alter");
        }

        // Ensure only_best_signal column exists for multi-symbol filtering.
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD only_best_signal boolean", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("Invalid column name only_best_signal because it conflicts")
                || msg.contains("Column only_best_signal was already defined");
            if !already_exists {
                return Err(err).context("Failed to add only_best_signal column to trading_bots");
            }
            info!("trading_bots.only_best_signal column already exists, skipping alter");
        }

        self.ensure_portfolio_onchain_columns().await?;
        self.ensure_portfolio_source_columns().await?;
        self.ensure_copy_trading_columns().await?;
        self.ensure_trading_bots_chain_column().await?;
        self.ensure_featured_leader_metrics_mc_columns().await?;
        self.optimize_table_options().await?;

        // Create index on id for single-column lookups.
        if let Err(err) = self
            .session
            .query_unpaged(
                "CREATE INDEX IF NOT EXISTS trading_bots_id_idx ON trading_bots (id)",
                &[],
            )
            .await
        {
            let msg = err.to_string();
            if !msg.contains("already exists") {
                return Err(err).context("Failed to create index on trading_bots.id");
            } else {
                info!("trading_bots_id_idx already exists");
            }
        }

        info!("✅ Cassandra schema initialized successfully");
        info!("   - trading_bots: Partitioned by user_id (QUORUM consistency)");
        info!("   - trading_history: Time-series by bot_id (90 day TTL, ONE consistency)");
        info!("   - technical_indicators: Time-series by bot_id (90 day TTL, ONE consistency)");
        info!("   - monte_carlo_simulations: Partitioned by user_id/bot_id (ONE consistency)");
        info!("   - backtest_results: Partitioned by user_id/bot_id (ONE consistency)");
        info!("   - user_monthly_analytics: Partitioned by user_id (ONE consistency)");
        info!("   - bot_daily_performance: Partitioned by bot_id (1 year TTL, ONE consistency)");
        info!("   - copy_trading_configs: Partitioned by user_id (ONE consistency)");
        info!("   - dca_strategies: Partitioned by user_id (ONE consistency)");
        info!("   - sniper_configs: Partitioned by user_id (ONE consistency)");
        info!("   - portfolio_holdings: Partitioned by user_id/source/token (ONE consistency)");
        info!("   - portfolio_sources: Partitioned by user_id (ONE consistency)");
        info!("   - portfolio_onchain_investments: Partitioned by user_id (ONE consistency)");
        info!("   - copy_trade_executions: Partitioned by config_id (90 day TTL, ONE consistency)");

        Ok(())
    }

    async fn optimize_table_options(&self) -> Result<()> {
        // Apply compaction options that fit append-heavy time-series/event tables.
        // This is best-effort to keep startup resilient across mixed cluster configs.
        let alters = [
            "ALTER TABLE trading_history WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'} AND gc_grace_seconds = 86400",
            "ALTER TABLE technical_indicators WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'} AND gc_grace_seconds = 86400",
            "ALTER TABLE bot_daily_performance WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'} AND gc_grace_seconds = 86400",
            "ALTER TABLE copy_trade_executions WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'} AND gc_grace_seconds = 86400",
            "ALTER TABLE lead_events_by_user WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'}",
            "ALTER TABLE lead_events_by_email WITH compaction = {'class': 'TimeWindowCompactionStrategy', 'compaction_window_size': '1', 'compaction_window_unit': 'DAYS'}",
            // Tables that background workers scan with ALLOW FILTERING. A
            // filtering scan reads tombstones as well as live rows, so on these
            // the default 10-day `gc_grace_seconds` makes every scan pay for
            // deletes that happened up to ten days ago - the scan cost grows
            // with churn instead of with the data. This deployment runs a single
            // node at RF=1, where `gc_grace_seconds` protects against nothing:
            // there is no second replica that could miss a delete and resurrect
            // a row. One hour is ample slack for a local hint replay.
            //
            // `trade_tasks`, `sniper_signals` and `copy_trade_signals` are
            // queues - written, marked processed, deleted - so they churn hardest
            // and benefit most. The rest are small config tables the workers
            // poll for "is anything configured?".
            "ALTER TABLE trade_tasks WITH gc_grace_seconds = 3600",
            "ALTER TABLE sniper_signals WITH gc_grace_seconds = 3600",
            "ALTER TABLE copy_trade_signals WITH gc_grace_seconds = 3600",
            "ALTER TABLE sniper_configs WITH gc_grace_seconds = 3600",
            "ALTER TABLE copy_trading_configs WITH gc_grace_seconds = 3600",
            "ALTER TABLE dca_strategies WITH gc_grace_seconds = 3600",
            "ALTER TABLE rebalance_plans WITH gc_grace_seconds = 3600",
            "ALTER TABLE portfolio_sources WITH gc_grace_seconds = 3600",
        ];

        for alter in alters {
            if let Err(err) = self.session.query_unpaged(alter, &[]).await {
                warn!(
                    "Skipping Cassandra table option optimization '{}': {}",
                    alter, err
                );
            }
        }
        Ok(())
    }

    async fn ensure_portfolio_onchain_columns(&self) -> Result<()> {
        let alters = [
            ("protocol_position_id", "text"),
            ("current_value_usd", "decimal"),
            ("rewards_earned_usd", "decimal"),
            ("estimated_apy", "decimal"),
            ("collateral_usd", "decimal"),
            ("debt_usd", "decimal"),
            ("liquidation_threshold", "decimal"),
            ("liquidation_price_usd", "decimal"),
            ("health_factor", "decimal"),
        ];

        for (column, column_type) in alters {
            let query =
                format!("ALTER TABLE portfolio_onchain_investments ADD {column} {column_type}");
            if let Err(err) = self.session.query_unpaged(query, &[]).await {
                let msg = err.to_string();
                let already_exists = msg.contains("already exists")
                    || msg.contains("conflicts")
                    || msg.contains("was already defined");
                if !already_exists {
                    return Err(err).context(format!(
                        "Failed to add {column} column to portfolio_onchain_investments"
                    ));
                }
                info!(
                    "portfolio_onchain_investments.{} column already exists, skipping alter",
                    column
                );
            }
        }
        Ok(())
    }

    async fn ensure_portfolio_source_columns(&self) -> Result<()> {
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE portfolio_sources ADD chain text", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("conflicts")
                || msg.contains("was already defined");
            if !already_exists {
                return Err(err).context("Failed to add chain column to portfolio_sources");
            }
            info!("portfolio_sources.chain column already exists, skipping alter");
        }
        Ok(())
    }

    /// Ensures the 8 Monte Carlo columns exist on featured_leader_metrics.
    /// Idempotent — silently skips columns that already exist. Needed for
    /// deployments where the table was created before MC support landed.
    async fn ensure_featured_leader_metrics_mc_columns(&self) -> Result<()> {
        for (column, column_type) in [
            ("mc_iterations", "int"),
            ("mc_expected_monthly_return_pct", "double"),
            ("mc_max_drawdown_pct", "double"),
            ("mc_win_rate_pct", "double"),
            ("mc_sharpe_ratio", "double"),
            ("mc_final_balance_p05", "double"),
            ("mc_final_balance_p50", "double"),
            ("mc_final_balance_p95", "double"),
        ] {
            let query =
                format!("ALTER TABLE featured_leader_metrics ADD {column} {column_type}");
            if let Err(err) = self.session.query_unpaged(query, &[]).await {
                let msg = err.to_string();
                let already_exists = msg.contains("already exists")
                    || msg.contains("conflicts")
                    || msg.contains("was already defined");
                if !already_exists {
                    return Err(err).context(format!(
                        "Failed to add {column} column to featured_leader_metrics"
                    ));
                }
                info!(
                    "featured_leader_metrics.{column} column already exists, skipping alter"
                );
            }
        }
        Ok(())
    }

    async fn ensure_trading_bots_chain_column(&self) -> Result<()> {
        if let Err(err) = self
            .session
            .query_unpaged("ALTER TABLE trading_bots ADD chain text", &[])
            .await
        {
            let msg = err.to_string();
            let already_exists = msg.contains("already exists")
                || msg.contains("conflicts")
                || msg.contains("was already defined");
            if !already_exists {
                return Err(err).context("Failed to add chain column to trading_bots");
            }
            info!("trading_bots.chain column already exists, skipping alter");
        }
        Ok(())
    }

    async fn ensure_copy_trading_columns(&self) -> Result<()> {
        for (column, column_type) in [
            ("source_bot_id", "uuid"),
            ("source_strategy_id", "uuid"),
            ("last_source_trade_at", "timestamp"),
        ] {
            let query = format!("ALTER TABLE copy_trading_configs ADD {column} {column_type}");
            if let Err(err) = self.session.query_unpaged(query, &[]).await {
                let msg = err.to_string();
                let already_exists = msg.contains("already exists")
                    || msg.contains("conflicts")
                    || msg.contains("was already defined");
                if !already_exists {
                    return Err(err).context(format!(
                        "Failed to add {column} column to copy_trading_configs"
                    ));
                }
                info!(
                    "copy_trading_configs.{} column already exists, skipping alter",
                    column
                );
            }
        }
        Ok(())
    }

    pub fn session(&self) -> Arc<Session> {
        Arc::clone(&self.session)
    }

    async fn prepared_statement(
        &self,
        query: &str,
        consistency: Consistency,
    ) -> Result<PreparedStatement> {
        if let Some(existing) = self.prepared_cache.read().await.get(query).cloned() {
            let mut prepared = existing;
            prepared.set_consistency(consistency);
            return Ok(prepared);
        }

        let prepared = self
            .session
            .prepare(query)
            .await
            .context("Failed preparing Cassandra statement")?;

        self.prepared_cache
            .write()
            .await
            .insert(query.to_string(), prepared.clone());

        let mut configured = prepared;
        configured.set_consistency(consistency);
        Ok(configured)
    }

    pub async fn execute_void(
        &self,
        query: &str,
        params: impl SerializeRow,
        consistency: Consistency,
    ) -> Result<()> {
        let prepared = self.prepared_statement(query, consistency).await?;

        self.session
            .execute_unpaged(&prepared, params)
            .await
            .context("Failed executing Cassandra write query")?;

        Ok(())
    }

    pub async fn execute_rows(
        &self,
        query: &str,
        params: impl SerializeRow,
        consistency: Consistency,
    ) -> Result<Vec<Row>> {
        let prepared = self.prepared_statement(query, consistency).await?;

        // First get QueryResult
        let qr = self
            .session
            .execute_unpaged(&prepared, params)
            .await
            .context("Failed executing Cassandra query")?;

        // A write (INSERT/UPDATE/DELETE without IF) succeeds with no rows.
        // Report that as an empty result, not an error: callers record trades
        // and counters through this helper, and treating a successful write
        // as a failure produced false "failed to record" errors.
        if !qr.is_rows() {
            return Ok(Vec::new());
        }

        // Convert QueryResult → QueryRowsResult
        let rows_result = qr
            .into_rows_result()
            .context("Cassandra query did not return rows")?;

        // Iterate rows as Row objects
        let mut out = Vec::with_capacity(rows_result.rows_num());

        let mut iter = rows_result.rows::<Row>()?;
        while let Some(row) = iter.next().transpose()? {
            out.push(row);
        }

        Ok(out)
    }

    pub async fn execute_typed<T>(
        &self,
        query: &str,
        params: impl SerializeRow,
        consistency: Consistency,
    ) -> Result<Vec<T>>
    where
        T: for<'r> DeserializeRow<'r, 'r>,
    {
        let prepared = self.prepared_statement(query, consistency).await?;

        let qr = self
            .session
            .execute_unpaged(&prepared, params)
            .await
            .context("Failed executing Cassandra query")?;

        // See `execute_rows`: a successful write returns no rows.
        if !qr.is_rows() {
            return Ok(Vec::new());
        }

        let rows_result = qr
            .into_rows_result()
            .context("Cassandra query did not return rows")?;

        let mut out = Vec::with_capacity(rows_result.rows_num());
        let mut iter = rows_result.rows::<T>()?;
        while let Some(row) = iter.next().transpose()? {
            out.push(row);
        }

        Ok(out)
    }

    pub async fn execute_write(
        &self,
        query: &str,
        params: impl SerializeRow,
        consistency: Consistency,
    ) -> Result<()> {
        let prepared = self.prepared_statement(query, consistency).await?;
        self.session
            .execute_unpaged(&prepared, params)
            .await
            .context("Failed executing Cassandra write query")?;
        Ok(())
    }
}

fn validate_keyspace(keyspace: &str) -> Result<()> {
    let mut chars = keyspace.chars();
    let first = chars.next().context("Keyspace name is empty")?;
    if !(first.is_ascii_alphabetic() || first == '_') {
        anyhow::bail!("Invalid keyspace name: must start with a letter or underscore");
    }
    for ch in chars {
        if !(ch.is_ascii_alphanumeric() || ch == '_') {
            anyhow::bail!("Invalid keyspace name: only letters, numbers, and underscores allowed");
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    #[ignore] // Requires running Cassandra instance
    async fn test_cassandra_connection() {
        let client =
            CassandraClient::new(vec!["127.0.0.1:9042".to_string()], "agontrade_test").await;

        assert!(client.is_ok());
    }
}
