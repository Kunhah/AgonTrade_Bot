use anyhow::{Context, Result};
use scylla::client::session::Session;
use scylla::client::session_builder::SessionBuilder;
use scylla::statement::Consistency;
use scylla::statement::Statement;
use scylla::serialize::row::SerializeRow;
use scylla::value::Row;
use scylla::response::query_result::QueryResult;
use scylla::deserialize::row::DeserializeRow;
use std::sync::Arc;
use tracing::{info, error};

pub struct CassandraClient {
    session: Arc<Session>,
}

impl Clone for CassandraClient {
    fn clone(&self) -> Self {
        Self {
            session: Arc::clone(&self.session),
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
        let nodes_str = std::env::var("CASSANDRA_NODES")
            .unwrap_or_else(|_| "127.0.0.1:9042".to_string());
        let nodes: Vec<String> = nodes_str.split(',').map(|s| s.to_string()).collect();
        let keyspace = std::env::var("CASSANDRA_KEYSPACE")
            .unwrap_or_else(|_| "epochalquant".to_string());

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
        
        info!("✅ Keyspace {} initialized (replication_factor={})", keyspace, replication_factor);
        Ok(())
    }
    
    async fn initialize_schema(&self) -> Result<()> {
        info!("📊 Initializing Cassandra schema for trading data and analytics");
        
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
                
                PRIMARY KEY (bot_id, timestamp, trade_id)
            ) WITH CLUSTERING ORDER BY (timestamp DESC, trade_id ASC)
              AND comment = 'Time-series trading history for analytical queries'
              AND default_time_to_live = 7776000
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
                
                created_at timestamp,
                updated_at timestamp,
                
                PRIMARY KEY (user_id, config_id)
            ) WITH comment = 'Copy trading wallet configurations with filters and stats'
            "#,
            
            // Limit Orders - trigger-based automated trading
            r#"
            CREATE TABLE IF NOT EXISTS limit_orders (
                user_id uuid,
                order_id uuid,
                bot_id uuid,
                broker text,
                symbol text,
                order_type text,
                is_active boolean,
                
                -- Trigger conditions
                trigger_type text,
                trigger_price decimal,
                trigger_percentage decimal,
                trigger_market_cap decimal,
                
                -- Order parameters
                side text,
                quantity decimal,
                max_slippage decimal,
                
                -- Execution tracking
                status text,
                triggered_at timestamp,
                executed_at timestamp,
                executed_price decimal,
                executed_quantity decimal,
                
                created_at timestamp,
                expires_at timestamp,
                
                PRIMARY KEY (user_id, order_id)
            ) WITH CLUSTERING ORDER BY (order_id DESC)
              AND comment = 'Limit orders with price/percentage/market-cap triggers'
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

            // Users table - Core user data with QUORUM consistency for security
            r#"
            CREATE TABLE IF NOT EXISTS users (
                user_id uuid PRIMARY KEY,
                username text,
                email text,
                password_hash text,
                tier text,
                is_active boolean,
                email_verified boolean,
                two_factor_enabled boolean,
                two_factor_secret text,
                created_at timestamp,
                updated_at timestamp,
                last_login_at timestamp
            ) WITH comment = 'User accounts - QUORUM consistency for auth operations'
            "#,
            
            // Users by email - for login lookups
            r#"
            CREATE TABLE IF NOT EXISTS users_by_email (
                email text PRIMARY KEY,
                user_id uuid
            ) WITH comment = 'Email to user_id lookup for login'
            "#,
            
            // Users by username - for username uniqueness checks
            r#"
            CREATE TABLE IF NOT EXISTS users_by_username (
                username text PRIMARY KEY,
                user_id uuid
            ) WITH comment = 'Username to user_id lookup for uniqueness'
            "#,
            
            // Auth tokens table - JWT refresh tokens with TTL
            r#"
            CREATE TABLE IF NOT EXISTS auth_tokens (
                user_id uuid,
                token_id uuid,
                token_hash text,
                device_info text,
                ip_address text,
                is_revoked boolean,
                created_at timestamp,
                expires_at timestamp,
                last_used_at timestamp,
                PRIMARY KEY (user_id, token_id)
            ) WITH CLUSTERING ORDER BY (token_id DESC)
              AND default_time_to_live = 2592000
              AND comment = 'JWT refresh tokens with 30-day TTL'
            "#,
            
            // User API keys - for programmatic access
            r#"
            CREATE TABLE IF NOT EXISTS user_api_keys (
                user_id uuid,
                key_id uuid,
                key_hash text,
                key_name text,
                permissions list<text>,
                is_active boolean,
                last_used_at timestamp,
                created_at timestamp,
                expires_at timestamp,
                PRIMARY KEY (user_id, key_id)
            ) WITH CLUSTERING ORDER BY (key_id DESC)
              AND comment = 'User API keys for programmatic access'
            "#,

            // API product key reverse lookup (hash -> owner and permissions)
            r#"
            CREATE TABLE IF NOT EXISTS api_product_keys_by_hash (
                key_hash text PRIMARY KEY,
                user_id uuid,
                key_id uuid,
                key_name text,
                permissions list<text>,
                is_active boolean,
                created_at timestamp,
                last_used_at timestamp
            ) WITH comment = 'Reverse lookup for API product keys by hashed key value'
            "#,

            // Shared credit wallet across all productized API endpoints
            r#"
            CREATE TABLE IF NOT EXISTS user_api_credit_wallet (
                user_id uuid PRIMARY KEY,
                available_credits int,
                used_credits int,
                updated_at timestamp
            ) WITH comment = 'Shared API credit wallet per user across all products'
            "#,

            // Product API usage audit trail
            r#"
            CREATE TABLE IF NOT EXISTS api_product_usage (
                user_id uuid,
                usage_date text,
                usage_id uuid,
                product_id text,
                route text,
                credits_spent int,
                auth_mode text,
                api_key_id uuid,
                created_at timestamp,
                PRIMARY KEY ((user_id, usage_date), usage_id)
            ) WITH CLUSTERING ORDER BY (usage_id DESC)
              AND comment = 'Usage log for productized API calls and credit charges'
            "#,
            
            // Rate limiting - track API usage per user
            r#"
            CREATE TABLE IF NOT EXISTS rate_limit_counters (
                user_id uuid,
                action text,
                window_start timestamp,
                count counter,
                PRIMARY KEY ((user_id, action), window_start)
            ) WITH CLUSTERING ORDER BY (window_start DESC)
              AND comment = 'Rate limiting counters with 24-hour TTL'
            "#,
            //AND default_time_to_live = 86400
            
            // User tier configurations - cached tier limits
            r#"
            CREATE TABLE IF NOT EXISTS user_tier_limits (
                tier text PRIMARY KEY,
                max_bots int,
                max_api_calls_per_minute int,
                max_trades_per_day int,
                features_enabled list<text>,
                created_at timestamp,
                updated_at timestamp
            ) WITH comment = 'Tier-based rate limits and feature access'
            "#,

            // Credential vault - encrypted exchange API keys per user
            r#"
            CREATE TABLE IF NOT EXISTS credential_vault (
                user_id uuid,
                credential_id uuid,
                broker text,
                label text,
                api_key_encrypted text,
                secret_key_encrypted text,
                passphrase_encrypted text,
                is_active boolean,
                created_at timestamp,
                updated_at timestamp,
                rotated_at timestamp,
                PRIMARY KEY (user_id, credential_id)
            ) WITH CLUSTERING ORDER BY (credential_id DESC)
              AND comment = 'Encrypted exchange credentials vault'
            "#,

            // Org credential vault - encrypted exchange API keys per org
            r#"
            CREATE TABLE IF NOT EXISTS org_credential_vault (
                org_id uuid,
                credential_id uuid,
                broker text,
                label text,
                api_key_encrypted text,
                secret_key_encrypted text,
                passphrase_encrypted text,
                is_active boolean,
                created_at timestamp,
                updated_at timestamp,
                rotated_at timestamp,
                PRIMARY KEY (org_id, credential_id)
            ) WITH CLUSTERING ORDER BY (credential_id DESC)
              AND comment = 'Encrypted exchange credentials vault (org scoped)'
            "#,

            // Credential access audit trail
            r#"
            CREATE TABLE IF NOT EXISTS credential_access_log (
                user_id uuid,
                credential_id uuid,
                access_id uuid,
                actor_id uuid,
                action text,
                ip_address text,
                user_agent text,
                created_at timestamp,
                PRIMARY KEY ((user_id, credential_id), access_id)
            ) WITH CLUSTERING ORDER BY (access_id DESC)
              AND comment = 'Audit trail for credential usage'
            "#,

            // Org credential access audit trail
            r#"
            CREATE TABLE IF NOT EXISTS org_credential_access_log (
                org_id uuid,
                credential_id uuid,
                access_id uuid,
                actor_id uuid,
                action text,
                ip_address text,
                user_agent text,
                created_at timestamp,
                PRIMARY KEY ((org_id, credential_id), access_id)
            ) WITH CLUSTERING ORDER BY (access_id DESC)
              AND comment = 'Audit trail for org credential usage'
            "#,

            // Risk limits per user/bot/strategy scope
            r#"
            CREATE TABLE IF NOT EXISTS risk_limits (
                user_id uuid,
                scope_type text,   -- user, bot, strategy
                scope_id uuid,     -- user_id/bot_id/strategy_id
                max_position_size decimal,
                max_daily_loss decimal,
                max_notional_per_order decimal,
                max_daily_notional decimal,
                max_open_orders int,
                max_leverage int,
                allowed_margin_types list<text>,
                kill_switch boolean,
                is_paused boolean,
                updated_at timestamp,
                PRIMARY KEY ((user_id), scope_type, scope_id)
            ) WITH CLUSTERING ORDER BY (scope_type ASC, scope_id ASC)
              AND comment = 'Risk limits and kill switches per scope'
            "#,

            // Risk limits per org scope
            r#"
            CREATE TABLE IF NOT EXISTS org_risk_limits (
                org_id uuid,
                scope_type text,   -- org, bot, strategy
                scope_id uuid,     -- org_id/bot_id/strategy_id
                max_position_size decimal,
                max_daily_loss decimal,
                max_notional_per_order decimal,
                max_daily_notional decimal,
                max_open_orders int,
                max_leverage int,
                allowed_margin_types list<text>,
                kill_switch boolean,
                is_paused boolean,
                updated_at timestamp,
                PRIMARY KEY ((org_id), scope_type, scope_id)
            ) WITH CLUSTERING ORDER BY (scope_type ASC, scope_id ASC)
              AND comment = 'Org-level risk limits and kill switches'
            "#,

            // Risk daily metrics for loss/exposure tracking
            r#"
            CREATE TABLE IF NOT EXISTS risk_daily_metrics (
                user_id uuid,
                date text,         -- YYYY-MM-DD in UTC
                scope_type text,   -- user, bot, strategy
                scope_id uuid,
                realized_pnl double,
                notional_traded double,
                updated_at timestamp,
                PRIMARY KEY ((user_id, date), scope_type, scope_id)
            ) WITH CLUSTERING ORDER BY (scope_type ASC, scope_id ASC)
              AND comment = 'Daily risk metrics for loss and exposure'
            "#,

            // Org-level daily risk metrics
            r#"
            CREATE TABLE IF NOT EXISTS org_risk_daily_metrics (
                org_id uuid,
                date text,         -- YYYY-MM-DD in UTC
                scope_type text,   -- org, bot, strategy
                scope_id uuid,
                realized_pnl double,
                notional_traded double,
                updated_at timestamp,
                PRIMARY KEY ((org_id, date), scope_type, scope_id)
            ) WITH CLUSTERING ORDER BY (scope_type ASC, scope_id ASC)
              AND comment = 'Org daily risk metrics for loss and exposure'
            "#,

            // Order lifecycle events for compliance/audit
            r#"
            CREATE TABLE IF NOT EXISTS order_lifecycle_events (
                user_id uuid,
                order_id text,
                event_id uuid,
                status text,
                reason text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY ((user_id, order_id), event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Order lifecycle event log'
            "#,

            // Org order lifecycle events for compliance/audit
            r#"
            CREATE TABLE IF NOT EXISTS org_order_lifecycle_events (
                org_id uuid,
                order_id text,
                event_id uuid,
                status text,
                reason text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY ((org_id, order_id), event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Org order lifecycle event log'
            "#,

            // Immutable audit events
            r#"
            CREATE TABLE IF NOT EXISTS audit_events (
                user_id uuid,
                event_id uuid,
                actor_id uuid,
                action text,
                resource text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY (user_id, event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Immutable audit log'
            "#,

            // Org immutable audit events
            r#"
            CREATE TABLE IF NOT EXISTS org_audit_events (
                org_id uuid,
                event_id uuid,
                actor_id uuid,
                action text,
                resource text,
                metadata text,
                created_at timestamp,
                PRIMARY KEY (org_id, event_id)
            ) WITH CLUSTERING ORDER BY (event_id DESC)
              AND comment = 'Immutable audit log (org scoped)'
            "#,

            // Organizations
            r#"
            CREATE TABLE IF NOT EXISTS organizations (
                org_id uuid PRIMARY KEY,
                name text,
                status text,
                created_at timestamp,
                updated_at timestamp
            ) WITH comment = 'Organizations / tenants'
            "#,

            // Org memberships
            r#"
            CREATE TABLE IF NOT EXISTS org_memberships (
                org_id uuid,
                user_id uuid,
                role text,
                status text,
                created_at timestamp,
                updated_at timestamp,
                PRIMARY KEY (org_id, user_id)
            ) WITH comment = 'Org membership with RBAC roles'
            "#,

            // Org memberships by user
            r#"
            CREATE TABLE IF NOT EXISTS org_memberships_by_user (
                user_id uuid,
                org_id uuid,
                role text,
                status text,
                created_at timestamp,
                updated_at timestamp,
                PRIMARY KEY (user_id, org_id)
            ) WITH comment = 'Org memberships indexed by user'
            "#,

            // Business access requests (enterprise intake)
            r#"
            CREATE TABLE IF NOT EXISTS business_requests (
                request_id uuid PRIMARY KEY,
                org_name text,
                contact_name text,
                contact_email text,
                contact_role text,
                deployment text,
                volume_estimate text,
                notes text,
                status text,
                created_at timestamp
            ) WITH comment = 'Enterprise access requests from landing page'
            "#,

            // Daily user usage counters per action (used by rate limits and lead scoring)
            r#"
            CREATE TABLE IF NOT EXISTS user_usage (
                user_id uuid,
                usage_date text,  -- YYYY-MM-DD
                action text,
                usage_count int,
                updated_at timestamp,
                PRIMARY KEY ((user_id, usage_date), action)
            ) WITH comment = 'Per-user daily action counters'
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

        // Create index on id for single-column lookups.
        if let Err(err) = self
            .session
            .query_unpaged("CREATE INDEX IF NOT EXISTS trading_bots_id_idx ON trading_bots (id)", &[])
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
        info!("   - limit_orders: Partitioned by user_id (ONE consistency)");
        info!("   - dca_strategies: Partitioned by user_id (ONE consistency)");
        info!("   - sniper_configs: Partitioned by user_id (ONE consistency)");
        info!("   - portfolio_holdings: Partitioned by user_id/source/token (ONE consistency)");
        info!("   - portfolio_sources: Partitioned by user_id (ONE consistency)");
        info!("   - portfolio_onchain_investments: Partitioned by user_id (ONE consistency)");
        info!("   - copy_trade_executions: Partitioned by config_id (90 day TTL, ONE consistency)");
        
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
            let query = format!(
                "ALTER TABLE portfolio_onchain_investments ADD {column} {column_type}"
            );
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
    
    pub fn session(&self) -> Arc<Session> {
        Arc::clone(&self.session)
    }

    pub async fn execute_void(
        &self,
        query: &str,
        params: impl SerializeRow,
        consistency: Consistency,
    ) -> Result<()> {
        let mut stmt = Statement::new(query);
        stmt.set_consistency(consistency);

        self.session
            .query_unpaged(stmt, params)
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

        let mut stmt = Statement::new(query);
        stmt.set_consistency(consistency);

        // First get QueryResult
        let qr = self.session
            .query_unpaged(stmt, params)
            .await
            .context("Failed executing Cassandra query")?;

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
        let mut stmt = Statement::new(query);
        stmt.set_consistency(consistency);

        let qr = self.session
            .query_unpaged(stmt, params)
            .await
            .context("Failed executing Cassandra query")?;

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
}

fn validate_keyspace(keyspace: &str) -> Result<()> {
    let mut chars = keyspace.chars();
    let first = chars
        .next()
        .context("Keyspace name is empty")?;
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
        let client = CassandraClient::new(
            vec!["127.0.0.1:9042".to_string()],
            "epochalquant_test"
        ).await;
        
        assert!(client.is_ok());
    }
}
