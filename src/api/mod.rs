pub mod auth;
pub mod users;
pub mod trading_bots;
pub mod trading;
pub mod broker_endpoints;
pub mod solana_swaps;
pub mod evm_swaps;
pub mod public_trading;
pub mod free_tier;
pub mod monte_carlo;
pub mod backtest;
pub mod limit_orders;
pub mod dca;
pub mod portfolio;
pub mod copy_trading;
pub mod sniper;
pub mod credentials;
pub mod risk;
pub mod reports;
pub mod audit;
pub mod orgs;
pub mod business;
pub mod product_api;
pub mod lead_scoring;

use axum::{
    response::Json,
    routing::{get, post, put, delete},
    Router,
    middleware,
};
use serde_json::{json, Value};
use std::sync::Arc;
use tower_http::cors::CorsLayer;
use crate::security::auth::{AuthService, jwt_auth_middleware, create_rate_limit_middleware};
use sqlx::PgPool;
use crate::database::BotCacheValkey;

#[derive(Clone)]
pub struct AppState {
    pub auth_service: Arc<AuthService>,
    pub cassandra: Arc<crate::database::cassandra::CassandraClient>,
    pub pg_pool: PgPool,
    pub bot_cache: Arc<BotCacheValkey>,
}

pub fn create_router(
    auth_service: Arc<AuthService>,
    cassandra: Arc<crate::database::cassandra::CassandraClient>,
    pg_pool: PgPool,
    bot_cache: Arc<BotCacheValkey>,
) -> Router {
    let app_state = AppState {
        auth_service: auth_service.clone(),
        cassandra,
        pg_pool,
        bot_cache,
    };
    // Create public routes (no authentication required)
    // These endpoints collect 0.97% fee on-chain via smart contract
    let public_routes = Router::new()
        .route("/health", get(health_check))
        .route("/api/auth/login", post(auth::login))
        .route("/api/auth/register", post(free_tier::register_free_tier))
        
        // Fee and tier information (public)
        .route("/api/fees", get(public_trading::get_fee_info))
        .route("/api/tiers", get(free_tier::get_all_tiers_info))
        .route("/api/tiers/free", get(free_tier::get_free_tier_info))
        .route("/api/products/catalog", get(product_api::list_products))

        // Business access request intake
        .route("/api/business/request", post(business::submit_business_request))
        .route("/api/leads/events", post(lead_scoring::record_lead_event))
        
        // Public market data (no auth required)
        .route("/api/public/tokens", get(public_trading::get_supported_tokens))
        .route("/api/public/prices", get(public_trading::get_market_prices))
        .route("/api/public/gas", get(public_trading::get_gas_prices))
        .route("/api/public/quote", post(public_trading::get_quick_quote))
        .route("/api/public/estimate", post(public_trading::estimate_transaction_cost))
        
        // Public Solana swap endpoints (0.97% on-chain fee via Swap.rs program)
        .route("/api/solana/quote", post(solana_swaps::get_swap_quote))
        .route("/api/solana/swap", post(solana_swaps::execute_swap))
        .route("/api/solana/status/{signature}", get(solana_swaps::get_transaction_status))
        
        // Public EVM swap endpoints (0.97% on-chain fee via SwapLib.sol)
        .route("/api/evm/chains", get(evm_swaps::get_supported_chains))
        .route("/api/evm/quote", post(evm_swaps::get_swap_quote))
        .route("/api/evm/build-tx", post(evm_swaps::build_transaction))
        .route("/api/evm/swap", post(evm_swaps::execute_swap))
        .route("/api/evm/status/{chain}/{tx_hash}", get(evm_swaps::get_transaction_status));
    
    // Create protected routes with JWT authentication and tier-based rate limiting
    let protected_routes = Router::new()
        // User management endpoints  
        .route("/api/users", post(users::create_user))
        .route("/api/users/me", get(users::get_current_user))
        .route("/api/users/me", put(users::update_current_user))
        .route("/api/admin/users", get(users::admin_list_users))
        .route("/api/admin/users/{id}", get(users::admin_get_user))
        .route("/api/admin/users/{id}", put(users::admin_update_user))
        
        // Trading bot endpoints with tier-based limits
        .route("/api/bots", 
            get(trading_bots::list_bots)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("get_bots"))))
        .route("/api/bots",
            post(trading_bots::create_bot)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("create_bot"))))
        .route("/api/bots/indicators", get(trading_bots::list_indicators))
        .route("/api/bots/ml/features",
            get(trading_bots::get_ml_features)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("ml_access"))))
        .route("/api/bots/{id}/ml/train",
            post(trading_bots::train_ml_model)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("ml_train"))))
        .route("/api/bots/{id}/ml/predict",
            post(trading_bots::predict_ml)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("ml_predict"))))
        .route("/api/bots/{id}", get(trading_bots::get_bot))
        .route("/api/bots/{id}", put(trading_bots::update_bot))
        .route("/api/bots/{id}", 
            delete(trading_bots::delete_bot)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("delete_bot"))))
        .route("/api/bots/{id}/start", post(trading_bots::start_bot))
        .route("/api/bots/{id}/stop", post(trading_bots::stop_bot))
        .route("/api/bots/{id}/performance", get(trading_bots::get_bot_performance))
        
        // Trading endpoints with strict tier-based limits
        .route("/api/trading/buy", 
            post(trading::buy_order)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("buy_trade"))))
        .route("/api/trading/sell", 
            post(trading::sell_order)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("sell_trade"))))
        .route("/api/trading/history/{bot_id}", get(trading::get_trading_history))

        // Credential vault endpoints
        .route("/api/credentials", post(credentials::create_credential))
        .route("/api/credentials", get(credentials::list_credentials))
        .route("/api/credentials/{id}/rotate", post(credentials::rotate_credential))
        .route("/api/credentials/{id}", delete(credentials::revoke_credential))

        // Risk management endpoints
        .route("/api/risk/limits", post(risk::upsert_risk_limits))
        .route("/api/risk/limits", get(risk::get_risk_limits))

        // Reporting & audit endpoints
        .route("/api/reports/trades", get(reports::export_trades_json))
        .route("/api/reports/trades.csv", get(reports::export_trades_csv))
        .route("/api/audit/events", get(audit::list_audit_events))
        .route("/api/orders/{order_id}/lifecycle", get(audit::get_order_lifecycle))

        // Organization endpoints
        .route("/api/orgs", post(orgs::create_org))
        .route("/api/orgs", get(orgs::list_orgs))
        .route("/api/orgs/{org_id}/members", get(orgs::list_members))
        .route("/api/orgs/{org_id}/members", post(orgs::add_member))
        .route("/api/orgs/{org_id}/members/{member_id}", put(orgs::update_member))
        .route("/api/orgs/{org_id}/members/{member_id}", delete(orgs::remove_member))
        
        // Monte Carlo simulation endpoints with tier-based limits
        .route("/api/monte-carlo", 
            post(monte_carlo::create_simulation)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("monte_carlo_simulations"))))
        .route("/api/monte-carlo/{id}", get(monte_carlo::get_simulation))
        .route("/api/monte-carlo/bot/{bot_id}", get(monte_carlo::list_bot_simulations))
        
        // Backtest endpoints with tier-based limits
        .route("/api/backtests", 
            post(backtest::create_backtest)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("backtests"))))
        .route("/api/backtests/{id}", get(backtest::get_backtest))
        .route("/api/backtests/bot/{bot_id}", get(backtest::list_bot_backtests))
        
        // Broker endpoints with market data limits
        .route("/api/brokers", get(broker_endpoints::get_supported_brokers))
        .route("/api/brokers/symbols", get(broker_endpoints::get_broker_symbols))
        .route("/api/brokers/market-data", 
            get(broker_endpoints::get_market_data)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("get_market_data"))))
        .route("/api/brokers/leverage", post(broker_endpoints::set_leverage))
        .route("/api/brokers/positions", get(broker_endpoints::get_positions))
        
        // Authenticated Solana swap endpoints (tier-based benefits: analytics, history, reduced/no fees)
        .route("/api/solana/history", get(solana_swaps::get_user_swap_history))
        .route("/api/solana/analytics", get(solana_swaps::get_user_analytics))
        
        // Authenticated EVM swap endpoints (tier-based benefits: analytics, history, reduced/no fees)
        .route("/api/evm/history", get(evm_swaps::get_user_swap_history))
        .route("/api/evm/analytics", get(evm_swaps::get_user_analytics))
        
        // Free tier usage tracking
        .route("/api/tier/usage", get(free_tier::get_free_tier_usage))
        .route("/api/leads/me", get(lead_scoring::get_my_lead_score))
        .route("/api/leads/top", get(lead_scoring::list_hot_leads))
        
        // Limit Orders endpoints with tier-based limits
        .route("/api/limit-orders",
            post(limit_orders::create_limit_order)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("active_limit_orders"))))
        .route("/api/limit-orders", get(limit_orders::list_limit_orders))
        .route("/api/limit-orders/{id}", get(limit_orders::get_limit_order))
        .route("/api/limit-orders/{id}", put(limit_orders::update_limit_order))
        .route("/api/limit-orders/{id}", delete(limit_orders::delete_limit_order))
        
        // DCA Strategy endpoints with tier-based limits
        .route("/api/dca",
            post(dca::create_dca_strategy)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("active_dca_strategies"))))
        .route("/api/dca", get(dca::list_dca_strategies))
        .route("/api/dca/{id}", get(dca::get_dca_strategy))
        .route("/api/dca/{id}", put(dca::update_dca_strategy))
        .route("/api/dca/{id}", delete(dca::delete_dca_strategy))
        
        // Portfolio Management endpoints
        .route("/api/portfolio", get(portfolio::get_portfolio_summary))
        .route("/api/portfolio/sync", post(portfolio::sync_portfolio))
        .route("/api/portfolio/sources", post(portfolio::add_portfolio_source))
        .route("/api/portfolio/holdings", get(portfolio::list_holdings))
        .route("/api/portfolio/onchain/investments", post(portfolio::add_onchain_investment))
        .route("/api/portfolio/onchain/investments", get(portfolio::list_onchain_investments))
        
        // Copy Trading endpoints with tier-based limits
        .route("/api/copy-trading",
            post(copy_trading::create_copy_trading_config)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("copy_trading_wallets"))))
        .route("/api/copy-trading", get(copy_trading::list_copy_trading_configs))
        .route("/api/copy-trading/{id}", get(copy_trading::get_copy_trading_config))
        .route("/api/copy-trading/{id}", put(copy_trading::update_copy_trading_config))
        .route("/api/copy-trading/{id}", delete(copy_trading::delete_copy_trading_config))
        
        // Sniper endpoints with tier-based limits
        .route("/api/sniper",
            post(sniper::create_sniper_config)
                .route_layer(middleware::from_fn_with_state(auth_service.clone(), create_rate_limit_middleware("active_sniper_configs"))))
        .route("/api/sniper", get(sniper::list_sniper_configs))
        .route("/api/sniper/{id}", get(sniper::get_sniper_config))
        .route("/api/sniper/{id}", put(sniper::update_sniper_config))
        .route("/api/sniper/{id}", delete(sniper::delete_sniper_config))

        // Productized API sales controls (wallet + API keys)
        .route("/api/products/keys", post(product_api::create_api_key))
        .route("/api/products/credits", get(product_api::get_credit_wallet))
        .route("/api/products/credits/purchase", post(product_api::purchase_credits))
        
        // Apply JWT authentication middleware to all protected routes
        .route_layer(middleware::from_fn_with_state(auth_service.clone(), jwt_auth_middleware));

    // Dedicated product access routes:
    // - JWT bearer token => full product workflow access (no credits charged)
    // - API key (x-api-key / Authorization: ApiKey) => shared wallet credits charged
    let product_credit_routes = Router::new()
        .route("/api/products/dex/evm/quote",
            post(evm_swaps::get_swap_quote)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_DEX_AGGREGATOR,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/dex/solana/quote",
            post(solana_swaps::get_swap_quote)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_DEX_AGGREGATOR,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/portfolio/summary",
            get(portfolio::get_portfolio_summary)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_PORTFOLIO,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/portfolio/sync",
            post(portfolio::sync_portfolio)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_PORTFOLIO,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/monte-carlo",
            post(monte_carlo::create_simulation)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/monte-carlo/{id}",
            get(monte_carlo::get_simulation)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/monte-carlo/bot/{bot_id}",
            get(monte_carlo::list_bot_simulations)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/backtests",
            post(backtest::create_backtest)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/backtests/{id}",
            get(backtest::get_backtest)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )))
        .route("/api/products/research/backtests/bot/{bot_id}",
            get(backtest::list_bot_backtests)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    product_api::create_product_access_middleware(
                        product_api::PRODUCT_RESEARCH,
                        product_api::DEFAULT_CREDITS_PER_CALL,
                    ),
                )));
    
    // Combine public and protected routes
    Router::new()
        .merge(public_routes)
        .merge(protected_routes)
        .merge(product_credit_routes)
        .with_state(app_state)
        .layer(CorsLayer::permissive())
}

async fn health_check() -> Json<Value> {
    Json(json!({
        "status": "healthy",
        "service": "EpochalQuant Trading Bot Platform",
        "motto": "Trading bots for a new era",
        "timestamp": chrono::Utc::now()
    }))
}
