pub mod alpha;
pub mod api_keys;
pub mod audit;
pub mod auth;
pub mod backtest;
pub mod billing_tiers;
pub mod branding;
pub mod broker_endpoints;
pub mod business;
pub mod chart_reader;
pub mod copy_trading;
pub mod copytrade_live;
pub mod credentials;
pub mod hyperliquid_agent;
pub mod pacifica_agent;
pub mod dca;
pub mod desks;
pub mod evm_swaps;
pub mod free_tier;
pub mod funds;
pub mod governance;
pub mod inbound_webhooks;
pub mod lead_scoring;
pub mod limit_orders;
pub mod market_intelligence;
pub mod monte_carlo;
pub mod options;
pub mod org_research;
pub mod orgs;
pub mod performance;
pub mod pool_check;
pub mod graveyard;
pub mod bot_terminal;
pub mod portfolio;
pub mod product_api;
pub mod public_trading;
pub mod qr_codes;
pub mod rebalance;
pub mod report_export;
pub mod reports;
pub mod research_data;
pub mod research_report;
pub mod risk;
pub mod agon;
pub mod saml;
pub mod scanner;
pub mod scim;
pub mod sla;
pub mod sniper;
pub mod solana_state;
pub mod solana_swaps;
pub mod solana_treasury;
pub mod solana_user_actions;
pub mod strategies;
pub mod strategy_library;
pub mod strategy_verification;
pub mod trading;
pub mod trading_bots;
pub mod trials;
pub mod triggers;
pub mod users;
pub mod walk_forward;
pub mod webhooks;

use crate::database::BotCacheValkey;
use crate::security::auth::{
    create_rate_limit_middleware, jwt_auth_middleware, AuthService, Claims, InternalAdminAccess,
};
use axum::{
    extract::{Extension, Request},
    http::StatusCode,
    middleware,
    middleware::Next,
    response::IntoResponse,
    response::Json,
    response::Response,
    routing::{delete, get, post, put},
    Router,
};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::sync::Arc;
use tower_http::catch_panic::CatchPanicLayer;
use tracing::{error, warn};
use uuid::Uuid;

#[derive(Clone)]
pub struct AppState {
    pub auth_service: Arc<AuthService>,
    pub cassandra: Arc<crate::database::cassandra::CassandraClient>,
    pub pg_pool: PgPool,
    pub pg_read_pool: PgPool,
    pub bot_cache: Arc<BotCacheValkey>,
}

impl AppState {
    pub fn pg_writer(&self) -> &PgPool {
        &self.pg_pool
    }

    pub fn pg_reader(&self) -> &PgPool {
        &self.pg_read_pool
    }
}

/// Logs any response carrying a 5xx status, with the request method and path.
/// Many handlers map internal errors to a bare `StatusCode::INTERNAL_SERVER_ERROR`,
/// which otherwise produces a 500 with no server-side trace — invisible during
/// incident response. This gives every 5xx at least a method+path+status line.
async fn log_server_errors(req: Request, next: Next) -> Response {
    let method = req.method().clone();
    let path = req.uri().path().to_owned();
    let response = next.run(req).await;
    let status = response.status();
    if status.is_server_error() {
        tracing::error!(
            method = %method,
            path = %path,
            status = status.as_u16(),
            "request returned 5xx"
        );
    }
    response
}

pub fn create_router(
    auth_service: Arc<AuthService>,
    cassandra: Arc<crate::database::cassandra::CassandraClient>,
    pg_pool: PgPool,
    pg_read_pool: PgPool,
    bot_cache: Arc<BotCacheValkey>,
) -> Router {
    let app_state = AppState {
        auth_service: auth_service.clone(),
        cassandra,
        pg_pool,
        pg_read_pool,
        bot_cache,
    };
    // Create public routes (no authentication required)
    // Fees use an inverted tiered performance-fee model (Starter 19.9% -> Fund 2.9%; enterprise custom)
    let public_routes = Router::new()
        .route("/health", get(health_check))
        .route("/api/auth/register", post(free_tier::register_free_tier))
        // Login belongs on the PUBLIC router.
        //
        // It was previously registered on `protected_routes`, which applies
        // `jwt_auth_middleware` to every route in the group — so signing in
        // required already being signed in, and a client with no token got
        // "Authentication required" instead of a session. The handler does its
        // own credential check and keeps its own per-fingerprint attempt
        // limiter, so nothing is loosened by moving it here.
        .route(
            "/api/auth/login",
            post(auth::login).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                auth::login_rate_limit_middleware,
            )),
        )
        // Fee and tier information (public)
        .route("/api/fees", get(public_trading::get_fee_info))
        .route("/api/tiers", get(free_tier::get_all_tiers_info))
        .route(
            "/api/tiers/capabilities",
            get(free_tier::get_tier_capabilities_matrix),
        )
        .route("/api/tiers/free", get(free_tier::get_free_tier_info))
        .route("/api/tiers/starter", get(free_tier::get_free_tier_info))
        .route("/api/products/catalog", get(product_api::list_products))
        // The chart reader's glossary. Public deliberately: it is static
        // reference text with no market data in it, the app caches it so the
        // education screen works offline, and gating it would only stop
        // someone looking up what a shape is while they are looking at one.
        //
        // It belongs on THIS router, not the protected one — that group
        // applies `jwt_auth_middleware` to everything in it, which is the same
        // trap that once put `/api/auth/login` behind a token.
        .route(
            "/api/chart-reader/education",
            get(chart_reader::get_education),
        )
        // The frontend notification scheduler generates one shared brief and
        // fans it out to opted-in Telegram/Discord users. This internal route
        // uses the deployment shared secret and deliberately bypasses a user's
        // personal market-analytics quota.
        .route(
            "/api/internal/market/reports/daily",
            get(alpha::internal_daily_brief),
        )
        .route(
            "/api/internal/market/reports/weekly",
            get(alpha::internal_weekly_brief),
        )
        // The reader itself, for the site's free online tools, where the
        // visitor has no account and so no tier meter. Gated by
        // INTERNAL_SYNC_SECRET inside the handler: the only caller is the
        // Frontend backend, which counts the anonymous quota (IP + signed
        // cookie) before it proxies here.
        .route(
            "/api/public/chart-reader/analyze",
            post(chart_reader::analyze_chart_photo_public)
                .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024)),
        )
        // Business access request intake
        .route(
            "/api/business/request",
            post(business::submit_business_request),
        )
        .route("/api/leads/events", post(lead_scoring::record_lead_event))
        // Public QR scan redirect: records a scan + drops an attribution cookie,
        // then 302s to the campaign target.
        .route("/r/{code}", get(qr_codes::redirect_and_track))
        // Public branding lookup (white-label tenants — the dashboard
        // fetches this at boot before any auth happens)
        .route(
            "/api/public/branding/{org_id}",
            get(branding::get_public_branding),
        )
        // SP metadata XML — public so the customer's IdP team can fetch
        // it without an AgonTrade account.
        .route(
            "/api/orgs/{org_id}/sso/saml/metadata.xml",
            get(saml::get_sp_metadata),
        )
        // SAML SSO login + ACS (Phase 2 — handshake).
        //
        // The login endpoint returns an auto-submitting HTML form that
        // sends the AuthnRequest to the IdP. The ACS endpoint receives
        // the IdP's signed SAMLResponse, verifies it, JIT-provisions
        // the user, sets the session cookie, and redirects.
        //
        // Both are intentionally on the *public* router — the user
        // isn't authenticated yet when they start the flow.
        .route("/api/orgs/{org_id}/sso/saml/login", get(saml::saml_login))
        .route("/api/orgs/{org_id}/sso/saml/acs", post(saml::saml_acs))
        // SAML Single Logout Service — the IdP POSTs the LogoutResponse
        // here. Unauthenticated (the access cookie is the thing we are
        // about to invalidate).
        .route("/api/orgs/{org_id}/sso/saml/sls", post(saml::saml_sls))
        // Public market data (no auth required)
        .route(
            "/api/public/tokens",
            get(public_trading::get_supported_tokens),
        )
        .route("/api/public/prices", get(public_trading::get_market_prices))
        .route("/api/public/gas", get(public_trading::get_gas_prices))
        .route(
            "/api/public/trading-presets/sources",
            get(copy_trading::list_public_copy_trading_sources_public),
        )
        .route(
            "/api/strategy-library",
            get(strategy_library::list_strategy_library),
        )
        // Inbound trade webhook receiver (TradingView / Pine Script alerts).
        //
        // Intentionally on the PUBLIC router: the sender is a third-party alert
        // service that cannot hold a JWT. The URL token IS the credential, and
        // the handler enforces its own per-token rate limit, replay guard and
        // optional HMAC before publishing onto the normal execution bus. See
        // `api::inbound_webhooks` — there is no execution shortcut here.
        .route(
            "/api/webhook/{token}",
            post(inbound_webhooks::receive_webhook),
        )
        .route("/api/public/quote", post(public_trading::get_quick_quote))
        .route(
            "/api/public/estimate",
            post(public_trading::estimate_transaction_cost),
        )
        // Public Solana swap endpoints (on-chain performance fee via Swap.rs program)
        .route("/api/solana/quote", post(solana_swaps::get_swap_quote))
        .route("/api/solana/swap", post(solana_swaps::execute_swap))
        .route(
            "/api/v1/solana/treasury",
            get(solana_treasury::get_solana_treasury),
        )
        .route("/api/solana/config", get(solana_state::get_protocol_config))
        .route("/api/solana/presets", get(solana_state::get_presets))
        .route(
            "/api/solana/vault/{owner}",
            get(solana_state::get_user_vault),
        )
        .route(
            "/api/solana/risk_config/{owner}",
            get(solana_state::get_risk_config),
        )
        .route(
            "/api/solana/build/init_vault",
            post(solana_user_actions::build_init_vault_tx),
        )
        .route(
            "/api/solana/build/deposit",
            post(solana_user_actions::build_deposit_tx),
        )
        .route(
            "/api/solana/build/withdraw",
            post(solana_user_actions::build_withdraw_tx),
        )
        .route(
            "/api/solana/build/update_risk_config",
            post(solana_user_actions::build_update_risk_config_tx),
        )
        .route(
            "/api/solana/build/relay_swap",
            post(solana_user_actions::build_relay_swap_tx),
        )
        .route(
            "/api/solana/submit_signed_tx",
            post(solana_user_actions::submit_signed_tx),
        )
        .route(
            "/api/solana/status/{signature}",
            get(solana_swaps::get_transaction_status),
        )
        // Public EVM swap endpoints (on-chain performance fee via smart contract)
        .route("/api/evm/chains", get(evm_swaps::get_supported_chains))
        .route("/api/evm/quote", post(evm_swaps::get_swap_quote))
        // Pools, depth and checks for a pair before swapping (read-only).
        .route("/api/evm/pool-check", get(pool_check::get_pool_check))
        // Graveyard Test: survivorship-free strategy gate for Solana tokens (read-only).
        .route("/api/graveyard/report", get(graveyard::get_report))
        .route("/api/graveyard/token/{mint}", get(graveyard::get_token))
        .route("/api/graveyard/wallet/{owner}", get(graveyard::get_wallet))
        .route("/api/evm/build-tx", post(evm_swaps::build_transaction))
        .route(
            "/api/evm/build-approve-tx",
            post(evm_swaps::build_approve_transaction),
        )
        .route("/api/evm/swap", post(evm_swaps::execute_swap))
        .route(
            "/api/evm/allowance/{chain}/{token}/{owner}",
            get(evm_swaps::get_token_allowance),
        )
        .route(
            "/api/evm/status/{chain}/{tx_hash}",
            get(evm_swaps::get_transaction_status),
        );

    // Create protected routes with JWT authentication and tier-based rate limiting
    // One meter for the whole market-analytics surface. Built once rather than
    // per route: `create_rate_limit_middleware` returns a fresh limiter each
    // call, and forty independent limiters on one feature would mean a user
    // could spend forty times their allowance by clicking around.
    let market_meter = middleware::from_fn_with_state(
        auth_service.clone(),
        create_rate_limit_middleware("market_analytics"),
    );

    let protected_routes = Router::new()
        // NOTE: /api/auth/login lives on `public_routes` — see the comment there.
        .route(
            "/api/internal/users/subscription-tier",
            post(users::internal_sync_subscription_tier),
        )
        .route(
            "/api/internal/users/mirror",
            post(users::internal_upsert_mirror_user),
        )
        .route(
            "/api/internal/strategy-verification",
            post(strategy_verification::verify_strategy),
        )
        // Re-run the research battery for catalog templates and persist the
        // reports; the public catalog derives its badges from these runs.
        // Same INTERNAL_SYNC_SECRET gate as the other internal endpoints.
        .route(
            "/api/internal/strategy-library/revalidate",
            post(strategy_library::revalidate_catalog),
        )
        // User management endpoints
        .route("/api/users", post(users::create_user))
        .route(
            "/api/users/me",
            get(users::get_current_user)
                .put(users::update_current_user)
                .delete(users::delete_current_user),
        )
        .route(
            "/api/users/me/risk-acknowledge",
            post(users::acknowledge_risk),
        )
        .route(
            "/api/users/me/volume-addons",
            get(users::get_volume_addon_options),
        )
        .route(
            "/api/users/me/volume-addons/purchase",
            post(users::purchase_volume_addon),
        )
        .route(
            "/api/users/me/volume-overage",
            post(users::update_volume_overage),
        )
        .route("/api/admin/users", get(users::admin_list_users))
        .route("/api/admin/users/{id}", get(users::admin_get_user))
        .route("/api/admin/users/{id}", put(users::admin_update_user))
        .route("/api/admin/users/{id}", delete(users::admin_delete_user))
        .route(
            "/api/admin/users/{id}/audit-events",
            get(users::admin_list_user_audit_events),
        )
        .route(
            "/api/admin/volume-addons",
            get(users::admin_list_volume_addons),
        )
        .route(
            "/api/admin/volume-addons/{code}",
            put(users::admin_upsert_volume_addon),
        )
        // Trackable marketing QR codes (scan + registration-conversion tracking)
        .route(
            "/api/admin/qr-codes",
            get(qr_codes::admin_list_qr_codes).post(qr_codes::admin_create_qr_code),
        )
        .route(
            "/api/admin/qr-codes/{id}",
            delete(qr_codes::admin_delete_qr_code),
        )
        .route(
            "/api/admin/qr-codes/{code}/svg",
            get(qr_codes::admin_get_qr_svg),
        )
        // Trading bot endpoints with tier-based limits
        .route(
            "/api/bots",
            get(trading_bots::list_bots).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_bots"),
            )),
        )
        .route(
            "/api/bots",
            post(trading_bots::create_bot).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("create_bot"),
            )),
        )
        .route("/api/bots/indicators", get(trading_bots::list_indicators))
        .route(
            "/api/bots/ml/features",
            get(trading_bots::get_ml_features).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("ml_access"),
            )),
        )
        .route(
            "/api/bots/{id}/ml/train",
            post(trading_bots::train_ml_model).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("ml_train"),
            )),
        )
        .route(
            "/api/bots/{id}/ml/predict",
            post(trading_bots::predict_ml).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("ml_predict"),
            )),
        )
        .route(
            "/api/bots/{id}/ml/status",
            get(trading_bots::get_ml_status).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("ml_access"),
            )),
        )
        .route(
            "/api/bots/{id}/ml/backtest",
            post(trading_bots::run_ml_backtest).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("ml_train"),
            )),
        )
        .route("/api/bots/{id}", get(trading_bots::get_bot))
        .route("/api/bots/{id}", put(trading_bots::update_bot))
        .route(
            "/api/bots/{id}/technical-indicators",
            get(trading_bots::get_latest_technical_indicators),
        )
        .route(
            "/api/bots/{id}/decisions",
            get(trading_bots::get_bot_decisions),
        )
        .route(
            "/api/bots/{id}",
            delete(trading_bots::delete_bot).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("delete_bot"),
            )),
        )
        .route("/api/bots/{id}/start", post(trading_bots::start_bot))
        .route("/api/bots/{id}/stop", post(trading_bots::stop_bot))
        .route("/api/bots/{id}/grid", get(trading_bots::get_grid_state))
        .route(
            "/api/bots/{id}/grid/reset",
            post(trading_bots::reset_grid_state),
        )
        .route(
            "/api/bots/{id}/market-making",
            get(trading_bots::get_mm_state),
        )
        .route(
            "/api/bots/{id}/market-making/reset",
            post(trading_bots::reset_mm_state),
        )
        .route(
            "/api/bots/{id}/donchian",
            get(trading_bots::get_donchian_state),
        )
        .route(
            "/api/bots/{id}/donchian/reset",
            post(trading_bots::reset_donchian_state),
        )
        .route(
            "/api/bots/{id}/performance",
            get(trading_bots::get_bot_performance),
        )
        // Rich per-bot analytics (PnL, returns, Sharpe, drawdown, monthly/annual)
        .route("/api/bots/{id}/metrics", get(performance::get_bot_metrics))
        // Account-wide performance aggregated across all of the caller's bots
        .route(
            "/api/account/performance",
            get(performance::get_account_performance),
        )
        // Lightweight cockpit summary: period P&L (today/7d/30d/all) + open
        // positions & exposure, aggregated across all of the caller's bots.
        .route(
            "/api/account/activity",
            get(performance::get_account_activity),
        )
        // Time-based analytics (equity curve, daily volume, hour/day buckets)
        .route(
            "/api/bots/{id}/analytics",
            get(performance::get_bot_analytics),
        )
        .route(
            "/api/account/analytics",
            get(performance::get_account_analytics),
        )
        // Bot terminal: whole fleet vs hold, pairs, correlation (one read).
        .route(
            "/api/account/bot-terminal",
            get(bot_terminal::get_bot_terminal),
        )
        // Shared catalog strategy x pair backtest grid.
        .route(
            "/api/strategy-matrix",
            get(bot_terminal::get_strategy_matrix),
        )
        .route(
            "/api/bots/manual-order",
            post(trading_bots::manual_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("manual_order"),
            )),
        )
        // Trading endpoints with strict tier-based limits
        .route(
            "/api/trading/buy",
            post(trading::buy_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/trading/sell",
            post(trading::sell_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("sell_trade"),
            )),
        )
        .route(
            "/api/trading/history/{bot_id}",
            get(trading::get_trading_history),
        )
        // Crypto-options endpoints (VRP signal, chain, intent, order routing)
        .route("/api/options/venues", get(options::get_venues))
        .route("/api/options/vrp", get(options::get_vrp))
        .route("/api/options/chain", get(options::get_chain))
        .route("/api/options/intent", get(options::get_intent))
        .route("/api/options/positions", get(options::get_positions))
        .route("/api/options/orders", get(options::get_orders))
        .route("/api/options/risk", get(options::get_risk))
        .route(
            "/api/options/hedge",
            post(options::hedge).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/options/positions/close",
            post(options::close_position).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/options/positions/roll",
            post(options::roll_position).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/options/order",
            post(options::place_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/options/order/multi",
            post(options::place_multi_leg).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/trading/gmx/prepare",
            post(trading::gmx_prepare_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        .route(
            "/api/trading/gmx/confirm",
            post(trading::gmx_confirm_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("buy_trade"),
            )),
        )
        // Credential vault endpoints
        .route("/api/credentials", post(credentials::create_credential))
        // Hyperliquid: wallet signs one agent approval → stored trade-only credential
        .route(
            "/api/brokers/hyperliquid/agent/prepare",
            post(hyperliquid_agent::prepare_agent),
        )
        .route(
            "/api/brokers/hyperliquid/agent/confirm",
            post(hyperliquid_agent::confirm_agent),
        )
        // Solana Perps: wallet signs one agent binding → stored credential
        .route(
            "/api/brokers/pacifica/agent/prepare",
            post(pacifica_agent::prepare_agent),
        )
        .route(
            "/api/brokers/pacifica/agent/confirm",
            post(pacifica_agent::confirm_agent),
        )
        .route("/api/credentials", get(credentials::list_credentials))
        .route(
            "/api/credentials/{id}/rotate",
            post(credentials::rotate_credential),
        )
        // Reveal exposes the decrypted credential to the credential's owner so
        // the dashboard can pre-populate the edit form. Vault.load_credentials
        // logs the access, and the auth middleware ensures the caller owns the
        // record.
        .route(
            "/api/credentials/{id}/reveal",
            get(credentials::reveal_credential),
        )
        .route(
            "/api/credentials/{id}",
            delete(credentials::revoke_credential),
        )
        // Exchange-count cap status (read-only, viewer or higher)
        .route(
            "/api/credentials/limits/exchanges",
            get(credentials::get_user_exchange_cap),
        )
        .route(
            "/api/orgs/{org_id}/limits/exchanges",
            get(credentials::get_org_exchange_cap),
        )
        // Internal-admin: set the org override (NULL clears it)
        .route(
            "/api/internal/orgs/{org_id}/limits/exchanges",
            put(credentials::set_org_exchange_cap),
        )
        // Per-org audit-retention policy (viewer read; internal admin write)
        .route(
            "/api/orgs/{org_id}/limits/retention",
            get(credentials::get_org_audit_retention),
        )
        .route(
            "/api/internal/orgs/{org_id}/limits/retention",
            put(credentials::set_org_audit_retention),
        )
        // Per-org end-user / sub-account count cap
        .route(
            "/api/orgs/{org_id}/limits/users",
            get(orgs::get_org_user_cap),
        )
        .route(
            "/api/internal/orgs/{org_id}/limits/users",
            put(orgs::set_org_user_cap),
        )
        // Live engine SLA (any authenticated caller)
        .route("/api/sla", get(sla::get_sla))
        // Per-org branding (white-label theming)
        .route(
            "/api/orgs/{org_id}/branding",
            get(branding::get_org_branding).put(branding::update_org_branding),
        )
        // Per-org API keys (SDK auth — long-lived bearer tokens)
        .route(
            "/api/orgs/{org_id}/api-keys",
            post(api_keys::create_api_key).get(api_keys::list_api_keys),
        )
        .route(
            "/api/orgs/{org_id}/api-keys/{key_id}",
            delete(api_keys::revoke_api_key),
        )
        // SAML SSO IdP config (Phase 1 — config plumbing)
        .route(
            "/api/orgs/{org_id}/sso/saml",
            get(saml::get_org_saml)
                .put(saml::upsert_org_saml)
                .patch(saml::patch_org_saml)
                .delete(saml::delete_org_saml),
        )
        // SAML Single Logout (Phase 3) — authenticated. Returns an
        // auto-submitting form that POSTs a LogoutRequest to the IdP's
        // SLO endpoint. The matching SLS endpoint (where the IdP POSTs
        // the LogoutResponse) is unauthenticated and lives on the
        // public router.
        .route("/api/orgs/{org_id}/sso/saml/logout", get(saml::saml_logout))
        // Trading desks (per-org sub-account buckets with their own
        // risk policies and bot attribution)
        .route(
            "/api/orgs/{org_id}/desks",
            post(desks::create_desk).get(desks::list_desks),
        )
        .route(
            "/api/orgs/{org_id}/desks/{desk_id}",
            get(desks::get_desk)
                .patch(desks::update_desk)
                .delete(desks::delete_desk),
        )
        .route(
            "/api/orgs/{org_id}/desks/{desk_id}/bots",
            get(desks::list_desk_bots).post(desks::assign_bot_to_desk),
        )
        .route(
            "/api/orgs/{org_id}/desks/{desk_id}/bots/{bot_id}",
            delete(desks::unassign_bot_from_desk),
        )
        // Fund (asset-manager) endpoints — manager-scoped, Fund-tier gated.
        .route(
            "/api/funds",
            post(funds::create_fund).get(funds::list_funds),
        )
        .route("/api/funds/{fund_id}", get(funds::get_fund))
        .route(
            "/api/funds/{fund_id}/managed-accounts",
            post(funds::add_managed_account).get(funds::list_managed_accounts),
        )
        .route(
            "/api/funds/{fund_id}/managed-accounts/{managed_account_id}/activate",
            post(funds::activate_managed_account),
        )
        .route(
            "/api/funds/{fund_id}/deployments",
            post(funds::create_deployment).get(funds::list_deployments),
        )
        .route(
            "/api/funds/{fund_id}/performance",
            get(funds::fund_performance),
        )
        // Investor accounting: per-investor attribution + exportable statements.
        .route("/api/funds/{fund_id}/investors", get(funds::fund_investors))
        .route(
            "/api/funds/{fund_id}/accounts/{managed_account_id}/statement",
            get(funds::account_statement),
        )
        .route(
            "/api/funds/{fund_id}/accounting",
            post(funds::record_period),
        )
        // Fee settlement: accrue → invoice → settle. The platform is the system
        // of record here, never the payment rail — see api/funds.rs.
        .route("/api/funds/payment-methods", get(funds::payment_methods))
        .route(
            "/api/funds/{fund_id}/accounts/{managed_account_id}/ledger",
            get(funds::account_ledger),
        )
        .route(
            "/api/funds/{fund_id}/accounts/{managed_account_id}/invoices",
            post(funds::issue_invoice),
        )
        .route("/api/funds/{fund_id}/invoices", get(funds::list_invoices))
        .route(
            "/api/funds/{fund_id}/invoices/{invoice_id}",
            get(funds::invoice_detail),
        )
        .route(
            "/api/funds/{fund_id}/invoices/{invoice_id}/payments",
            post(funds::record_payment),
        )
        .route(
            "/api/funds/{fund_id}/invoices/{invoice_id}/void",
            post(funds::void_invoice),
        )
        // Client-side consent/revoke (not Fund-tier gated; the client is any user).
        .route(
            "/api/managed-accounts/{managed_account_id}/consent",
            post(funds::grant_consent),
        )
        .route(
            "/api/managed-accounts/{managed_account_id}",
            delete(funds::revoke_managed_account),
        )
        // Risk management endpoints
        .route("/api/risk/limits", post(risk::upsert_risk_limits))
        .route("/api/risk/limits", get(risk::get_risk_limits))
        .route("/api/risk/reset-hard-halt", post(risk::reset_hard_halt))
        .route("/api/risk/cash-flows", post(risk::record_cash_flow))
        .route("/api/risk/cash-flows", get(risk::list_cash_flows))
        // Agon risk desk: events, the caller's opt-in, the settled scorecard
        .route("/api/agon/events", get(agon::list_events))
        .route("/api/agon/prefs", get(agon::get_prefs))
        .route("/api/agon/prefs", put(agon::put_prefs))
        .route("/api/agon/scorecard", get(agon::get_scorecard))
        .route("/api/agon/alerts", get(agon::get_alerts))
        .route("/api/agon/alerts", put(agon::put_alerts))
        .route("/api/agon/alerts", delete(agon::delete_alerts))
        .route("/api/agon/alerts/test", post(agon::test_alerts))
        .route("/api/agon/reductions", get(agon::list_reductions))
        .route("/api/agon/options", get(agon::options))
        .route("/api/agon/strategist/prefs", get(agon::get_strategist_prefs))
        .route("/api/agon/strategist/prefs", put(agon::put_strategist_prefs))
        .route("/api/agon/strategist/calls", get(agon::list_strategist_calls))
        .route("/api/agon/strategist/calls/{id}/accept", post(agon::accept_strategist_call))
        .route("/api/agon/strategist/calls/{id}/reject", post(agon::reject_strategist_call))
        .route("/api/agon/strategist/calls/{id}/revert", post(agon::revert_strategist_call))
        .route("/api/agon/strategist/scorecard", get(agon::strategist_scorecard))
        .route("/api/agon/strategist/catalog", get(agon::strategist_catalog))
        .route("/api/agon/trader", get(agon::get_trader))
        .route("/api/agon/trader", put(agon::put_trader))
        .route("/api/agon/trader/log", get(agon::trader_log))
        .route("/api/agon/value/bots", get(agon::value_bots))
        .route("/api/agon/value/summary", get(agon::value_summary))
        .route("/api/agon/trader/bots/{bot_id}/enable", post(agon::enable_ai_trader))
        .route("/api/agon/trader/bots/{bot_id}/disable", post(agon::disable_ai_trader))
        // Reporting & audit endpoints
        .route("/api/reports/trades", get(reports::export_trades_json))
        .route("/api/reports/trades.csv", get(reports::export_trades_csv))
        .route("/api/audit/events", get(audit::list_audit_events))
        .route(
            "/api/orders/{order_id}/lifecycle",
            get(audit::get_order_lifecycle),
        )
        .route("/api/bots/{bot_id}/orders", get(audit::list_bot_orders))
        // Organization endpoints
        .route("/api/orgs", post(orgs::create_org))
        .route("/api/orgs", get(orgs::list_orgs))
        .route("/api/orgs/{org_id}/members", get(orgs::list_members))
        .route("/api/orgs/{org_id}/members", post(orgs::add_member))
        .route(
            "/api/orgs/{org_id}/members/{member_id}",
            put(orgs::update_member),
        )
        .route(
            "/api/orgs/{org_id}/members/{member_id}",
            delete(orgs::remove_member),
        )
        // Org governance policy ("compliance as code"): four-eyes go-live,
        // minimum paper duration, live exchange/leverage gates. Reads are
        // member-visible; writes are org-Admin + Enterprise effective tier.
        .route(
            "/api/orgs/{org_id}/policy",
            get(governance::get_org_policy).put(governance::put_org_policy),
        )
        // Four-eyes sign-offs for Paper→Live strategy promotion.
        .route(
            "/api/orgs/{org_id}/strategy-approvals",
            post(governance::create_strategy_approval).get(governance::list_strategy_approvals),
        )
        // Org research workspace: the team view over members' strategies,
        // validation runs and datasets, with per-member attribution.
        .route(
            "/api/orgs/{org_id}/research-log",
            get(org_research::org_research_log),
        )
        .route(
            "/api/orgs/{org_id}/strategies",
            get(org_research::list_org_strategies),
        )
        .route(
            "/api/orgs/{org_id}/members/{owner_id}/strategies/{strategy_id}/runs",
            get(org_research::org_member_strategy_runs),
        )
        .route(
            "/api/orgs/{org_id}/datasets",
            get(org_research::list_org_datasets),
        )
        // Client-deliverable research report artifact (HTML; org white-label
        // branding applied when org_id is supplied).
        .route(
            "/api/research-report/export",
            get(report_export::export_research_report),
        )
        // Org audit trail: SIEM-ready export + provable tamper-evidence.
        .route(
            "/api/orgs/{org_id}/audit/export",
            get(audit::export_org_audit),
        )
        .route(
            "/api/orgs/{org_id}/audit/verify-chain",
            get(audit::verify_org_audit_chain),
        )
        // Per-org SLA report (engine uptime + this org's order latency).
        .route("/api/orgs/{org_id}/sla", get(sla::get_org_sla))
        // SCIM 2.0 provisioning (Users) — IdP-driven org membership.
        .route(
            "/api/orgs/{org_id}/scim/v2/Users",
            get(scim::list_users).post(scim::create_user),
        )
        .route(
            "/api/orgs/{org_id}/scim/v2/Users/{member_id}",
            get(scim::get_user)
                .patch(scim::patch_user)
                .put(scim::patch_user)
                .delete(scim::delete_user),
        )
        // Webhook subscriptions (org-scoped)
        .route(
            "/api/orgs/{org_id}/webhooks",
            post(webhooks::create_webhook).get(webhooks::list_webhooks),
        )
        .route(
            "/api/orgs/{org_id}/webhooks/{webhook_id}",
            get(webhooks::get_webhook)
                .patch(webhooks::update_webhook)
                .delete(webhooks::delete_webhook),
        )
        .route(
            "/api/orgs/{org_id}/webhooks/{webhook_id}/rotate-secret",
            post(webhooks::rotate_webhook_secret),
        )
        .route(
            "/api/orgs/{org_id}/webhooks/{webhook_id}/test",
            post(webhooks::test_ping_webhook),
        )
        .route(
            "/api/orgs/{org_id}/webhooks/{webhook_id}/deliveries",
            get(webhooks::list_deliveries),
        )
        .route(
            "/api/orgs/{org_id}/webhooks/deliveries/{delivery_id}/retry",
            post(webhooks::requeue_delivery),
        )
        // Monte Carlo simulation endpoints with tier-based limits
        .route(
            "/api/monte-carlo",
            post(monte_carlo::create_simulation).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("monte_carlo_simulations"),
            )),
        )
        .route("/api/monte-carlo/{id}", get(monte_carlo::get_simulation))
        .route(
            "/api/monte-carlo/bot/{bot_id}",
            get(monte_carlo::list_bot_simulations),
        )
        // Research data layer: dataset catalog, productized IC feature screen,
        // user CSV dataset uploads (raw text/csv body; per-tier caps enforced
        // in the handler — the route-level body limit is just the ceiling).
        .route("/api/research/catalog", get(research_data::get_catalog))
        .route(
            "/api/research/feature-screen",
            post(research_data::feature_screen).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("backtests"),
            )),
        )
        .route(
            "/api/datasets",
            post(research_data::upload_dataset)
                .get(research_data::list_datasets)
                .layer(axum::extract::DefaultBodyLimit::max(110_000_000)),
        )
        .route("/api/datasets/{id}", delete(research_data::delete_dataset))
        // Backtest endpoints with tier-based limits
        .route(
            "/api/backtests",
            post(backtest::create_backtest).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("backtests"),
            )),
        )
        .route("/api/backtests/{id}", get(backtest::get_backtest))
        .route(
            "/api/backtests/bot/{bot_id}",
            get(backtest::list_bot_backtests),
        )
        // Walk-forward robustness analysis (rolling K-segment OOS test).
        // Shares the backtests rate-limit bucket since each call is K backtests.
        .route(
            "/api/walk-forward",
            post(walk_forward::create_walk_forward).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("backtests"),
            )),
        )
        .route(
            "/api/walk-forward/bot/{bot_id}",
            get(walk_forward::list_bot_walk_forwards),
        )
        // Unified research report: backtest + walk-forward + Monte Carlo +
        // costs composed into one immutable artifact with an APPROVED /
        // REJECTED / NEEDS_MORE_DATA decision. Heaviest research call, so it
        // shares the backtests rate-limit bucket.
        .route(
            "/api/research-report",
            post(research_report::create_research_report).route_layer(
                middleware::from_fn_with_state(
                    auth_service.clone(),
                    create_rate_limit_middleware("backtests"),
                ),
            ),
        )
        // ── Strategy entities: the research-platform lifecycle spine.
        // research → validated → paper → live → deprecated, enforced
        // server-side; validation evidence is persisted, immutable and tied
        // to the exact config hash it was produced from.
        .route(
            "/api/strategies",
            post(strategies::create_strategy).get(strategies::list_strategies),
        )
        .route(
            "/api/strategies/{id}",
            get(strategies::get_strategy).patch(strategies::update_strategy),
        )
        .route(
            "/api/strategies/{id}/transition",
            post(strategies::transition_strategy),
        )
        .route(
            "/api/strategies/{id}/events",
            get(strategies::list_strategy_events),
        )
        .route(
            "/api/strategies/{id}/runs",
            get(strategies::list_strategy_runs),
        )
        // Searchable research log: every validation run across the user's
        // strategies, filterable — rejected research included by design.
        .route("/api/research-log", get(strategies::research_log))
        // Broker endpoints with market data limits
        .route("/api/brokers", get(broker_endpoints::get_supported_brokers))
        .route(
            "/api/brokers/symbols",
            get(broker_endpoints::get_broker_symbols),
        )
        .route(
            "/api/brokers/onchain/symbols",
            get(broker_endpoints::get_onchain_symbols),
        )
        .route(
            "/api/brokers/market-data",
            get(broker_endpoints::get_market_data).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_market_data"),
            )),
        )
        .route(
            "/api/brokers/leverage",
            post(broker_endpoints::set_leverage),
        )
        // Market scanner / screener. The scan endpoint fans out kline fetches
        // across a tier-budgeted universe, so it is metered on the same
        // data-heavy bucket as market-data reads; the universe descriptor is a
        // cheap GET and is not metered.
        .route(
            "/api/scanner/scan",
            post(scanner::scan_markets).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_market_data"),
            )),
        )
        // Evidence-first setup detector. It uses the same bounded public-data
        // fan-out and tier universe as the indicator screener.
        .route(
            "/api/setup-scanner/scan",
            post(scanner::scan_setups).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_market_data"),
            )),
        )
        .route("/api/scanner/universe", get(scanner::get_scan_universe))
        // Chart-photo reader. The body is decoded, measured and dropped in
        // memory; neither the photo, its metadata, nor the extracted series is
        // persisted anywhere (see api::chart_reader).
        //
        // `analyze` is the expensive one — it decodes an image and runs the
        // extraction pipeline — so it carries the per-tier meter. `scan`
        // re-runs indicators on a series the client already holds and is
        // metered on the ordinary market-data bucket. `capabilities` is a
        // static descriptor and is not metered.
        .route(
            "/api/chart-reader/analyze",
            post(chart_reader::analyze_chart_photo)
                .route_layer(middleware::from_fn_with_state(
                    auth_service.clone(),
                    create_rate_limit_middleware("chart_reader"),
                ))
                .layer(axum::extract::DefaultBodyLimit::max(8 * 1024 * 1024)),
        )
        .route(
            "/api/chart-reader/scan",
            post(chart_reader::scan_chart_series).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_market_data"),
            )),
        )
        .route(
            "/api/chart-reader/capabilities",
            get(chart_reader::get_capabilities),
        )
        // ------------------------------------------------------------------
        // Market analytics (`crate::market`).
        //
        // Every one of these is a read of public venue data. They share one
        // meter (`market_analytics`) because they share one cost driver — the
        // upstream fan-out — and the TTL cache in `market::cache` is what
        // keeps a heatmap over 200 symbols from becoming 200 requests per
        // viewer.
        // ------------------------------------------------------------------
        .route("/api/market/capabilities", get(alpha::capabilities))
        .route(
            "/api/market/heatmap/rsi",
            get(alpha::rsi_heatmap).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/heatmap/ema",
            get(alpha::ema_heatmap).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/heatmap/funding",
            get(alpha::funding_heatmap).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/heatmap/funding-zscore",
            get(alpha::funding_zscore_heatmap).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/heatmap/long-short",
            get(alpha::long_short_heatmap).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/whale-retail",
            get(alpha::whale_retail_delta).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/correlation",
            get(alpha::correlation_matrix).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/altcoin-index",
            get(alpha::altcoin_index).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/sessions",
            get(alpha::session_analysis).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/distribution",
            get(alpha::return_distribution).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/open-interest",
            get(alpha::open_interest).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/funding",
            get(alpha::funding).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/funding/prediction",
            get(alpha::funding_prediction).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/funding/venues",
            get(alpha::funding_venues).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/taker-flow",
            get(alpha::taker_flow).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/cvd",
            get(alpha::cvd).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/volume-profile",
            get(alpha::volume_profile).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/footprint",
            get(alpha::footprint).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/depth",
            get(alpha::depth).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/orderflow-screener",
            get(alpha::orderflow_screener).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/liquidations/levels",
            get(alpha::liquidation_levels).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/liquidations/cascade",
            get(alpha::liquidation_cascade).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/liquidations/observed",
            get(alpha::liquidations_observed).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/liquidations/leaderboard",
            get(alpha::liquidation_leaderboard).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/whales/radar",
            get(alpha::whale_radar).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/whales/xray",
            get(alpha::position_xray).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/onchain",
            get(alpha::onchain).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/sentiment",
            get(alpha::sentiment).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/news",
            get(alpha::market_news).route_layer(market_meter.clone()),
        )
        // AI brief on the trading AI's model key; `enabled: false` without one.
        .route(
            "/api/market/news/ai/status",
            get(alpha::ai_news_status).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/news/ai",
            get(alpha::ai_news_brief).route_layer(market_meter.clone()),
        )
        // POST because the body is arbitrary text the caller chose. It exists so
        // the tone classifier can be checked against text a reader picks rather
        // than only against the feed.
        .route(
            "/api/market/news/tone",
            post(alpha::score_headlines).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/listings",
            get(alpha::new_listings).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/trending",
            get(alpha::trending).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/oi-momentum",
            get(alpha::oi_momentum).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/tools/stop-target",
            get(alpha::stop_target_finder).route_layer(market_meter.clone()),
        )
        // POST, because the body carries account equity, which has no business
        // in a URL, a proxy log or a browser history.
        .route(
            "/api/market/tools/position-size",
            post(alpha::position_sizing).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/tools/stop-hunt",
            get(alpha::stop_hunt).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/tools/exchange-race",
            get(alpha::exchange_race).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/tools/lead-lag",
            get(alpha::lead_lag).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/signals",
            get(alpha::quant_signals).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/reports/daily",
            get(alpha::daily_brief).route_layer(market_meter.clone()),
        )
        .route(
            "/api/market/reports/weekly",
            get(alpha::weekly_brief).route_layer(market_meter.clone()),
        )
        .route("/api/market/alerts", get(alpha::alert_catalogue))
        // Recorded OI/liquidation context for the market-intelligence workspace.
        // This reads only the collector's local files and reports coverage and
        // staleness explicitly rather than manufacturing a market-data feed.
        .route(
            "/api/market-intelligence/overview",
            get(market_intelligence::get_overview).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("get_market_data"),
            )),
        )
        // Event-based triggers: "when <indicator condition>, notify or trade".
        .route(
            "/api/triggers",
            post(triggers::create_trigger).get(triggers::list_triggers),
        )
        .route(
            "/api/triggers/{trigger_id}",
            put(triggers::update_trigger).delete(triggers::delete_trigger),
        )
        // Self-serve free trial (one per account; rides tier_expires_at).
        .route("/api/trial/status", get(trials::get_trial_status))
        .route("/api/trial/start", post(trials::start_trial))
        // Per-user feature availability — the frontend reads this to render
        // locked/unlocked states and upgrade badges for the gated features.
        .route("/api/features", get(free_tier::get_my_features))
        .route(
            "/api/brokers/positions",
            get(broker_endpoints::get_positions),
        )
        // Authenticated Solana swap endpoints (analytics and history)
        .route(
            "/api/solana/history",
            get(solana_swaps::get_user_swap_history),
        )
        .route(
            "/api/solana/analytics",
            get(solana_swaps::get_user_analytics),
        )
        // Authenticated EVM swap endpoints (analytics and history)
        .route("/api/evm/history", get(evm_swaps::get_user_swap_history))
        .route("/api/evm/analytics", get(evm_swaps::get_user_analytics))
        // Starter tier usage tracking
        .route("/api/tier/usage", get(free_tier::get_free_tier_usage))
        .route("/api/leads/me", get(lead_scoring::get_my_lead_score))
        .route("/api/leads/top", get(lead_scoring::list_hot_leads))
        // Limit Orders endpoints with tier-based limits
        .route(
            "/api/limit-orders",
            post(limit_orders::create_limit_order).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("active_limit_orders"),
            )),
        )
        .route("/api/limit-orders", get(limit_orders::list_limit_orders))
        .route("/api/limit-orders/{id}", get(limit_orders::get_limit_order))
        .route(
            "/api/limit-orders/{id}",
            put(limit_orders::update_limit_order),
        )
        .route(
            "/api/limit-orders/{id}",
            delete(limit_orders::delete_limit_order),
        )
        // Inbound trade webhooks — management side. The receiver itself lives
        // on the public router; these endpoints mint, list and revoke the
        // tokens that authenticate it.
        .route(
            "/api/bot-webhooks",
            post(inbound_webhooks::create_webhook_token).get(inbound_webhooks::list_webhook_tokens),
        )
        .route(
            "/api/bot-webhooks/{token_id}",
            delete(inbound_webhooks::revoke_webhook_token),
        )
        // DCA Strategy endpoints with tier-based limits
        .route(
            "/api/dca",
            post(dca::create_dca_strategy).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("active_dca_strategies"),
            )),
        )
        .route("/api/dca", get(dca::list_dca_strategies))
        .route("/api/dca/{id}", get(dca::get_dca_strategy))
        .route("/api/dca/{id}", put(dca::update_dca_strategy))
        .route("/api/dca/{id}", delete(dca::delete_dca_strategy))
        // Portfolio Management endpoints
        .route("/api/portfolio", get(portfolio::get_portfolio_summary))
        .route(
            "/api/portfolio/opportunities",
            get(portfolio::scan_portfolio_opportunities),
        )
        .route(
            "/api/portfolio/opportunities/simulate",
            post(portfolio::simulate_portfolio_opportunity),
        )
        .route("/api/portfolio/sync", post(portfolio::sync_portfolio))
        .route(
            "/api/portfolio/sources",
            post(portfolio::add_portfolio_source).get(portfolio::list_portfolio_sources),
        )
        .route(
            "/api/portfolio/sources/{source_id}",
            get(portfolio::get_portfolio_source)
                .put(portfolio::update_portfolio_source)
                .delete(portfolio::delete_portfolio_source),
        )
        .route(
            "/api/portfolio/sources/{source_id}/sync",
            post(portfolio::sync_one_portfolio_source),
        )
        .route("/api/portfolio/holdings", get(portfolio::list_holdings))
        .route(
            "/api/portfolio/holdings/{holding_id}",
            get(portfolio::get_holding)
                .patch(portfolio::patch_holding_override)
                .delete(portfolio::delete_holding),
        )
        .route(
            "/api/portfolio/onchain/investments",
            post(portfolio::add_onchain_investment),
        )
        .route(
            "/api/portfolio/onchain/investments",
            get(portfolio::list_onchain_investments),
        )
        .route(
            "/api/portfolio/onchain/investments/{investment_id}",
            get(portfolio::get_onchain_investment)
                .put(portfolio::update_onchain_investment)
                .delete(portfolio::delete_onchain_investment),
        )
        .route(
            "/api/portfolio/onchain/investments/{investment_id}/close",
            post(portfolio::close_onchain_investment),
        )
        // Dynamic Portfolio Rebalance endpoints
        .route("/api/rebalance", post(rebalance::create_rebalance_plan))
        .route("/api/rebalance", get(rebalance::list_rebalance_plans))
        .route("/api/rebalance/{id}", get(rebalance::get_rebalance_plan))
        .route("/api/rebalance/{id}", put(rebalance::update_rebalance_plan))
        .route(
            "/api/rebalance/{id}",
            delete(rebalance::delete_rebalance_plan),
        )
        .route(
            "/api/rebalance/{id}/execute",
            post(rebalance::execute_rebalance_plan),
        )
        // Trading Presets endpoints with tier-based limits.
        // (Formerly "copy-trading" — these apply a pre-validated preset
        // strategy config to the user's account. The /api/copy-trading/*
        // namespace is now reserved for real exchange lead-trader copying.)
        .route(
            "/api/trading-presets",
            post(copy_trading::create_copy_trading_config).route_layer(
                middleware::from_fn_with_state(
                    auth_service.clone(),
                    create_rate_limit_middleware("copy_trading_wallets"),
                ),
            ),
        )
        .route(
            "/api/trading-presets",
            get(copy_trading::list_copy_trading_configs),
        )
        .route(
            "/api/trading-presets/sources",
            get(copy_trading::list_public_copy_trading_sources),
        )
        .route(
            "/api/trading-presets/sources/{source_bot_id}/apply",
            post(copy_trading::follow_public_copy_trading_source),
        )
        // Featured preset: takes the strategy id from the
        // featured_leaders registry (same id surfaced by the
        // /api/marketplace/featured-leaders endpoint), picks one of the
        // user's saved broker keys whose broker class matches the
        // strategy, and creates a trading_bots row pre-wired with the
        // preset's symbol / timeframe / EMA params.
        .route(
            "/api/trading-presets/featured/{leader_id}/apply",
            post(copy_trading::follow_featured_leader),
        )
        .route(
            "/api/trading-presets/{id}",
            get(copy_trading::get_copy_trading_config),
        )
        .route(
            "/api/trading-presets/{id}",
            put(copy_trading::update_copy_trading_config),
        )
        .route(
            "/api/trading-presets/{id}",
            delete(copy_trading::delete_copy_trading_config),
        )
        // Real copy trading: follow live exchange lead traders (OKX / Bitget …)
        // and mirror their positions into the user's own account.
        .route(
            "/api/copy-trading/leaders",
            get(copytrade_live::list_leaders),
        )
        .route(
            "/api/copy-trading/leaders/{exchange}/{uid}",
            get(copytrade_live::get_leader_detail),
        )
        .route(
            "/api/copy-trading/subscriptions",
            post(copytrade_live::create_subscription).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("copy_trading_wallets"),
            )),
        )
        .route(
            "/api/copy-trading/subscriptions",
            get(copytrade_live::list_subscriptions),
        )
        .route(
            "/api/copy-trading/subscriptions/{id}",
            get(copytrade_live::get_subscription),
        )
        .route(
            "/api/copy-trading/subscriptions/{id}",
            put(copytrade_live::update_subscription),
        )
        .route(
            "/api/copy-trading/subscriptions/{id}",
            delete(copytrade_live::delete_subscription),
        )
        // Sniper endpoints with tier-based limits
        .route(
            "/api/sniper",
            post(sniper::create_sniper_config).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                create_rate_limit_middleware("active_sniper_configs"),
            )),
        )
        .route("/api/sniper", get(sniper::list_sniper_configs))
        .route("/api/sniper/{id}", get(sniper::get_sniper_config))
        .route("/api/sniper/{id}", put(sniper::update_sniper_config))
        .route("/api/sniper/{id}", delete(sniper::delete_sniper_config))
        // Productized API sales controls (wallet + API keys)
        .route(
            "/api/products/keys",
            post(product_api::create_api_key).get(product_api::list_api_keys),
        )
        .route(
            "/api/products/keys/{key_id}",
            delete(product_api::revoke_api_key),
        )
        .route("/api/products/credits", get(product_api::get_credit_wallet))
        .route(
            "/api/products/credits/purchase",
            post(product_api::purchase_credits),
        )
        // Apply JWT authentication middleware to all protected routes
        .route_layer(middleware::from_fn(admin_change_audit_middleware))
        .route_layer(middleware::from_fn_with_state(
            auth_service.clone(),
            jwt_auth_middleware,
        ));

    // Dedicated product access routes:
    // - JWT bearer token => full product workflow access (no credits charged)
    // - API key (x-api-key / Authorization: ApiKey) => shared wallet credits charged
    let product_credit_routes = Router::new()
        .route(
            "/api/products/dex/evm/quote",
            post(evm_swaps::get_swap_quote).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_DEX_AGGREGATOR,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/dex/solana/quote",
            post(solana_swaps::get_swap_quote).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_DEX_AGGREGATOR,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/portfolio/summary",
            get(portfolio::get_portfolio_summary).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_PORTFOLIO,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/portfolio/sync",
            post(portfolio::sync_portfolio).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_PORTFOLIO,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/monte-carlo",
            post(monte_carlo::create_simulation).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/monte-carlo/{id}",
            get(monte_carlo::get_simulation).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/monte-carlo/bot/{bot_id}",
            get(monte_carlo::list_bot_simulations).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/backtests",
            post(backtest::create_backtest).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/backtests/{id}",
            get(backtest::get_backtest).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/backtests/bot/{bot_id}",
            get(backtest::list_bot_backtests).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/feature-screen",
            post(research_data::feature_screen).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        )
        .route(
            "/api/products/research/catalog",
            get(research_data::get_catalog).route_layer(middleware::from_fn_with_state(
                auth_service.clone(),
                product_api::create_product_access_middleware(
                    product_api::PRODUCT_RESEARCH,
                    product_api::DEFAULT_CREDITS_PER_CALL,
                ),
            )),
        );

    // Combine public and protected routes
    Router::new()
        .merge(public_routes)
        .merge(protected_routes)
        .merge(product_credit_routes)
        // Log any 5xx so handlers that map errors to a bare
        // INTERNAL_SERVER_ERROR don't fail silently (see log_server_errors).
        .layer(middleware::from_fn(log_server_errors))
        .layer(Extension(app_state.clone()))
        .with_state(app_state)
        .layer(crate::security::http_cors_layer())
        // Turn any handler panic into a logged 500 response instead of killing the task.
        // This is a last-resort containment layer — real unwrap/expect fixes still belong in
        // the handlers themselves; this just prevents a single malformed request from taking
        // down the whole service.
        .layer(CatchPanicLayer::custom(handle_handler_panic))
}

fn handle_handler_panic(err: Box<dyn std::any::Any + Send + 'static>) -> Response {
    let message = if let Some(s) = err.downcast_ref::<String>() {
        s.as_str()
    } else if let Some(s) = err.downcast_ref::<&'static str>() {
        s
    } else {
        "unknown panic payload"
    };
    error!("handler panicked: {}", message);
    (
        StatusCode::INTERNAL_SERVER_ERROR,
        Json(json!({
            "error": "internal server error",
        })),
    )
        .into_response()
}

async fn admin_change_audit_middleware(
    Extension(app_state): Extension<AppState>,
    request: Request,
    next: Next,
) -> Result<Response, StatusCode> {
    let claims = request.extensions().get::<Claims>().cloned();
    let internal_admin = request
        .extensions()
        .get::<InternalAdminAccess>()
        .copied()
        .unwrap_or_default();
    let method = request.method().clone();
    let path = request.uri().path().to_string();
    let response = next.run(request).await;

    let is_mutating_method = matches!(
        method,
        axum::http::Method::POST
            | axum::http::Method::PUT
            | axum::http::Method::PATCH
            | axum::http::Method::DELETE
    );

    if response.status().is_success() && is_mutating_method {
        if let Some(claims) = claims {
            if internal_admin.0 {
                if let Ok(actor_id) = Uuid::parse_str(&claims.sub) {
                    if let Err(err) = sqlx::query(
                        r#"
                        INSERT INTO audit_events (user_id, event_id, actor_id, action, resource, metadata, created_at)
                        VALUES ($1, $2, $3, $4, $5, $6, NOW())
                        "#,
                    )
                    .bind(actor_id)
                    .bind(Uuid::new_v4())
                    .bind(Some(actor_id))
                    .bind("admin_change")
                    .bind(&path)
                    .bind(json!({
                        "http_method": method.as_str(),
                        "status_code": response.status().as_u16(),
                        "internal_admin": true,
                    }))
                    .execute(&app_state.pg_pool)
                    .await
                    {
                        warn!(
                            "Failed to persist admin change audit event for {} {}: {}",
                            method,
                            path,
                            err
                        );
                    }
                }
            }
        }
    }

    Ok(response)
}

async fn health_check() -> Json<Value> {
    Json(json!({
        "status": "healthy",
        "service": "AgonTrade Trading Bot Platform",
        "motto": "Trading bots for a new era",
        "timestamp": chrono::Utc::now()
    }))
}
