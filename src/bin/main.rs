use agontrade::*;

use anyhow::Result;
use axum::{
    extract::Extension,
    middleware,
    routing::get,
    Router,
};
use axum::http::{HeaderValue, Method};
use dotenvy::dotenv;
use std::{env, sync::Arc};
use tokio::sync::broadcast;
use tower_http::cors::{Any, CorsLayer};
use tracing::{error, info, warn};
use tracing_subscriber::fmt;
use tonic::transport::Server;

use crate::{
    api::create_router,
    trading::engine::TradingEngine,
    websocket::{websocket_handler, market_data_ws_handler, public_copy_source_ws_handler},
    security::auth::{jwt_auth_middleware, AuthService},
    database::{cassandra::CassandraClient, ValkeyClient, BotCacheValkey},
    grpc,
    api::AppState,
    graphql,
};

/// Sized from the container's CPU quota rather than the host core count —
/// see `utils::runtime`. `#[tokio::main]` cannot express this, so the runtime
/// is built by hand and `run` holds what used to be `main`'s body.
fn main() -> Result<()> {
    // Tracing first: the runtime builder logs the sizing decision it made.
    fmt::init();
    let runtime = agontrade::utils::runtime::build()?;
    runtime.block_on(run())
}

async fn run() -> Result<()> {

    // Load environment variables
    dotenv().ok();

    // Error tracking. Held for the lifetime of main so the panic integration
    // (which captures spawned-worker crashes) and the background transport stay
    // alive. No-op when SENTRY_DSN is unset.
    let _sentry_guard = match env::var("SENTRY_DSN").ok().filter(|v| !v.trim().is_empty()) {
        Some(dsn) => {
            let environment = env::var("SENTRY_ENVIRONMENT").unwrap_or_else(|_| "production".to_string());
            let traces_sample_rate: f32 = env::var("SENTRY_TRACES_SAMPLE_RATE")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0);
            let guard = sentry::init((
                dsn,
                sentry::ClientOptions {
                    release: sentry::release_name!(),
                    environment: Some(environment.into()),
                    traces_sample_rate,
                    ..Default::default()
                },
            ));
            info!("🛡️ Sentry error tracking initialized");
            Some(guard)
        }
        None => {
            info!("Sentry disabled (SENTRY_DSN unset)");
            None
        }
    };

    info!("🚀 Starting AgonTrade Bot Platform - Trading bots for a new era");

    // Optional migrations-only mode for CI/deployment jobs
    let migrations_only = env::var("RUN_MIGRATIONS_ONLY")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    // Initialize Postgres for auth/admin/payment/history domains.
    let database_url = env::var("POSTGRES_DATABASE_URL")
        .or_else(|_| env::var("DATABASE_URL"))
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:5432/agontrade".to_string());
    let pg_pool = crate::database::create_pool(&database_url)
        .await
        .map_err(|e| {
            error!("Failed to connect to Postgres: {:?}", e);
            e
        })?;
    let (mut pg_read_pool, replica_is_configured) = if let Ok(replica_url) = env::var("POSTGRES_READ_REPLICA_URL")
        .or_else(|_| env::var("POSTGRES_REPLICA_DATABASE_URL"))
    {
        info!("🔎 Connecting to Postgres read replica");
        let pool = crate::database::create_pool(&replica_url)
            .await
            .map_err(|e| {
                error!("Failed to connect to Postgres read replica: {:?}", e);
                e
            })?;
        (pool, true)
    } else {
        info!("ℹ️ No Postgres read replica configured, using primary for reads");
        (pg_pool.clone(), false)
    };
    crate::database::initialize_postgres_schema(&pg_pool)
        .await
        .map_err(|e| {
            error!("Failed to initialize Postgres schema: {:?}", e);
            e
        })?;
    if replica_is_configured {
        let strict_sync = env::var("POSTGRES_STRICT_REPLICA_CONSISTENCY")
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        match crate::database::validate_replication_topology(&pg_pool, &pg_read_pool, strict_sync)
            .await
        {
            Ok(()) => {}
            Err(err) if !strict_sync => {
                warn!(
                    "Postgres replication topology validation failed in non-strict mode: {:?}. Falling back to primary pool for reads.",
                    err
                );
                pg_read_pool = pg_pool.clone();
            }
            Err(err) => {
                error!("Postgres replication topology validation failed: {:?}", err);
                return Err(err);
            }
        }
    }
    if migrations_only {
        info!("✅ Postgres schema initialized, exiting due to RUN_MIGRATIONS_ONLY");
        return Ok(());
    }

    // Initialize authentication service with database.
    //
    // JWT_ACCESS_SECRET signs every access token, so a missing/weak value is a
    // hard security failure. Fail closed in production: refuse to boot rather
    // than silently signing tokens with a well-known placeholder. Only a
    // non-production environment (SENTRY_ENVIRONMENT = dev/development/local/test,
    // which also defaults to "production" when unset) is allowed a dev fallback.
    let jwt_secret = match env::var("JWT_ACCESS_SECRET")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
    {
        Some(secret) if secret.len() >= 32 => secret,
        Some(_) => {
            return Err(anyhow::anyhow!(
                "JWT_ACCESS_SECRET is set but too short (need >= 32 chars); refusing to start"
            ));
        }
        None => {
            let environment =
                env::var("SENTRY_ENVIRONMENT").unwrap_or_else(|_| "production".to_string());
            let is_dev = matches!(
                environment.trim().to_ascii_lowercase().as_str(),
                "dev" | "development" | "local" | "test"
            );
            if !is_dev {
                return Err(anyhow::anyhow!(
                    "JWT_ACCESS_SECRET is not set (environment = {environment}); refusing to start in production"
                ));
            }
            info!("⚠️  JWT_ACCESS_SECRET not set; using dev-only placeholder (environment = {environment})");
            "dev_only_placeholder_jwt_access_secret_change_me".to_string()
        }
    };
    let cassandra_nodes = env::var("CASSANDRA_NODES")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_string());
    let cassandra_keyspace = env::var("CASSANDRA_KEYSPACE")
        .unwrap_or_else(|_| "agontrade".to_string());
    let cassandra_nodes: Vec<String> = cassandra_nodes
        .split(',')
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect();

    info!("🔌 Connecting to Cassandra at {:?}", cassandra_nodes);
    let cassandra = Arc::new(
        CassandraClient::new(cassandra_nodes, &cassandra_keyspace)
            .await
            .map_err(|e| {
                error!("Failed to connect to Cassandra: {:?}", e);
                e
            })?,
    );

    // Initialize Valkey client for distributed bot coordination
    let valkey = Arc::new(
        ValkeyClient::from_env()
            .await
            .map_err(|e| {
                error!("Failed to connect to Valkey: {:?}", e);
                e
            })?,
    );
    let auth_service = Arc::new(AuthService::new(
        jwt_secret,
        cassandra.clone(),
        pg_pool.clone(),
        pg_read_pool.clone(),
        valkey.clone(),
    ));
    info!("🔐 Authentication service initialized with Valkey-backed rate limiting");

    // Optional cleanup: counters don't support TTL, so allow resetting them on startup.
    let reset_counters = env::var("RESET_COUNTERS_ON_START")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if reset_counters {
        info!("🧹 RESET_COUNTERS_ON_START=1: truncating bot_performance_counters");
        cassandra
            .truncate_bot_counters()
            .await
            .map_err(|e| {
                error!("Failed to truncate bot_performance_counters: {:?}", e);
                e
            })?;
    }

    // Create broadcast channel for WebSocket communication
    let (broadcast_tx, _) = broadcast::channel(1000);

    let bot_cache = Arc::new(BotCacheValkey::new(valkey.clone()));
    let app_state = AppState {
        auth_service: auth_service.clone(),
        cassandra: cassandra.clone(),
        pg_pool: pg_pool.clone(),
        pg_read_pool: pg_read_pool.clone(),
        bot_cache: bot_cache.clone(),
    };

    match crate::api::copy_trading::ensure_public_copy_source_bots(&app_state).await {
        Ok(sources) => info!(
            "✅ Public copy-trading source bots ready: {} active predefined bots",
            sources.len()
        ),
        Err(status) => warn!(
            "⚠️ Public copy-trading source bot seeding failed with status {}",
            status.as_u16()
        ),
    }

    // Initialize trading engine
    info!("🤖 Initializing trading engine...");
    let use_predefined = env::var("USE_PREDEFINED_BROKER")
        .unwrap_or_else(|_| "false".to_string())
        .parse()
        .unwrap_or(false);
    let trading_engine = TradingEngine::new(
        broadcast_tx.clone(),
        cassandra.clone(),
        bot_cache.clone(),
        use_predefined,
    )?;
    trading_engine.start().await?;
    info!("✅ Trading engine started");

    // Spawn background workers: wallet monitor, DCA scheduler, trade
    // executor, rebalance scheduler, featured leaders recompute, etc.
    // Each one runs in its own tokio task. Without this call all the
    // periodic jobs are dormant — including the featured-leaders
    // recompute that populates the dashboard showcase.
    let worker_context = Arc::new(workers::WorkerContext::new(
        cassandra.clone(),
        valkey.clone(),
        bot_cache.clone(),
    ));
    workers::start_all_workers(worker_context).await;

    // Create API router with authentication
    info!("🛣️ Building REST API router (Axum v0.8 path syntax)...");
    let api_router = create_router(
        auth_service.clone(),
        cassandra.clone(),
        pg_pool.clone(),
        pg_read_pool.clone(),
        bot_cache.clone(),
    );
    info!("✅ REST API router ready");

    // Create WebSocket route
    info!("📡 Registering WebSocket route at /ws/{{bot_id}}");
    let ws_router = Router::new()
        .route("/ws/{bot_id}", get(websocket_handler))
        .route_layer(middleware::from_fn_with_state(
            auth_service.clone(),
            jwt_auth_middleware,
        ))
        .layer(Extension(cassandra.clone()))
        .layer(Extension(broadcast_tx.clone()));

    let public_ws_router = Router::new()
        .route("/ws/public-copy/{bot_id}", get(public_copy_source_ws_handler))
        .layer(Extension(cassandra.clone()))
        .layer(Extension(broadcast_tx.clone()))
        .route("/ws/market-data", get(market_data_ws_handler));

    // GraphQL routes (optional)
    let graphql_schema =
        graphql::create_schema(bot_cache.clone(), cassandra.clone(), broadcast_tx.clone());
    let graphql_router = graphql::create_graphql_router(graphql_schema);

    // Combine routers
    let app = Router::new()
        .merge(api_router)
        .merge(ws_router)
        .merge(public_ws_router)
        .merge(graphql_router)
        .layer(agontrade::security::http_cors_layer());

    // Start gRPC (with gRPC-web) server on a separate port
    let grpc_port = env::var("GRPC_PORT")
        .unwrap_or_else(|_| "5001".to_string())
        .parse::<u16>()
        .unwrap_or(5001);
    let grpc_addr = format!("0.0.0.0:{}", grpc_port)
        .parse()
        .expect("Invalid gRPC address");
    let grpc_cors = build_grpc_cors();
    let grpc_service = grpc::grpc_service(app_state.clone(), broadcast_tx.clone());
    let trading_grpc = grpc::trading_grpc_service(app_state);
    tokio::spawn(async move {
        info!("🧠 gRPC server listening on port {}", grpc_port);
        if let Err(err) = Server::builder()
            .accept_http1(true)
            .layer(tonic_web::GrpcWebLayer::new())
            .layer(grpc_cors)
            .add_service(grpc_service)
            .add_service(trading_grpc)
            .serve(grpc_addr)
            .await
        {
            error!("gRPC server error: {:?}", err);
        }
    });

    // Get server port
    let port = env::var("PORT")
        .unwrap_or_else(|_| "5000".to_string())
        .parse::<u16>()
        .unwrap_or(5000);

    // Start server
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    info!("🌐 AgonTrade API server listening on port {}", port);
    info!("💡 WebSocket endpoint: ws://localhost:{}/ws/<bot_id>", port);
    info!("📡 API endpoints available at: http://localhost:{}/api/*", port);
    
    println!("\n🎯 AgonTrade Platform Ready!");
    println!("   Trading bots for a new era");
    println!("   API: http://0.0.0.0:{}", port);
    println!("   Health: http://0.0.0.0:{}/health", port);
    println!("   WebSocket: ws://0.0.0.0:{}/ws/<bot_id>", port);
    println!("   gRPC: http://0.0.0.0:{}", grpc_port);
    println!();

    // Start the server with graceful shutdown: on SIGTERM/Ctrl-C, release this
    // instance's execution leases so a redeploy fails over to the surviving
    // replica immediately instead of waiting out the lease TTL, then let axum
    // drain in-flight requests before exiting.
    let shutdown_engine = trading_engine.clone();
    let shutdown = async move {
        #[cfg(unix)]
        {
            let mut term =
                match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
                    Ok(sig) => sig,
                    Err(err) => {
                        error!("failed to install SIGTERM handler: {err}");
                        // Fall back to Ctrl-C only.
                        let _ = tokio::signal::ctrl_c().await;
                        shutdown_engine.release_all_leases().await;
                        return;
                    }
                };
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
        }
        #[cfg(not(unix))]
        {
            let _ = tokio::signal::ctrl_c().await;
        }
        info!("🛑 Shutdown signal received — releasing execution leases and draining");
        shutdown_engine.release_all_leases().await;
    };

    axum::serve(listener, app)
        .with_graceful_shutdown(shutdown)
        .await?;

    Ok(())
}

fn build_grpc_cors() -> CorsLayer {
    let allowed_origins_env = env::var("ALLOWED_ORIGINS")
        .unwrap_or_else(|_| "http://localhost:3000,http://127.0.0.1:3000".to_string());

    let origin_strs: Vec<&str> = allowed_origins_env
        .split(',')
        .map(|origin| origin.trim())
        .filter(|origin| !origin.is_empty())
        .collect();

    // gRPC-Web carries the call's status in trailers (`grpc-status`,
    // `grpc-message`, `grpc-status-details-bin`) and may include a
    // request-id header (`x-grpc-web`). Browsers will not let JS read
    // those unless they're listed in `Access-Control-Expose-Headers`,
    // and the WASM client surfaces the absence as an opaque failure.
    let exposed = [
        axum::http::header::HeaderName::from_static("grpc-status"),
        axum::http::header::HeaderName::from_static("grpc-message"),
        axum::http::header::HeaderName::from_static("grpc-status-details-bin"),
        axum::http::header::HeaderName::from_static("grpc-encoding"),
        axum::http::header::HeaderName::from_static("grpc-accept-encoding"),
        axum::http::header::HeaderName::from_static("x-grpc-web"),
        axum::http::header::HeaderName::from_static("x-user-agent"),
    ];

    if origin_strs.iter().any(|origin| *origin == "*") {
        return CorsLayer::new()
            .allow_origin(Any)
            .allow_headers([
                axum::http::header::AUTHORIZATION,
                axum::http::header::CONTENT_TYPE,
                axum::http::header::HeaderName::from_static("x-grpc-web"),
                axum::http::header::HeaderName::from_static("x-user-agent"),
                axum::http::header::HeaderName::from_static("grpc-timeout"),
            ])
            .expose_headers(exposed)
            .allow_methods([Method::POST, Method::GET, Method::OPTIONS]);
    }

    let origins: Vec<HeaderValue> = origin_strs
        .iter()
        .filter_map(|origin| HeaderValue::from_str(origin).ok())
        .collect();

    if origins.is_empty() {
        // Fail closed: an empty/invalid allowlist must not become allow-all.
        tracing::warn!("ALLOWED_ORIGINS is empty or invalid: gRPC-web cross-origin access disabled");
        CorsLayer::new()
    } else {
        CorsLayer::new()
            .allow_origin(origins)
            .allow_headers([
                axum::http::header::AUTHORIZATION,
                axum::http::header::CONTENT_TYPE,
                axum::http::header::HeaderName::from_static("x-grpc-web"),
                axum::http::header::HeaderName::from_static("x-user-agent"),
                axum::http::header::HeaderName::from_static("grpc-timeout"),
                axum::http::header::HeaderName::from_static("cookie"),
            ])
            .expose_headers(exposed)
            .allow_methods([Method::POST, Method::GET, Method::OPTIONS])
            .allow_credentials(true)
    }
}
