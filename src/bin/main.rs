use kairos::*;

use anyhow::Result;
use axum::{
    extract::Extension,
    routing::get,
    Router,
};
use dotenv::dotenv;
use sqlx::PgPool;
use std::{env, sync::Arc};
use tokio::sync::broadcast;
use tower_http::cors::CorsLayer;
use tracing::{info, error};
use tracing_subscriber::fmt;

use crate::{
    api::create_router,
    database::{create_pool, create_pool_disabled},
    trading::engine::TradingEngine,
    websocket::websocket_handler,
    security::auth::AuthService,
    database::{cassandra::CassandraClient, RedisClient, BotCacheRedis},
};

#[tokio::main]
async fn main() -> Result<()> {
    // Initialize tracing
    fmt::init();
    
    // Load environment variables
    dotenv().ok();
    
    info!("🚀 Starting Kairos Trading Bot Platform - Fortune's Right Moment");

    // Get database URL
    let database_url = env::var("DATABASE_URL").unwrap_or_else(|_| "postgresql://localhost/kairos".to_string());
    let disable_postgres = env::var("DISABLE_POSTGRES")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(true);

    let pool = if disable_postgres {
        info!("⚠️  DISABLE_POSTGRES set: using lazy Postgres pool (no connection will be opened)");
        create_pool_disabled(&database_url)?
    } else {
        info!("📊 Connecting to PostgreSQL database...");
        create_pool(&database_url).await
            .map_err(|e| {
                error!("Failed to connect to database: {:?}", e);
                e
            })?
    };
    if !disable_postgres {
        info!("✅ Database connection established");
    }

    // Optional migrations-only mode for CI/deployment jobs
    let migrations_only = env::var("RUN_MIGRATIONS_ONLY")
        .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
        .unwrap_or(false);
    if migrations_only {
        info!("✅ Migrations applied, exiting due to RUN_MIGRATIONS_ONLY");
        return Ok(());
    }

    // Initialize authentication service with database
    let jwt_secret = env::var("JWT_SECRET")
        .unwrap_or_else(|_| {
            info!("⚠️  JWT_SECRET not set, using default (NOT for production!)");
            "default_jwt_secret_please_change_in_production".to_string()
        });
    let cassandra_nodes = env::var("CASSANDRA_NODES")
        .unwrap_or_else(|_| "127.0.0.1:9042".to_string());
    let cassandra_keyspace = env::var("CASSANDRA_KEYSPACE")
        .unwrap_or_else(|_| "kairos".to_string());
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

    let auth_service = Arc::new(AuthService::new(jwt_secret, cassandra.clone()));
    info!("🔐 Authentication service initialized with database-backed usage tracking");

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

    // Initialize Redis/Valkey client for distributed bot coordination
    let redis = Arc::new(
        RedisClient::from_env()
            .await
            .map_err(|e| {
                error!("Failed to connect to Redis/Valkey: {:?}", e);
                e
            })?,
    );
    let bot_cache = Arc::new(BotCacheRedis::new(redis.clone()));

    // Initialize trading engine
    info!("🤖 Initializing trading engine...");
    let use_predefined = env::var("USE_PREDEFINED_BROKER")
        .unwrap_or_else(|_| "false".to_string())
        .parse()
        .unwrap_or(false);
    let trading_engine = TradingEngine::new(
        pool.clone(),
        broadcast_tx.clone(),
        cassandra.clone(),
        bot_cache.clone(),
        use_predefined,
    )?;
    trading_engine.start().await?;
    info!("✅ Trading engine started");

    // Create API router with authentication
    info!("🛣️ Building REST API router (Axum v0.8 path syntax)...");
    let api_router = create_router(pool.clone(), auth_service.clone(), cassandra.clone());
    info!("✅ REST API router ready");

    // Create WebSocket route
    info!("📡 Registering WebSocket route at /ws/{{bot_id}}");
    let ws_router = Router::new()
        .route("/ws/{bot_id}", get(websocket_handler))
        .layer(Extension(pool.clone()))
        .layer(Extension(broadcast_tx.clone()));

    // Combine routers
    let app = Router::new()
        .merge(api_router)
        .merge(ws_router)
        .layer(CorsLayer::permissive());

    // Get server port
    let port = env::var("PORT")
        .unwrap_or_else(|_| "5000".to_string())
        .parse::<u16>()
        .unwrap_or(5000);

    // Start server
    let listener = tokio::net::TcpListener::bind(format!("0.0.0.0:{}", port)).await?;
    info!("🌐 Kairos API server listening on port {}", port);
    info!("💡 WebSocket endpoint: ws://localhost:{}/ws/<bot_id>", port);
    info!("📡 API endpoints available at: http://localhost:{}/api/*", port);
    
    println!("\n🎯 Kairos Trading Platform Ready!");
    println!("   Fortune's Right Moment");
    println!("   API: http://0.0.0.0:{}", port);
    println!("   Health: http://0.0.0.0:{}/health", port);
    println!("   WebSocket: ws://0.0.0.0:{}/ws/<bot_id>", port);
    println!();

    // Start the server
    axum::serve(listener, app).await?;

    Ok(())
}
