use async_graphql::{
    Context, Object, Schema, SimpleObject, Subscription, Union,
    ID, Result as GqlResult,
};
use async_graphql_axum::{GraphQLRequest, GraphQLResponse, GraphQLSubscription};
use axum::{
    extract::State,
    response::{Html, IntoResponse},
    routing::get,
    Router,
};
use futures_util::{Stream, StreamExt};
use std::sync::Arc;
use tokio::sync::broadcast;
use tokio_stream::wrappers::BroadcastStream;
use uuid::Uuid;
use serde::{Deserialize, Serialize};

use scylla::DeserializeRow;
use scylla::statement::Consistency;
use tracing::warn;

use crate::database::{BotCacheValkey, BotState, CassandraClient};

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct TradingBot {
    pub id: ID,
    pub user_id: ID,
    pub name: String,
    pub broker: String,
    pub symbol: String,
    pub timeframe: Option<String>,
    pub is_active: bool,
    pub profit: Option<f64>,
    pub total_trades: Option<i32>,
    pub winning_trades: Option<i32>,
    pub created_at: Option<String>,
}

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct TechnicalIndicators {
    pub bot_id: ID,
    pub symbol: String,
    pub timestamp: String,
    pub price: f64,
    pub volume: Option<f64>,
    pub rsi: Option<f64>,
    pub vwap: Option<f64>,
    pub macd: Option<f64>,
    pub signal: Option<f64>,
    pub short_ema: Option<f64>,
    pub long_ema: Option<f64>,
    pub upper_band: Option<f64>,
    pub lower_band: Option<f64>,
}

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct MarketData {
    pub symbol: String,
    pub price: f64,
    pub volume: Option<f64>,
    pub change_24h: Option<f64>,
    pub change_percent_24h: Option<f64>,
    pub timestamp: String,
}

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct TradeExecution {
    pub bot_id: ID,
    pub trade_type: String,
    pub quantity: f64,
    pub price: f64,
    pub profit_loss: Option<f64>,
    pub total_amount: f64,
    pub timestamp: String,
}

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct BotSignal {
    pub bot_id: ID,
    pub signal_type: String,
    pub strength: f64,
    pub recommendation: String,
    pub timestamp: String,
}

#[derive(Clone, SimpleObject, Serialize, Deserialize)]
pub struct IndicatorInfo {
    pub name: String,
    pub category: String,
    pub description: String,
}

#[derive(Clone, Union, Serialize, Deserialize)]
#[serde(tag = "type")]
pub enum BotUpdate {
    TechnicalIndicators(TechnicalIndicators),
    MarketData(MarketData),
    TradeExecution(TradeExecution),
    BotSignal(BotSignal),
}

#[derive(Debug, DeserializeRow)]
struct GraphqlTradingBotRow {
    id: Uuid,
    user_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    timeframe: Option<String>,
    is_active: bool,
    total_trades: Option<i32>,
    winning_trades: Option<i32>,
    created_at: Option<i64>,
}

fn trading_bot_from_cache_state(bot_state: BotState) -> TradingBot {
    TradingBot {
        id: ID::from(bot_state.bot_id.to_string()),
        user_id: ID::from(bot_state.user_id.to_string()),
        name: bot_state.name,
        broker: bot_state.broker,
        symbol: bot_state.symbol,
        timeframe: None,
        is_active: bot_state.is_active,
        profit: None,
        total_trades: None,
        winning_trades: None,
        created_at: bot_state
            .created_at
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|ts| ts.to_rfc3339()),
    }
}

fn bot_state_from_graphql_row(row: &GraphqlTradingBotRow) -> BotState {
    BotState {
        bot_id: row.id,
        user_id: row.user_id,
        name: row.name.clone(),
        broker: row.broker.clone(),
        symbol: row.symbol.clone(),
        created_at: row.created_at,
        is_active: row.is_active,
        // The GraphQL row doesn't select simulation_mode; default to false
        // here — the REST list_bots path repopulates the true value from
        // Cassandra on the next read (same repopulation guarantee as
        // credential_id below).
        simulation_mode: false,
        instance_id: None,
        heartbeat_at: None,
        lease_expires_at: None,
        last_signal_at: None,
        // The GraphQL row doesn't currently select credential_id; leaving it
        // unset means the cached BotState lacks the label, which is fine — the
        // REST list_bots path repopulates it from Cassandra on the next read.
        credential_id: None,
    }
}

fn trading_bot_from_row(row: GraphqlTradingBotRow) -> TradingBot {
    TradingBot {
        id: ID::from(row.id.to_string()),
        user_id: ID::from(row.user_id.to_string()),
        name: row.name,
        broker: row.broker,
        symbol: row.symbol,
        timeframe: row.timeframe,
        is_active: row.is_active,
        profit: None,
        total_trades: row.total_trades,
        winning_trades: row.winning_trades,
        created_at: row
            .created_at
            .and_then(chrono::DateTime::from_timestamp_millis)
            .map(|ts| ts.to_rfc3339()),
    }
}

async fn get_bot_from_cassandra(
    cassandra: &CassandraClient,
    cache: &BotCacheValkey,
    bot_id: Uuid,
) -> GqlResult<Option<TradingBot>> {
    let rows: Vec<GraphqlTradingBotRow> = cassandra
        .execute_typed(
            "SELECT id, user_id, name, broker, symbol, timeframe, is_active, total_trades, winning_trades, toUnixTimestamp(created_at) AS created_at FROM trading_bots WHERE id = ?",
            (bot_id,),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| async_graphql::Error::new(e.to_string()))?;

    let Some(row) = rows.into_iter().next() else {
        return Ok(None);
    };

    if let Err(err) = cache.set_bot(&bot_state_from_graphql_row(&row)).await {
        warn!("Failed warming Valkey bot cache from GraphQL bot query: {}", err);
    }

    Ok(Some(trading_bot_from_row(row)))
}

async fn list_bots_from_cassandra(
    cassandra: &CassandraClient,
    cache: &BotCacheValkey,
    query: &str,
    params: impl scylla::serialize::row::SerializeRow,
) -> GqlResult<Vec<TradingBot>> {
    let rows: Vec<GraphqlTradingBotRow> = cassandra
        .execute_typed(query, params, Consistency::One)
        .await
        .map_err(|e| async_graphql::Error::new(e.to_string()))?;

    let mut bots = Vec::with_capacity(rows.len());
    for row in rows {
        if let Err(err) = cache.set_bot(&bot_state_from_graphql_row(&row)).await {
            warn!("Failed warming Valkey bot cache from GraphQL list query: {}", err);
        }
        bots.push(trading_bot_from_row(row));
    }

    Ok(bots)
}

async fn set_bot_active_state(
    cassandra: &CassandraClient,
    cache: &BotCacheValkey,
    bot_id: Uuid,
    is_active: bool,
) -> GqlResult<bool> {
    let now_ts = chrono::Utc::now().timestamp_millis();
    cassandra
        .execute_void(
            "UPDATE trading_bots SET is_active = ?, updated_at = ? WHERE id = ?",
            (is_active, now_ts, bot_id),
            Consistency::Quorum,
        )
        .await
        .map_err(|e| async_graphql::Error::new(e.to_string()))?;

    let _ = cache.valkey().publish_bot_changed(&bot_id).await;

    match get_bot_from_cassandra(cassandra, cache, bot_id).await? {
        Some(_) => Ok(true),
        None => Err(async_graphql::Error::new("Bot not found after update")),
    }
}

pub struct QueryRoot;

#[Object]
impl QueryRoot {
    async fn bot(&self, ctx: &Context<'_>, id: ID) -> GqlResult<Option<TradingBot>> {
        let cache = ctx.data::<Arc<BotCacheValkey>>()?;
        let cassandra = ctx.data::<Arc<CassandraClient>>()?;
        let bot_id = Uuid::parse_str(&id.to_string())
            .map_err(|_| async_graphql::Error::new("Invalid bot ID"))?;
        
        if let Some(bot_state) = cache.get_bot(&bot_id).await.map_err(|e| async_graphql::Error::new(e.to_string()))? {
            Ok(Some(trading_bot_from_cache_state(bot_state)))
        } else {
            get_bot_from_cassandra(cassandra.as_ref(), cache.as_ref(), bot_id).await
        }
    }
    
    async fn user_bots(&self, ctx: &Context<'_>, user_id: ID) -> GqlResult<Vec<TradingBot>> {
        let cache = ctx.data::<Arc<BotCacheValkey>>()?;
        let cassandra = ctx.data::<Arc<CassandraClient>>()?;
        let user_uuid = Uuid::parse_str(&user_id.to_string())
            .map_err(|_| async_graphql::Error::new("Invalid user ID"))?;
        
        let bots = cache.get_user_bots(&user_uuid).await
            .map_err(|e| async_graphql::Error::new(e.to_string()))?;

        if !bots.is_empty() {
            return Ok(bots.into_iter().map(trading_bot_from_cache_state).collect());
        }

        list_bots_from_cassandra(
            cassandra.as_ref(),
            cache.as_ref(),
            "SELECT id, user_id, name, broker, symbol, timeframe, is_active, total_trades, winning_trades, toUnixTimestamp(created_at) AS created_at FROM trading_bots WHERE user_id = ?",
            (user_uuid,),
        )
        .await
    }
    
    async fn active_bots(&self, ctx: &Context<'_>) -> GqlResult<Vec<TradingBot>> {
        let cache = ctx.data::<Arc<BotCacheValkey>>()?;
        let cassandra = ctx.data::<Arc<CassandraClient>>()?;

        let bots = cache.get_active_bots().await
            .map_err(|e| async_graphql::Error::new(e.to_string()))?;

        if !bots.is_empty() {
            return Ok(bots.into_iter().map(trading_bot_from_cache_state).collect());
        }

        list_bots_from_cassandra(
            cassandra.as_ref(),
            cache.as_ref(),
            "SELECT id, user_id, name, broker, symbol, timeframe, is_active, total_trades, winning_trades, toUnixTimestamp(created_at) AS created_at FROM trading_bots WHERE is_active = true ALLOW FILTERING",
            (),
        )
        .await
    }
    
    async fn health(&self) -> &str {
        "GraphQL API is healthy"
    }

    async fn available_indicators(&self) -> GqlResult<Vec<IndicatorInfo>> {
        let list = crate::api::trading_bots::available_indicators()
            .into_iter()
            .map(|i| IndicatorInfo {
                name: i.name.to_string(),
                category: i.category.to_string(),
                description: i.description.to_string(),
            })
            .collect();
        Ok(list)
    }
}

pub struct MutationRoot;

#[Object]
impl MutationRoot {
    async fn start_bot(&self, ctx: &Context<'_>, id: ID) -> GqlResult<bool> {
        let cache = ctx.data::<Arc<BotCacheValkey>>()?;
        let cassandra = ctx.data::<Arc<CassandraClient>>()?;
        let bot_id = Uuid::parse_str(&id.to_string())
            .map_err(|_| async_graphql::Error::new("Invalid bot ID"))?;

        set_bot_active_state(cassandra.as_ref(), cache.as_ref(), bot_id, true).await
    }
    
    async fn stop_bot(&self, ctx: &Context<'_>, id: ID) -> GqlResult<bool> {
        let cache = ctx.data::<Arc<BotCacheValkey>>()?;
        let cassandra = ctx.data::<Arc<CassandraClient>>()?;
        let bot_id = Uuid::parse_str(&id.to_string())
            .map_err(|_| async_graphql::Error::new("Invalid bot ID"))?;

        set_bot_active_state(cassandra.as_ref(), cache.as_ref(), bot_id, false).await
    }
}

pub struct SubscriptionRoot;

#[Subscription]
impl SubscriptionRoot {
    async fn bot_updates(&self, ctx: &Context<'_>, bot_id: ID) -> impl Stream<Item = String> {
        let tx = ctx.data_unchecked::<broadcast::Sender<String>>().clone();
        let rx = tx.subscribe();
        
        let bot_id_str = bot_id.to_string();
        
        BroadcastStream::new(rx)
            .filter_map(move |msg| {
                let bot_id_filter = bot_id_str.clone();
                async move {
                    match msg {
                        Ok(data) => {
                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&data) {
                                if let Some(msg_bot_id) = json.get("bot_id").and_then(|v| v.as_str()) {
                                    if msg_bot_id == bot_id_filter {
                                        return Some(data);
                                    }
                                }
                            }
                            None
                        }
                        Err(_) => None,
                    }
                }
            })
    }
    
    async fn market_updates(&self, ctx: &Context<'_>, symbol: String) -> impl Stream<Item = String> {
        let tx = ctx.data_unchecked::<broadcast::Sender<String>>().clone();
        let rx = tx.subscribe();
        
        BroadcastStream::new(rx)
            .filter_map(move |msg| {
                let symbol_filter = symbol.clone();
                async move {
                    match msg {
                        Ok(data) => {
                            if let Ok(json) = serde_json::from_str::<serde_json::Value>(&data) {
                                if json.get("type").and_then(|v| v.as_str()) == Some("market_data") {
                                    if let Some(msg_symbol) = json.get("symbol").and_then(|v| v.as_str()) {
                                        if msg_symbol == symbol_filter {
                                            return Some(data);
                                        }
                                    }
                                }
                            }
                            None
                        }
                        Err(_) => None,
                    }
                }
            })
    }
    
    async fn all_updates(&self, ctx: &Context<'_>) -> impl Stream<Item = String> {
        let tx = ctx.data_unchecked::<broadcast::Sender<String>>().clone();
        let rx = tx.subscribe();
        
        BroadcastStream::new(rx)
            .filter_map(|msg| async move {
                match msg {
                    Ok(data) => Some(data),
                    Err(_) => None,
                }
            })
    }
}

pub type EpochalQuantSchema = Schema<QueryRoot, MutationRoot, SubscriptionRoot>;

pub fn create_schema(
    bot_cache: Arc<BotCacheValkey>,
    cassandra: Arc<CassandraClient>,
    broadcast_tx: broadcast::Sender<String>,
) -> EpochalQuantSchema {
    Schema::build(QueryRoot, MutationRoot, SubscriptionRoot)
        .data(bot_cache)
        .data(cassandra)
        .data(broadcast_tx)
        .finish()
}

pub async fn graphql_handler(
    State(schema): State<EpochalQuantSchema>,
    req: GraphQLRequest,
) -> GraphQLResponse {
    schema.execute(req.into_inner()).await.into()
}

pub async fn graphql_playground() -> impl IntoResponse {
    Html(async_graphql::http::playground_source(
        async_graphql::http::GraphQLPlaygroundConfig::new("/graphql")
            .subscription_endpoint("/graphql/ws"),
    ))
}

pub fn create_graphql_router(schema: EpochalQuantSchema) -> Router {
    Router::new()
        .route("/graphql", get(graphql_playground).post(graphql_handler))
        .route_service("/graphql/ws", GraphQLSubscription::new(schema.clone()))
        .with_state(schema)
}

pub async fn broadcast_technical_indicators(
    tx: &broadcast::Sender<String>,
    bot_id: Uuid,
    symbol: &str,
    price: f64,
    rsi: Option<f64>,
    macd: Option<f64>,
) {
    let message = serde_json::json!({
        "type": "technical_indicators",
        "bot_id": bot_id.to_string(),
        "symbol": symbol,
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "price": price,
        "rsi": rsi,
        "macd": macd,
    });
    
    let _ = tx.send(message.to_string());
}

pub async fn broadcast_market_data(
    tx: &broadcast::Sender<String>,
    symbol: &str,
    price: f64,
    volume: Option<f64>,
    change_24h: Option<f64>,
) {
    let message = serde_json::json!({
        "type": "market_data",
        "symbol": symbol,
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "price": price,
        "volume": volume,
        "change_24h": change_24h,
    });
    
    let _ = tx.send(message.to_string());
}

pub async fn broadcast_trade_execution(
    tx: &broadcast::Sender<String>,
    bot_id: Uuid,
    trade_type: &str,
    quantity: f64,
    price: f64,
    profit_loss: Option<f64>,
) {
    let message = serde_json::json!({
        "type": "trade_execution",
        "bot_id": bot_id.to_string(),
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "trade_type": trade_type,
        "quantity": quantity,
        "price": price,
        "profit_loss": profit_loss,
        "total_amount": quantity * price,
    });
    
    let _ = tx.send(message.to_string());
}

pub async fn broadcast_bot_signal(
    tx: &broadcast::Sender<String>,
    bot_id: Uuid,
    signal_type: &str,
    strength: f64,
    recommendation: &str,
) {
    let message = serde_json::json!({
        "type": "bot_signal",
        "bot_id": bot_id.to_string(),
        "timestamp": chrono::Utc::now().to_rfc3339(),
        "signal_type": signal_type,
        "strength": strength,
        "recommendation": recommendation,
    });
    
    let _ = tx.send(message.to_string());
}
