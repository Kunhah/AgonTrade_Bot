use chrono::Utc;
use scylla::statement::Consistency;
use scylla::DeserializeRow;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::api::AppState;
use crate::brokers::factory::BrokerFactory;
use crate::brokers::traits::BrokerType;
use crate::security::auth::{validate_jwt_token, Claims, TierLimits};

pub mod epochalquant_bot {
    tonic::include_proto!("epochalquant.bot");
}

use epochalquant_bot::bot_service_server::{BotService, BotServiceServer};
use epochalquant_bot::{
    BotActionRequest, BotActionResponse, BotSummary, BrokerInfo, HealthRequest, HealthResponse,
    ListBrokersRequest, ListBrokersResponse, ListBotsRequest, ListBotsResponse,
};

#[derive(Clone)]
pub struct BotGrpcService {
    app_state: AppState,
}

impl BotGrpcService {
    pub fn new(app_state: AppState) -> Self {
        Self { app_state }
    }

    fn extract_bearer(metadata: &tonic::metadata::MetadataMap) -> Result<String, Status> {
        let raw = metadata
            .get("authorization")
            .and_then(|value| value.to_str().ok())
            .ok_or_else(|| Status::unauthenticated("authorization metadata missing"))?;

        let token = raw.strip_prefix("Bearer ").unwrap_or(raw);
        if token.is_empty() {
            return Err(Status::unauthenticated("authorization token missing"));
        }
        Ok(token.to_string())
    }

    async fn authenticate(&self, req: &Request<impl Send>) -> Result<Claims, Status> {
        let token = Self::extract_bearer(req.metadata())?;
        let claims = validate_jwt_token(&token)
            .map_err(|e| Status::unauthenticated(format!("invalid token: {e}")))?;
        let user = self.app_state.auth_service.get_user(&claims.sub).await;
        if user.is_none() {
            return Err(Status::unauthenticated("user not found"));
        }
        Ok(claims)
    }
}

#[derive(Debug, DeserializeRow)]
struct TradingBotSummaryRow {
    id: Uuid,
    user_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    is_active: bool,
    created_at: i64,
}

#[derive(Debug, DeserializeRow)]
struct BotOwnerRow {
    user_id: Uuid,
    is_active: bool,
}

#[derive(Debug, DeserializeRow)]
struct CountRow {
    count: i64,
}

#[tonic::async_trait]
impl BotService for BotGrpcService {
    async fn health(&self, _req: Request<HealthRequest>) -> Result<Response<HealthResponse>, Status> {
        Ok(Response::new(HealthResponse {
            ok: true,
            message: "gRPC service is healthy".to_string(),
        }))
    }

    async fn list_bots(&self, req: Request<ListBotsRequest>) -> Result<Response<ListBotsResponse>, Status> {
        let claims = self.authenticate(&req).await?;
        let user_id = Uuid::parse_str(&claims.sub)
            .map_err(|_| Status::unauthenticated("invalid user id"))?;

        let payload = req.into_inner();
        if !payload.user_id.is_empty() && payload.user_id != claims.sub {
            return Err(Status::permission_denied("user_id mismatch"));
        }

        let mut query = String::from(
            "SELECT id, user_id, name, broker, symbol, is_active, created_at FROM trading_bots WHERE user_id = ?",
        );

        let has_symbol = !payload.symbol.is_empty();
        if has_symbol {
            query.push_str(" AND symbol = ?");
        }
        if payload.active_only {
            query.push_str(" AND is_active = true");
        }
        query.push_str(" ALLOW FILTERING");

        let rows: Vec<TradingBotSummaryRow> = if has_symbol {
            self
                .app_state
                .cassandra
                .execute_typed(&query, (user_id, payload.symbol), Consistency::One)
                .await
                .map_err(|_| Status::internal("failed to query bots"))?
        } else {
            self.app_state
                .cassandra
                .execute_typed(&query, (user_id,), Consistency::One)
                .await
                .map_err(|_| Status::internal("failed to query bots"))?
        };

        let bots = rows
            .into_iter()
            .map(|row| BotSummary {
                id: row.id.to_string(),
                user_id: row.user_id.to_string(),
                name: row.name,
                broker: row.broker,
                symbol: row.symbol,
                is_active: row.is_active,
                simulation_mode: false,
                profit: 0.0,
                total_trades: 0,
                winning_trades: 0,
                win_rate: 0.0,
                created_at: row.created_at,
            })
            .collect();

        Ok(Response::new(ListBotsResponse { bots }))
    }

    async fn start_bot(&self, req: Request<BotActionRequest>) -> Result<Response<BotActionResponse>, Status> {
        let claims = self.authenticate(&req).await?;
        let user_id = Uuid::parse_str(&claims.sub)
            .map_err(|_| Status::unauthenticated("invalid user id"))?;
        let bot_id = Uuid::parse_str(&req.get_ref().bot_id)
            .map_err(|_| Status::invalid_argument("invalid bot id"))?;

        let select_q = "SELECT user_id, is_active FROM trading_bots WHERE id = ?";
        let rows: Vec<BotOwnerRow> = self
            .app_state
            .cassandra
            .execute_typed(select_q, (bot_id,), Consistency::Quorum)
            .await
            .map_err(|_| Status::internal("failed to load bot"))?;

        let owner = rows.into_iter().next().ok_or_else(|| Status::not_found("bot not found"))?;
        if owner.user_id != user_id {
            return Err(Status::permission_denied("bot does not belong to user"));
        }
        if owner.is_active {
            return Ok(Response::new(BotActionResponse {
                ok: true,
                message: "Trading bot is already active".to_string(),
            }));
        }

        let tier_limits = TierLimits::for_tier(&claims.tier);
        let limit = tier_limits.active_bots as i32;
        let count_q = "SELECT COUNT(*) as count FROM trading_bots WHERE user_id = ? AND is_active = true ALLOW FILTERING";
        let rows: Vec<CountRow> = self
            .app_state
            .cassandra
            .execute_typed(count_q, (user_id,), Consistency::Quorum)
            .await
            .map_err(|_| Status::internal("failed to count bots"))?;
        let active_count = rows.first().map(|r| r.count).unwrap_or(0);
        if active_count as i32 >= limit {
            return Err(Status::resource_exhausted("active bots limit reached"));
        }

        let update_q = "UPDATE trading_bots SET is_active = true, updated_at = ? WHERE id = ?";
        let now_ts = Utc::now().timestamp_millis();
        self.app_state
            .cassandra
            .execute_rows(update_q, (now_ts, bot_id), Consistency::Quorum)
            .await
            .map_err(|_| Status::internal("failed to start bot"))?;

        Ok(Response::new(BotActionResponse {
            ok: true,
            message: "Trading bot started successfully".to_string(),
        }))
    }

    async fn stop_bot(&self, req: Request<BotActionRequest>) -> Result<Response<BotActionResponse>, Status> {
        let claims = self.authenticate(&req).await?;
        let user_id = Uuid::parse_str(&claims.sub)
            .map_err(|_| Status::unauthenticated("invalid user id"))?;
        let bot_id = Uuid::parse_str(&req.get_ref().bot_id)
            .map_err(|_| Status::invalid_argument("invalid bot id"))?;

        let select_q = "SELECT user_id, is_active FROM trading_bots WHERE id = ?";
        let rows: Vec<BotOwnerRow> = self
            .app_state
            .cassandra
            .execute_typed(select_q, (bot_id,), Consistency::Quorum)
            .await
            .map_err(|_| Status::internal("failed to load bot"))?;

        let owner = rows.into_iter().next().ok_or_else(|| Status::not_found("bot not found"))?;
        if owner.user_id != user_id {
            return Err(Status::permission_denied("bot does not belong to user"));
        }

        let update_q = "UPDATE trading_bots SET is_active = false, updated_at = ? WHERE id = ?";
        let now_ts = Utc::now().timestamp_millis();
        self.app_state
            .cassandra
            .execute_rows(update_q, (now_ts, bot_id), Consistency::Quorum)
            .await
            .map_err(|_| Status::internal("failed to stop bot"))?;

        Ok(Response::new(BotActionResponse {
            ok: true,
            message: "Trading bot stopped successfully".to_string(),
        }))
    }

    async fn list_brokers(
        &self,
        req: Request<ListBrokersRequest>,
    ) -> Result<Response<ListBrokersResponse>, Status> {
        self.authenticate(&req).await?;

        let brokers = BrokerFactory::get_supported_brokers()
            .into_iter()
            .map(|broker_type| {
                let (name, slug, required_fields) = match &broker_type {
                    BrokerType::BinanceSpot => (
                        "Binance Spot".to_string(),
                        "binance_spot".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::BinanceFutures => (
                        "Binance Futures".to_string(),
                        "binance_futures".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::Coinbase => (
                        "Coinbase Pro".to_string(),
                        "coinbase".to_string(),
                        vec![
                            "api_key".to_string(),
                            "secret_key".to_string(),
                            "passphrase".to_string(),
                        ],
                    ),
                    BrokerType::Kraken => (
                        "Kraken".to_string(),
                        "kraken".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::KrakenFutures => (
                        "Kraken Futures".to_string(),
                        "kraken_futures".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::KuCoin => (
                        "KuCoin".to_string(),
                        "kucoin".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::CoinEx => (
                        "CoinEx".to_string(),
                        "coinex".to_string(),
                        vec!["api_key".to_string(), "secret_key".to_string()],
                    ),
                    BrokerType::PancakeSwap => (
                        "PancakeSwap".to_string(),
                        "pancakeswap".to_string(),
                        vec![],
                    ),
                    BrokerType::SushiSwap => (
                        "SushiSwap".to_string(),
                        "sushiswap".to_string(),
                        vec![],
                    ),
                    BrokerType::OnChain => (
                        "On-Chain DEX".to_string(),
                        "onchain".to_string(),
                        vec!["wallet_address".to_string(), "private_key".to_string()],
                    ),
                };

                let leverage_limits = BrokerFactory::get_leverage_limits(&broker_type)
                    .unwrap_or((0, 0));

                BrokerInfo {
                    broker_type: slug.clone(),
                    slug,
                    name,
                    supports_futures: BrokerFactory::supports_futures(&broker_type),
                    supports_leverage: BrokerFactory::supports_leverage(&broker_type),
                    leverage_min: leverage_limits.0,
                    leverage_max: leverage_limits.1,
                    required_fields,
                }
            })
            .collect();

        Ok(Response::new(ListBrokersResponse { brokers }))
    }
}

pub fn grpc_service(app_state: AppState) -> BotServiceServer<BotGrpcService> {
    BotServiceServer::new(BotGrpcService::new(app_state))
}
