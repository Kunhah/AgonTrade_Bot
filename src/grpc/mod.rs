use chrono::Utc;
use reqwest::Client;
use scylla::statement::Consistency;
use scylla::value::CqlTimestamp;
use scylla::DeserializeRow;
use std::time::Duration;
use tonic::{Request, Response, Status};
use tokio::time::timeout;
use tokio_stream::{Stream, StreamExt};
use tokio_stream::wrappers::BroadcastStream;
use tokio::sync::broadcast;
use uuid::Uuid;

use std::collections::HashMap;

use crate::api::AppState;
use crate::brokers::factory::BrokerFactory;
use crate::brokers::traits::BrokerType;
use crate::security::auth::{validate_access_token, Claims};
use crate::security::vault::VaultService;

pub mod epochalquant_bot {
    tonic::include_proto!("epochalquant.bot");
}

pub mod trading;
pub use trading::trading_grpc_service;

use epochalquant_bot::bot_service_server::{BotService, BotServiceServer};
use epochalquant_bot::{
    BotActionRequest, BotActionResponse, BotSummary, BotStreamEvent, BotStreamRequest, BrokerInfo,
    DashboardSnapshotRequest, DashboardSnapshotResponse, DashboardStats, HealthRequest,
    HealthResponse, ListBrokersRequest, ListBrokersResponse, ListBotsRequest, ListBotsResponse,
    ProxyRequest, ProxyResponse,
};

const GRPC_BACKEND_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Clone)]
pub struct BotGrpcService {
    app_state: AppState,
    broadcast_tx: broadcast::Sender<String>,
    http_client: Client,
    http_base_url: String,
}

impl BotGrpcService {
    pub fn new(app_state: AppState, broadcast_tx: broadcast::Sender<String>) -> Self {
        let port = std::env::var("PORT")
            .unwrap_or_else(|_| "5000".to_string())
            .parse::<u16>()
            .unwrap_or(5000);
        let http_base_url = std::env::var("GRPC_HTTP_PROXY_BASE_URL")
            .unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
        Self {
            app_state,
            broadcast_tx,
            http_client: Client::new(),
            http_base_url,
        }
    }

    pub(crate) fn extract_token(metadata: &tonic::metadata::MetadataMap) -> Result<String, Status> {
        if let Some(raw) = metadata.get("authorization").and_then(|value| value.to_str().ok()) {
            let token = raw.strip_prefix("Bearer ").unwrap_or(raw);
            if !token.is_empty() {
                return Ok(token.to_string());
            }
        }

        if let Some(cookie) = metadata.get("cookie").and_then(|value| value.to_str().ok()) {
            if let Some(token) = extract_cookie_value(cookie, "access_token") {
                if !token.is_empty() {
                    return Ok(token.to_string());
                }
            }
        }

        // Surface auth-source diagnostic so we can tell whether the browser is
        // omitting cookies (CORS / SameSite / cross-origin) or sending them with
        // an unexpected name. Logs only the presence of headers, never values.
        let has_auth = metadata.get("authorization").is_some();
        let has_cookie = metadata.get("cookie").is_some();
        let cookie_names: Vec<String> = metadata
            .get("cookie")
            .and_then(|v| v.to_str().ok())
            .map(|c| {
                c.split(';')
                    .filter_map(|kv| kv.split_once('=').map(|(k, _)| k.trim().to_string()))
                    .collect()
            })
            .unwrap_or_default();
        tracing::warn!(
            has_authorization = has_auth,
            has_cookie,
            ?cookie_names,
            "grpc extract_token: no usable token (authorization and access_token cookie both missing)"
        );
        Err(Status::unauthenticated("authorization token missing"))
    }

    async fn authenticate(&self, req: &Request<impl Send>) -> Result<Claims, Status> {
        let token = Self::extract_token(req.metadata())?;
        let claims = validate_access_token(&token)
            .map_err(|e| Status::unauthenticated(format!("invalid token: {e}")))?;
        let user = timeout(
            GRPC_BACKEND_TIMEOUT,
            self.app_state.auth_service.get_user(&claims.sub),
        )
        .await
        .map_err(|_| Status::deadline_exceeded("auth lookup timed out"))?;
        if user.is_none() {
            return Err(Status::unauthenticated("user not found"));
        }
        Ok(claims)
    }

    async fn fetch_bots_for_user(
        &self,
        user_id: Uuid,
        payload: &ListBotsRequest,
    ) -> Result<Vec<BotSummary>, Status> {
        let mut query = String::from(
            "SELECT id, user_id, name, broker, symbol, is_active, created_at, credential_id \
             FROM trading_bots WHERE user_id = ?",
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
            timeout(
                GRPC_BACKEND_TIMEOUT,
                self.app_state
                    .cassandra
                    .execute_typed(&query, (user_id, payload.symbol.clone()), Consistency::One),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("bot query timed out"))?
            .map_err(|e| {
                tracing::error!(user = %user_id, symbol = %payload.symbol, error = ?e, "grpc list_bots: filtered query failed");
                Status::internal("failed to query bots")
            })?
        } else {
            timeout(
                GRPC_BACKEND_TIMEOUT,
                self.app_state
                    .cassandra
                    .execute_typed(&query, (user_id,), Consistency::One),
            )
            .await
            .map_err(|_| Status::deadline_exceeded("bot query timed out"))?
            .map_err(|e| {
                tracing::error!(user = %user_id, error = ?e, "grpc list_bots: query failed");
                Status::internal("failed to query bots")
            })?
        };

        // Resolve credential_id → user-chosen label so the frontend bot card can
        // show "real binance" vs "test binance" — without this the user has no
        // way to tell which saved API key the bot is bound to. Vault lookup
        // failures are non-fatal: an empty map just means labels stay blank.
        let label_map = load_credential_label_map(user_id).await;

        let mut summaries: Vec<BotSummary> = rows
            .into_iter()
            .map(|row| {
                let credential_id_str = row
                    .credential_id
                    .map(|id| id.to_string())
                    .unwrap_or_default();
                let credential_label = row
                    .credential_id
                    .and_then(|id| label_map.get(&id).cloned())
                    .unwrap_or_default();
                BotSummary {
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
                    created_at: row.created_at.0,
                    credential_id: credential_id_str,
                    credential_label,
                }
            })
            .collect();

        // Fill real trade stats from the counter + metrics tables. Without
        // this the dashboard's gRPC bot list shows a permanent "0 trades".
        self.enrich_bot_summaries(&mut summaries).await;
        Ok(summaries)
    }

    /// Populate `total_trades` / `winning_trades` / `win_rate` / `profit` on a
    /// page of gRPC bot summaries from `bot_performance_counters` +
    /// `bot_performance_metrics`. One lookup per bot, joined; a page holds only
    /// a handful of bots. Lookup failures leave the zeroed defaults in place.
    async fn enrich_bot_summaries(&self, summaries: &mut [BotSummary]) {
        #[derive(DeserializeRow)]
        struct CountersRow {
            total_trades: i64,
            winning_trades: i64,
        }
        #[derive(DeserializeRow)]
        struct MetricsRow {
            total_profit_loss: f64,
        }

        for summary in summaries.iter_mut() {
            let Ok(bot_id) = Uuid::parse_str(&summary.id) else { continue; };
            let counters: Vec<CountersRow> = self
                .app_state
                .cassandra
                .execute_typed(
                    "SELECT total_trades, winning_trades FROM bot_performance_counters WHERE bot_id = ?",
                    (bot_id,),
                    Consistency::Quorum,
                )
                .await
                .unwrap_or_default();
            if let Some(c) = counters.first() {
                summary.total_trades = c.total_trades as i32;
                summary.winning_trades = c.winning_trades as i32;
                summary.win_rate = if c.total_trades > 0 {
                    (c.winning_trades as f64 / c.total_trades as f64) * 100.0
                } else {
                    0.0
                };
            }
            let metrics: Vec<MetricsRow> = self
                .app_state
                .cassandra
                .execute_typed(
                    "SELECT total_profit_loss FROM bot_performance_metrics WHERE bot_id = ?",
                    (bot_id,),
                    Consistency::Quorum,
                )
                .await
                .unwrap_or_default();
            if let Some(m) = metrics.first() {
                summary.profit = m.total_profit_loss;
            }
        }
    }

    fn compute_stats(bots: &[BotSummary]) -> DashboardStats {
        let total_bots = bots.len() as i32;
        let active_bots = bots.iter().filter(|b| b.is_active).count() as i32;
        let total_profit: f64 = bots.iter().map(|b| b.profit).sum();
        let total_trades: i32 = bots.iter().map(|b| b.total_trades).sum();
        let winning_trades: i32 = bots.iter().map(|b| b.winning_trades).sum();
        let win_rate = if total_trades > 0 {
            (winning_trades as f64 / total_trades as f64) * 100.0
        } else {
            0.0
        };

        DashboardStats {
            total_bots,
            active_bots,
            total_profit,
            win_rate,
            total_trades,
            winning_trades,
        }
    }

    fn forwardable_proxy_header(key: &str) -> bool {
        !matches!(
            key.trim().to_ascii_lowercase().as_str(),
            "" | "authorization" | "cookie" | "host" | "connection" | "content-length"
        )
    }
}

fn extract_cookie_value<'a>(cookie_header: &'a str, name: &str) -> Option<&'a str> {
    cookie_header
        .split(';')
        .map(|part| part.trim())
        .find_map(|part| part.strip_prefix(&format!("{name}=")))
}

#[derive(Debug, DeserializeRow)]
struct TradingBotSummaryRow {
    id: Uuid,
    user_id: Uuid,
    name: String,
    broker: String,
    symbol: String,
    is_active: bool,
    // Cassandra `timestamp` column → must use CqlTimestamp on scylla 1.x.
    // Reading as `i64` fails with "Failed to type check Rust type i64 against
    // CQL type Native(Timestamp)" and the whole list query returns Err →
    // gRPC returns internal error → frontend shows an empty sidebar.
    created_at: CqlTimestamp,
    // Added via ALTER TABLE — null for legacy bots that stored encrypted keys
    // inline rather than referencing a credential_vault row.
    credential_id: Option<Uuid>,
}

async fn load_credential_label_map(user_id: Uuid) -> HashMap<Uuid, String> {
    let vault = VaultService::new();
    match vault.list_credentials(user_id, None).await {
        Ok(rows) => rows
            .into_iter()
            .map(|(cid, _broker, label, _active)| (cid, label))
            .collect(),
        Err(e) => {
            tracing::warn!(user = %user_id, error = ?e, "grpc list_bots: vault label lookup failed; bot cards will show no credential label");
            HashMap::new()
        }
    }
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
    type StreamBotEventsStream =
        std::pin::Pin<Box<dyn Stream<Item = Result<BotStreamEvent, Status>> + Send + 'static>>;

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

        let bots = self.fetch_bots_for_user(user_id, &payload).await?;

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

        let (_effective_tier, tier_limits) = self
            .app_state
            .auth_service
            .get_effective_limits_for_user(user_id)
            .await
            .map_err(|_| Status::internal("failed to resolve tier limits"))?;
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
            .execute_void(update_q, (CqlTimestamp(now_ts), bot_id), Consistency::Quorum)
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "grpc start_bot: UPDATE failed");
                Status::internal("failed to start bot")
            })?;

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
            .execute_void(update_q, (CqlTimestamp(now_ts), bot_id), Consistency::Quorum)
            .await
            .map_err(|e| {
                tracing::error!(user = %user_id, bot_id = %bot_id, error = ?e, "grpc stop_bot: UPDATE failed");
                Status::internal("failed to stop bot")
            })?;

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

        let brokers = build_brokers();

        Ok(Response::new(ListBrokersResponse { brokers }))
    }

    async fn get_dashboard_snapshot(
        &self,
        req: Request<DashboardSnapshotRequest>,
    ) -> Result<Response<DashboardSnapshotResponse>, Status> {
        let claims = self.authenticate(&req).await?;
        let user_id = Uuid::parse_str(&claims.sub)
            .map_err(|_| Status::unauthenticated("invalid user id"))?;

        let bots = self
            .fetch_bots_for_user(
                user_id,
                &ListBotsRequest {
                    user_id: claims.sub,
                    symbol: String::new(),
                    active_only: false,
                },
            )
            .await?;
        let stats = Self::compute_stats(&bots);
        let brokers = build_brokers();

        Ok(Response::new(DashboardSnapshotResponse {
            bots,
            brokers,
            stats: Some(stats),
        }))
    }

    async fn stream_bot_events(
        &self,
        req: Request<BotStreamRequest>,
    ) -> Result<Response<Self::StreamBotEventsStream>, Status> {
        let claims = self.authenticate(&req).await?;
        let bot_id = Uuid::parse_str(&req.get_ref().bot_id)
            .map_err(|_| Status::invalid_argument("invalid bot id"))?;
        let user_id = Uuid::parse_str(&claims.sub)
            .map_err(|_| Status::unauthenticated("invalid user id"))?;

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

        let include_welcome = req.get_ref().include_welcome;
        let bot_id_string = bot_id.to_string();
        let stream_bot_id = bot_id_string.clone();
        let mut rx = self.broadcast_tx.subscribe();

        let welcome = if include_welcome {
            Some(serde_json::json!({
                "type": "welcome",
                "bot_id": bot_id,
                "timestamp": chrono::Utc::now(),
            })
            .to_string())
        } else {
            None
        };

        let stream = BroadcastStream::new(rx).filter_map(move |msg| {
            let bot_id_string = stream_bot_id.clone();
            match msg {
                Ok(raw) => {
                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&raw) {
                        if value
                            .get("bot_id")
                            .and_then(|v| v.as_str())
                            .map(|id| id == bot_id_string)
                            .unwrap_or(false)
                        {
                            let timestamp = chrono::Utc::now().timestamp_millis();
                            return Some(Ok(BotStreamEvent {
                                bot_id: bot_id_string.clone(),
                                json: raw,
                                timestamp,
                            }));
                        }
                    }
                    None
                }
                Err(_) => None,
            }
        });

        let stream_with_welcome: Self::StreamBotEventsStream = if let Some(welcome_json) = welcome {
            let welcome_event = BotStreamEvent {
                bot_id: bot_id_string,
                json: welcome_json,
                timestamp: chrono::Utc::now().timestamp_millis(),
            };
            let welcome_stream = tokio_stream::once(Ok(welcome_event));
            Box::pin(welcome_stream.chain(stream))
        } else {
            Box::pin(stream)
        };

        Ok(Response::new(stream_with_welcome))
    }

    async fn proxy(&self, req: Request<ProxyRequest>) -> Result<Response<ProxyResponse>, Status> {
        let _claims = self.authenticate(&req).await?;
        let metadata = req.metadata().clone();
        let payload = req.into_inner();

        let method = match payload.method.trim().to_uppercase().as_str() {
            "GET" => reqwest::Method::GET,
            "POST" => reqwest::Method::POST,
            "PUT" => reqwest::Method::PUT,
            "PATCH" => reqwest::Method::PATCH,
            "DELETE" => reqwest::Method::DELETE,
            _ => return Err(Status::invalid_argument("unsupported method")),
        };

        if payload.path.is_empty() || !payload.path.starts_with('/') || payload.path.contains("..") {
            return Err(Status::invalid_argument("invalid path"));
        }

        let url = format!("{}{}", self.http_base_url.trim_end_matches('/'), payload.path);
        let mut builder = self.http_client.request(method, url);

        if let Some(auth) = metadata
            .get("authorization")
            .and_then(|value| value.to_str().ok())
        {
            builder = builder.header("authorization", auth);
        }
        if let Some(cookie) = metadata.get("cookie").and_then(|value| value.to_str().ok()) {
            builder = builder.header("cookie", cookie);
        }

        for (k, v) in payload.headers {
            if Self::forwardable_proxy_header(&k) {
                builder = builder.header(k, v);
            }
        }

        if !payload.body.is_empty() {
            builder = builder.body(payload.body);
        }

        let response = timeout(GRPC_BACKEND_TIMEOUT, builder.send())
            .await
            .map_err(|_| Status::deadline_exceeded("http proxy request timed out"))?
            .map_err(|e| Status::unavailable(e.to_string()))?;

        let status = response.status().as_u16() as u32;
        let headers = response.headers().clone();
        let content_type = headers
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .to_string();
        let body = timeout(GRPC_BACKEND_TIMEOUT, response.bytes())
            .await
            .map_err(|_| Status::deadline_exceeded("http proxy response body timed out"))?
            .map_err(|e| Status::internal(e.to_string()))?
            .to_vec();

        Ok(Response::new(ProxyResponse {
            status,
            body,
            content_type,
        }))
    }
}

/// Tonic interceptor that enforces a valid JWT on **every** RPC before the handler runs.
///
/// Per-handler `self.authenticate(&req)` calls still remain as defense-in-depth — they
/// additionally verify the user still exists in the database (an async lookup this
/// synchronous interceptor cannot perform). The interceptor's role is to guarantee that
/// any future RPC handler which forgets to call `self.authenticate` is still gated: a
/// request with no / invalid JWT never reaches the handler at all.
///
/// Note: this also authenticates the `Health` RPC. That is intentional — the HTTP health
/// endpoint exposed by the axum app (`/health`) is what load balancers / K8s probes
/// should use. The gRPC `Health` RPC is not considered a public-probe endpoint.
#[derive(Clone, Default)]
pub struct JwtAuthInterceptor;

impl tonic::service::Interceptor for JwtAuthInterceptor {
    fn call(&mut self, mut req: Request<()>) -> Result<Request<()>, Status> {
        let token = BotGrpcService::extract_token(req.metadata())?;
        let claims = validate_access_token(&token).map_err(|e| {
            tracing::warn!(error = %e, "grpc JwtAuthInterceptor: token validation failed");
            Status::unauthenticated(format!("invalid token: {e}"))
        })?;
        // Stash the validated claims so downstream handlers can skip re-parsing. This does
        // not remove the per-handler user-existence check (that requires an async DB call
        // which synchronous interceptors cannot do).
        req.extensions_mut().insert(claims);
        Ok(req)
    }
}

pub fn grpc_service(
    app_state: AppState,
    broadcast_tx: broadcast::Sender<String>,
) -> tonic::service::interceptor::InterceptedService<
    BotServiceServer<BotGrpcService>,
    JwtAuthInterceptor,
> {
    BotServiceServer::with_interceptor(
        BotGrpcService::new(app_state, broadcast_tx),
        JwtAuthInterceptor,
    )
}

fn build_brokers() -> Vec<BrokerInfo> {
    BrokerFactory::get_supported_brokers()
        .into_iter()
        // Skip brokers we don't surface in the UI's broker picker. The
        // `OnChain` variant is a meta-broker used only for swap routing
        // and has no UI-level credentials; advertising it used to panic
        // the gRPC handler via `unreachable!()` and drop the connection.
        .filter(|bt| !matches!(bt, BrokerType::KrakenFutures | BrokerType::OnChain))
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
                BrokerType::KuCoin => (
                    "KuCoin".to_string(),
                    "kucoin".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::CoinEx => (
                    "CoinEx".to_string(),
                    "coinex".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::CoinW => (
                    "CoinW".to_string(),
                    "coinw".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::MEXC => (
                    "MEXC".to_string(),
                    "mexc".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::OKX => (
                    "OKX".to_string(),
                    "okx".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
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
                BrokerType::Bybit => (
                    "Bybit".to_string(),
                    "bybit".to_string(),
                    vec!["api_key".to_string(), "secret_key".to_string()],
                ),
                BrokerType::Bitget => (
                    "Bitget (USDT-M perps)".to_string(),
                    "bitget".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::BloFin => (
                    "BloFin (USDT-M perps)".to_string(),
                    "blofin".to_string(),
                    vec![
                        "api_key".to_string(),
                        "secret_key".to_string(),
                        "passphrase".to_string(),
                    ],
                ),
                BrokerType::GmxV2 => (
                    "GMX V2 (on-chain perps)".to_string(),
                    "gmx_v2".to_string(),
                    vec!["wallet_address".to_string()],
                ),
                BrokerType::Hyperliquid => (
                    "Hyperliquid (on-chain perps)".to_string(),
                    "hyperliquid".to_string(),
                    vec!["wallet_address".to_string()],
                ),
                BrokerType::KrakenFutures | BrokerType::OnChain => unreachable!("unsupported brokers must not be advertised"),
            };

            let leverage_limits = BrokerFactory::get_leverage_limits(&broker_type).unwrap_or((0, 0));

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
        .collect()
}
