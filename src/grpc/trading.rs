// TradingService gRPC handlers.
//
// Strongly-typed surface for internal callers (Telegram, Discord, Agent)
// to place and cancel orders without going through REST. To avoid
// duplicating the 500+ lines of order-execution logic in api/trading.rs,
// each handler forwards to the local REST endpoint over loopback HTTP —
// the same pattern the existing `BotService::proxy` RPC uses. This
// keeps a single source of truth for business logic; gRPC adds typing
// at the wire, nothing else.
//
// REST endpoints stay public and unchanged:
//   POST   /api/trading/buy
//   POST   /api/trading/sell
//   DELETE /api/limit-orders/{id}

use std::time::Duration;

use reqwest::Client;
use serde_json::{json, Value};
use tokio::time::timeout;
use tonic::{Request, Response, Status};

use crate::api::AppState;
use crate::security::auth::{validate_access_token, Claims};

use super::epochalquant_bot::trading_service_server::{TradingService, TradingServiceServer};
use super::epochalquant_bot::{
    CancelOrderRequest, CancelOrderResponse, PlaceOrderRequest, PlaceOrderResponse,
};
use super::{BotGrpcService, JwtAuthInterceptor};

const GRPC_BACKEND_TIMEOUT: Duration = Duration::from_secs(12);

#[derive(Clone)]
pub struct TradingGrpcService {
    app_state: AppState,
    http_client: Client,
    http_base_url: String,
}

impl TradingGrpcService {
    pub fn new(app_state: AppState) -> Self {
        let port = std::env::var("PORT")
            .unwrap_or_else(|_| "5000".to_string())
            .parse::<u16>()
            .unwrap_or(5000);
        let http_base_url = std::env::var("GRPC_HTTP_PROXY_BASE_URL")
            .unwrap_or_else(|_| format!("http://127.0.0.1:{port}"));
        Self {
            app_state,
            http_client: Client::new(),
            http_base_url,
        }
    }

    // Mirrors BotGrpcService::authenticate. Defense-in-depth: the
    // JwtAuthInterceptor already validated the token shape, but the
    // synchronous interceptor can't verify the user still exists.
    async fn authenticate<T: Send>(&self, req: &Request<T>) -> Result<Claims, Status> {
        let token = BotGrpcService::extract_token(req.metadata())?;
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

    fn auth_header(req: &Request<impl Send>) -> Option<String> {
        req.metadata()
            .get("authorization")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
    }

    fn cookie_header(req: &Request<impl Send>) -> Option<String> {
        req.metadata()
            .get("cookie")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string())
    }
}

fn build_place_order_body(payload: &PlaceOrderRequest) -> Value {
    // Mirrors models::trading_history::CreateTradeOrder. Optional gRPC
    // fields become absent JSON keys (serde defaults to Option::None).
    let mut body = json!({
        "bot_id": payload.bot_id,
        "order_type": payload.order_type,
        "quantity": payload.quantity,
        "execution_type": payload.execution_type,
    });
    let obj = body.as_object_mut().expect("json object");
    if let Some(v) = &payload.price {
        obj.insert("price".into(), Value::String(v.clone()));
    }
    if let Some(v) = &payload.stop_price {
        obj.insert("stop_price".into(), Value::String(v.clone()));
    }
    if let Some(v) = &payload.exit_reason {
        obj.insert("exit_reason".into(), Value::String(v.clone()));
    }
    if let Some(v) = payload.enable_mev_protection {
        obj.insert("enable_mev_protection".into(), Value::Bool(v));
    }
    if let Some(v) = payload.enable_slippage_minimization {
        obj.insert("enable_slippage_minimization".into(), Value::Bool(v));
    }
    if let Some(v) = payload.max_slippage_bps {
        obj.insert("max_slippage_bps".into(), Value::Number(v.into()));
    }
    if let Some(v) = payload.execution_slices {
        obj.insert("execution_slices".into(), Value::Number(v.into()));
    }
    if let Some(v) = payload.mev_price_guard_bps {
        obj.insert("mev_price_guard_bps".into(), Value::Number(v.into()));
    }
    if let Some(v) = &payload.contract_type {
        obj.insert("contract_type".into(), Value::String(v.clone()));
    }
    if let Some(v) = &payload.margin_mode {
        obj.insert("margin_mode".into(), Value::String(v.clone()));
    }
    if let Some(v) = payload.leverage {
        obj.insert("leverage".into(), Value::Number(v.into()));
    }
    if let Some(v) = &payload.collateral {
        obj.insert("collateral".into(), Value::String(v.clone()));
    }
    body
}

#[tonic::async_trait]
impl TradingService for TradingGrpcService {
    async fn place_order(
        &self,
        req: Request<PlaceOrderRequest>,
    ) -> Result<Response<PlaceOrderResponse>, Status> {
        self.authenticate(&req).await?;

        let auth = Self::auth_header(&req);
        let cookie = Self::cookie_header(&req);
        let payload = req.into_inner();

        let path = match payload.order_type.to_ascii_uppercase().as_str() {
            "BUY" => "/api/trading/buy",
            "SELL" => "/api/trading/sell",
            other => {
                return Err(Status::invalid_argument(format!(
                    "invalid order_type '{other}' (expected BUY or SELL)"
                )));
            }
        };

        let body = build_place_order_body(&payload);
        let url = format!("{}{}", self.http_base_url.trim_end_matches('/'), path);
        let mut builder = self
            .http_client
            .post(&url)
            .header("content-type", "application/json")
            .json(&body);
        if let Some(auth) = auth {
            builder = builder.header("authorization", auth);
        }
        if let Some(cookie) = cookie {
            builder = builder.header("cookie", cookie);
        }

        let response = timeout(GRPC_BACKEND_TIMEOUT, builder.send())
            .await
            .map_err(|_| Status::deadline_exceeded("place_order forward timed out"))?
            .map_err(|e| Status::unavailable(e.to_string()))?;

        let status = response.status();
        let json: Value = timeout(GRPC_BACKEND_TIMEOUT, response.json::<Value>())
            .await
            .map_err(|_| Status::deadline_exceeded("place_order response body timed out"))?
            .map_err(|e| Status::internal(format!("invalid REST response: {e}")))?;

        if !status.is_success() {
            // The REST handler returns 200 with `success: false` for
            // most rejection paths, so a non-2xx here is a real server
            // error worth surfacing as gRPC INTERNAL.
            return Err(Status::internal(format!(
                "REST place_order returned {} — body: {}",
                status, json
            )));
        }

        let success = json.get("success").and_then(Value::as_bool).unwrap_or(false);
        let message = json
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let trade_id = json
            .get("trade_id")
            .and_then(Value::as_str)
            .map(|s| s.to_string());
        let executed_price = json
            .get("executed_price")
            .map(|v| v.to_string().trim_matches('"').to_string());
        let executed_quantity = json
            .get("executed_quantity")
            .map(|v| v.to_string().trim_matches('"').to_string());

        Ok(Response::new(PlaceOrderResponse {
            success,
            message,
            trade_id,
            executed_price,
            executed_quantity,
        }))
    }

    async fn cancel_order(
        &self,
        req: Request<CancelOrderRequest>,
    ) -> Result<Response<CancelOrderResponse>, Status> {
        self.authenticate(&req).await?;

        let auth = Self::auth_header(&req);
        let cookie = Self::cookie_header(&req);
        let order_id = req.into_inner().order_id;
        if order_id.is_empty() {
            return Err(Status::invalid_argument("order_id is required"));
        }
        // Reject path-injection attempts before building the URL.
        if order_id.contains('/') || order_id.contains("..") {
            return Err(Status::invalid_argument("invalid order_id"));
        }

        let url = format!(
            "{}/api/limit-orders/{}",
            self.http_base_url.trim_end_matches('/'),
            order_id
        );
        let mut builder = self.http_client.delete(&url);
        if let Some(auth) = auth {
            builder = builder.header("authorization", auth);
        }
        if let Some(cookie) = cookie {
            builder = builder.header("cookie", cookie);
        }

        let response = timeout(GRPC_BACKEND_TIMEOUT, builder.send())
            .await
            .map_err(|_| Status::deadline_exceeded("cancel_order forward timed out"))?
            .map_err(|e| Status::unavailable(e.to_string()))?;

        let status = response.status();
        if status.as_u16() == 404 {
            return Err(Status::not_found("limit order not found"));
        }
        let json: Value = timeout(GRPC_BACKEND_TIMEOUT, response.json::<Value>())
            .await
            .map_err(|_| Status::deadline_exceeded("cancel_order response body timed out"))?
            .map_err(|e| Status::internal(format!("invalid REST response: {e}")))?;

        if !status.is_success() {
            return Err(Status::internal(format!(
                "REST cancel_order returned {} — body: {}",
                status, json
            )));
        }

        let success = json.get("success").and_then(Value::as_bool).unwrap_or(false);
        let message = json
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_string();
        let status_field = json
            .get("status")
            .and_then(Value::as_str)
            .map(|s| s.to_string());

        Ok(Response::new(CancelOrderResponse {
            success,
            message,
            status: status_field,
        }))
    }
}

pub fn trading_grpc_service(
    app_state: AppState,
) -> tonic::service::interceptor::InterceptedService<
    TradingServiceServer<TradingGrpcService>,
    JwtAuthInterceptor,
> {
    TradingServiceServer::with_interceptor(
        TradingGrpcService::new(app_state),
        JwtAuthInterceptor,
    )
}
