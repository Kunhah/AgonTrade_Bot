use axum::{
    extract::{Extension, Path},
    http::StatusCode,
    response::Json,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

use crate::models::User;

#[derive(Debug, Deserialize)]
pub struct CreateSimulationRequest {
    pub bot_id: Uuid,
    pub simulation_name: String,
    pub iterations: u32,
    pub initial_balance: f64,
    pub parameters: Value,
}

#[derive(Debug, Serialize)]
pub struct SimulationResponse {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub simulation_name: String,
    pub iterations: u32,
    pub initial_balance: f64,
    pub final_balance_avg: f64,
    pub final_balance_std: f64,
    pub max_drawdown: f64,
    pub win_rate: f64,
    pub sharpe_ratio: Option<f64>,
    pub parameters: Value,
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// Create a new Monte Carlo simulation
pub async fn create_simulation(
    Extension(user): Extension<User>,
    Json(request): Json<CreateSimulationRequest>,
) -> Result<Json<SimulationResponse>, StatusCode> {
    // JWT middleware already validated authentication
    
    // TODO: Run Monte Carlo simulation and store results in Cassandra
    // For now, return a mock response
    
    Ok(Json(SimulationResponse {
        id: Uuid::new_v4(),
        bot_id: request.bot_id,
        simulation_name: request.simulation_name,
        iterations: request.iterations,
        initial_balance: request.initial_balance,
        final_balance_avg: request.initial_balance * 1.15,
        final_balance_std: request.initial_balance * 0.05,
        max_drawdown: 0.12,
        win_rate: 0.65,
        sharpe_ratio: Some(1.8),
        parameters: request.parameters,
        created_at: chrono::Utc::now(),
    }))
}

/// Get a specific simulation by ID
pub async fn get_simulation(
    Path(id): Path<Uuid>,
    Extension(user): Extension<User>,
) -> Result<Json<SimulationResponse>, StatusCode> {
    // JWT middleware already validated authentication
    
    // TODO: Query Cassandra for simulation data
    Err(StatusCode::NOT_FOUND)
}

/// List all simulations for a specific bot
pub async fn list_bot_simulations(
    Path(bot_id): Path<Uuid>,
    Extension(user): Extension<User>,
) -> Result<Json<Vec<SimulationResponse>>, StatusCode> {
    // JWT middleware already validated authentication
    
    // TODO: Query Cassandra for all simulations for this bot
    Ok(Json(vec![]))
}
