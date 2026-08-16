use serde::{Deserialize, Serialize};
use uuid::Uuid;
use chrono::{DateTime, Utc};
use serde_json::Value;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MonteCarloSimulation {
    pub id: Uuid,
    pub bot_id: Uuid,
    pub user_id: Uuid,
    pub simulation_name: String,
    pub iterations: i32,
    pub initial_balance: f64,
    pub final_balance_avg: f64,
    pub final_balance_std: f64,
    pub max_drawdown: f64,
    pub win_rate: f64,
    pub sharpe_ratio: Option<f64>,
    pub parameters: Value,
    pub created_at: DateTime<Utc>,
}

impl MonteCarloSimulation {
    pub fn new(
        bot_id: Uuid,
        user_id: Uuid,
        simulation_name: String,
        iterations: i32,
        initial_balance: f64,
        parameters: Value,
    ) -> Self {
        Self {
            id: Uuid::new_v4(),
            bot_id,
            user_id,
            simulation_name,
            iterations,
            initial_balance,
            final_balance_avg: 0.0,
            final_balance_std: 0.0,
            max_drawdown: 0.0,
            win_rate: 0.0,
            sharpe_ratio: None,
            parameters,
            created_at: Utc::now(),
        }
    }
}
