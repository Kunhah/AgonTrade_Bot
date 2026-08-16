-- EpochalQuant Trading Bot Platform Database Schema
-- Trading bots for a new era
-- PostgreSQL: User management only (trading data moved to Cassandra)

-- Users table with authentication and tier management
CREATE TABLE IF NOT EXISTS users (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    username VARCHAR(255) UNIQUE NOT NULL,
    password_hash VARCHAR(64) NOT NULL, -- Keccak256 hash
    email VARCHAR(255),
    tier INTEGER NOT NULL DEFAULT 0, -- 0: Free, 1: Basic, 2: Pro, 3: Advanced, 4: VIP, 5: Enterprise
    max_active_bots INTEGER NOT NULL DEFAULT 1,
    max_active_bots_full INTEGER NOT NULL DEFAULT 0,
    amount_tradeable DECIMAL(15,2) NOT NULL DEFAULT 1000.00,
    amount_traded DECIMAL(15,2) NOT NULL DEFAULT 0.00,
    max_online_backtests INTEGER NOT NULL DEFAULT 0,
    amount_online_backtests INTEGER NOT NULL DEFAULT 0,
    reset_timestamp TIMESTAMP WITH TIME ZONE DEFAULT NOW() + INTERVAL '30 days',
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Index for performance
CREATE INDEX IF NOT EXISTS idx_users_username ON users(username);
