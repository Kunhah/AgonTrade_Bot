-- Create trading_history table for temporary PostgreSQL persistence
-- TODO: Migrate to Cassandra for horizontal scaling
CREATE TABLE IF NOT EXISTS trading_history (
    id UUID PRIMARY KEY,
    bot_id UUID NOT NULL REFERENCES trading_bots(id) ON DELETE CASCADE,
    order_type VARCHAR(10) NOT NULL,
    quantity DECIMAL(20, 8) NOT NULL,
    price DECIMAL(20, 8) NOT NULL,
    total_amount DECIMAL(20, 8) NOT NULL,
    profit_loss DECIMAL(20, 8),
    timestamp TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT check_order_type CHECK (order_type IN ('BUY', 'SELL'))
);

-- Index for fast lookups by bot_id
CREATE INDEX IF NOT EXISTS idx_trading_history_bot_id ON trading_history(bot_id);
-- Index for timestamp ordering
CREATE INDEX IF NOT EXISTS idx_trading_history_timestamp ON trading_history(timestamp DESC);
