-- Add instance management fields for horizontal scaling
ALTER TABLE trading_bots ADD COLUMN instance_id VARCHAR(255) NULL;
ALTER TABLE trading_bots ADD COLUMN heartbeat_at TIMESTAMP NULL;
ALTER TABLE trading_bots ADD COLUMN lease_expires_at TIMESTAMP NULL;
ALTER TABLE trading_bots ADD COLUMN last_signal_at TIMESTAMP NULL;

-- Create index for efficient instance queries
CREATE INDEX idx_trading_bots_instance_id ON trading_bots(instance_id);
CREATE INDEX idx_trading_bots_lease_expires ON trading_bots(lease_expires_at);
CREATE INDEX idx_trading_bots_active_lease ON trading_bots(is_active, lease_expires_at);