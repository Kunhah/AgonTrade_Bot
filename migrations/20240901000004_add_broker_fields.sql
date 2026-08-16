-- Add additional broker support fields to trading_bots table

ALTER TABLE trading_bots 
ADD COLUMN IF NOT EXISTS passphrase_encrypted TEXT,
ADD COLUMN IF NOT EXISTS leverage INTEGER,
ADD COLUMN IF NOT EXISTS margin_type VARCHAR(50),
ADD COLUMN IF NOT EXISTS position_side VARCHAR(50);

-- Update broker column to allow more broker types
ALTER TABLE trading_bots 
ALTER COLUMN broker TYPE VARCHAR(50);

-- Add comment to describe supported broker types
COMMENT ON COLUMN trading_bots.broker IS 'Supported brokers: binance_spot, binance_futures, coinbase, kraken, kraken_futures';
COMMENT ON COLUMN trading_bots.leverage IS 'Leverage for futures trading (1-125 for Binance Futures, 1-50 for Kraken Futures)';
COMMENT ON COLUMN trading_bots.margin_type IS 'Margin type: ISOLATED or CROSSED (futures only)';
COMMENT ON COLUMN trading_bots.position_side IS 'Position side: BOTH, LONG, SHORT (futures only)';