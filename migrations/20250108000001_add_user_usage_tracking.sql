-- User usage tracking table for tier-based rate limiting
CREATE TABLE IF NOT EXISTS user_usage (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    action VARCHAR(50) NOT NULL,
    usage_count INTEGER NOT NULL DEFAULT 0,
    usage_date DATE NOT NULL DEFAULT CURRENT_DATE,
    created_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    updated_at TIMESTAMP WITH TIME ZONE DEFAULT NOW(),
    
    -- Ensure one record per user per action per day
    UNIQUE(user_id, action, usage_date)
);

-- Index for fast lookups
CREATE INDEX IF NOT EXISTS idx_user_usage_user_action_date ON user_usage(user_id, action, usage_date);

-- Update users table tier to support new tier system
-- 0: Free, 1: Basic, 2: Pro, 3: Advanced, 4: VIP, 5: Enterprise
COMMENT ON COLUMN users.tier IS '0: Free, 1: Basic, 2: Pro, 3: Advanced, 4: VIP, 5: Enterprise (white label)';
