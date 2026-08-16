# EpochalQuant Trading Bot - New Features Specification

## Overview
This document outlines the architecture and implementation plan for 5 major new trading features:
1. **Copy Trading** - Replicate trades from any wallet
2. **Limit Orders** - Automated buy/sell based on trigger conditions
3. **DCA (Dollar-Cost Averaging)** - Interval-based automated buying
4. **Sniper** - Snipe newly launched tokens
5. **Portfolio Management** - Aggregate holdings across CEX/DEX/DeFi

---

## 1. Copy Trading

### Description
Monitor and replicate trades from any wallet address based on user-defined parameters.

### Architecture

#### Database Schema (Cassandra)
```cql
CREATE TABLE copy_trading_follows (
    user_id uuid,
    follow_id uuid,
    wallet_address text,
    chain text,  -- ETH, BSC, SOL, etc.
    
    -- Filtering parameters
    min_position_size decimal,
    max_position_size decimal,
    copy_percentage decimal,  -- % of wallet's position to copy (e.g., 10% = 0.1)
    allowed_tokens list<text>,  -- Whitelist, empty = all
    blocked_tokens list<text>,  -- Blacklist
    
    -- Execution settings
    slippage_tolerance decimal,
    gas_price_multiplier decimal,
    
    -- Status & metrics
    is_active boolean,
    total_trades_copied int,
    successful_copies int,
    failed_copies int,
    total_profit_usd decimal,
    
    created_at timestamp,
    updated_at timestamp,
    
    PRIMARY KEY (user_id, follow_id)
);

CREATE TABLE copy_trading_history (
    follow_id uuid,
    trade_id uuid,
    timestamp timestamp,
    
    source_wallet text,
    source_tx_hash text,
    source_action text,  -- BUY, SELL
    source_token text,
    source_amount decimal,
    source_price_usd decimal,
    
    copy_tx_hash text,
    copy_status text,  -- SUCCESS, FAILED, PENDING
    copy_amount decimal,
    copy_price_usd decimal,
    
    profit_usd decimal,
    
    PRIMARY KEY (follow_id, timestamp, trade_id)
) WITH CLUSTERING ORDER BY (timestamp DESC);
```

#### Components

1. **Wallet Monitor** (`src/copy_trading/wallet_monitor.rs`)
   - Subscribes to DEX events (Uniswap, PancakeSwap, Raydium, etc.)
   - Detects trades from followed wallets
   - Filters trades based on user parameters

2. **Trade Replicator** (`src/copy_trading/replicator.rs`)
   - Receives trade signals from wallet monitor
   - Calculates copy amount based on copy_percentage
   - Executes trade on user's behalf
   - Records result in copy_trading_history

3. **Performance Tracker** (`src/copy_trading/tracker.rs`)
   - Tracks copied trades
   - Calculates PNL
   - Updates metrics

#### API Routes

```rust
POST   /api/copy-trading/follow           // Start following a wallet
GET    /api/copy-trading/follows          // List followed wallets
PATCH  /api/copy-trading/follows/:id      // Update following parameters
DELETE /api/copy-trading/follows/:id      // Stop following
GET    /api/copy-trading/history/:id      // View copy history
GET    /api/copy-trading/performance/:id  // View performance metrics
```

#### Tier Limits
```rust
Free: 0 wallets
Basic: 1 wallet
Pro: 3 wallets
Advanced: 10 wallets
VIP: 25 wallets
Enterprise: Unlimited
```

---

## 2. Limit Orders

### Description
Set trigger conditions to automatically buy/sell tokens. Supports price-based, percentage-based, and market cap-based triggers.

### Architecture

#### Database Schema (Cassandra)
```cql
CREATE TABLE limit_orders (
    user_id uuid,
    order_id uuid,
    
    -- Order details
    symbol text,
    side text,  -- BUY, SELL
    quantity decimal,
    
    -- Trigger conditions
    trigger_type text,  -- PRICE, PERCENTAGE, MARKET_CAP
    trigger_price decimal,
    trigger_percentage decimal,  -- % change from current price
    trigger_market_cap decimal,
    base_price decimal,  -- For percentage calculations
    
    -- Execution settings
    order_type text,  -- MARKET, LIMIT
    limit_price decimal,
    slippage decimal,
    expires_at timestamp,
    
    -- Status
    status text,  -- ACTIVE, TRIGGERED, EXECUTED, CANCELLED, EXPIRED
    created_at timestamp,
    triggered_at timestamp,
    executed_at timestamp,
    
    -- Result
    execution_tx_hash text,
    execution_price decimal,
    execution_amount decimal,
    
    PRIMARY KEY (user_id, order_id)
);

CREATE INDEX ON limit_orders (status);  -- For querying active orders
```

#### Components

1. **Price Monitor** (`src/limit_orders/price_monitor.rs`)
   - Continuously monitors token prices
   - Evaluates trigger conditions for all active orders
   - Emits trigger events when conditions met

2. **Order Executor** (`src/limit_orders/executor.rs`)
   - Receives trigger events
   - Executes market/limit orders
   - Updates order status

3. **Market Cap Monitor** (`src/limit_orders/market_cap_monitor.rs`)
   - Fetches market cap data from CoinGecko/CoinMarketCap
   - Evaluates market cap triggers

#### API Routes

```rust
POST   /api/limit-orders            // Create limit order
GET    /api/limit-orders            // List user's limit orders
GET    /api/limit-orders/:id        // Get order details
PATCH  /api/limit-orders/:id        // Update order
DELETE /api/limit-orders/:id        // Cancel order
```

#### Tier Limits
```rust
Free: 2 active orders
Basic: 5 active orders
Pro: 20 active orders
Advanced: 50 active orders
VIP: 100 active orders
Enterprise: Unlimited
```

---

## 3. DCA (Dollar-Cost Averaging)

### Description
Automatically buy tokens at regular intervals to average entry price and reduce timing risk.

### Architecture

#### Database Schema (Cassandra)
```cql
CREATE TABLE dca_strategies (
    user_id uuid,
    strategy_id uuid,
    
    -- Strategy details
    name text,
    symbol text,
    amount_per_buy decimal,
    interval_minutes int,  -- Buy interval (60 = hourly, 1440 = daily)
    
    -- Schedule
    start_time timestamp,
    end_time timestamp,
    total_buys int,  -- Total number of buys to execute (0 = infinite)
    buys_executed int,
    
    -- Settings
    slippage decimal,
    gas_price_multiplier decimal,
    
    -- Status
    is_active boolean,
    last_buy_at timestamp,
    next_buy_at timestamp,
    
    -- Performance
    total_spent_usd decimal,
    total_tokens_bought decimal,
    average_price decimal,
    current_value_usd decimal,
    profit_usd decimal,
    
    created_at timestamp,
    updated_at timestamp,
    
    PRIMARY KEY (user_id, strategy_id)
);

CREATE TABLE dca_executions (
    strategy_id uuid,
    execution_id uuid,
    timestamp timestamp,
    
    amount_usd decimal,
    tokens_bought decimal,
    price decimal,
    tx_hash text,
    status text,  -- SUCCESS, FAILED
    
    PRIMARY KEY (strategy_id, timestamp, execution_id)
) WITH CLUSTERING ORDER BY (timestamp DESC);
```

#### Components

1. **DCA Scheduler** (`src/dca/scheduler.rs`)
   - Manages DCA strategy schedules
   - Triggers buys at specified intervals
   - Handles strategy activation/deactivation

2. **DCA Executor** (`src/dca/executor.rs`)
   - Executes interval buys
   - Records execution in dca_executions
   - Updates strategy metrics

3. **Performance Calculator** (`src/dca/performance.rs`)
   - Calculates average entry price
   - Computes current value and PNL
   - Updates DCA strategy metrics

#### API Routes

```rust
POST   /api/dca/strategies          // Create DCA strategy
GET    /api/dca/strategies          // List DCA strategies
GET    /api/dca/strategies/:id      // Get strategy details
PATCH  /api/dca/strategies/:id      // Update strategy
DELETE /api/dca/strategies/:id      // Stop/delete strategy
GET    /api/dca/executions/:id      // View execution history
```

#### Tier Limits
```rust
Free: 1 active strategy
Basic: 2 active strategies
Pro: 5 active strategies
Advanced: 15 active strategies
VIP: 50 active strategies
Enterprise: Unlimited
```

---

## 4. Sniper

### Description
Detect and automatically buy newly launched tokens based on configurable parameters (liquidity, holder count, etc.).

### Architecture

#### Database Schema (Cassandra)
```cql
CREATE TABLE sniper_configs (
    user_id uuid,
    config_id uuid,
    
    -- Target criteria
    chain text,  -- ETH, BSC, SOL
    dex text,  -- UNISWAP, PANCAKESWAP, RAYDIUM
    min_liquidity decimal,
    max_liquidity decimal,
    min_holders int,
    max_holders int,
    
    -- Buy parameters
    buy_amount_usd decimal,
    slippage decimal,
    gas_price_gwei decimal,
    
    -- Safety checks
    check_contract_verified boolean,
    check_honeypot boolean,
    check_ownership_renounced boolean,
    max_tax_percentage decimal,
    
    -- Execution
    is_active boolean,
    auto_execute boolean,  -- Auto-snipe or manual confirmation
    
    created_at timestamp,
    updated_at timestamp,
    
    PRIMARY KEY (user_id, config_id)
);

CREATE TABLE sniper_detections (
    config_id uuid,
    detection_id uuid,
    timestamp timestamp,
    
    -- Token details
    token_address text,
    token_name text,
    token_symbol text,
    pair_address text,
    
    -- Metrics
    liquidity_usd decimal,
    holder_count int,
    contract_verified boolean,
    is_honeypot boolean,
    buy_tax decimal,
    sell_tax decimal,
    
    -- Action taken
    action text,  -- SNIPED, SKIPPED, MANUAL_REVIEW
    snipe_tx_hash text,
    snipe_amount decimal,
    snipe_price decimal,
    
    PRIMARY KEY (config_id, timestamp, detection_id)
) WITH CLUSTERING ORDER BY (timestamp DESC);
```

#### Components

1. **Token Detector** (`src/sniper/detector.rs`)
   - Listens to DEX events for new pairs/pools
   - Filters based on user criteria
   - Performs safety checks

2. **Contract Analyzer** (`src/sniper/analyzer.rs`)
   - Checks contract verification
   - Detects honeypots
   - Analyzes buy/sell taxes
   - Checks ownership renouncement

3. **Snipe Executor** (`src/sniper/executor.rs`)
   - Executes snipe buy
   - Uses high gas price for frontrunning
   - Records result

#### API Routes

```rust
POST   /api/sniper/configs          // Create sniper config
GET    /api/sniper/configs          // List configs
PATCH  /api/sniper/configs/:id      // Update config
DELETE /api/sniper/configs/:id      // Delete config
GET    /api/sniper/detections/:id   // View detected tokens
POST   /api/sniper/execute/:id      // Manual snipe execution
```

#### Tier Limits
```rust
Free: 0 configs (feature disabled)
Basic: 1 config
Pro: 3 configs
Advanced: 10 configs
VIP: 25 configs
Enterprise: Unlimited
```

---

## 5. Portfolio Management

### Description
Aggregate and track holdings across all CEX, DEX, and DeFi protocols. Calculate comprehensive PNL, holdings value, and performance metrics.

### Architecture

#### Database Schema (Cassandra)
```cql
CREATE TABLE portfolio_sources (
    user_id uuid,
    source_id uuid,
    
    source_type text,  -- CEX, DEX_WALLET, DEFI_PROTOCOL
    source_name text,  -- BINANCE, COINBASE, UNISWAP, AAVE, etc.
    
    -- CEX credentials (encrypted)
    api_key_encrypted text,
    secret_key_encrypted text,
    
    -- Wallet address
    wallet_address text,
    chain text,
    
    -- Status
    is_active boolean,
    last_sync_at timestamp,
    
    created_at timestamp,
    
    PRIMARY KEY (user_id, source_id)
);

CREATE TABLE portfolio_holdings (
    user_id uuid,
    timestamp timestamp,
    token text,
    
    -- Holdings breakdown
    cex_balance decimal,
    dex_balance decimal,
    staked_balance decimal,
    lp_balance decimal,
    lending_balance decimal,
    total_balance decimal,
    
    -- Value metrics
    price_usd decimal,
    value_usd decimal,
    cost_basis decimal,
    unrealized_pnl decimal,
    
    PRIMARY KEY (user_id, timestamp, token)
) WITH CLUSTERING ORDER BY (timestamp DESC);

CREATE TABLE portfolio_snapshots (
    user_id uuid,
    snapshot_date date,
    
    total_value_usd decimal,
    total_cost_basis decimal,
    total_unrealized_pnl decimal,
    total_realized_pnl decimal,
    
    top_holdings map<text, decimal>,  -- token -> value_usd
    allocation map<text, decimal>,    // category -> percentage
    
    PRIMARY KEY (user_id, snapshot_date)
) WITH CLUSTERING ORDER BY (snapshot_date DESC);
```

#### Components

1. **CEX Integrator** (`src/portfolio/cex_integrator.rs`)
   - Connects to CEX APIs (Binance, Coinbase, Kraken)
   - Fetches spot balances
   - Fetches futures positions
   - Fetches staking balances

2. **DEX Scanner** (`src/portfolio/dex_scanner.rs`)
   - Scans wallet addresses for token balances
   - Multi-chain support (ETH, BSC, Polygon, Solana, etc.)
   - Uses RPC nodes + token APIs

3. **DeFi Position Tracker** (`src/portfolio/defi_tracker.rs`)
   - Tracks staking positions (various protocols)
   - Tracks lending positions (Aave, Compound, etc.)
   - Tracks liquidity pools (Uniswap, Curve, etc.)
   - Calculates rewards/yields

4. **PNL Calculator** (`src/portfolio/pnl_calculator.rs`)
   - Aggregates all holdings
   - Calculates cost basis (FIFO/LIFO)
   - Computes unrealized PNL
   - Computes realized PNL from trade history

5. **Portfolio Aggregator** (`src/portfolio/aggregator.rs`)
   - Combines data from all sources
   - Generates portfolio snapshots
   - Calculates allocations
   - Creates performance reports

#### API Routes

```rust
POST   /api/portfolio/sources        // Add CEX/wallet/DeFi source
GET    /api/portfolio/sources        // List all sources
DELETE /api/portfolio/sources/:id    // Remove source
POST   /api/portfolio/sync           // Force sync all sources
GET    /api/portfolio/overview       // Current portfolio overview
GET    /api/portfolio/holdings       // Detailed holdings breakdown
GET    /api/portfolio/pnl            // PNL summary
GET    /api/portfolio/history        // Historical snapshots
GET    /api/portfolio/allocation     // Asset allocation
```

#### Tier Limits
```rust
Free: 2 sources, 7-day history
Basic: 5 sources, 30-day history
Pro: 15 sources, 90-day history
Advanced: 50 sources, 1-year history
VIP: 100 sources, 3-year history
Enterprise: Unlimited sources, unlimited history
```

---

## Implementation Priority

### Phase 1: Foundation (Week 1-2)
1. **Cassandra Schema** - Create all tables
2. **Tier System Integration** - Add limits to TierLimits struct
3. **API Scaffolding** - Create route handlers with auth

### Phase 2: Core Features (Week 3-5)
1. **Limit Orders** - Simplest to implement, high user value
2. **DCA** - Simple scheduling logic, high user value
3. **Portfolio Management** - Requires multiple API integrations

### Phase 3: Advanced Features (Week 6-8)
1. **Copy Trading** - Requires real-time monitoring
2. **Sniper** - Most complex, requires contract analysis

### Phase 4: Testing & Optimization (Week 9-10)
1. Integration testing
2. Load testing
3. Performance optimization
4. Security audit

---

## Technical Requirements

### External Services Required

#### For Copy Trading:
- Web3 RPC nodes (Infura, Alchemy, QuickNode)
- DEX event subscriptions (The Graph, Moralis)

#### For Limit Orders:
- Price feeds (CoinGecko, CoinMarketCap APIs)
- Market cap data APIs

#### For Portfolio Management:
- CEX APIs: Binance, Coinbase, Kraken
- Blockchain RPC nodes (multi-chain)
- DeFi protocol APIs/subgraphs (Aave, Uniswap, etc.)

#### For Sniper:
- Real-time DEX event monitoring
- Contract verification APIs (Etherscan, BSCScan)
- Honeypot detection APIs

### Infrastructure

- **Message Queue**: Valkey/RabbitMQ for event processing
- **Caching**: Valkey for price caching, rate limiting
- **Background Jobs**: Tokio tasks for schedulers and monitors

---

## Security Considerations

1. **API Key Storage**: All CEX keys encrypted with user-specific key derivation
2. **Transaction Signing**: Private keys never stored, only derived on-demand
3. **Rate Limiting**: Strict limits per tier to prevent abuse
4. **Input Validation**: Comprehensive validation on all parameters
5. **Slippage Protection**: Hard caps on slippage to prevent sandwich attacks
6. **Gas Price Limits**: Maximum gas price limits to prevent excessive fees

---

## Monitoring & Alerts

1. **Failed Trades**: Alert user on copy trading failures
2. **Order Execution**: Notify on limit order triggers
3. **DCA Status**: Weekly summary of DCA performance
4. **Sniper Activity**: Instant notification on new token detections
5. **Portfolio Changes**: Daily/weekly portfolio summary emails
