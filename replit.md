# Overview

"EpochalQuant" is a production-ready cryptocurrency trading bot platform designed for high performance and scalability. It supports multiple major brokers (Binance Spot/Futures, Coinbase, Kraken), features horizontal scaling through a **Cassandra-only** database architecture (RF=3, QUORUM consistency), and includes a robust 6-tier JWT authentication system. The platform uses **Redis/Valkey** for bot state caching and **GraphQL** for real-time data updates.

Key capabilities include:
- Multi-broker support with real-time data.
- Advanced trading features like copy trading, limit orders, DCA, and sniper bots.
- Comprehensive portfolio management across CEX, DEX, and DeFi.
- Robust security with 6-tier authorization and atomic rate limiting.
- Dual-chain swap integration for EVM and Solana networks.
- A backtesting framework for strategy validation and risk assessment.

# User Preferences

Preferred communication style: Simple, everyday language.

# System Architecture

## Core Trading Engine
- **Multi-threaded Design**: Each trading pair operates in its own thread for concurrent execution.
- **Configurable Parameters**: Extensive configuration options for sensitivity, thresholds, stop-loss, and take-profit.
- **Modular Broker Support**: Abstract interface allows easy integration with various exchanges.
- **Decision Making**: Sensitivity-based buy/sell logic, multiple stop-loss mechanisms (partial, lower-half average, last-price), adaptive thresholds, and configurable take-profit strategies.

## Market Data Integration (December 2025 - GraphQL Migration)
- **Real-time Data**: GraphQL subscriptions for live market data streaming (replaced WebSockets)
- **GraphQL Endpoints**:
    - `/graphql` - Query and mutation endpoint with playground
    - `/graphql/ws` - Subscription endpoint for real-time updates
- **Subscription Types**: `bot_updates`, `market_updates`, `all_updates`
- **Order Execution**: REST API integration for order placement and account management
- **Data Processing**: Real-time price analysis and trading signal generation

## Instance Coordination (December 2025 - Redis Migration)
- **DELETED**: Python TCP coordination server (`coord_server.rs`, `bot_distributor.rs`)
- **REPLACED**: Redis/Valkey distributed locks for bot instance coordination
- **Lock Pattern**: `SET lock:bot:{id} {instance_id} NX EX {ttl}` for single-runner semantics
- **Heartbeat**: Bot heartbeats stored in Redis with automatic expiry

## Backtesting Framework
- **Historical Data**: CSV-based historical data processing for strategy validation and risk assessment.

## Authentication & Authorization
- **JWT-Based Security**: Token-based authentication with refresh tokens.
- **6-Tier System**: Free, Basic, Pro, Advanced, VIP, Enterprise tiers with configurable limits per feature (e.g., active bots, API calls, backtests).
- **Database-Backed Usage Tracking**: PostgreSQL-persisted daily action limits enforced atomically.

## Database Architecture (December 2025 - Migration In Progress)
- **Apache Cassandra** (Primary - RF=3, QUORUM):
    - **Replication Factor**: 3 (production-ready)
    - **Consistency**: QUORUM for all user/auth operations, ONE for analytics
    - **User Tables**: `users`, `users_by_email`, `users_by_username`, `auth_tokens`, `user_api_keys`, `rate_limit_counters`, `user_tier_limits`
    - **Trading Tables**: `trading_bots`, `trading_history`, `technical_indicators`, `monte_carlo_simulations`, `backtest_results`
    - **Feature Tables**: `copy_trading_configs`, `limit_orders`, `dca_strategies`, `sniper_configs`, `portfolio_holdings`
    - **Data Management**: Partitioned by `user_id`, clustered by timestamps `DESC`, TTL on high-volume data
- **PostgreSQL** (Legacy - being phased out):
    - Some API handlers still use PostgreSQL for user operations
    - Full migration to Cassandra pending in `src/api/` handlers
    - Migration priority: auth.rs, users.rs, trading_bots.rs

## Redis/Valkey Cache Layer (December 2025 Addition)
- **Purpose**: Bot state caching, session management, distributed locks, rate limiting
- **Key Schemas**:
    - `bot:{bot_id}` - Bot state JSON with 1-hour TTL
    - `user:{user_id}:bots` - Set of user's bot IDs
    - `bots:active` - Set of all active bot IDs
    - `lock:bot:{bot_id}` - Distributed lock for bot execution
    - `session:{session_id}` - User session data
    - `ratelimit:{user_id}:{action}:{window}` - Rate limit counters
- **Connection Pooling**: bb8 pool with 20 max connections

## Solana & EVM Swap Integration (December 2025 - Public Routes)
- **Dual-Chain Support**: Swap functionalities for EVM chains (Ethereum, BSC, Polygon, Arbitrum, Optimism, Base, Avalanche) and Solana.
- **Smart Contracts**: `SwapLib.sol` (EVM) integrating Uniswap, SushiSwap, PancakeSwap, Curve; `Swap.rs` (Solana) with Raydium, Orca, Jupiter routing.
- **Fee Model**: Volume-based 0.97% fee per transaction collected on-chain via smart contract
    - Unauthenticated users: Full 0.97% fee on all transactions
    - Free tier: 0.97% fee with access to basic features
    - Paid tiers: Reduced fees (50 bps for Basic, 25 bps for Pro, 10 bps for Advanced, 0 for VIP/Enterprise)
- **Public Endpoints** (no auth required):
    - `/api/solana/quote`, `/api/solana/swap`, `/api/solana/status/:signature`
    - `/api/evm/chains`, `/api/evm/quote`, `/api/evm/build-tx`, `/api/evm/swap`, `/api/evm/status/:chain/:tx_hash`
    - `/api/public/tokens`, `/api/public/prices`, `/api/public/gas`, `/api/public/quote`, `/api/public/estimate`
    - `/api/fees`, `/api/tiers`, `/api/tiers/free`, `/api/auth/register`

## Configuration Management
- **Environment Variables**: Secure management of API keys and configurations.
- **Multi-asset Support**: Simultaneous trading across diverse cryptocurrency pairs.

# External Dependencies

## Cryptocurrency Exchange APIs
- **Binance API**: For Spot and Futures market data and trade execution.
- **Coinbase API**: For market data and trading.
- **Kraken API**: For market data and trading.
- **WebSocket Streams**: Real-time price feeds and order book updates from all integrated exchanges.
- **REST Endpoints**: Account management, order placement, and trade history for all integrated exchanges.

## Development and Build Tools
- **Rust Ecosystem**: Core language with `tokio` (async operations), `serde` (serialization), `reqwest` (HTTP clients).
- **Python**: For the TCP-based instance coordination server.
- **AWS Security**: AWS-LC cryptographic library.

## Data Processing Libraries
- **CSV Processing**: For historical data analysis and backtesting.
- **HTTP/WebSocket Clients**: For network communication with exchange APIs.
- **Serialization**: JSON and binary data processing.

## Database Systems
- **PostgreSQL**: Used with `SQLx` for connection pooling.
- **Apache Cassandra**: Used with `ScyllaDB Rust driver` for high-volume time-series data.

## System Dependencies
- **Tokio**: Asynchronous runtime for high-performance trading.
- **Cryptographic Libraries**: For secure handling of API credentials.