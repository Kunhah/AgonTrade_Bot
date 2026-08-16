# EpochalQuant - Advanced Cryptocurrency Trading Bot Platform

> "Trading bots for a new era" - A sophisticated, production-ready trading bot platform supporting multiple brokers with horizontal scaling capabilities, database-based bot distribution, secure authentication, and WebSocket-driven real-time processing.

## 🛡️ Security-First Architecture

EpochalQuant has been designed with enterprise-grade security from the ground up:

- **Argon2id Password Hashing** - Industry-standard secure password hashing with salt
- **JWT Authentication** - Stateless authentication with secure token validation
- **AES-256-GCM Encryption** - Military-grade encryption for API keys and sensitive data
- **Rate Limiting** - Tier-based rate limiting to prevent abuse and DDoS attacks
- **Input Validation** - Comprehensive validation and sanitization of all user inputs
- **SQL Injection Prevention** - Parameterized queries and safe database operations

## 🏗️ System Architecture

### Core Components

1. **Trading Engine** - Multi-threaded execution for concurrent trading across multiple cryptocurrency pairs
2. **Broker Integration** - Abstract broker interface supporting Binance (Spot/Futures), Coinbase Pro, and Kraken
3. **Instance Manager** - Horizontal scaling with database-based bot distribution across Docker pods
4. **WebSocket Manager** - Real-time market data streaming and processing
5. **Security Layer** - Authentication, authorization, and data protection
6. **REST API** - Complete API for bot management, trading, and analytics

### Supported Brokers

- **Binance Spot** - Spot trading on the world's largest crypto exchange
- **Binance Futures** - Leverage trading with advanced risk management
- **Coinbase Pro** - Professional trading platform with advanced order types
- **Kraken** - Secure and reliable crypto exchange
- **Kraken Futures** - Derivatives trading with institutional-grade security

## 🚀 Quick Start

### Prerequisites

- Rust 1.70+ 
- PostgreSQL 14+
- Docker (for containerized deployment)
- API keys from your chosen exchange(s)

### Environment Setup

1. **Clone the repository:**
```bash
git clone https://github.com/your-org/epochalquant
cd epochalquant
```

2. **Set up environment variables:**
```bash
cp .env.example .env
```

Edit `.env` with your configuration:
```env
# Database
DATABASE_URL=postgresql://username:password@localhost/epochalquant

# Security
JWT_SECRET=your-256-bit-secret-key-here
MASTER_ENCRYPTION_KEY=your-master-encryption-key

# Server
SERVER_HOST=0.0.0.0
SERVER_PORT=8080

# Logging
RUST_LOG=info

# Optional: Instance ID (auto-generated if not set)
EPOCHALQUANT_INSTANCE_ID=production-1
```

3. **Run database migrations:**
```bash
# Install sqlx-cli if you haven't already
cargo install sqlx-cli

# Run migrations
sqlx database create
sqlx migrate run
```

4. **Build and run:**
```bash
# Development
cargo run --bin epochalquant

# Production
cargo build --release
./target/release/epochalquant
```

## 📊 API Endpoints

### Authentication

```bash
# Login
POST /api/auth/login
{
  "username": "your_username",
  "password": "your_password"
}

# Returns JWT tokens for authentication
```

### Bot Management

```bash
# Create a new trading bot
POST /api/bots
Authorization: Bearer <access_token>
{
  "name": "BTC Scalper",
  "broker": "binance_spot",
  "symbol": "BTCUSDT",
  "strategy": "ema_crossover",
  "quantity": 0.001,
  "api_key_encrypted": "encrypted_api_key",
  "secret_key_encrypted": "encrypted_secret_key"
}

# List all bots
GET /api/bots
Authorization: Bearer <access_token>

# Get bot details
GET /api/bots/{bot_id}
Authorization: Bearer <access_token>

# Start/Stop bot
POST /api/bots/{bot_id}/start
POST /api/bots/{bot_id}/stop
Authorization: Bearer <access_token>

# Get bot performance
GET /api/bots/{bot_id}/performance
Authorization: Bearer <access_token>
```

### Trading Operations

```bash
# Manual buy order
POST /api/trading/buy
Authorization: Bearer <access_token>
{
  "bot_id": "uuid",
  "quantity": 0.001,
  "price": 45000.00
}

# Manual sell order
POST /api/trading/sell
Authorization: Bearer <access_token>
{
  "bot_id": "uuid",
  "quantity": 0.001,
  "price": 46000.00
}

# Get trading history
GET /api/trading/history/{bot_id}
Authorization: Bearer <access_token>
```

### Broker Information

```bash
# Get supported brokers
GET /api/brokers

# Get available symbols for a broker
GET /api/brokers/symbols?broker=binance_spot

# Get real-time market data
GET /api/brokers/market-data?broker=binance_spot&symbol=BTCUSDT
```

## 🚨 Security Vulnerabilities Fixed

The following **CRITICAL** security issues have been identified and resolved:

### ✅ Password Security
- **Fixed**: Insecure Keccak256 hashing → Secure Argon2id with salt
- **Fixed**: Password strength requirements (12+ chars, complexity)
- **Fixed**: Protection against common weak passwords

### ✅ Authentication System  
- **Fixed**: Broken token system → Proper JWT implementation
- **Fixed**: Hardcoded master passwords → Environment-based secrets
- **Fixed**: Token expiration and refresh mechanism

### ✅ API Key Protection
- **Fixed**: Plaintext API key storage → AES-256-GCM encryption
- **Fixed**: Hardcoded demo credentials in production paths
- **Fixed**: Secure key derivation with PBKDF2

### ✅ Input Validation & Rate Limiting
- **Fixed**: No input validation → Comprehensive sanitization
- **Fixed**: Missing rate limiting → Tier-based limits (60-600 req/min)
- **Fixed**: No CORS protection → Configurable CORS policies

## 🔒 Security Best Practices

### API Key Management

1. **Never store API keys in plain text**
2. **Use the built-in encryption system:**
```bash
# API keys are automatically encrypted using AES-256-GCM
# Provide the MASTER_ENCRYPTION_KEY in your environment
```

3. **Rotate keys regularly**
4. **Use exchange-specific API restrictions** (IP whitelisting, trading-only permissions)

### Authentication

1. **Use strong passwords** (minimum 12 characters, mixed case, numbers, symbols)
2. **JWT tokens expire in 1 hour** - implement refresh logic in your client
3. **Rate limiting is enforced** - respect the limits based on your tier

### Network Security

1. **Use HTTPS in production**
2. **Implement reverse proxy** (nginx/cloudflare) for additional protection
3. **Restrict database access** to application servers only
4. **Enable firewall rules** for your infrastructure

## 📈 User Tiers & Rate Limits

| Tier | Name | API Calls/min | Concurrent Bots | Features |
|------|------|---------------|-----------------|----------|
| 0 | Free | 60 | 3 | Basic trading, 1 exchange |
| 1 | Pro | 120 | 10 | Multiple exchanges, advanced analytics |
| 2 | Advanced | 300 | 25 | High-frequency trading, custom strategies |
| 3 | VIP | 600 | 50 | White-label access, priority support |

## ⚠️ Disclaimer

**Trading cryptocurrencies involves substantial risk of loss and is not suitable for everyone. Past performance is not indicative of future results. This software is for educational and research purposes. Use at your own risk.**

---

## 📋 Legacy Documentation

### Original Parameter Guide

For historical reference, the original command-line interface supported these parameters:

**1. broker
Type: String
Description: The broker that will be used. The program matches it with the know websocket and api
Example: Binance

2. symbol
Type: String
Description: The symbol of the cryptocurrency to trade (e.g., "BTCUSDT", "ETHUSDT", etc.)
Example: btcusdt

3. sensitivity_buy
Type: f64
Description: The sensitivity factor for buying decisions, it multiplies all buying points after the exponent
Example: 1.0

4. sensitivity_sell
Type: f64
Description: The sensitivity factor for selling decisions, it multiplies all selling points after the exponent
Example: 1.0

5. threshold
Type: f64
Description: The threshold value for trading decisions, between 0 and 1, if the abs of the difference between the buying points and the selling points ar bigger than the sum of the selling points and the buying points multiplied by the threshold, that means buying or selling has percentage of the total points higher than the threshold, and if it happens it will trigger either a buying or selling order
Example: 0.95

6. stop_loss_partial
Type: f64
Description: The stop-loss value for trading decisions, between 0 and 1, if you lost that percentage after buying, a selling order is trigered, input 1.0 to disable. Partial makes a sale that is equal to the amount that was bought recently with the lower price, it is triggered if it was lost the stop_loss_partial percentage compared to the lowest recent price bought, in other words, if current price is lower than the lower price bought multiplied by (1 - stop_loss_partial) a sale equal to the amount bought with lowest price is made. It is called partial because it partially sells, reducing the risk, but I do not recommend using it. In my tests it performed better without a stop_loss
Example: 0.05

7. stop_loss_lower_half_average
Type: f64
Description: The stop-loss value for trading decisions, between 0 and 1, if you lost that percentage after buying, a selling order is trigered, input 1.0 to disable. It is triggered if the current price falls bellow the average of lower prices half of the recent boughts multiplied by (1 - stop_loss_lower_half_average). Sells everything when triggered. In my tests it performed better without a stop_loss.
Example: 0.05

8. stop_loss_last
Type: f64
Description: The stop-loss value for trading decisions, between 0 and 1, if you lost that percentage after buying, a selling order is trigered, input 1.0 to disable. It is triggered if the current price falls bellow the last bought price multiplied by (1 - stop_loss_last). Sells everything when triggered. In my tests it performed better without a stop_loss.
Example: 0.05

9. take_profit_partial
Type: f64
Description:
Example: 0.05

10. take_profit_upper_half_average
Type: f64
Description:
Example: 0.05

11. take_profit_last
Type: f64
Description:
Example: 0.05

12. interval
Type: u64
Description: The interval for trading decisions, the unit is in the next arg
Example: 1

13. interval_measurament
Type: &str
Description: The measurement unit for the interval, "s" for seconds, "m" for minutes, "h" for hours, "d" for days, defaults to seconds if there is no match
Example: m

14. short_period
Type: usize
Description: The short period for EMA calculations
Example: 200

15. long_period
Type: usize
Description: The long period for EMA calculations, I assumed that this will be the biggest number, and the vec length is based on this
Example: 1000

16. bollinger_period
Type: usize
Description: The period for Bollinger Bands calculations
Example: 250

17. signal_period
Type: usize
Description: The period for signal calculations
Example: 180

18. tenkan_period
Type: usize
Description: The period for signal calculations
Example: 65

19. kijun_period
Type: usize
Description: The period for signal calculations
Example: 140

20. senkou_span_b_period
Type: usize
Description: The period for signal calculations
Example: 280

21. chikou_span_period
Type: usize
Description: The period for signal calculations
Example: 140

22. quantity
Type: String
Description: The quantity of the cryptocurrency to trade
Example: 0.01

23. ema_exponent
Type: f64
Description: The exponent for EMA calculations
Example: 1.5

24. bollinger_exponent
Type: f64
Description: The exponent for Bollinger Bands calculations
Example: 1.15

25. macd_exponent
Type: f64
Description: The exponent for MACD calculations
Example: 1.25

26. rsi_exponent
Type: f64
Description: The exponent for RSI calculations
Example: 1.15

27. vwa_exponent
Type: f64
Description: The exponent for VWAP calculations
Example: 1.2

28. ichimoku_exponent
Type: f64
Description: The exponent for ichimoku cloud calculations
Example: 1.2

29. selling_exponent
Type: f64
Description: The exponent for selling decisions, an extra parameter that works directly on the difference between the current price and the price when it was bought, if you really want to sell it quick increase this parameter
Example: 1.0

30. api_key
Type: String
Description: Binance api key, I don't know the use, you can input anything for now
Example: 

31. secret_key 
Type: String
Description: Secret key for aproving transactions, you can input anything if simulation mode is true
Example:

32. simulation_mode
Type: bool
Description: Activate the simulation mode, which does not make real transactions, but keeps track of the price and calculates how much it would have profit based on when it buys and sells
Example: true

33. order_type
Type: String
Description: The type of the order, I don't know exactly because I didn't read the documentation, but in most cases will be "MARKET".
Example: MARKET


The program defaults to simulation mode, and in simulation mode filling the API_KEY and the SECRET_KEY are not necessary, that makes so if you just need to create .env and paste the .env.example without filling any args if you want to simulate. If you want to trade create a .env file, paste the .env.example, and write false where it says SIMULATION_MODE. Extra information: most of the inputs, even in the env, are case insensitive. The place_order function is not working for now, but I need to test it with a real trade to see if it works.
Now it works using a server in which the user connects using the client, through this the user can add and remove pairs, multiple instances of the same pair are not allowed if all the parameters are equal, example, you can add two instances of BTCUSDT if one has at least one parameter different, it can be anything, long_period, stop_loss_partial, etc. For now it only connects in 127.0.0.1:8080, because I am testing.
To connect to the server, run the client and use the commands:
**terminate**, with the index as the second arg, to terminate a pair
**add_pair**, with all the args that can be use normally when running the program, and you can input more than one sequence of args at once, example: add_pair binance bnbusdt 1.25 1 0.95 0.05 0.05 0.05 1 m 200 1000 250 180 0.01 1.5 1.15 1.25 1.15 3.0 gibberish gibberish true MARKET binance aaveusdt 1.25 1 0.95 0.05 0.05 0.05 1 m 200 1000 250 180 0.01 1.5 1.15 1.25 1.15 3.0 gibberish gibberish true MARKET
**buy** and **sell**, with the index as the second arg, the quantity as the third arg, and the order type as the fourth arg (most of the times it will be MARKET). Command to manually sell and buy
**manual_trade**, with the args being in this order: api_key, secret_key, side, quantity, symbol, order_type. It is meant to be a way to directly use the binance api to buy and sell without being necessary to have a bot running, but you have to input all the parameters necessary here. A quick explanation:
api_key and secret_key can be obtnained from your broker, i am using binance as a basis but I may make the code support other brokers in the future.
side is either BUY or SELL.
quantity is the amount to trade.
symbol is the pair's symbol, example: BTCUSDT
order_type will be MARKET most of the times