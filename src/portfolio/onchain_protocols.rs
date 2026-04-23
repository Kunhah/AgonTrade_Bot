use std::{env, str::FromStr, sync::Arc, time::Duration};

use anyhow::{anyhow, Context, Result};
use ethers::{
    contract::abigen,
    providers::{Http, Provider},
    types::{Address, U256},
};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

use crate::database::cassandra_helpers::PortfolioSourceRow;

abigen!(
    AavePool,
    r#"[
        function getUserAccountData(address user) view returns (uint256 totalCollateralBase, uint256 totalDebtBase, uint256 availableBorrowsBase, uint256 currentLiquidationThreshold, uint256 ltv, uint256 healthFactor)
    ]"#
);

abigen!(
    CompoundComptroller,
    r#"[
        function getAccountLiquidity(address account) view returns (uint256 error, uint256 liquidity, uint256 shortfall)
        function getAssetsIn(address account) view returns (address[])
        function oracle() view returns (address)
        function markets(address cToken) view returns (bool isListed, uint256 collateralFactorMantissa, bool isComped)
    ]"#
);

abigen!(
    CompoundPriceOracle,
    r#"[
        function getUnderlyingPrice(address cToken) view returns (uint256)
    ]"#
);

abigen!(
    CToken,
    r#"[
        function decimals() view returns (uint8)
        function symbol() view returns (string)
        function underlying() view returns (address)
        function getAccountSnapshot(address account) view returns (uint256 error, uint256 cTokenBalance, uint256 borrowBalance, uint256 exchangeRateMantissa)
    ]"#
);

abigen!(
    ERC20Metadata,
    r#"[
        function decimals() view returns (uint8)
        function symbol() view returns (string)
    ]"#
);

abigen!(
    UniswapV3PositionManager,
    r#"[
        function balanceOf(address owner) view returns (uint256)
        function tokenOfOwnerByIndex(address owner, uint256 index) view returns (uint256)
        function positions(uint256 tokenId) view returns (uint96 nonce, address operator, address token0, address token1, uint24 fee, int24 tickLower, int24 tickUpper, uint128 liquidity, uint256 feeGrowthInside0LastX128, uint256 feeGrowthInside1LastX128, uint128 tokensOwed0, uint128 tokensOwed1)
    ]"#
);

abigen!(
    UniswapV2Pair,
    r#"[
        function token0() view returns (address)
        function token1() view returns (address)
        function getReserves() view returns (uint112 reserve0, uint112 reserve1, uint32 blockTimestampLast)
        function totalSupply() view returns (uint256)
        function balanceOf(address owner) view returns (uint256)
        function symbol() view returns (string)
        function decimals() view returns (uint8)
    ]"#
);

abigen!(
    ChainlinkPriceFeed,
    r#"[
        function decimals() view returns (uint8)
        function latestRoundData() view returns (uint80 roundId, int256 answer, uint256 startedAt, uint256 updatedAt, uint80 answeredInRound)
    ]"#
);

#[derive(Debug, Clone)]
pub struct FetchedOnChainPosition {
    pub chain: String,
    pub protocol_name: String,
    pub investment_type: String,
    pub protocol_position_id: String,
    pub asset_symbol: String,
    pub amount: Decimal,
    pub amount_usd: Decimal,
    pub current_value_usd: Decimal,
    pub rewards_earned_usd: Decimal,
    pub estimated_apy: Option<Decimal>,
    pub collateral_usd: Option<Decimal>,
    pub debt_usd: Option<Decimal>,
    pub liquidation_threshold: Option<Decimal>,
    pub liquidation_price_usd: Option<Decimal>,
    pub health_factor: Option<Decimal>,
    pub wallet_address: String,
    pub notes: Option<String>,
}

pub async fn fetch_positions_from_source(source: &PortfolioSourceRow) -> Result<Vec<FetchedOnChainPosition>> {
    let wallet = source
        .wallet_address
        .clone()
        .ok_or_else(|| anyhow!("missing wallet_address for source {}", source.source_id))?;

    let chain = infer_chain(source);
    let provider = provider_for_chain(&chain)?;
    let address = Address::from_str(wallet.as_str())
        .with_context(|| format!("invalid wallet address '{}'", wallet))?;

    let protocol_hint = source
        .protocol_name
        .clone()
        .unwrap_or_else(|| source.source_id.clone())
        .to_lowercase();
    let all = protocol_hint.contains("all");

    let mut positions = Vec::new();

    if all || protocol_hint.contains("aave") {
        positions.extend(fetch_aave_like_positions(
            provider.clone(),
            &chain,
            address,
            &wallet,
            "Aave",
            aave_pool_address(&chain),
        ).await?);
    }

    if all || protocol_hint.contains("spark") {
        positions.extend(fetch_aave_like_positions(
            provider.clone(),
            &chain,
            address,
            &wallet,
            "Spark",
            spark_pool_address(&chain),
        ).await?);
    }

    if all || protocol_hint.contains("radiant") {
        positions.extend(fetch_aave_like_positions(
            provider.clone(),
            &chain,
            address,
            &wallet,
            "Radiant",
            radiant_pool_address(&chain),
        ).await?);
    }

    if all || protocol_hint.contains("compound") {
        positions.extend(fetch_compound_like_positions(
            provider.clone(),
            &chain,
            address,
            &wallet,
            "Compound",
            compound_comptroller_address(&chain),
        ).await?);
    }

    if all || protocol_hint.contains("venus") {
        positions.extend(fetch_compound_like_positions(
            provider.clone(),
            &chain,
            address,
            &wallet,
            "Venus",
            venus_comptroller_address(&chain),
        ).await?);
    }

    if all || protocol_hint.contains("uniswap") {
        positions.extend(fetch_uniswap_positions(provider.clone(), &chain, address, &wallet).await?);
    }

    if all || protocol_hint.contains("sushi") {
        positions.extend(
            fetch_uniswap_v2_fork_lp_positions(
                provider.clone(),
                &chain,
                address,
                &wallet,
                "SushiSwap",
                source.source_id.as_str(),
                !all,
            )
            .await?,
        );
    }

    if all || protocol_hint.contains("pancake") {
        positions.extend(
            fetch_uniswap_v2_fork_lp_positions(
                provider.clone(),
                &chain,
                address,
                &wallet,
                "PancakeSwap",
                source.source_id.as_str(),
                !all,
            )
            .await?,
        );
    }

    if all || protocol_hint.contains("quickswap") || protocol_hint.contains("quick") {
        positions.extend(
            fetch_uniswap_v2_fork_lp_positions(
                provider.clone(),
                &chain,
                address,
                &wallet,
                "QuickSwap",
                source.source_id.as_str(),
                !all,
            )
            .await?,
        );
    }

    if positions.is_empty() {
        return Err(anyhow!(
            "no supported protocol adapter matched source protocol '{}'",
            protocol_hint
        ));
    }

    Ok(positions)
}

async fn fetch_uniswap_v2_fork_lp_positions(
    provider: Arc<Provider<Http>>,
    chain: &str,
    wallet: Address,
    wallet_str: &str,
    protocol: &str,
    pair_address_hint: &str,
    strict_source_id: bool,
) -> Result<Vec<FetchedOnChainPosition>> {
    let pair_address = match Address::from_str(pair_address_hint.trim()) {
        Ok(addr) => addr,
        Err(_) if !strict_source_id => return Ok(Vec::new()),
        Err(_) => {
            return Err(anyhow!(
                "{} requires source_id to be the LP pair contract address; got '{}'",
                protocol,
                pair_address_hint
            ))
        }
    };

    let pair = UniswapV2Pair::new(pair_address, provider.clone());
    let lp_balance_raw = pair
        .balance_of(wallet)
        .call()
        .await
        .with_context(|| format!("{} balanceOf failed for pair {}", protocol, pair_address))?;
    if lp_balance_raw.is_zero() {
        return Ok(Vec::new());
    }

    let total_supply_raw = pair
        .total_supply()
        .call()
        .await
        .with_context(|| format!("{} totalSupply failed for pair {}", protocol, pair_address))?;
    if total_supply_raw.is_zero() {
        return Ok(Vec::new());
    }

    let lp_decimals = pair.decimals().call().await.unwrap_or(18);
    let lp_symbol = pair.symbol().call().await.unwrap_or_else(|_| "UNI-V2-LP".to_string());
    let token0_addr = pair
        .token_0()
        .call()
        .await
        .with_context(|| format!("{} token0 failed for pair {}", protocol, pair_address))?;
    let token1_addr = pair
        .token_1()
        .call()
        .await
        .with_context(|| format!("{} token1 failed for pair {}", protocol, pair_address))?;
    let reserves = pair
        .get_reserves()
        .call()
        .await
        .with_context(|| format!("{} getReserves failed for pair {}", protocol, pair_address))?;

    let token0_meta = ERC20Metadata::new(token0_addr, provider.clone());
    let token1_meta = ERC20Metadata::new(token1_addr, provider.clone());
    let token0_symbol = token0_meta
        .symbol()
        .call()
        .await
        .unwrap_or_else(|_| "TOKEN0".to_string());
    let token1_symbol = token1_meta
        .symbol()
        .call()
        .await
        .unwrap_or_else(|_| "TOKEN1".to_string());
    let token0_decimals = token0_meta.decimals().call().await.unwrap_or(18);
    let token1_decimals = token1_meta.decimals().call().await.unwrap_or(18);

    let lp_balance = scaled_u256_to_decimal(lp_balance_raw, lp_decimals as u32)?;
    let total_supply = scaled_u256_to_decimal(total_supply_raw, lp_decimals as u32)?;
    if total_supply <= Decimal::ZERO {
        return Ok(Vec::new());
    }
    let share = lp_balance / total_supply;

    let reserve0 = scaled_u256_to_decimal(U256::from(reserves.0), token0_decimals as u32)?;
    let reserve1 = scaled_u256_to_decimal(U256::from(reserves.1), token1_decimals as u32)?;
    let user_token0 = reserve0 * share;
    let user_token1 = reserve1 * share;

    let price0_direct = token_price_usd_from_oracle(provider.clone(), chain, token0_addr, token0_symbol.as_str()).await;
    let price1_direct = token_price_usd_from_oracle(provider.clone(), chain, token1_addr, token1_symbol.as_str()).await;

    let (price0, price1) = infer_pair_token_prices(
        reserve0,
        reserve1,
        token0_symbol.as_str(),
        token1_symbol.as_str(),
        price0_direct,
        price1_direct,
    );

    let user_value_usd = (user_token0 * price0) + (user_token1 * price1);

    let position = FetchedOnChainPosition {
        chain: chain.to_string(),
        protocol_name: protocol.to_string(),
        investment_type: "lp_position_v2".to_string(),
        protocol_position_id: format!("{}:{}:{}", protocol.to_lowercase(), chain, pair_address),
        asset_symbol: lp_symbol,
        amount: lp_balance,
        amount_usd: user_value_usd,
        current_value_usd: user_value_usd,
        rewards_earned_usd: Decimal::ZERO,
        estimated_apy: None,
        collateral_usd: None,
        debt_usd: None,
        liquidation_threshold: None,
        liquidation_price_usd: None,
        health_factor: None,
        wallet_address: wallet_str.to_string(),
        notes: Some(format!(
            "{} LP {}-{} pair {} share {:.6}%",
            protocol,
            token0_symbol,
            token1_symbol,
            pair_address,
            share * dec!(100)
        )),
    };

    Ok(vec![position])
}

async fn fetch_aave_like_positions(
    provider: Arc<Provider<Http>>,
    chain: &str,
    wallet: Address,
    wallet_str: &str,
    protocol: &str,
    pool_address: Option<Address>,
) -> Result<Vec<FetchedOnChainPosition>> {
    let Some(pool_address) = pool_address else {
        return Ok(Vec::new());
    };

    let contract = AavePool::new(pool_address, provider);
    let account = contract
        .get_user_account_data(wallet)
        .call()
        .await
        .with_context(|| format!("{} getUserAccountData failed", protocol))?;

    let collateral = scaled_u256_to_decimal(account.0, 8)?;
    let debt = scaled_u256_to_decimal(account.1, 8)?;
    let threshold_pct = scaled_u256_to_decimal(account.3, 2)?;
    let health_factor = scaled_u256_to_decimal(account.5, 18)?;
    let net = (collateral - debt).max(Decimal::ZERO);

    let position = FetchedOnChainPosition {
        chain: chain.to_string(),
        protocol_name: protocol.to_string(),
        investment_type: "lending".to_string(),
        protocol_position_id: format!("{}:{}:{}", protocol.to_lowercase(), chain, wallet_str),
        asset_symbol: "MULTI".to_string(),
        amount: collateral,
        amount_usd: collateral,
        current_value_usd: net,
        rewards_earned_usd: Decimal::ZERO,
        estimated_apy: None,
        collateral_usd: Some(collateral),
        debt_usd: Some(debt),
        liquidation_threshold: Some(threshold_pct),
        liquidation_price_usd: None,
        health_factor: Some(health_factor),
        wallet_address: wallet_str.to_string(),
        notes: Some(format!(
            "Fetched from {} Pool.getUserAccountData over RPC",
            protocol
        )),
    };

    Ok(vec![position])
}

async fn fetch_compound_like_positions(
    provider: Arc<Provider<Http>>,
    chain: &str,
    wallet: Address,
    wallet_str: &str,
    protocol: &str,
    comptroller_address: Option<Address>,
) -> Result<Vec<FetchedOnChainPosition>> {
    let Some(comptroller_address) = comptroller_address else {
        return Ok(Vec::new());
    };

    let comptroller = CompoundComptroller::new(comptroller_address, provider.clone());
    let (_err, liquidity, shortfall) = comptroller
        .get_account_liquidity(wallet)
        .call()
        .await
        .with_context(|| format!("{} getAccountLiquidity failed", protocol))?;
    let assets = comptroller
        .get_assets_in(wallet)
        .call()
        .await
        .with_context(|| format!("{} getAssetsIn failed", protocol))?;

    if assets.is_empty() {
        return Ok(Vec::new());
    }

    let oracle_address = comptroller
        .oracle()
        .call()
        .await
        .with_context(|| format!("{} oracle() failed", protocol))?;
    let oracle = CompoundPriceOracle::new(oracle_address, provider.clone());

    let mut total_supplied_usd = Decimal::ZERO;
    let mut total_debt_usd = Decimal::ZERO;
    let mut effective_collateral_usd = Decimal::ZERO;

    for ctoken_addr in &assets {
        let ctoken = CToken::new(*ctoken_addr, provider.clone());
        let snapshot = ctoken
            .get_account_snapshot(wallet)
            .call()
            .await
            .with_context(|| format!("{} getAccountSnapshot failed for {}", protocol, ctoken_addr))?;

        let ctoken_balance_raw = snapshot.1;
        let borrow_balance_raw = snapshot.2;
        let exchange_rate_raw = snapshot.3;

        let ctoken_decimals = ctoken.decimals().call().await.unwrap_or(8);

        let (underlying_decimals, _underlying_symbol) = match ctoken.underlying().call().await {
            Ok(underlying) => {
                let underlying_token = ERC20Metadata::new(underlying, provider.clone());
                let decimals = underlying_token.decimals().call().await.unwrap_or(18);
                let symbol = underlying_token
                    .symbol()
                    .call()
                    .await
                    .unwrap_or_else(|_| "TOKEN".to_string());
                (decimals, symbol)
            }
            Err(_) => {
                let csymbol = ctoken
                    .symbol()
                    .call()
                    .await
                    .unwrap_or_else(|_| "cNATIVE".to_string());
                let symbol = if csymbol.to_lowercase().contains("ceth")
                    || csymbol.to_lowercase().contains("cwbnb")
                    || csymbol.to_lowercase().contains("vbnb")
                {
                    "NATIVE".to_string()
                } else {
                    csymbol
                };
                (18, symbol)
            }
        };

        let oracle_price_raw = oracle
            .get_underlying_price(*ctoken_addr)
            .call()
            .await
            .with_context(|| format!("{} oracle price failed for {}", protocol, ctoken_addr))?;

        let collateral_factor = comptroller
            .markets(*ctoken_addr)
            .call()
            .await
            .map(|m| scaled_u256_to_decimal(m.1, 18).unwrap_or(Decimal::ZERO))
            .unwrap_or(Decimal::ZERO);

        let ctoken_balance = scaled_u256_to_decimal(ctoken_balance_raw, ctoken_decimals as u32)?;

        let exchange_rate_scale = (18_i32 + underlying_decimals as i32 - ctoken_decimals as i32).max(0) as u32;
        let exchange_rate = scaled_u256_to_decimal(exchange_rate_raw, exchange_rate_scale)?;
        let supplied_underlying = ctoken_balance * exchange_rate;

        let borrow_underlying = scaled_u256_to_decimal(borrow_balance_raw, underlying_decimals as u32)?;

        let price_scale = 36_u32.saturating_sub(underlying_decimals as u32);
        let underlying_price_usd = scaled_u256_to_decimal(oracle_price_raw, price_scale)?;

        let supplied_usd = supplied_underlying * underlying_price_usd;
        let debt_usd = borrow_underlying * underlying_price_usd;

        total_supplied_usd += supplied_usd;
        total_debt_usd += debt_usd;
        effective_collateral_usd += supplied_usd * collateral_factor;
    }

    let net = (total_supplied_usd - total_debt_usd).max(Decimal::ZERO);
    let liquidation_threshold_pct = if total_supplied_usd > Decimal::ZERO {
        (effective_collateral_usd / total_supplied_usd) * dec!(100)
    } else {
        Decimal::ZERO
    };
    let health_factor = if total_debt_usd > Decimal::ZERO {
        effective_collateral_usd / total_debt_usd
    } else {
        dec!(10)
    };

    let liquidity_usd = scaled_u256_to_decimal(liquidity, 18)?;
    let shortfall_usd = scaled_u256_to_decimal(shortfall, 18)?;

    let position = FetchedOnChainPosition {
        chain: chain.to_string(),
        protocol_name: protocol.to_string(),
        investment_type: "lending".to_string(),
        protocol_position_id: format!("{}:{}:{}", protocol.to_lowercase(), chain, wallet_str),
        asset_symbol: "MULTI".to_string(),
        amount: total_supplied_usd,
        amount_usd: total_supplied_usd,
        current_value_usd: net,
        rewards_earned_usd: Decimal::ZERO,
        estimated_apy: None,
        collateral_usd: Some(total_supplied_usd),
        debt_usd: Some(total_debt_usd),
        liquidation_threshold: Some(liquidation_threshold_pct),
        liquidation_price_usd: None,
        health_factor: Some(health_factor),
        wallet_address: wallet_str.to_string(),
        notes: Some(format!(
            "Fetched from {} markets over RPC ({} active markets, liquidity {}, shortfall {})",
            protocol,
            assets.len(),
            liquidity_usd,
            shortfall_usd
        )),
    };

    Ok(vec![position])
}

async fn fetch_uniswap_positions(
    provider: Arc<Provider<Http>>,
    chain: &str,
    wallet: Address,
    wallet_str: &str,
) -> Result<Vec<FetchedOnChainPosition>> {
    let Some(position_manager) = uniswap_v3_position_manager(chain) else {
        return Ok(Vec::new());
    };

    let contract = UniswapV3PositionManager::new(position_manager, provider);
    let count = contract
        .balance_of(wallet)
        .call()
        .await
        .context("uniswap balanceOf failed")?;

    let total = count.as_u64().min(20);
    let mut positions = Vec::new();

    for idx in 0..total {
        let token_id = contract
            .token_of_owner_by_index(wallet, U256::from(idx))
            .call()
            .await
            .with_context(|| format!("uniswap tokenOfOwnerByIndex failed for index {}", idx))?;

        let details = contract
            .positions(token_id)
            .call()
            .await
            .with_context(|| format!("uniswap positions({}) failed", token_id))?;

        let liquidity = Decimal::from_str(&details.7.to_string())
            .context("failed to convert uniswap liquidity to Decimal")?;
        let fees_owed = Decimal::from(details.10 as u64) + Decimal::from(details.11 as u64);

        positions.push(FetchedOnChainPosition {
            chain: chain.to_string(),
            protocol_name: "Uniswap".to_string(),
            investment_type: "lp_position".to_string(),
            protocol_position_id: format!("uniswap:{}:{}", chain, token_id),
            asset_symbol: "UNI-V3-LP".to_string(),
            amount: liquidity,
            amount_usd: Decimal::ZERO,
            current_value_usd: Decimal::ZERO,
            rewards_earned_usd: Decimal::ZERO,
            estimated_apy: None,
            collateral_usd: None,
            debt_usd: None,
            liquidation_threshold: None,
            liquidation_price_usd: None,
            health_factor: None,
            wallet_address: wallet_str.to_string(),
            notes: Some(format!(
                "Uniswap V3 NFT #{} (fee tier {}, owed token units {})",
                token_id, details.4, fees_owed
            )),
        });
    }

    if count > U256::from(total) {
        positions.push(FetchedOnChainPosition {
            chain: chain.to_string(),
            protocol_name: "Uniswap".to_string(),
            investment_type: "lp_position".to_string(),
            protocol_position_id: format!("uniswap:{}:{}:overflow", chain, wallet_str),
            asset_symbol: "UNI-V3-LP".to_string(),
            amount: Decimal::ZERO,
            amount_usd: Decimal::ZERO,
            current_value_usd: Decimal::ZERO,
            rewards_earned_usd: Decimal::ZERO,
            estimated_apy: None,
            collateral_usd: None,
            debt_usd: None,
            liquidation_threshold: None,
            liquidation_price_usd: None,
            health_factor: None,
            wallet_address: wallet_str.to_string(),
            notes: Some(format!(
                "Wallet has {} Uniswap positions; synced first {} over RPC",
                count, total
            )),
        });
    }

    Ok(positions)
}

fn infer_chain(source: &PortfolioSourceRow) -> String {
    if let Some(chain) = source.chain.as_ref().map(|v| v.trim().to_lowercase()) {
        if !chain.is_empty() {
            return chain;
        }
    }

    let probe = format!(
        "{}:{}:{}",
        source.source_type.to_lowercase(),
        source.source_id.to_lowercase(),
        source.protocol_name.clone().unwrap_or_default().to_lowercase()
    );

    if probe.contains("polygon") || probe.contains("matic") {
        return "polygon".to_string();
    }
    if probe.contains("arbitrum") || probe.contains("arb") {
        return "arbitrum".to_string();
    }
    if probe.contains("optimism") || probe.contains("op") {
        return "optimism".to_string();
    }
    if probe.contains("base") {
        return "base".to_string();
    }
    if probe.contains("bsc") || probe.contains("binance") {
        return "bsc".to_string();
    }
    "ethereum".to_string()
}

fn is_stable_symbol(symbol: &str) -> bool {
    matches!(
        symbol.to_uppercase().as_str(),
        "USDC" | "USDT" | "DAI" | "USDBC" | "USDE" | "TUSD" | "BUSD" | "USDP"
    )
}

fn infer_pair_token_prices(
    reserve0: Decimal,
    reserve1: Decimal,
    symbol0: &str,
    symbol1: &str,
    price0_direct: Option<Decimal>,
    price1_direct: Option<Decimal>,
) -> (Decimal, Decimal) {
    let stable0 = is_stable_symbol(symbol0);
    let stable1 = is_stable_symbol(symbol1);
    if stable0 && stable1 {
        return (Decimal::ONE, Decimal::ONE);
    }

    if stable0 && reserve1 > Decimal::ZERO {
        return (Decimal::ONE, reserve0 / reserve1);
    }
    if stable1 && reserve0 > Decimal::ZERO {
        return (reserve1 / reserve0, Decimal::ONE);
    }

    match (price0_direct, price1_direct) {
        (Some(p0), Some(p1)) => (p0, p1),
        (Some(p0), None) if reserve1 > Decimal::ZERO => (p0, (reserve0 * p0) / reserve1),
        (None, Some(p1)) if reserve0 > Decimal::ZERO => ((reserve1 * p1) / reserve0, p1),
        _ => (Decimal::ZERO, Decimal::ZERO),
    }
}

async fn token_price_usd_from_oracle(
    provider: Arc<Provider<Http>>,
    chain: &str,
    token: Address,
    symbol_hint: &str,
) -> Option<Decimal> {
    let feed = chainlink_feed_for_token(chain, token, symbol_hint)?;
    let feed_contract = ChainlinkPriceFeed::new(feed, provider);
    let answer = feed_contract.latest_round_data().call().await.ok()?;
    if answer.1 <= 0.into() {
        return None;
    }
    let decimals = feed_contract.decimals().call().await.ok()?;
    let raw = Decimal::from_str(&answer.1.to_string()).ok()?;
    Some(raw / decimal_pow10(decimals as u32))
}

fn provider_for_chain(chain: &str) -> Result<Arc<Provider<Http>>> {
    let private_env_key = format!("RPC_PRIVATE_URL_{}", chain.to_uppercase());
    let public_env_key = format!("RPC_URL_{}", chain.to_uppercase());
    let url = env::var(&private_env_key)
        .or_else(|_| env::var(&public_env_key))
        .unwrap_or_else(|_| default_rpc_url(chain).to_string());

    let provider = Provider::<Http>::try_from(url.as_str())
        .with_context(|| format!("invalid RPC URL '{}' for chain {}", url, chain))?
        .interval(Duration::from_millis(200));

    Ok(Arc::new(provider))
}

fn default_rpc_url(chain: &str) -> &'static str {
    match chain {
        "polygon" => "https://polygon-rpc.com",
        "arbitrum" => "https://arb1.arbitrum.io/rpc",
        "optimism" => "https://mainnet.optimism.io",
        "base" => "https://mainnet.base.org",
        "bsc" => "https://bsc-dataseed.binance.org",
        _ => "https://ethereum-rpc.publicnode.com",
    }
}

fn scaled_u256_to_decimal(value: U256, scale: u32) -> Result<Decimal> {
    let raw = Decimal::from_str(&value.to_string())
        .context("failed converting U256 value to Decimal")?;
    Ok(raw / decimal_pow10(scale))
}

fn decimal_pow10(scale: u32) -> Decimal {
    let mut result = Decimal::ONE;
    let ten = Decimal::from(10u32);
    for _ in 0..scale {
        result *= ten;
    }
    result
}

fn env_address(key: &str) -> Option<Address> {
    env::var(key)
        .ok()
        .and_then(|v| Address::from_str(v.trim()).ok())
}

fn aave_pool_address(chain: &str) -> Option<Address> {
    let env_key = format!("AAVE_POOL_ADDRESS_{}", chain.to_uppercase());
    if let Some(addr) = env_address(env_key.as_str()) {
        return Some(addr);
    }

    let addr = match chain {
        "ethereum" => "0x87870Bca3F3fD6335C3f4ce8392D69350B4fA4E2",
        "polygon" => "0x794a61358D6845594F94dc1DB02A252b5b4814aD",
        "arbitrum" => "0x794a61358D6845594F94dc1DB02A252b5b4814aD",
        "optimism" => "0x794a61358D6845594F94dc1DB02A252b5b4814aD",
        "base" => "0xA238Dd80C259a72e81d7e4664a9801593F98d1c5",
        _ => return None,
    };
    Address::from_str(addr).ok()
}

fn spark_pool_address(chain: &str) -> Option<Address> {
    let env_key = format!("SPARK_POOL_ADDRESS_{}", chain.to_uppercase());
    if let Some(addr) = env_address(env_key.as_str()) {
        return Some(addr);
    }

    let addr = match chain {
        "ethereum" => "0xC13e21B648A5Ee794902342038FF3aDAB66BE987",
        _ => return None,
    };
    Address::from_str(addr).ok()
}

fn radiant_pool_address(chain: &str) -> Option<Address> {
    let env_key = format!("RADIANT_POOL_ADDRESS_{}", chain.to_uppercase());
    env_address(env_key.as_str())
}

fn compound_comptroller_address(chain: &str) -> Option<Address> {
    let env_key = format!("COMPOUND_COMPTROLLER_ADDRESS_{}", chain.to_uppercase());
    if let Some(addr) = env_address(env_key.as_str()) {
        return Some(addr);
    }

    let addr = match chain {
        "ethereum" => "0x3d9819210A31b4961b30EF54bE2aeD79B9c9Cd3B",
        _ => return None,
    };
    Address::from_str(addr).ok()
}

fn venus_comptroller_address(chain: &str) -> Option<Address> {
    let env_key = format!("VENUS_COMPTROLLER_ADDRESS_{}", chain.to_uppercase());
    if let Some(addr) = env_address(env_key.as_str()) {
        return Some(addr);
    }

    let addr = match chain {
        "bsc" => "0xfD36E2c2a6789Db23113685031d7F16329158384",
        _ => return None,
    };
    Address::from_str(addr).ok()
}

fn uniswap_v3_position_manager(chain: &str) -> Option<Address> {
    let env_key = format!("UNISWAP_V3_POSITION_MANAGER_{}", chain.to_uppercase());
    if let Some(addr) = env_address(env_key.as_str()) {
        return Some(addr);
    }

    let addr = match chain {
        "ethereum" | "polygon" | "arbitrum" | "optimism" | "base" => {
            "0xC36442b4a4522E871399CD717aBDD847Ab11FE88"
        }
        _ => return None,
    };
    Address::from_str(addr).ok()
}

fn chainlink_feed_for_token(chain: &str, token: Address, symbol_hint: &str) -> Option<Address> {
    let symbol = symbol_hint.to_uppercase();
    let feed_env_key = format!("CHAINLINK_FEED_{}_{}_USD", chain.to_uppercase(), symbol);
    if let Some(addr) = env_address(feed_env_key.as_str()) {
        return Some(addr);
    }

    // Canonical token address -> Chainlink feed mappings for major assets.
    let token_hex = format!("{:#x}", token).to_lowercase();
    let feed = match (chain, token_hex.as_str()) {
        // Ethereum
        ("ethereum", "0xc02aa39b223fe8d0a0e5c4f27ead9083c756cc2") => {
            "0x5f4ec3df9cbd43714fe2740f5e3616155c5b8419" // ETH/USD
        }
        ("ethereum", "0x2260fac5e5542a773aa44fbcfedf7c193bc2c599") => {
            "0xf4030086522a5beea4988f8ca5b36dbc97bee88c" // BTC/USD
        }
        // Polygon
        ("polygon", "0x7ceb23fd6bc0add59e62ac25578270cff1b9f619") => {
            "0xf9680d99d6c9589e2a93a78a04a279e509205945" // ETH/USD
        }
        ("polygon", "0x1bfd67037b42cf73acf2047067bd4f2c47d9bfd6") => {
            "0xc907e116054ad103354f2d350fd2514433d57f6f" // BTC/USD
        }
        _ => "",
    };

    if !feed.is_empty() {
        return Address::from_str(feed).ok();
    }

    // Symbol fallback for wrapped/native assets.
    let symbol_feed = match (chain, symbol.as_str()) {
        ("ethereum", "WETH") | ("ethereum", "ETH") => {
            "0x5f4ec3df9cbd43714fe2740f5e3616155c5b8419"
        }
        ("ethereum", "WBTC") | ("ethereum", "BTC") => {
            "0xf4030086522a5beea4988f8ca5b36dbc97bee88c"
        }
        ("polygon", "WETH") | ("polygon", "ETH") => {
            "0xf9680d99d6c9589e2a93a78a04a279e509205945"
        }
        ("polygon", "WBTC") | ("polygon", "BTC") => {
            "0xc907e116054ad103354f2d350fd2514433d57f6f"
        }
        _ => "",
    };

    if symbol_feed.is_empty() {
        None
    } else {
        Address::from_str(symbol_feed).ok()
    }
}
