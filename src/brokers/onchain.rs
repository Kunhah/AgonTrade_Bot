use crate::brokers::http_client::build_low_latency_client;
use crate::brokers::traits::*;
use async_trait::async_trait;
use reqwest::Client;
use rlp::RlpStream;
use rust_decimal::Decimal;
use rust_decimal::prelude::{FromPrimitive, ToPrimitive};
use secp256k1::ecdsa::RecoverableSignature;
use secp256k1::{Message, PublicKey, Secp256k1, SecretKey};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha3::{Digest, Keccak256};
use std::collections::HashMap;
use std::env;
use tokio::sync::broadcast;
use uuid::Uuid;
use zeroize::Zeroize;

const ERC20_BALANCE_OF_SELECTOR: [u8; 4] = [0x70, 0xa0, 0x82, 0x31];
const ERC20_ALLOWANCE_SELECTOR: [u8; 4] = [0xdd, 0x62, 0xed, 0x3e];
const ERC20_APPROVE_SELECTOR: [u8; 4] = [0x09, 0x5e, 0xa7, 0xb3];
const ROUTER_GET_AMOUNTS_OUT_SELECTOR: [u8; 4] = [0xd0, 0x6c, 0xa6, 0x1f];
const ROUTER_GET_AMOUNTS_IN_SELECTOR: [u8; 4] = [0x1f, 0x00, 0xca, 0x74];
const ROUTER_SWAP_EXACT_TOKENS_FOR_TOKENS_SELECTOR: [u8; 4] = [0x38, 0xed, 0x17, 0x39];
const ROUTER_SWAP_TOKENS_FOR_EXACT_TOKENS_SELECTOR: [u8; 4] = [0x88, 0x03, 0xdb, 0xee];

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainToken {
    pub symbol: String,
    pub address: String,
    pub decimals: u8,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OnChainConfig {
    pub chain_id: u64,
    pub rpc_url: String,
    pub wallet_private_key: String,
    pub router_address: String,
    pub beneficiary: String,
    pub supported_pairs: Vec<String>,
    pub quote_amount: Decimal,
    pub slippage_bps: u32,
    pub gas_limit: u64,
    pub tokens: Vec<OnChainToken>,
    pub mev_protection: MevProtection,
    /// Hard ceiling on the live `eth_gasPrice` (in gwei) the broker will submit
    /// a swap at. `None` disables the ceiling. When the live gas price exceeds
    /// this, `submit_swap` rejects the trade *before* broadcasting rather than
    /// overpaying into a congestion spike. Set via `<PREFIX>_MAX_GAS_PRICE_GWEI`.
    #[serde(default)]
    pub max_gas_price_gwei: Option<u64>,
    /// Reject a swap before broadcast when the live network (gas) cost, priced
    /// in the quote currency, exceeds this many basis points of the trade
    /// notional (`quantity × price`). This is the gas-aware net-profit gate:
    /// gas that eats an outsized slice of the trade almost always means the
    /// trade is unprofitable. `None` disables it; default ~10% (1000 bps) only
    /// blocks egregiously gas-dominated fills. Set via `<PREFIX>_MAX_GAS_COST_BPS`.
    #[serde(default)]
    pub max_gas_cost_bps: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MevProtection {
    Auto {
        relay_urls: Vec<String>,
        send_bundle_method: String,
        signer_private_key: Option<String>,
        allow_public_fallback: bool,
    },
    FlashbotsBundle {
        relay_url: String,
        signer_private_key: Option<String>,
    },
    SignedBundleRelay {
        relay_url: String,
        signer_private_key: String,
        send_bundle_method: String,
    },
    PrivateTxRpc {
        rpc_url: String,
        send_transaction_method: String,
    },
    PublicMempoolGuard,
}

#[derive(Clone)]
pub struct OnChainDexBroker {
    dex_name: &'static str,
    broker_type: BrokerType,
    client: Client,
    config: OnChainConfig,
    token_map: HashMap<String, OnChainToken>,
    wallet_address: [u8; 20],
    wallet_secret_key: SecretKey,
    mev_signer_key: Option<SecretKey>,
    mev_signer_address: Option<[u8; 20]>,
}

impl OnChainDexBroker {
    pub fn from_env(
        prefix: &str,
        dex_name: &'static str,
        broker_type: BrokerType,
    ) -> BrokerResult<Self> {
        Self::new(dex_name, broker_type, load_onchain_config_from_env(prefix)?)
    }

    pub fn new(
        dex_name: &'static str,
        broker_type: BrokerType,
        mut config: OnChainConfig,
    ) -> BrokerResult<Self> {
        let wallet_secret_key = parse_secret_key(&config.wallet_private_key)?;
        let wallet_address = secret_key_to_address(&wallet_secret_key);
        let (mev_signer_key, mev_signer_address) = mev_signer_from_config(&config)?;
        let token_map = config
            .tokens
            .iter()
            .cloned()
            .map(|token| (normalize_token_symbol(&token.symbol), token))
            .collect();

        // Wipe the raw hex-string key material we no longer need. secp256k1::SecretKey zeros its
        // own bytes on drop, but the env-derived `String` copies would otherwise linger in the
        // heap for the bot's lifetime and be recoverable from core dumps or swap.
        config.wallet_private_key.zeroize();
        zeroize_mev_signer_private_keys(&mut config.mev_protection);

        Ok(Self {
            dex_name,
            broker_type,
            client: build_low_latency_client(),
            config,
            token_map,
            wallet_address,
            wallet_secret_key,
            mev_signer_key,
            mev_signer_address,
        })
    }

    async fn router_get_amounts_out(&self, amount_in: u128, path: &[[u8; 20]]) -> BrokerResult<u128> {
        self.router_amount_call(ROUTER_GET_AMOUNTS_OUT_SELECTOR, amount_in, path)
            .await
    }

    async fn router_get_amounts_in(&self, amount_out: u128, path: &[[u8; 20]]) -> BrokerResult<u128> {
        self.router_amount_call(ROUTER_GET_AMOUNTS_IN_SELECTOR, amount_out, path)
            .await
    }

    async fn router_amount_call(
        &self,
        selector: [u8; 4],
        amount: u128,
        path: &[[u8; 20]],
    ) -> BrokerResult<u128> {
        let data = encode_amount_path_call(selector, amount, path);
        let result = self
            .eth_call(hex_address(&self.config.router_address)?, data)
            .await?;
        decode_last_uint256(&result)
    }

    async fn eth_call(&self, to: [u8; 20], data: Vec<u8>) -> BrokerResult<String> {
        let params = json!([
            {
                "to": to_prefixed_hex(&to),
                "data": format!("0x{}", hex::encode(data)),
            },
            "latest"
        ]);
        let response = self.rpc("eth_call", params).await?;
        response
            .as_str()
            .map(str::to_string)
            .ok_or_else(|| "eth_call did not return a hex payload".into())
    }

    async fn eth_get_balance(&self, address: [u8; 20]) -> BrokerResult<u128> {
        let response = self
            .rpc("eth_getBalance", json!([to_prefixed_hex(&address), "latest"]))
            .await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_getBalance did not return a hex value")?,
        )
    }

    async fn erc20_balance_of(&self, token: &OnChainToken) -> BrokerResult<u128> {
        let mut data = Vec::with_capacity(36);
        data.extend_from_slice(&ERC20_BALANCE_OF_SELECTOR);
        data.extend_from_slice(&encode_address_word(self.wallet_address));
        let result = self.eth_call(hex_address(&token.address)?, data).await?;
        decode_uint256(&result)
    }

    async fn erc20_allowance(&self, token: &OnChainToken, spender: [u8; 20]) -> BrokerResult<u128> {
        let mut data = Vec::with_capacity(68);
        data.extend_from_slice(&ERC20_ALLOWANCE_SELECTOR);
        data.extend_from_slice(&encode_address_word(self.wallet_address));
        data.extend_from_slice(&encode_address_word(spender));
        let result = self.eth_call(hex_address(&token.address)?, data).await?;
        decode_uint256(&result)
    }

    async fn next_nonce(&self) -> BrokerResult<u128> {
        let response = self
            .rpc(
                "eth_getTransactionCount",
                json!([to_prefixed_hex(&self.wallet_address), "pending"]),
            )
            .await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_getTransactionCount did not return a hex value")?,
        )
    }

    async fn current_block_number(&self) -> BrokerResult<u128> {
        let response = self.rpc("eth_blockNumber", json!([])).await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_blockNumber did not return a hex value")?,
        )
    }

    async fn gas_price(&self) -> BrokerResult<u128> {
        let response = self.rpc("eth_gasPrice", json!([])).await?;
        parse_hex_u128(
            response
                .as_str()
                .ok_or_else(|| "eth_gasPrice did not return a hex value")?,
        )
    }

    async fn rpc(&self, method: &str, params: Value) -> BrokerResult<Value> {
        let response: Value = self
            .client
            .post(&self.config.rpc_url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }))
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("rpc {method} failed: {error}").into());
        }

        response
            .get("result")
            .cloned()
            .ok_or_else(|| format!("rpc {method} returned no result").into())
    }

    fn parse_pair(&self, symbol: &str) -> BrokerResult<(OnChainToken, OnChainToken)> {
        let normalized = symbol.replace('-', "/").replace('_', "/");
        let mut parts = normalized.split('/');
        let base = parts.next().ok_or("missing base asset")?;
        let quote = parts.next().ok_or("missing quote asset")?;
        if parts.next().is_some() {
            return Err(format!("unsupported DEX symbol format: {symbol}").into());
        }

        let base_token = self
            .token_map
            .get(&normalize_token_symbol(base))
            .cloned()
            .ok_or_else(|| format!("unknown token {base} for {}", self.dex_name))?;
        let quote_token = self
            .token_map
            .get(&normalize_token_symbol(quote))
            .cloned()
            .ok_or_else(|| format!("unknown token {quote} for {}", self.dex_name))?;

        Ok((base_token, quote_token))
    }

    fn wrapped_native_symbol(&self) -> Option<&'static str> {
        match self.config.chain_id {
            1 | 10 | 8453 | 42161 => Some("WETH"),
            56 => Some("WBNB"),
            137 => Some("WMATIC"),
            43114 => Some("WAVAX"),
            _ => None,
        }
    }

    async fn estimate_native_token_price_in_quote(
        &self,
        quote_token: &OnChainToken,
    ) -> BrokerResult<Decimal> {
        let native_symbol = self
            .wrapped_native_symbol()
            .ok_or("unsupported chain for wrapped native token pricing")?;
        if normalize_token_symbol(&quote_token.symbol) == normalize_token_symbol(native_symbol) {
            return Ok(Decimal::ONE);
        }

        let native_token = self
            .token_map
            .get(&normalize_token_symbol(native_symbol))
            .ok_or_else(|| format!("missing wrapped native token {native_symbol} in token map"))?;
        let one_native = decimal_to_units(Decimal::ONE, native_token.decimals)?;
        let quote_out = self
            .router_get_amounts_out(
                one_native,
                &[
                    hex_address(&native_token.address)?,
                    hex_address(&quote_token.address)?,
                ],
            )
            .await?;
        units_to_decimal(quote_out, quote_token.decimals)
    }

    async fn estimate_network_cost_in_quote(
        &self,
        quote_token: &OnChainToken,
        gas_price: u128,
        gas_limit_total: u128,
    ) -> BrokerResult<Decimal> {
        let gas_cost_native_wei = gas_price.saturating_mul(gas_limit_total);
        let gas_cost_native = units_to_decimal(gas_cost_native_wei, 18)?;
        let native_price_in_quote = self.estimate_native_token_price_in_quote(quote_token).await?;
        Ok(gas_cost_native * native_price_in_quote)
    }

    async fn submit_swap(
        &self,
        symbol: &str,
        side: OrderSide,
        quantity: Decimal,
        limit_price: Decimal,
    ) -> BrokerResult<OrderResponse> {
        let (base_token, quote_token) = self.parse_pair(symbol)?;
        let deadline = chrono::Utc::now().timestamp() + 30;
        let router_address = hex_address(&self.config.router_address)?;
        let path;
        let data;
        let input_token;
        let allowance_needed;

        match side {
            OrderSide::Sell => {
                path = vec![
                    hex_address(&base_token.address)?,
                    hex_address(&quote_token.address)?,
                ];
                let amount_in = decimal_to_units(quantity, base_token.decimals)?;
                let min_out = apply_bps(
                    decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                    10_000u32.saturating_sub(self.config.slippage_bps),
                );
                input_token = base_token.clone();
                allowance_needed = amount_in;
                data = encode_swap_exact_tokens_for_tokens(
                    amount_in,
                    min_out,
                    &path,
                    hex_address(&self.config.beneficiary)?,
                    deadline as u128,
                );
            }
            OrderSide::Buy => {
                path = vec![
                    hex_address(&quote_token.address)?,
                    hex_address(&base_token.address)?,
                ];
                let amount_out = decimal_to_units(quantity, base_token.decimals)?;
                let max_in = apply_bps(
                    decimal_to_units(quantity * limit_price, quote_token.decimals)?,
                    10_000u32 + self.config.slippage_bps,
                );
                input_token = quote_token.clone();
                allowance_needed = max_in;
                data = encode_swap_tokens_for_exact_tokens(
                    amount_out,
                    max_in,
                    &path,
                    hex_address(&self.config.beneficiary)?,
                    deadline as u128,
                );
            }
        }

        let nonce = self.next_nonce().await?;
        let gas_price = self.gas_price().await?;
        let allowance = self.erc20_allowance(&input_token, router_address).await?;
        let mut raw_txs = Vec::new();
        let mut swap_nonce = nonce;
        let mut gas_limit_total = self.config.gas_limit as u128;

        if allowance < allowance_needed {
            let approval_tx = sign_legacy_transaction(
                &self.wallet_secret_key,
                LegacyTransaction {
                    chain_id: self.config.chain_id,
                    nonce,
                    gas_price,
                    gas_limit: self.config.gas_limit as u128 / 2,
                    to: hex_address(&input_token.address)?,
                    value: 0,
                    data: encode_approve(router_address, u128::MAX),
                },
            )?;
            raw_txs.push(approval_tx);
            swap_nonce += 1;
            gas_limit_total = gas_limit_total.saturating_add(self.config.gas_limit as u128 / 2);
        }

        // Gas-aware pre-trade gates. Both run BEFORE anything is broadcast so a
        // gas spike can't push a gas-losing swap onto the chain (mirrors the
        // arbitrage engine, which charges live gas against the edge before it
        // decides to execute). The network cost is priced once here in the
        // quote currency (live `gas_price × gas_limit_total` → native → quote)
        // and reused for the fill report below, so no extra RPC round-trip.

        // 1) Hard ceiling on the live gas price (gwei). Cheap, needs no token
        //    pricing, so it still protects even when native-token pricing fails.
        if let Some(max_gwei) = self.config.max_gas_price_gwei {
            let max_wei = (max_gwei as u128).saturating_mul(1_000_000_000);
            if gas_price > max_wei {
                let live_gwei = gas_price as f64 / 1e9;
                return Err(format!(
                    "{} swap aborted: live gas price {live_gwei:.2} gwei exceeds the configured ceiling of {max_gwei} gwei",
                    self.dex_name
                )
                .into());
            }
        }

        // 2) Gas-vs-notional gate: reject when the gas cost would eat more than
        //    `max_gas_cost_bps` of the trade notional. If native pricing is
        //    unavailable the cost is `None` and we skip this gate (the gwei
        //    ceiling above still applies), logging so the operator can see it.
        let network_cost = self
            .estimate_network_cost_in_quote(&quote_token, gas_price, gas_limit_total)
            .await
            .ok();
        if let Some(max_bps) = self.config.max_gas_cost_bps {
            let notional = quantity * limit_price;
            match network_cost {
                Some(cost) if notional > Decimal::ZERO => {
                    let limit = notional * Decimal::from(max_bps) / Decimal::from(10_000u32);
                    if cost > limit {
                        let cost_bps = (cost / notional * Decimal::from(10_000u32))
                            .round()
                            .to_u64()
                            .unwrap_or(u64::MAX);
                        return Err(format!(
                            "{} swap aborted: estimated gas cost {cost} quote (~{cost_bps} bps of {notional} notional) exceeds the configured {max_bps} bps limit",
                            self.dex_name
                        )
                        .into());
                    }
                }
                None => {
                    tracing::warn!(
                        dex = self.dex_name,
                        "could not price native gas token; skipping gas-vs-notional gate (gwei ceiling still enforced)"
                    );
                }
                _ => {}
            }
        }

        let raw_tx = sign_legacy_transaction(
            &self.wallet_secret_key,
            LegacyTransaction {
                chain_id: self.config.chain_id,
                nonce: swap_nonce,
                gas_price,
                gas_limit: self.config.gas_limit as u128,
                to: router_address,
                value: 0,
                data,
            },
        )?;

        let tx_hash = keccak_hex(&raw_tx);
        raw_txs.push(raw_tx);
        self.submit_protected_transactions(raw_txs).await?;

        // `network_cost` was already priced above for the pre-trade gas gate.

        // DEX semantics: once `submit_protected_transactions` returns Ok the
        // bundle/tx has been accepted by the relay/RPC, which is the
        // CEX-equivalent of "order acked by the matching engine". Report it
        // as `Filled` so the bot's IOC-settle helper (which expects to poll
        // CEX `get_order`) doesn't try to confirm — DEX has no order book
        // to query and `get_order` below returns Err. The tx could still
        // revert on-chain (slippage breach, sandwich, insufficient
        // liquidity); detecting that requires a separate receipt-polling
        // loop which lives in the trade-confirmation worker, not here.
        Ok(OrderResponse {
            id: tx_hash,
            symbol: symbol.to_string(),
            side,
            quantity,
            filled_quantity: quantity,
            price: limit_price,
            quoted_price: Some(limit_price),
            execution_fee_cost: None,
            network_cost,
            status: OrderStatus::Filled,
            created_at: chrono::Utc::now(),
        })
    }

    async fn submit_protected_transactions(&self, raw_txs: Vec<Vec<u8>>) -> BrokerResult<()> {
        match &self.config.mev_protection {
            MevProtection::Auto {
                relay_urls,
                send_bundle_method,
                allow_public_fallback,
                ..
            } => {
                if !relay_urls.is_empty() {
                    let target_block_number = self.current_block_number().await? + 1;
                    if self
                        .send_signed_bundle_to_any(
                            relay_urls,
                            send_bundle_method,
                            raw_txs.clone(),
                            target_block_number,
                        )
                        .await
                        .is_ok()
                    {
                        return Ok(());
                    }
                }

                if *allow_public_fallback {
                    return self.send_public_raw_transactions(raw_txs).await;
                }

                Err("all configured bundle relays rejected the transaction set".into())
            }
            MevProtection::FlashbotsBundle { relay_url, .. } => {
                let target_block_number = self.current_block_number().await? + 1;
                self.send_signed_bundle(relay_url, "eth_sendBundle", raw_txs, target_block_number)
                    .await
            }
            MevProtection::SignedBundleRelay {
                relay_url,
                send_bundle_method,
                ..
            } => {
                let target_block_number = self.current_block_number().await? + 1;
                self.send_signed_bundle(relay_url, send_bundle_method, raw_txs, target_block_number)
                    .await
            }
            MevProtection::PrivateTxRpc {
                rpc_url,
                send_transaction_method,
            } => {
                for raw_tx in raw_txs {
                    self.send_private_raw_transaction(rpc_url, send_transaction_method, raw_tx)
                        .await?;
                }
                Ok(())
            }
            MevProtection::PublicMempoolGuard => self.send_public_raw_transactions(raw_txs).await,
        }
    }

    async fn send_signed_bundle_to_any(
        &self,
        relay_urls: &[String],
        send_bundle_method: &str,
        raw_txs: Vec<Vec<u8>>,
        target_block_number: u128,
    ) -> BrokerResult<()> {
        let mut last_error = None;
        for relay_url in relay_urls {
            match self
                .send_signed_bundle(
                    relay_url,
                    send_bundle_method,
                    raw_txs.clone(),
                    target_block_number,
                )
                .await
            {
                Ok(()) => return Ok(()),
                Err(error) => last_error = Some(error),
            }
        }

        Err(last_error.unwrap_or_else(|| "no bundle relay URLs configured".into()))
    }

    async fn send_signed_bundle(
        &self,
        relay_url: &str,
        send_bundle_method: &str,
        raw_txs: Vec<Vec<u8>>,
        target_block_number: u128,
    ) -> BrokerResult<()> {
        let body = json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": send_bundle_method,
            "params": [{
                "txs": raw_txs
                    .into_iter()
                    .map(|raw_tx| format!("0x{}", hex::encode(raw_tx)))
                    .collect::<Vec<_>>(),
                "blockNumber": format!("0x{:x}", target_block_number),
            }]
        });
        let body_text = body.to_string();
        let header_signature = flashbots_header_signature(
            self.mev_signer_key
                .as_ref()
                .ok_or("missing bundle relay signer key")?,
            self.mev_signer_address
                .ok_or("missing bundle relay signer address")?,
            body_text.as_bytes(),
        )?;

        let response: Value = self
            .client
            .post(relay_url)
            .header("Content-Type", "application/json")
            .header("X-Flashbots-Signature", header_signature)
            .body(body_text)
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("bundle relay rejected bundle: {error}").into());
        }

        Ok(())
    }

    async fn send_private_raw_transaction(
        &self,
        rpc_url: &str,
        send_transaction_method: &str,
        raw_tx: Vec<u8>,
    ) -> BrokerResult<()> {
        let response: Value = self
            .client
            .post(rpc_url)
            .json(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": send_transaction_method,
                "params": [format!("0x{}", hex::encode(raw_tx))],
            }))
            .send()
            .await?
            .json()
            .await?;

        if let Some(error) = response.get("error") {
            return Err(format!("private tx relay rejected transaction: {error}").into());
        }

        if response.get("result").is_none() {
            return Err("private tx relay returned no result".into());
        }

        Ok(())
    }

    async fn send_public_raw_transactions(&self, raw_txs: Vec<Vec<u8>>) -> BrokerResult<()> {
        for raw_tx in raw_txs {
            let result = self
                .rpc(
                    "eth_sendRawTransaction",
                    json!([format!("0x{}", hex::encode(raw_tx))]),
                )
                .await?;
            if result.as_str().is_none() {
                return Err("eth_sendRawTransaction returned no transaction hash".into());
            }
        }
        Ok(())
    }
}

#[async_trait]
impl Broker for OnChainDexBroker {
    fn get_type(&self) -> BrokerType {
        self.broker_type.clone()
    }

    async fn get_symbols(&self) -> BrokerResult<Vec<String>> {
        Ok(self.config.supported_pairs.clone())
    }

    async fn get_market_data(&self, symbol: &str) -> BrokerResult<MarketData> {
        let (base_token, quote_token) = self.parse_pair(symbol)?;
        let one_base_units = decimal_to_units(Decimal::ONE, base_token.decimals)?;
        let bid_out = self
            .router_get_amounts_out(
                one_base_units,
                &[
                    hex_address(&base_token.address)?,
                    hex_address(&quote_token.address)?,
                ],
            )
            .await?;
        let ask_in = self
            .router_get_amounts_in(
                one_base_units,
                &[
                    hex_address(&quote_token.address)?,
                    hex_address(&base_token.address)?,
                ],
            )
            .await?;

        let bid_price = units_to_decimal(bid_out, quote_token.decimals)?;
        let ask_price = units_to_decimal(ask_in, quote_token.decimals)?;
        let quote_volume = decimal_to_units(self.config.quote_amount, base_token.decimals)?;
        let quote_out = self
            .router_get_amounts_out(
                quote_volume,
                &[
                    hex_address(&base_token.address)?,
                    hex_address(&quote_token.address)?,
                ],
            )
            .await?;

        Ok(MarketData {
            symbol: symbol.to_string(),
            price: (bid_price + ask_price) / Decimal::from(2u32),
            bid_price,
            ask_price,
            volume: units_to_decimal(quote_out, quote_token.decimals)?,
            timestamp: chrono::Utc::now(),
        })
    }

    async fn place_order(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        let market = self.get_market_data(&order.symbol).await?;
        let limit_price = order.price.unwrap_or_else(|| match order.side {
            OrderSide::Buy => market.ask_price.max(market.price),
            OrderSide::Sell => market.bid_price.max(Decimal::ZERO),
        });

        if limit_price <= Decimal::ZERO {
            return Err("unable to derive a valid on-chain execution price".into());
        }

        self.submit_swap(&order.symbol, order.side, order.quantity, limit_price)
            .await
    }

    async fn place_order_fast(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        self.place_order(order).await
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<()> {
        Err("private or bundled DEX swaps cannot be canceled after submission".into())
    }

    async fn get_order(&self, symbol: &str, order_id: &str) -> BrokerResult<OrderResponse> {
        Err(format!(
            "order lookup is not implemented for {} private tx {} on {}",
            symbol, order_id, self.dex_name
        )
        .into())
    }

    async fn get_balances(&self) -> BrokerResult<Vec<AccountBalance>> {
        let mut balances = Vec::with_capacity(self.config.tokens.len() + 1);
        let native_balance = self.eth_get_balance(self.wallet_address).await?;
        balances.push(AccountBalance {
            asset: "NATIVE".to_string(),
            free: units_to_decimal(native_balance, 18)?,
            locked: Decimal::ZERO,
        });

        for token in &self.config.tokens {
            let balance = self.erc20_balance_of(token).await?;
            balances.push(AccountBalance {
                asset: token.symbol.clone(),
                free: units_to_decimal(balance, token.decimals)?,
                locked: Decimal::ZERO,
            });
        }

        Ok(balances)
    }

    async fn get_positions(&self) -> BrokerResult<Vec<Position>> {
        Ok(vec![])
    }

    async fn set_leverage(&self, _symbol: &str, _leverage: u32) -> BrokerResult<()> {
        Err(format!("{} is spot-only", self.dex_name).into())
    }

    async fn get_klines(
        &self,
        _symbol: &str,
        _interval: &str,
        _limit: Option<u32>,
    ) -> BrokerResult<Vec<Kline>> {
        Err(format!("{} does not expose kline history through this adapter", self.dex_name).into())
    }

    async fn start_kline_websocket(
        &self,
        _symbol: &str,
        _timeframe: &str,
        bot_id: Uuid,
        _signal_sender: broadcast::Sender<WebSocketSignal>,
    ) -> BrokerResult<()> {
        Err(format!(
            "{} does not provide websocket klines through this adapter for bot {}",
            self.dex_name, bot_id
        )
        .into())
    }

    async fn stop_kline_websocket(&self, _bot_id: Uuid) -> BrokerResult<()> {
        Ok(())
    }
}

fn load_onchain_config_from_env(prefix: &str) -> BrokerResult<OnChainConfig> {
    let wallet_private_key = env_required(prefix, "WALLET_PRIVATE_KEY", "ONCHAIN_WALLET_PRIVATE_KEY")?;
    let wallet_secret_key = parse_secret_key(&wallet_private_key)?;

    Ok(OnChainConfig {
        chain_id: env_u64(prefix, "CHAIN_ID", "ONCHAIN_CHAIN_ID", None)?,
        rpc_url: env_required(prefix, "RPC_URL", "ONCHAIN_RPC_URL")?,
        wallet_private_key,
        router_address: env_required(prefix, "ROUTER_ADDRESS", "ONCHAIN_ROUTER_ADDRESS")?,
        beneficiary: env_optional(prefix, "BENEFICIARY", "ONCHAIN_BENEFICIARY")
            .unwrap_or_else(|| to_prefixed_hex(&secret_key_to_address(&wallet_secret_key))),
        supported_pairs: env_list(prefix, "SUPPORTED_PAIRS", "ONCHAIN_SUPPORTED_PAIRS"),
        quote_amount: env_decimal(prefix, "QUOTE_AMOUNT", "ONCHAIN_QUOTE_AMOUNT", Decimal::ONE)?,
        slippage_bps: env_u32(prefix, "SLIPPAGE_BPS", "ONCHAIN_SLIPPAGE_BPS", Some(50))?,
        gas_limit: env_u64(prefix, "GAS_LIMIT", "ONCHAIN_GAS_LIMIT", Some(350_000))?,
        tokens: load_tokens_from_env(prefix)?,
        mev_protection: load_mev_protection_from_env(prefix),
        max_gas_price_gwei: env_optional(prefix, "MAX_GAS_PRICE_GWEI", "ONCHAIN_MAX_GAS_PRICE_GWEI")
            .map(|v| v.parse::<u64>())
            .transpose()
            .map_err(|error| format!("invalid MAX_GAS_PRICE_GWEI: {error}"))?,
        // Default 1000 bps (10% of notional): generous enough never to bite a
        // healthy trade, tight enough to block a gas-dominated one. Set to 0 or
        // a large value to widen; an explicit env value overrides the default.
        max_gas_cost_bps: Some(
            env_optional(prefix, "MAX_GAS_COST_BPS", "ONCHAIN_MAX_GAS_COST_BPS")
                .map(|v| v.parse::<u32>())
                .transpose()
                .map_err(|error| format!("invalid MAX_GAS_COST_BPS: {error}"))?
                .unwrap_or(1000),
        ),
    })
}

fn load_tokens_from_env(prefix: &str) -> BrokerResult<Vec<OnChainToken>> {
    let raw = env_required(prefix, "TOKENS_JSON", "ONCHAIN_TOKENS_JSON")?;
    serde_json::from_str(&raw).map_err(|error| format!("invalid token JSON: {error}").into())
}

fn load_mev_protection_from_env(prefix: &str) -> MevProtection {
    let relay_urls = env_list(prefix, "BUNDLE_RELAYS", "ONCHAIN_BUNDLE_RELAYS");
    if !relay_urls.is_empty() {
        return MevProtection::Auto {
            relay_urls,
            send_bundle_method: env_optional(prefix, "BUNDLE_METHOD", "ONCHAIN_BUNDLE_METHOD")
                .unwrap_or_else(|| "eth_sendBundle".to_string()),
            signer_private_key: env_optional(
                prefix,
                "BUNDLE_SIGNER_PRIVATE_KEY",
                "ONCHAIN_BUNDLE_SIGNER_PRIVATE_KEY",
            ),
            allow_public_fallback: env_bool(
                prefix,
                "ALLOW_PUBLIC_FALLBACK",
                "ONCHAIN_ALLOW_PUBLIC_FALLBACK",
                true,
            ),
        };
    }

    if let Some(rpc_url) = env_optional(prefix, "PRIVATE_TX_RPC_URL", "ONCHAIN_PRIVATE_TX_RPC_URL")
    {
        return MevProtection::PrivateTxRpc {
            rpc_url,
            send_transaction_method: env_optional(
                prefix,
                "PRIVATE_TX_METHOD",
                "ONCHAIN_PRIVATE_TX_METHOD",
            )
            .unwrap_or_else(|| "eth_sendPrivateRawTransaction".to_string()),
        };
    }

    MevProtection::PublicMempoolGuard
}

fn env_key(prefix: &str, suffix: &str) -> String {
    format!("{}_{}", prefix, suffix)
}

fn env_optional(prefix: &str, suffix: &str, fallback: &str) -> Option<String> {
    env::var(env_key(prefix, suffix))
        .ok()
        .filter(|value| !value.trim().is_empty())
        .or_else(|| env::var(fallback).ok().filter(|value| !value.trim().is_empty()))
}

fn env_required(prefix: &str, suffix: &str, fallback: &str) -> BrokerResult<String> {
    env_optional(prefix, suffix, fallback)
        .ok_or_else(|| format!("missing {} or {}", env_key(prefix, suffix), fallback).into())
}

fn env_list(prefix: &str, suffix: &str, fallback: &str) -> Vec<String> {
    env_optional(prefix, suffix, fallback)
        .map(|value| {
            value
                .split(',')
                .map(str::trim)
                .filter(|item| !item.is_empty())
                .map(ToOwned::to_owned)
                .collect()
        })
        .unwrap_or_default()
}

fn env_decimal(prefix: &str, suffix: &str, fallback: &str, default: Decimal) -> BrokerResult<Decimal> {
    match env_optional(prefix, suffix, fallback) {
        Some(value) => value.parse::<Decimal>().map_err(|error| error.into()),
        None => Ok(default),
    }
}

fn env_u32(prefix: &str, suffix: &str, fallback: &str, default: Option<u32>) -> BrokerResult<u32> {
    match env_optional(prefix, suffix, fallback) {
        Some(value) => value.parse::<u32>().map_err(|error| error.into()),
        None => default.ok_or_else(|| format!("missing {} or {}", env_key(prefix, suffix), fallback).into()),
    }
}

fn env_u64(prefix: &str, suffix: &str, fallback: &str, default: Option<u64>) -> BrokerResult<u64> {
    match env_optional(prefix, suffix, fallback) {
        Some(value) => value.parse::<u64>().map_err(|error| error.into()),
        None => default.ok_or_else(|| format!("missing {} or {}", env_key(prefix, suffix), fallback).into()),
    }
}

fn env_bool(prefix: &str, suffix: &str, fallback: &str, default: bool) -> bool {
    env_optional(prefix, suffix, fallback)
        .map(|value| matches!(value.trim().to_ascii_lowercase().as_str(), "1" | "true" | "yes" | "on"))
        .unwrap_or(default)
}

/// Wipes any raw hex-string private keys carried in the MEV protection config. The parsed
/// `SecretKey` values live on the broker struct; these `String`s are only needed during parsing.
fn zeroize_mev_signer_private_keys(mev: &mut MevProtection) {
    match mev {
        MevProtection::Auto {
            signer_private_key, ..
        }
        | MevProtection::FlashbotsBundle {
            signer_private_key, ..
        } => {
            if let Some(key) = signer_private_key.as_mut() {
                key.zeroize();
            }
        }
        MevProtection::SignedBundleRelay {
            signer_private_key, ..
        } => {
            signer_private_key.zeroize();
        }
        MevProtection::PrivateTxRpc { .. } | MevProtection::PublicMempoolGuard => {}
    }
}

fn mev_signer_from_config(
    config: &OnChainConfig,
) -> BrokerResult<(Option<SecretKey>, Option<[u8; 20]>)> {
    match &config.mev_protection {
        MevProtection::Auto {
            relay_urls,
            signer_private_key,
            ..
        } if !relay_urls.is_empty() => {
            let signer_private_key = signer_private_key
                .as_deref()
                .unwrap_or(&config.wallet_private_key);
            let secret_key = parse_secret_key(signer_private_key)?;
            let address = secret_key_to_address(&secret_key);
            Ok((Some(secret_key), Some(address)))
        }
        MevProtection::FlashbotsBundle { signer_private_key, .. } => {
            let signer_private_key = signer_private_key
                .as_deref()
                .unwrap_or(&config.wallet_private_key);
            let secret_key = parse_secret_key(signer_private_key)?;
            let address = secret_key_to_address(&secret_key);
            Ok((Some(secret_key), Some(address)))
        }
        MevProtection::SignedBundleRelay {
            signer_private_key, ..
        } => {
            let secret_key = parse_secret_key(signer_private_key)?;
            let address = secret_key_to_address(&secret_key);
            Ok((Some(secret_key), Some(address)))
        }
        MevProtection::PrivateTxRpc { .. }
        | MevProtection::PublicMempoolGuard
        | MevProtection::Auto { .. } => Ok((None, None)),
    }
}

#[derive(Debug, Clone)]
struct LegacyTransaction {
    chain_id: u64,
    nonce: u128,
    gas_price: u128,
    gas_limit: u128,
    to: [u8; 20],
    value: u128,
    data: Vec<u8>,
}

fn sign_legacy_transaction(secret_key: &SecretKey, tx: LegacyTransaction) -> BrokerResult<Vec<u8>> {
    let mut signing_stream = RlpStream::new_list(9);
    append_u128(&mut signing_stream, tx.nonce);
    append_u128(&mut signing_stream, tx.gas_price);
    append_u128(&mut signing_stream, tx.gas_limit);
    signing_stream.append(&tx.to.as_slice());
    append_u128(&mut signing_stream, tx.value);
    signing_stream.append(&tx.data.as_slice());
    append_u64(&mut signing_stream, tx.chain_id);
    signing_stream.append(&Vec::<u8>::new());
    signing_stream.append(&Vec::<u8>::new());

    let signing_payload = signing_stream.out().to_vec();
    let message_hash = keccak(&signing_payload);
    let (recovery_id, signature_bytes) = sign_hash(secret_key, &message_hash)?;

    let mut signed_stream = RlpStream::new_list(9);
    append_u128(&mut signed_stream, tx.nonce);
    append_u128(&mut signed_stream, tx.gas_price);
    append_u128(&mut signed_stream, tx.gas_limit);
    signed_stream.append(&tx.to.as_slice());
    append_u128(&mut signed_stream, tx.value);
    signed_stream.append(&tx.data.as_slice());
    append_u64(&mut signed_stream, tx.chain_id * 2 + 35 + u64::from(recovery_id));
    signed_stream.append(&trim_numeric_bytes(&signature_bytes[..32]));
    signed_stream.append(&trim_numeric_bytes(&signature_bytes[32..]));
    Ok(signed_stream.out().to_vec())
}

fn flashbots_header_signature(
    secret_key: &SecretKey,
    signer_address: [u8; 20],
    body: &[u8],
) -> BrokerResult<String> {
    let body_hash = keccak(body);
    let mut prefixed_message = Vec::with_capacity(60);
    prefixed_message.extend_from_slice(b"\x19Ethereum Signed Message:\n32");
    prefixed_message.extend_from_slice(&body_hash);
    let header_hash = keccak(&prefixed_message);
    let (recovery_id, signature_bytes) = sign_hash(secret_key, &header_hash)?;
    let mut signature = Vec::with_capacity(65);
    signature.extend_from_slice(&signature_bytes);
    signature.push(recovery_id + 27);
    Ok(format!(
        "{}:0x{}",
        to_prefixed_hex(&signer_address),
        hex::encode(signature)
    ))
}

fn sign_hash(secret_key: &SecretKey, hash: &[u8; 32]) -> BrokerResult<(u8, [u8; 64])> {
    let secp = Secp256k1::new();
    let message = Message::from_digest(*hash);
    let signature: RecoverableSignature = secp.sign_ecdsa_recoverable(message, secret_key);
    let (recovery_id, bytes) = signature.serialize_compact();
    let recovery_id: i32 = recovery_id.into();
    Ok((recovery_id as u8, bytes))
}

fn secret_key_to_address(secret_key: &SecretKey) -> [u8; 20] {
    let secp = Secp256k1::new();
    let public_key = PublicKey::from_secret_key(&secp, secret_key);
    let serialized = public_key.serialize_uncompressed();
    let hash = keccak(&serialized[1..]);
    let mut address = [0u8; 20];
    address.copy_from_slice(&hash[12..]);
    address
}

fn parse_secret_key(value: &str) -> BrokerResult<SecretKey> {
    let bytes = hex_to_bytes(value)?;
    let bytes: [u8; 32] = bytes
        .try_into()
        .map_err(|_| "private key must be exactly 32 bytes")?;
    SecretKey::from_byte_array(bytes).map_err(|error| error.into())
}

fn encode_amount_path_call(selector: [u8; 4], amount: u128, path: &[[u8; 20]]) -> Vec<u8> {
    let mut data = Vec::new();
    data.extend_from_slice(&selector);
    data.extend_from_slice(&encode_uint256_word(amount));
    data.extend_from_slice(&encode_uint256_word(64));
    data.extend_from_slice(&encode_uint256_word(path.len() as u128));
    for address in path {
        data.extend_from_slice(&encode_address_word(*address));
    }
    data
}

fn encode_swap_exact_tokens_for_tokens(
    amount_in: u128,
    amount_out_min: u128,
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    encode_swap_call(
        ROUTER_SWAP_EXACT_TOKENS_FOR_TOKENS_SELECTOR,
        &[amount_in, amount_out_min],
        path,
        to,
        deadline,
    )
}

fn encode_swap_tokens_for_exact_tokens(
    amount_out: u128,
    amount_in_max: u128,
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    encode_swap_call(
        ROUTER_SWAP_TOKENS_FOR_EXACT_TOKENS_SELECTOR,
        &[amount_out, amount_in_max],
        path,
        to,
        deadline,
    )
}

fn encode_swap_call(
    selector: [u8; 4],
    first_words: &[u128],
    path: &[[u8; 20]],
    to: [u8; 20],
    deadline: u128,
) -> Vec<u8> {
    let static_words = first_words.len() + 3;
    let mut data = Vec::new();
    data.extend_from_slice(&selector);
    for word in first_words {
        data.extend_from_slice(&encode_uint256_word(*word));
    }
    data.extend_from_slice(&encode_uint256_word((static_words * 32) as u128));
    data.extend_from_slice(&encode_address_word(to));
    data.extend_from_slice(&encode_uint256_word(deadline));
    data.extend_from_slice(&encode_uint256_word(path.len() as u128));
    for address in path {
        data.extend_from_slice(&encode_address_word(*address));
    }
    data
}

fn encode_approve(spender: [u8; 20], amount: u128) -> Vec<u8> {
    let mut data = Vec::with_capacity(68);
    data.extend_from_slice(&ERC20_APPROVE_SELECTOR);
    data.extend_from_slice(&encode_address_word(spender));
    data.extend_from_slice(&encode_uint256_word(amount));
    data
}

fn decode_last_uint256(value: &str) -> BrokerResult<u128> {
    let bytes = hex_to_bytes(value)?;
    if bytes.len() < 96 {
        return Err("router response too short".into());
    }
    let len = decode_usize_word(&bytes[32..64])?;
    if len == 0 {
        return Err("router returned empty amount array".into());
    }
    let start = 64 + (len - 1) * 32;
    decode_u128_word(&bytes[start..start + 32])
}

fn decode_uint256(value: &str) -> BrokerResult<u128> {
    decode_u128_word(&hex_to_bytes(value)?)
}

fn decode_usize_word(word: &[u8]) -> BrokerResult<usize> {
    Ok(decode_u128_word(word)? as usize)
}

fn decode_u128_word(word: &[u8]) -> BrokerResult<u128> {
    if word.len() < 32 {
        return Err("word shorter than 32 bytes".into());
    }
    let mut out = [0u8; 16];
    out.copy_from_slice(&word[16..32]);
    Ok(u128::from_be_bytes(out))
}

fn decimal_to_units(value: Decimal, decimals: u8) -> BrokerResult<u128> {
    let factor = Decimal::from_u128(10u128.pow(decimals as u32)).ok_or("invalid decimals")?;
    (value * factor)
        .round_dp(0)
        .to_u128()
        .ok_or_else(|| format!("failed to convert {value} to on-chain units").into())
}

fn units_to_decimal(value: u128, decimals: u8) -> BrokerResult<Decimal> {
    let numerator = Decimal::from_u128(value).ok_or("value too large for decimal")?;
    let denominator = Decimal::from_u128(10u128.pow(decimals as u32)).ok_or("invalid decimals")?;
    Ok(numerator / denominator)
}

fn apply_bps(value: u128, bps: u32) -> u128 {
    value.saturating_mul(bps as u128) / 10_000
}

fn parse_hex_u128(value: &str) -> BrokerResult<u128> {
    u128::from_str_radix(value.trim_start_matches("0x"), 16).map_err(|error| error.into())
}

fn encode_uint256_word(value: u128) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[16..].copy_from_slice(&value.to_be_bytes());
    word
}

fn encode_address_word(address: [u8; 20]) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[12..].copy_from_slice(&address);
    word
}

fn append_u128(stream: &mut RlpStream, value: u128) {
    stream.append(&trim_numeric_bytes(&value.to_be_bytes()));
}

fn append_u64(stream: &mut RlpStream, value: u64) {
    stream.append(&trim_numeric_bytes(&value.to_be_bytes()));
}

fn trim_numeric_bytes(bytes: &[u8]) -> Vec<u8> {
    match bytes.iter().position(|byte| *byte != 0) {
        Some(index) => bytes[index..].to_vec(),
        None => Vec::new(),
    }
}

fn hex_address(value: &str) -> BrokerResult<[u8; 20]> {
    let bytes = hex_to_bytes(value)?;
    if bytes.len() != 20 {
        return Err(format!("expected 20-byte address, got {}", bytes.len()).into());
    }
    let mut address = [0u8; 20];
    address.copy_from_slice(&bytes);
    Ok(address)
}

fn hex_to_bytes(value: &str) -> BrokerResult<Vec<u8>> {
    let trimmed = value.trim();
    let trimmed = trimmed.strip_prefix("0x").unwrap_or(trimmed);
    hex::decode(trimmed).map_err(|error| error.into())
}

fn normalize_token_symbol(value: &str) -> String {
    value.trim().to_ascii_uppercase()
}

fn to_prefixed_hex(address: &[u8; 20]) -> String {
    format!("0x{}", hex::encode(address))
}

fn keccak(bytes: &[u8]) -> [u8; 32] {
    let mut hasher = Keccak256::new();
    hasher.update(bytes);
    hasher.finalize().into()
}

fn keccak_hex(bytes: &[u8]) -> String {
    format!("0x{}", hex::encode(keccak(bytes)))
}
