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
use tokio::sync::broadcast;
use uuid::Uuid;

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
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MevProtection {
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
    pub fn new(
        dex_name: &'static str,
        broker_type: BrokerType,
        config: OnChainConfig,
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

    async fn router_get_amounts_out(
        &self,
        amount_in: u128,
        path: &[[u8; 20]],
    ) -> BrokerResult<u128> {
        self.router_amount_call(ROUTER_GET_AMOUNTS_OUT_SELECTOR, amount_in, path)
            .await
    }

    async fn router_get_amounts_in(
        &self,
        amount_out: u128,
        path: &[[u8; 20]],
    ) -> BrokerResult<u128> {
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
            .rpc(
                "eth_getBalance",
                json!([to_prefixed_hex(&address), "latest"]),
            )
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

    async fn submit_private_swap(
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
        let mut raw_txs = Vec::new();
        let allowance = self.erc20_allowance(&input_token, router_address).await?;
        let mut swap_nonce = nonce;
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
        raw_txs.push(raw_tx.clone());
        let tx_hash = keccak_hex(&raw_tx);
        self.submit_protected_transactions(raw_txs).await?;

        Ok(OrderResponse {
            id: tx_hash,
            symbol: symbol.to_string(),
            side,
            quantity,
            filled_quantity: quantity,
            price: limit_price,
            status: OrderStatus::New,
            created_at: chrono::Utc::now(),
        })
    }

    async fn submit_protected_transactions(&self, raw_txs: Vec<Vec<u8>>) -> BrokerResult<()> {
        match &self.config.mev_protection {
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
        }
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
            return Err(format!("flashbots relay rejected bundle: {error}").into());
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
        let one_base = Decimal::ONE;
        let one_base_units = decimal_to_units(one_base, base_token.decimals)?;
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
        self.submit_private_swap(
            &order.symbol,
            order.side,
            order.quantity,
            order.price.unwrap_or_default(),
        )
        .await
    }

    async fn place_order_fast(&self, order: OrderRequest) -> BrokerResult<OrderResponse> {
        self.place_order(order).await
    }

    async fn cancel_order(&self, _symbol: &str, _order_id: &str) -> BrokerResult<()> {
        Err("private Flashbots swaps cannot be canceled after submission".into())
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
        Err(format!(
            "{} does not expose kline history through this adapter",
            self.dex_name
        )
        .into())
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

fn mev_signer_from_config(
    config: &OnChainConfig,
) -> BrokerResult<(Option<SecretKey>, Option<[u8; 20]>)> {
    match &config.mev_protection {
        MevProtection::FlashbotsBundle {
            signer_private_key, ..
        } => {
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
        MevProtection::PrivateTxRpc { .. } => Ok((None, None)),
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
    append_u64(
        &mut signed_stream,
        tx.chain_id * 2 + 35 + u64::from(recovery_id),
    );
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
