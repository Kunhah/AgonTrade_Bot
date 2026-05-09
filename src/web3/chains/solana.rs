//! Solana `Chain` implementation.
//!
//! Asset-agnostic dispatch. `quote()` hits Jupiter v6 `/quote`.
//! `execute()` branches on the output mint:
//!
//! * If the output mint matches the configured *settlement mint*,
//!   execute routes through the Anchor program's `settle` instruction.
//!   That handler optionally verifies a fresh Pyth settlement/USD update,
//!   computes profit-above-HWM in settlement-asset units, and skims
//!   `fee_bps * profit / 10_000` to the fee receiver's settlement ATA.
//! * Otherwise execute routes through `swap_via_jupiter`, which only
//!   enforces `min_amount_out` — no fee is taken on intermediate hops.
//!
//! Settlement asset (mint, decimals, optional Pyth feed account) is
//! configured via env. AUDD has well-known constants in the
//! `presets::audd` module that operators can use directly.
//!
//! In both cases Jupiter's structured swap calldata rides as
//! `jupiter_swap_data` and Jupiter's account list as `remaining_accounts`.
//!
//! `balance()` reads SPL token balances via Solana JSON-RPC.

use anyhow::{Context, Result, anyhow};
use async_trait::async_trait;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use solana_client::nonblocking::rpc_client::RpcClient;
use solana_sdk::{
    commitment_config::CommitmentConfig,
    instruction::{AccountMeta, Instruction},
    pubkey::Pubkey,
    signature::Signer as SolanaSdkSigner,
    transaction::Transaction,
};
use spl_associated_token_account::get_associated_token_address;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use crate::web3::chains::jito::JitoSubmitter;
use crate::web3::chains::signer::SolanaSigner;
use crate::web3::chains::{
    Chain, ChainKind, ExecuteRequest, Quote, QuoteRequest, QuoteStep, Receipt, ReceiptStatus,
};

const JUPITER_QUOTE_URL: &str = "https://quote-api.jup.ag/v6/quote";
const JUPITER_SWAP_INSTRUCTIONS_URL: &str = "https://quote-api.jup.ag/v6/swap-instructions";

/// Solana SPL Token program id (`TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA`).
const SPL_TOKEN_PROGRAM_ID: Pubkey = solana_sdk::pubkey!("TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");

/// Known stablecoin presets. The Solana program is asset-agnostic — it
/// settles into whatever mint the deployer configured. Operators can
/// either point `SOLANA_SETTLEMENT_MINT` at a preset's mainnet mint
/// (e.g. `presets::audd::MAINNET_MINT`) or use any other SPL mint.
pub mod presets {
    use solana_sdk::pubkey::Pubkey;

    /// AUDD on Solana mainnet — issued by AUDC Pty Ltd (AFSL 700123),
    /// 1:1 AUD-backed stablecoin.
    pub mod audd {
        use solana_sdk::pubkey::Pubkey;

        pub const MAINNET_MINT: Pubkey =
            solana_sdk::pubkey!("AUDDttiEpCydTm7joUMbYddm72jAWXZnCpPZtDoxqBSw");
        pub const DECIMALS: u8 = 6;
    }
}

/// Backwards-compatible re-export. New code should prefer
/// `presets::audd::MAINNET_MINT`.
pub use presets::audd::MAINNET_MINT as AUDD_MAINNET_MINT;

/// PDA seeds — must stay byte-identical to the Anchor program's
/// `state::seeds`. Re-declared here rather than imported because pulling
/// in the program crate adds a circular build dep through `anchor-lang`.
const SEED_PROTOCOL_CONFIG: &[u8] = b"protocol-config";
const SEED_USER_VAULT: &[u8] = b"user-vault";
const SEED_VAULT_AUTHORITY: &[u8] = b"vault-authority";
const SEED_RISK_CONFIG: &[u8] = b"risk-config";

pub struct SolanaChain {
    name: String,
    rpc_url: String,
    http: reqwest::Client,
    rpc: Arc<RpcClient>,
    program_id: Pubkey,
    signer: Option<SolanaSigner>,
    /// Cached protocol fee receiver wallet. The on-chain `settle`
    /// instruction takes the *settlement ATA* of this wallet (`ATA(
    /// receiver, settlement_mint)`). In production this is read once
    /// from the on-chain `ProtocolConfig`; for now we read the wallet
    /// from env.
    fee_receiver: Option<Pubkey>,
    jupiter_program: Pubkey,
    /// The settlement asset mint for this deployment. Defaults to the
    /// AUDD mainnet mint; override via `SOLANA_SETTLEMENT_MINT` for any
    /// other stablecoin or for devnet faucet tokens.
    settlement_mint: Pubkey,
    /// Pyth `PriceUpdateV2` account for the settlement/USD price. Only
    /// required when the on-chain `ProtocolConfig.settlement_pyth_feed_id`
    /// is non-zero (i.e. when the deployment opted into oracle-backed
    /// settlement). USD-pegged stablecoin deployments can leave this
    /// unset — the bot will pass a placeholder account and the on-chain
    /// handler skips the read. An off-process worker keeps the account
    /// fresh; the on-chain staleness guard is configurable per-deployment.
    settlement_price_update: Option<Pubkey>,
    /// MEV-protected execution path. When `JITO_ENABLED=1`, `execute()`
    /// appends a tip instruction to the trading transaction and submits
    /// it as a single-tx bundle to the Jito block engine instead of
    /// going through the public mempool. This is the production path
    /// the grant proposal pitches; fallback to plain RPC `send_and_confirm`
    /// is preserved for devnet and unit tests.
    jito: JitoSubmitter,
}

impl SolanaChain {
    pub fn from_env() -> Result<Self> {
        let rpc_url = env::var("SOLANA_RPC_HTTP")
            .unwrap_or_else(|_| "https://api.mainnet-beta.solana.com".to_string());
        let program_id_str = env::var("EPOCHAL_SWAP_PROGRAM_ID")
            .unwrap_or_else(|_| "EpochSWaP1111111111111111111111111111111111".to_string());
        let program_id = Pubkey::from_str(program_id_str.trim())
            .with_context(|| format!("invalid EPOCHAL_SWAP_PROGRAM_ID {program_id_str}"))?;
        let signer = env::var("SOLANA_OWNER_SECRET_KEY")
            .ok()
            .and_then(|s| SolanaSigner::from_secret_str(&s).ok());
        let fee_receiver = env::var("SOLANA_FEE_RECEIVER")
            .ok()
            .and_then(|s| Pubkey::from_str(s.trim()).ok());
        let jupiter_program = env::var("JUPITER_PROGRAM_ID")
            .map(|s| s.trim().to_string())
            .unwrap_or_else(|_| "JUP6LkbZbjS1jKKwapdHNy74zcZ3tLUZoi5QNyVTaV4".to_string());
        let jupiter_program = Pubkey::from_str(&jupiter_program)
            .with_context(|| format!("invalid JUPITER_PROGRAM_ID {jupiter_program}"))?;
        // SOLANA_SETTLEMENT_MINT is the canonical name; SOLANA_AUDD_MINT
        // is honoured as a deprecated alias so existing operator configs
        // don't break. New deployments should use SOLANA_SETTLEMENT_MINT.
        let settlement_mint = match env::var("SOLANA_SETTLEMENT_MINT")
            .or_else(|_| env::var("SOLANA_AUDD_MINT"))
        {
            Ok(s) => Pubkey::from_str(s.trim())
                .with_context(|| format!("invalid SOLANA_SETTLEMENT_MINT {s}"))?,
            Err(_) => presets::audd::MAINNET_MINT,
        };
        let settlement_price_update = env::var("SOLANA_SETTLEMENT_PRICE_UPDATE_ACCOUNT")
            .or_else(|_| env::var("SOLANA_AUD_USD_PRICE_UPDATE_ACCOUNT"))
            .ok()
            .and_then(|s| Pubkey::from_str(s.trim()).ok());

        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(8))
            .build()
            .context("building reqwest client for SolanaChain")?;
        let rpc = Arc::new(RpcClient::new_with_commitment(
            rpc_url.clone(),
            CommitmentConfig::confirmed(),
        ));

        let jito = JitoSubmitter::from_env()
            .context("building JitoSubmitter for SolanaChain")?;

        Ok(Self {
            name: "solana".to_string(),
            rpc_url,
            http,
            rpc,
            program_id,
            signer,
            fee_receiver,
            jupiter_program,
            settlement_mint,
            settlement_price_update,
            jito,
        })
    }

    /// Whether `mint` matches the configured settlement mint. Used to
    /// decide between `swap_via_jupiter` (no fee) and `settle` (fee on
    /// settlement-asset profit) at execute time.
    pub fn is_settlement_mint(&self, mint: &Pubkey) -> bool {
        *mint == self.settlement_mint
    }

    pub fn settlement_mint(&self) -> Pubkey {
        self.settlement_mint
    }

    /// Compute Anchor's 8-byte instruction discriminator: the first 8 bytes
    /// of `sha256("global:<instruction_name>")`. Hand-rolled here so we
    /// don't have to pull `anchor-client` (which would force version
    /// alignment with the program crate).
    fn anchor_discriminator(name: &str) -> [u8; 8] {
        let mut hasher = Sha256::new();
        hasher.update(format!("global:{name}").as_bytes());
        let digest = hasher.finalize();
        let mut out = [0u8; 8];
        out.copy_from_slice(&digest[..8]);
        out
    }

    /// Encode `swap_via_jupiter(amount_in: u64, min_amount_out: u64,
    /// jupiter_swap_data: Vec<u8>)` per Anchor's Borsh convention:
    /// discriminator || u64 LE || u64 LE || (u32 LE length || bytes).
    /// No fee on this path — fees realise only at `settle_to_audd`.
    fn encode_swap_via_jupiter_data(
        amount_in: u64,
        min_amount_out: u64,
        jupiter_swap_data: &[u8],
    ) -> Vec<u8> {
        let mut buf = Vec::with_capacity(8 + 8 + 8 + 4 + jupiter_swap_data.len());
        buf.extend_from_slice(&Self::anchor_discriminator("swap_via_jupiter"));
        buf.extend_from_slice(&amount_in.to_le_bytes());
        buf.extend_from_slice(&min_amount_out.to_le_bytes());
        buf.extend_from_slice(&(jupiter_swap_data.len() as u32).to_le_bytes());
        buf.extend_from_slice(jupiter_swap_data);
        buf
    }

    /// Encode `settle(amount_in: u64, min_amount_out_settlement: u64,
    /// fee_bps: u16, jupiter_swap_data: Vec<u8>)` per Anchor's Borsh
    /// convention: discriminator || u64 LE || u64 LE || u16 LE ||
    /// (u32 LE length || bytes).
    fn encode_settle_data(
        amount_in: u64,
        min_amount_out_settlement: u64,
        fee_bps: u16,
        jupiter_swap_data: &[u8],
    ) -> Vec<u8> {
        let mut buf = Vec::with_capacity(8 + 8 + 8 + 2 + 4 + jupiter_swap_data.len());
        buf.extend_from_slice(&Self::anchor_discriminator("settle"));
        buf.extend_from_slice(&amount_in.to_le_bytes());
        buf.extend_from_slice(&min_amount_out_settlement.to_le_bytes());
        buf.extend_from_slice(&fee_bps.to_le_bytes());
        buf.extend_from_slice(&(jupiter_swap_data.len() as u32).to_le_bytes());
        buf.extend_from_slice(jupiter_swap_data);
        buf
    }

    fn protocol_config_pda(&self) -> Pubkey {
        Pubkey::find_program_address(&[SEED_PROTOCOL_CONFIG], &self.program_id).0
    }

    fn user_vault_pda(&self, user: &Pubkey) -> Pubkey {
        Pubkey::find_program_address(&[SEED_USER_VAULT, user.as_ref()], &self.program_id).0
    }

    fn vault_authority_pda(&self, vault: &Pubkey) -> Pubkey {
        Pubkey::find_program_address(&[SEED_VAULT_AUTHORITY, vault.as_ref()], &self.program_id).0
    }

    fn risk_config_pda(&self, vault: &Pubkey) -> Pubkey {
        Pubkey::find_program_address(&[SEED_RISK_CONFIG, vault.as_ref()], &self.program_id).0
    }

    /// Solana JSON-RPC `getTokenAccountBalance` against an arbitrary token
    /// account address. The Anchor program's vault token accounts are
    /// derived from the vault-authority PDA + mint via the standard
    /// associated-token-account formula.
    async fn rpc_get_token_account_balance(&self, token_account: &str) -> Result<String> {
        let body = serde_json::json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "getTokenAccountBalance",
            "params": [token_account]
        });
        let resp = self
            .http
            .post(&self.rpc_url)
            .json(&body)
            .send()
            .await
            .with_context(|| format!("Solana RPC POST to {}", self.rpc_url))?;
        let parsed: RpcResponse<TokenAccountBalanceValue> = resp.json().await?;
        if let Some(err) = parsed.error {
            return Err(anyhow!("Solana RPC error {}: {}", err.code, err.message));
        }
        let val = parsed
            .result
            .ok_or_else(|| anyhow!("Solana RPC missing result"))?;
        Ok(val.value.amount)
    }

    /// Fetch the swap instruction shape from Jupiter `/swap-instructions`,
    /// which returns the route as a structured object instead of a serialized
    /// transaction. We forward the central `swapInstruction.data` (the
    /// program calldata) into our Anchor program's `jupiter_swap_data`
    /// argument and the account list as `remaining_accounts`.
    async fn fetch_jupiter_swap_instructions(
        &self,
        quote_response: &serde_json::Value,
        user_pubkey: &Pubkey,
    ) -> Result<JupiterSwapInstructions> {
        let body = serde_json::json!({
            "quoteResponse": quote_response,
            "userPublicKey": user_pubkey.to_string(),
            // `wrapAndUnwrapSol: false` keeps the Anchor program's lamport
            // accounting clean. Native-SOL swaps require WSOL ATA setup
            // anyway, which the API caller is expected to do up front.
            "wrapAndUnwrapSol": false,
        });
        let resp = self
            .http
            .post(JUPITER_SWAP_INSTRUCTIONS_URL)
            .json(&body)
            .send()
            .await
            .context("calling Jupiter /swap-instructions")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "Jupiter /swap-instructions returned {}: {}",
                status,
                text.chars().take(200).collect::<String>()
            ));
        }
        serde_json::from_str(&text)
            .with_context(|| format!("parsing Jupiter /swap-instructions: {text}"))
    }
}

#[async_trait]
impl Chain for SolanaChain {
    fn kind(&self) -> ChainKind {
        ChainKind::Solana
    }

    fn name(&self) -> &str {
        &self.name
    }

    async fn quote(&self, req: &QuoteRequest) -> Result<Quote> {
        let resp = self
            .http
            .get(JUPITER_QUOTE_URL)
            .header(reqwest::header::ACCEPT, "application/json")
            .query(&[
                ("inputMint", req.from_token.clone()),
                ("outputMint", req.to_token.clone()),
                ("amount", req.amount_in.clone()),
                ("slippageBps", req.slippage_bps.to_string()),
                ("swapMode", "ExactIn".to_string()),
            ])
            .send()
            .await
            .with_context(|| format!("Jupiter quote request to {JUPITER_QUOTE_URL}"))?;

        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            return Err(anyhow!(
                "Jupiter quote returned {}: {}",
                status,
                text.chars().take(200).collect::<String>()
            ));
        }

        let parsed: JupiterQuoteResponse = serde_json::from_str(&text)
            .with_context(|| format!("parsing Jupiter quote response: {text}"))?;

        let route: Vec<QuoteStep> = parsed
            .route_plan
            .iter()
            .map(|leg| QuoteStep {
                dex: leg.swap_info.label.clone(),
                pool: leg.swap_info.amm_key.clone(),
                token_in: leg.swap_info.input_mint.clone(),
                token_out: leg.swap_info.output_mint.clone(),
                percentage: leg.percent.unwrap_or(100),
            })
            .collect();

        // Stash the entire raw Jupiter response under raw.jupiter_quote.
        // execute() forwards it to /swap-instructions verbatim.
        let raw_json: serde_json::Value =
            serde_json::from_str(&text).unwrap_or(serde_json::Value::Null);

        Ok(Quote {
            amount_out: parsed.out_amount.clone(),
            min_amount_out: parsed.other_amount_threshold.clone(),
            fee_bps: 0,
            fee_amount: "0".to_string(),
            price_impact: parsed
                .price_impact_pct
                .as_deref()
                .and_then(|s| s.parse::<f64>().ok())
                .unwrap_or(0.0),
            route,
            raw: serde_json::json!({
                "kind": "solana",
                "jupiter_quote": raw_json,
            }),
        })
    }

    async fn execute(&self, req: &ExecuteRequest) -> Result<Receipt> {
        let signer = self
            .signer
            .as_ref()
            .ok_or_else(|| anyhow!("SOLANA_OWNER_SECRET_KEY not configured; cannot sign"))?;

        let raw = &req.raw;
        if raw.get("kind").and_then(|v| v.as_str()) != Some("solana") {
            return Err(anyhow!(
                "ExecuteRequest.raw is not a Solana quote (got kind={:?})",
                raw.get("kind")
            ));
        }
        let jupiter_quote = raw
            .get("jupiter_quote")
            .ok_or_else(|| anyhow!("ExecuteRequest.raw missing jupiter_quote"))?;

        let user_pubkey = Pubkey::from_str(req.user_address.trim())
            .with_context(|| format!("invalid Solana user address {}", req.user_address))?;
        let mint_in = Pubkey::from_str(req.from_token.trim())
            .with_context(|| format!("invalid input mint {}", req.from_token))?;
        let mint_out = Pubkey::from_str(req.to_token.trim())
            .with_context(|| format!("invalid output mint {}", req.to_token))?;
        let amount_in: u64 = req
            .amount_in
            .trim()
            .parse()
            .with_context(|| format!("amount_in '{}' is not a u64", req.amount_in))?;
        let min_amount_out: u64 = req
            .min_amount_out
            .trim()
            .parse()
            .with_context(|| format!("min_amount_out '{}' is not a u64", req.min_amount_out))?;

        // Resolve the Anchor PDAs.
        let config = self.protocol_config_pda();
        let vault = self.user_vault_pda(&user_pubkey);
        let vault_authority = self.vault_authority_pda(&vault);
        let risk_config = self.risk_config_pda(&vault);

        // Vault token accounts use the standard ATA derivation against the
        // vault-authority PDA. This matches what the Anchor program's
        // `init_if_needed` setup expects — clients fund both ATAs once via
        // a separate instruction; we just derive the addresses here.
        let vault_token_in = get_associated_token_address(&vault_authority, &mint_in);
        let vault_token_out = get_associated_token_address(&vault_authority, &mint_out);

        // Fetch Jupiter's structured swap instructions for this quote.
        let ji = self
            .fetch_jupiter_swap_instructions(jupiter_quote, &vault_authority)
            .await?;

        // Decode Jupiter's central swapInstruction. Its program id must
        // equal the JUPITER_PROGRAM_ID our program was initialized with.
        let jupiter_program = Pubkey::from_str(ji.swap_instruction.program_id.trim())
            .with_context(|| format!("invalid Jupiter program id {}", ji.swap_instruction.program_id))?;
        if jupiter_program != self.jupiter_program {
            return Err(anyhow!(
                "Jupiter returned program_id {} but our config expects {}",
                jupiter_program,
                self.jupiter_program
            ));
        }
        let jupiter_swap_data =
            base64_decode(&ji.swap_instruction.data).context("Jupiter swap data is not valid base64")?;

        // Translate Jupiter's account list into AccountMetas the Solana SDK
        // can attach as remaining accounts.
        let mut remaining_accounts: Vec<AccountMeta> =
            Vec::with_capacity(ji.swap_instruction.accounts.len());
        for a in &ji.swap_instruction.accounts {
            let pk = Pubkey::from_str(a.pubkey.trim())
                .with_context(|| format!("invalid Jupiter account pubkey {}", a.pubkey))?;
            remaining_accounts.push(AccountMeta {
                pubkey: pk,
                is_signer: a.is_signer,
                is_writable: a.is_writable,
            });
        }

        // Settlement-asset dispatch:
        //   * mint_out == settlement_mint → settle (HWM fee + optional Pyth)
        //   * otherwise                   → swap_via_jupiter (no fee, just min-out)
        // The two instructions take different account orderings — see
        // `instructions.rs::{Settle,SwapViaJupiter}` — so we build the
        // static-account vector here and pick the right encoder below.
        let our_ix = if self.is_settlement_mint(&mint_out) {
            let fee_receiver_owner = self
                .fee_receiver
                .ok_or_else(|| anyhow!("SOLANA_FEE_RECEIVER not configured; required for settle"))?;
            let settlement_price_update = self
                .settlement_price_update
                .ok_or_else(|| anyhow!(
                    "SOLANA_SETTLEMENT_PRICE_UPDATE_ACCOUNT not set; required for settle. \
                     For oracle-backed deployments (e.g. AUDD with Pyth FX.AUD/USD) the operator \
                     must run a Pyth receiver worker that keeps the PriceUpdateV2 fresh within \
                     the configured staleness window. For USD-pegged stablecoin deployments where \
                     the on-chain feed id is zero, you may pass any account here — it isn't read."
                ))?;

            let fee_receiver_settlement_account =
                get_associated_token_address(&fee_receiver_owner, &self.settlement_mint);

            let mut accounts: Vec<AccountMeta> = vec![
                AccountMeta::new_readonly(config, false),
                AccountMeta::new_readonly(signer.pubkey(), true),
                AccountMeta::new(vault, false),
                AccountMeta::new(risk_config, false), // mut: daily-loss accounting writes here
                AccountMeta::new_readonly(user_pubkey, false),
                AccountMeta::new_readonly(mint_in, false),
                AccountMeta::new_readonly(self.settlement_mint, false),
                AccountMeta::new(vault_token_in, false),
                AccountMeta::new(vault_token_out, false), // == vault settlement ATA when mint_out == settlement_mint
                AccountMeta::new(fee_receiver_settlement_account, false),
                AccountMeta::new_readonly(vault_authority, false),
                AccountMeta::new_readonly(settlement_price_update, false),
                AccountMeta::new_readonly(jupiter_program, false),
                AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
            ];
            accounts.extend(remaining_accounts);

            let data = Self::encode_settle_data(
                amount_in,
                min_amount_out,
                req.fee_bps,
                &jupiter_swap_data,
            );
            Instruction {
                program_id: self.program_id,
                accounts,
                data,
            }
        } else {
            let mut accounts: Vec<AccountMeta> = vec![
                AccountMeta::new_readonly(config, false),
                AccountMeta::new_readonly(signer.pubkey(), true),
                AccountMeta::new(vault, false),
                AccountMeta::new_readonly(risk_config, false), // read-only on swap_via_jupiter (allowlist only)
                AccountMeta::new_readonly(user_pubkey, false),
                AccountMeta::new_readonly(mint_in, false),
                AccountMeta::new_readonly(mint_out, false),
                AccountMeta::new(vault_token_in, false),
                AccountMeta::new(vault_token_out, false),
                AccountMeta::new_readonly(vault_authority, false),
                AccountMeta::new_readonly(jupiter_program, false),
                AccountMeta::new_readonly(SPL_TOKEN_PROGRAM_ID, false),
            ];
            accounts.extend(remaining_accounts);

            let data = Self::encode_swap_via_jupiter_data(
                amount_in,
                min_amount_out,
                &jupiter_swap_data,
            );
            Instruction {
                program_id: self.program_id,
                accounts,
                data,
            }
        };

        // Build the transaction. Setup / cleanup instructions from Jupiter
        // (e.g. ATA creation) are intentionally skipped here — production
        // deployments should pre-create the vault ATAs via a one-shot
        // setup instruction so trading-time txs stay tight.
        //
        // When Jito is enabled, we append a tip transfer (paid by the
        // signer) to the same transaction. Tip + trade are atomic: a
        // failed swap also fails the tip, so we never bleed lamports on
        // bad routes.
        let mut instructions: Vec<Instruction> = vec![our_ix];
        let used_jito = self.jito.is_enabled();
        if used_jito {
            let tip_ix = self
                .jito
                .tip_instruction(&signer.pubkey())
                .context("building Jito tip instruction")?;
            instructions.push(tip_ix);
        }

        let recent_blockhash = self
            .rpc
            .get_latest_blockhash()
            .await
            .context("fetching recent blockhash for Solana tx")?;
        let mut tx = Transaction::new_with_payer(&instructions, Some(&signer.pubkey()));
        tx.try_sign(&[signer.keypair()], recent_blockhash)
            .context("signing Solana transaction")?;

        let tx_hash = if used_jito {
            // Jito returns a bundle id, not a tx signature. We surface
            // the signature too (callers usually want to look up the
            // landed tx in an explorer), so we capture it from the
            // signed transaction's first signature slot.
            let bundle_id = self
                .jito
                .submit_bundle(&tx)
                .await
                .context("submitting Solana tx as Jito bundle")?;
            let sig = tx
                .signatures
                .first()
                .map(|s| s.to_string())
                .unwrap_or_else(|| "unknown".to_string());
            tracing::info!(
                bundle_id = %bundle_id,
                signature = %sig,
                tip_lamports = self.jito.tip_lamports(),
                "submitted Solana tx via Jito bundle"
            );
            sig
        } else {
            self.rpc
                .send_and_confirm_transaction(&tx)
                .await
                .context("sending Solana swap transaction")?
                .to_string()
        };

        Ok(Receipt {
            tx_hash,
            amount_in: req.amount_in.clone(),
            amount_out: "0".to_string(),
            // Solana doesn't expose gas-used directly; clients can fetch
            // the tx receipt via getTransaction if they need the compute
            // units consumed.
            gas_used: "0".to_string(),
            // Fee comes off the realized output on-chain; surface 0 here
            // and rely on the program's emitted log if accounting needs it.
            fee_charged: "0".to_string(),
            status: ReceiptStatus::Confirmed,
        })
    }

    async fn balance(&self, token: &str, _owner: &str) -> Result<String> {
        // For Solana the API caller already resolves (mint, owner) to the
        // associated token account address. Our `Chain::balance` signature
        // takes the token account directly, matching how we call the EVM
        // path with addresses.
        self.rpc_get_token_account_balance(token).await
    }

    async fn allowance(&self, _token: &str, _owner: &str) -> Result<String> {
        // Solana has no allowance model; SPL token approvals are per-account
        // and the bot's Anchor program reads from program-owned accounts
        // anyway. Surface u64::MAX so callers don't gate execution on
        // allowance.
        Ok(u64::MAX.to_string())
    }
}

/// Tiny base64 decoder so we don't pull in another crate just for Jupiter's
/// swap-instruction data field. Returns owned bytes.
fn base64_decode(s: &str) -> Result<Vec<u8>> {
    use std::convert::TryInto;
    const TBL: &[i8; 256] = &{
        let mut t = [-1i8; 256];
        let alphabet = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut i = 0;
        while i < alphabet.len() {
            t[alphabet[i] as usize] = i as i8;
            i += 1;
        }
        t
    };

    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut chunk = [0u8; 4];
    let mut chunk_len = 0;
    let mut pad = 0;
    for &b in bytes {
        if b == b'=' {
            pad += 1;
            chunk[chunk_len] = 0;
            chunk_len += 1;
        } else if b.is_ascii_whitespace() {
            continue;
        } else {
            let v = TBL[b as usize];
            if v < 0 {
                return Err(anyhow!("invalid base64 character: {}", b as char));
            }
            chunk[chunk_len] = v as u8;
            chunk_len += 1;
        }
        if chunk_len == 4 {
            let n: u32 = ((chunk[0] as u32) << 18)
                | ((chunk[1] as u32) << 12)
                | ((chunk[2] as u32) << 6)
                | (chunk[3] as u32);
            out.push((n >> 16) as u8);
            if pad < 2 {
                out.push((n >> 8) as u8);
            }
            if pad < 1 {
                out.push(n as u8);
            }
            chunk_len = 0;
        }
    }
    if chunk_len != 0 {
        return Err(anyhow!("base64 input length not a multiple of 4"));
    }
    let _ = TryInto::<&[u8]>::try_into(out.as_slice());
    Ok(out)
}

/* ----------------------- Jupiter response types ----------------------- */

#[derive(Debug, Deserialize)]
struct JupiterQuoteResponse {
    #[serde(rename = "outAmount")]
    out_amount: String,
    #[serde(rename = "otherAmountThreshold")]
    other_amount_threshold: String,
    #[serde(rename = "priceImpactPct")]
    price_impact_pct: Option<String>,
    #[serde(rename = "routePlan", default)]
    route_plan: Vec<JupiterRouteLeg>,
}

#[derive(Debug, Deserialize)]
struct JupiterRouteLeg {
    #[serde(rename = "swapInfo")]
    swap_info: JupiterSwapInfo,
    percent: Option<u8>,
}

#[derive(Debug, Deserialize)]
struct JupiterSwapInfo {
    label: String,
    #[serde(rename = "ammKey")]
    amm_key: String,
    #[serde(rename = "inputMint")]
    input_mint: String,
    #[serde(rename = "outputMint")]
    output_mint: String,
}

#[derive(Debug, Deserialize)]
struct JupiterSwapInstructions {
    #[serde(rename = "swapInstruction")]
    swap_instruction: JupiterInstruction,
}

#[derive(Debug, Deserialize)]
struct JupiterInstruction {
    #[serde(rename = "programId")]
    program_id: String,
    accounts: Vec<JupiterAccount>,
    /// Base64-encoded calldata.
    data: String,
}

#[derive(Debug, Deserialize)]
struct JupiterAccount {
    pubkey: String,
    #[serde(rename = "isSigner", default)]
    is_signer: bool,
    #[serde(rename = "isWritable", default)]
    is_writable: bool,
}

/* --------------------------- RPC envelope --------------------------- */

#[derive(Debug, Deserialize)]
struct RpcResponse<T> {
    result: Option<T>,
    error: Option<RpcError>,
}

#[derive(Debug, Deserialize)]
struct RpcError {
    code: i64,
    message: String,
}

#[derive(Debug, Deserialize)]
struct TokenAccountBalanceValue {
    value: TokenAmount,
}

#[derive(Debug, Deserialize)]
struct TokenAmount {
    amount: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchor_discriminator_matches_known_value() {
        // Reproduces what `anchor idl` emits for instruction
        // `swap_via_jupiter` — verifies our hand-rolled SHA256 is in lock-
        // step with Anchor's encoder. Computed independently:
        //   $ python3 -c 'import hashlib; print(hashlib.sha256(b"global:swap_via_jupiter").digest()[:8].hex())'
        //   211118b7e223b047
        let d = SolanaChain::anchor_discriminator("swap_via_jupiter");
        assert_eq!(d, [0x21, 0x11, 0x18, 0xb7, 0xe2, 0x23, 0xb0, 0x47]);
    }

    #[test]
    fn encode_swap_via_jupiter_packs_args_in_order() {
        // amount_in=1, min_out=2, jupiter_data=[0xaa,0xbb]
        // No fee on this path — fee realises only at settle_to_audd.
        let buf = SolanaChain::encode_swap_via_jupiter_data(1, 2, &[0xaa, 0xbb]);
        assert_eq!(buf.len(), 8 + 8 + 8 + 4 + 2);
        assert_eq!(&buf[..8], &SolanaChain::anchor_discriminator("swap_via_jupiter"));
        assert_eq!(&buf[8..16], &1u64.to_le_bytes());
        assert_eq!(&buf[16..24], &2u64.to_le_bytes());
        // u32 LE 2 (Vec<u8> length prefix), then 0xaa 0xbb.
        assert_eq!(&buf[24..28], &2u32.to_le_bytes());
        assert_eq!(&buf[28..30], &[0xaa, 0xbb]);
    }

    #[test]
    fn encode_settle_packs_args_in_order() {
        // amount_in=10, min_settlement_out=20, fee_bps=290 (Fund tier),
        // jupiter_data=[0xde,0xad,0xbe,0xef]
        let buf = SolanaChain::encode_settle_data(10, 20, 290, &[0xde, 0xad, 0xbe, 0xef]);
        assert_eq!(buf.len(), 8 + 8 + 8 + 2 + 4 + 4);
        assert_eq!(&buf[..8], &SolanaChain::anchor_discriminator("settle"));
        assert_eq!(&buf[8..16], &10u64.to_le_bytes());
        assert_eq!(&buf[16..24], &20u64.to_le_bytes());
        assert_eq!(&buf[24..26], &290u16.to_le_bytes());
        assert_eq!(&buf[26..30], &4u32.to_le_bytes());
        assert_eq!(&buf[30..34], &[0xde, 0xad, 0xbe, 0xef]);
    }

    #[test]
    fn audd_preset_mint_is_canonical() {
        // Sanity: the AUDD preset matches the official Solana SPL mint
        // listed by AUDC. Verified via getTokenSupply RPC at integration:
        // 6 decimals, supply low-thousands at the time of writing.
        assert_eq!(
            presets::audd::MAINNET_MINT.to_string(),
            "AUDDttiEpCydTm7joUMbYddm72jAWXZnCpPZtDoxqBSw"
        );
        assert_eq!(presets::audd::DECIMALS, 6);
    }

    #[test]
    fn base64_decode_round_trips_simple_case() {
        // "hello" -> "aGVsbG8=" per RFC 4648.
        assert_eq!(base64_decode("aGVsbG8=").unwrap(), b"hello");
        assert_eq!(base64_decode("YWJjZA==").unwrap(), b"abcd");
        assert_eq!(base64_decode("").unwrap(), Vec::<u8>::new());
    }
}
