// THIS CODE IS ONLY FOR EXAMPLE AND CONTEXT, CHANGES ON IT ARE NOT NECESSARY

// programs/swap_with_fee/src/lib.rs
use anchor_lang::prelude::*;
use anchor_spl::token::{ self, Token, TokenAccount, Transfer };
use pyth_sdk_solana::state::Price as PythPrice; // pyth crate
use std::convert::TryInto;

declare_id!("Swap111111111111111111111111111111111111111");

#[program]
pub mod swap_with_fee {
    use super::*;

    /// Multi-step swap: user gives `amount_in` of token_in_mint, program routes through steps,
    /// computes USD value before/after (via Pyth), charges a 19.7% performance fee if profit > 0 on the final output token,
    /// sends net output to user's destination token account.
    pub fn route_swap_and_charge(
        ctx: Context<RouteSwap>,
        amount_in: u64,
        min_amount_out: u64,
        steps: Vec<SwapStepInput>, // each step describes token mints and which DEX to use
    ) -> Result<()> {
        let fee_bps: u64 = 1970; // 19.7% = 1970 / 10000
        let bps_div: u64 = 10_000;

        // 1) Transfer user's `amount_in` from user_token_in -> program vault_in
        token::transfer(
            ctx.accounts
                .transfer_ctx_to_vault()
                .with_signer(&[]),
            amount_in,
        )?;

        // 2) Read USD value of the input using oracle_in (Pyth)
        let price_in = read_pyth_price(&ctx.accounts.oracle_in)?;
        // price scaling: Pyth price is (price * 10^expo). We'll use i128 logic in read_pyth_price.
        let value_in_usd = to_usd_scaled(amount_in, price_in)?;

        // 3) Execute swap route. The SwapLib will perform CPIs to underlying DEXes and deposit final output
        //    into vault_out (a program-owned token account for the final token).
        let amount_out = swap_lib::execute_route(
            &ctx.accounts,
            &steps,
            amount_in,
            min_amount_out,
        )?;

        // 4) Read USD value of the output using oracle_out (Pyth)
        let price_out = read_pyth_price(&ctx.accounts.oracle_out)?;
        let value_out_usd = to_usd_scaled(amount_out, price_out)?;

        // 5) Compute profit (value_out_usd - value_in_usd)
        if value_out_usd > value_in_usd {
            let profit_usd = value_out_usd - value_in_usd;

            // 6) fee in USD = profit_usd * fee_bps / bps_div
            let fee_usd = profit_usd
                .checked_mul(fee_bps as i128)
                .ok_or(ErrorCode::MathOverflow)?
                .checked_div(bps_div as i128)
                .ok_or(ErrorCode::MathOverflow)?;

            // 7) Convert fee_usd into token_out units: fee_tokens = fee_usd / price_out
            let fee_tokens = usd_to_token_amount(fee_usd, price_out)?;

            // avoid underflow
            require!(fee_tokens < amount_out, ErrorCode::FeeTooBig);

            // 8) Transfer fee_tokens from vault_out -> fee_vault (program's fee account)
            // vault_out is owned by PDA; program will sign via invoke_signed
            token::transfer(
                ctx.accounts
                    .transfer_ctx_from_vault_to_fee()
                    .with_signer(&[&ctx.accounts.pda_signer_seeds()]),
                fee_tokens,
            )?;

            // 9) transfer net to user's output account
            let net = amount_out
                .checked_sub(fee_tokens)
                .ok_or(ErrorCode::MathOverflow)?;

            token::transfer(
                ctx.accounts
                    .transfer_ctx_from_vault_to_user()
                    .with_signer(&[&ctx.accounts.pda_signer_seeds()]),
                net,
            )?;
        } else {
            // no profit -> send all amount_out to user
            token::transfer(
                ctx.accounts
                    .transfer_ctx_from_vault_to_user()
                    .with_signer(&[&ctx.accounts.pda_signer_seeds()]),
                amount_out,
            )?;
        }

        Ok(())
    }
}

/// Structure for describing each swap step on the client side (passed in instruction).
#[derive(AnchorSerialize, AnchorDeserialize, Clone)]
pub struct SwapStepInput {
    pub dex: DexTag,
    pub token_in_mint: Pubkey,
    pub token_out_mint: Pubkey,
    pub extra: Vec<u8>, // encoded extra account info if necessary (e.g. pool address)
}

/// Enum to choose DEX in route. Add more as needed.
#[derive(AnchorSerialize, AnchorDeserialize, Clone, PartialEq, Eq)]
pub enum DexTag {
    Raydium,
    OrcaWhirlpool,
    // JupiterAggregator, // aggregator would reduce needing to implement per-dex CPIs
}

/// Accounts for the route_swap_and_charge instruction
#[derive(Accounts)]
pub struct RouteSwap<'info> {
    /// user who signed and provided tokens
    #[account(mut)]
    pub user: Signer<'info>,

    /// user token account for input token (source)
    #[account(mut)]
    pub user_token_in: Box<Account<'info, TokenAccount>>,

    /// user token account for output token (destination)
    #[account(mut)]
    pub user_token_out: Box<Account<'info, TokenAccount>>,

    /// The program's PDA token account that will receive user's token_in
    #[account(mut)]
    pub vault_in: Box<Account<'info, TokenAccount>>,

    /// The program's PDA token account that will contain the final output tokens after swaps
    #[account(mut)]
    pub vault_out: Box<Account<'info, TokenAccount>>,

    /// Program's fee vault to collect fees (PDA owned)
    #[account(mut)]
    pub fee_vault: Box<Account<'info, TokenAccount>>,

    /// Oracle accounts (Pyth price accounts) for token_in and token_out
    /// These are read-only price feeds provided by the client instructions
    /// The program should validate they are valid Pyth accounts on the network
    pub oracle_in: AccountInfo<'info>,
    pub oracle_out: AccountInfo<'info>,

    /// Program authority (PDA) that owns vaults
    /// We derive PDA with seeds like [b"vault", vault_mint]
    #[account(seeds = [b"vault_auth"], bump)]
    /// CHECK: PDA authority for vaults
    pub vault_authority: UncheckedAccount<'info>,

    /// SPL Token program
    pub token_program: Program<'info, Token>,

    // Additional accounts required for DEX CPIs should be forwarded by the client
    // (e.g. Raydium AMM accounts, Orca whirlpool accounts). We'll accept them in `remaining_accounts`.
}

impl<'info> RouteSwap<'info> {
    /// helper to create a Transfer CpiContext for user -> vault_in
    pub fn transfer_ctx_to_vault(&self) -> CpiContext<'_, '_, '_, 'info, Transfer<'info>> {
        let cpi_accounts = Transfer {
            from: self.user_token_in.to_account_info().clone(),
            to: self.vault_in.to_account_info().clone(),
            authority: self.user.to_account_info().clone(),
        };
        CpiContext::new(self.token_program.to_account_info().clone(), cpi_accounts)
    }

    /// helper for vault_out -> fee_vault
    pub fn transfer_ctx_from_vault_to_fee(&self) -> CpiContext<'_, '_, '_, 'info, Transfer<'info>> {
        let cpi_accounts = Transfer {
            from: self.vault_out.to_account_info().clone(),
            to: self.fee_vault.to_account_info().clone(),
            authority: self.vault_authority.to_account_info().clone(),
        };
        CpiContext::new(self.token_program.to_account_info().clone(), cpi_accounts)
    }

    /// helper for vault_out -> user_out
    pub fn transfer_ctx_from_vault_to_user(&self) -> CpiContext<'_, '_, '_, 'info, Transfer<'info>> {
        let cpi_accounts = Transfer {
            from: self.vault_out.to_account_info().clone(),
            to: self.user_token_out.to_account_info().clone(),
            authority: self.vault_authority.to_account_info().clone(),
        };
        CpiContext::new(self.token_program.to_account_info().clone(), cpi_accounts)
    }

    /// seeds used to sign for PDAs: identical to how PDA was derived on init
    pub fn pda_signer_seeds(&self) -> [&[u8]; 2] {
        [b"vault_auth", &[*self.vault_authority.to_account_info().key.as_ref().first().unwrap_or(&0u8)]]
        // NOTE: you should use the exact seeds/bump you used for deriving `vault_authority`.
        // This is placeholder — ensure you match derivation seeds precisely.
    }
}

/// swap_lib: contains routes and CPI stubs to do DEX swaps
pub mod swap_lib {
    use super::*;
    use anchor_lang::prelude::AccountInfo;

    /// The execute_route function will:
    /// - read `steps` and CPI into each DEX in series
    /// - deposit intermediate outputs in PDA accounts (or pass through vaults)
    /// - return the final amount_out
    pub fn execute_route<'a, 'b, 'c, 'info>(
        accounts: &RouteSwap<'info>,
        steps: &Vec<SwapStepInput>,
        amount_in: u64,
        min_amount_out: u64,
    ) -> Result<u64> {
        // For simplicity: we will assume swaps are done in-place using the vaults and CPIs.
        // Real implementation must forward the correct account metas for each DEX CPI.
        let mut current_amount = amount_in;

        for (i, step) in steps.iter().enumerate() {
            match step.dex {
                DexTag::Raydium => {
                    // TODO: do Raydium CPI with required accounts from accounts.remaining_accounts
                    // Example: call raydium_cpi::swap(...)
                    // we will stub and assume a 1:1 return for now
                    current_amount = raydium_swap_stub(current_amount)?;
                }
                DexTag::OrcaWhirlpool => {
                    // TODO: do Orca whirlpool CPI
                    current_amount = orca_swap_stub(current_amount)?;
                }
            }
        }
        // final amount
        Ok(current_amount)
    }

    fn raydium_swap_stub(amount: u64) -> Result<u64> {
        // PLACEHOLDER: perform CPI to Raydium's swap function, return real amount_out
        // See Raydium CPI example: https://github.com/raydium-io/raydium-cpi-example
        Ok(amount) // stub: no change
    }

    fn orca_swap_stub(amount: u64) -> Result<u64> {
        // PLACEHOLDER: perform CPI to Orca's Whirlpool swap
        // See: https://github.com/orca-so/whirlpool-cpi-sample
        Ok(amount) // stub: no change
    }
}

/// Utility: read pyth price account and return scaled price (price * 10^expo) as i128
fn read_pyth_price(account: &AccountInfo) -> Result<PythPrice> {
    // Use pyth_sdk_solana to parse account data.
    // Client must pass a valid Pyth price account for the given token.
    let price_data = &account.try_borrow_data()?;
    let price = pyth_sdk_solana::state::Price::load(price_data).map_err(|_| ErrorCode::InvalidOracle)?;
    Ok(price)
}

/// Convert token amount and Pyth price to USD scaled units (we'll use i128 scaled by 1e6)
fn to_usd_scaled(amount: u64, price: PythPrice) -> Result<i128> {
    // Pyth Price structure: price.agg.price (i64), price.agg.confidence, price.expo (i32)
    // For exact arithmetic you must normalize scaling factors properly.
    // This function returns value = amount * price_in_usd (scaled)
    let price_val: i128 = price.agg.price as i128;
    let expo: i32 = price.expo;
    // Let's normalize to scale = 10^6
    // price_val * 10^(expo) gives the real price, scale appropriately
    // This is a simplified conversion; handle exponents carefully in production
    let scaled_price = price_val.checked_mul(10i128.pow((6u32).try_into().unwrap())).ok_or(ErrorCode::MathOverflow)?;
    let value = (amount as i128).checked_mul(scaled_price).ok_or(ErrorCode::MathOverflow)?;
    Ok(value) // note: this value is scaled; keep consistent conversions
}

/// Convert fee in scaled USD (i128) back to token units using Pyth price
fn usd_to_token_amount(fee_usd_scaled: i128, price: PythPrice) -> Result<u64> {
    // inverse of to_usd_scaled — pay attention to rounding.
    let price_val: i128 = price.agg.price as i128;
    let scaled_price = price_val.checked_mul(10i128.pow(6u32)).ok_or(ErrorCode::MathOverflow)?;
    // fee_tokens = fee_usd_scaled / scaled_price
    let tokens = fee_usd_scaled.checked_div(scaled_price).ok_or(ErrorCode::MathOverflow)?;
    if tokens <= 0 {
        return Ok(0u64);
    }
    Ok(tokens as u64)
}

#[error_code]
pub enum ErrorCode {
    #[msg("Invalid or stale oracle")]
    InvalidOracle,
    #[msg("Math overflow")]
    MathOverflow,
    #[msg("Calculated fee is too large")]
    FeeTooBig,
}
