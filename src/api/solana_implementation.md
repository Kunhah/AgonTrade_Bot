Solana implementation map
I searched the bot codebase, and the Solana path is split across a few main files:

Core chain implementation: solana.rs

This is the main Solana engine.
It handles:
from_env() configuration
quote() via Jupiter
execute() for swap vs settlement paths
balance() for SPL token balances
Anchor-style instruction encoding and PDA derivation
Chain registration and abstraction: mod.rs

This wires Solana into the shared Chain trait and registry.
The registry builds the Solana chain when solana is enabled.
Jito MEV-protected submission: jito.rs

This is the optional production submission path for Solana bundles.
It adds a tip instruction and submits through Jito if enabled.
Solana key handling: signer.rs

This contains the Solana signer wrapper for the bot’s operator key.
HTTP API for quote/execute: solana_swaps.rs

This exposes the public Solana swap endpoints:
quote
execute
User-signed transaction builders: solana_user_actions.rs

This builds unsigned transactions for user wallet signing.
It covers actions like init vault, deposit, withdraw, risk config, and relay swap.
Read-only Solana state/dashboard endpoints: solana_state.rs

This fetches on-chain Solana state such as protocol config, vault, risk config, and presets.
Treasury/event dashboard: solana_treasury.rs

This parses Solana Anchor events and serves treasury stats.
Route wiring: mod.rs

This is where the Solana API routes are actually mounted.
Where to start
If you want the main implementation, start with:

solana.rs
solana_swaps.rs
If you want, I can next walk you through the full execution flow from quote to signed transaction in order.