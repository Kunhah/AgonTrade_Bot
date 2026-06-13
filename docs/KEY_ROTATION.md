# Master encryption key rotation

Customer exchange API credentials are stored AES-256-GCM encrypted in the
credential vault (`src/security/crypto.rs`). This describes how to **rotate the
master key with zero downtime** so a suspected-compromised key can be retired
without losing access to existing ciphertext.

## How it works

Each encrypted record is a JSON envelope that now carries a **key id (`kid`)**
identifying which master key encrypted it. Decryption resolves the secret for a
record's `kid` from a **keyring** (a map of all known keys); new writes use the
current **primary** key and stamp its `kid`.

- Records written before keyring support (or on a single-key deployment) have
  **no `kid`** and decrypt with the legacy `MASTER_ENCRYPTION_KEY` — fully
  backward compatible.

## Environment variables

| Var | Meaning |
|-----|---------|
| `MASTER_ENCRYPTION_KEY` | Legacy single key. Still used to decrypt any **no-`kid`** records. Keep it set to the pre-keyring key. |
| `MASTER_ENCRYPTION_KEYS` | JSON object of **all known keys**: `{"v1":"<secret1>","v2":"<secret2>"}`. When unset, the system runs in legacy single-key mode (no `kid` stamped). |
| `MASTER_ENCRYPTION_KEY_ID` | Which `kid` is **primary** (used for new writes). Required when `MASTER_ENCRYPTION_KEYS` has more than one entry. |

Secrets must be high-entropy random strings (HKDF-SHA256 derives the per-record
AES key from them). Treat every value as a secret; never log them.

## Rotation runbook (zero downtime)

1. **Generate** a new key secret (e.g. `openssl rand -base64 48`), choose a new
   id like `v2`.
2. **Add it to the keyring, keep the old one:** set
   `MASTER_ENCRYPTION_KEYS={"v1":"<old>","v2":"<new>"}` and
   `MASTER_ENCRYPTION_KEY_ID=v2`. (If this is the first time enabling the
   keyring, set `v1` to the current `MASTER_ENCRYPTION_KEY` value and leave
   `MASTER_ENCRYPTION_KEY` set so any pre-existing no-`kid` records still
   decrypt.) Deploy.
   - New credentials are now encrypted under `v2`. Old `v1`/no-`kid` records keep
     decrypting. Nothing breaks.
3. **(Optional) Re-encrypt at rest** to fully retire the old key: credentials
   are re-encrypted under the primary whenever they're next written (vault key
   rotation, bot credential update). To force-migrate everything, call
   `crypto::reencrypt_to_primary(blob, fallback_master_key)` for each stored
   blob — it returns `Some(new_blob)` for records not already under the primary,
   `None` otherwise — and persist the result.
4. **Retire** the old key only once nothing references it (no records with
   `kid:"v1"` and no no-`kid` records remain): drop `v1` from
   `MASTER_ENCRYPTION_KEYS`. **Do not remove a key while any ciphertext still
   references it** — decryption of those records would fail with
   `unknown key id`.

## Per-tenant data keys (software KMS)

On top of KEK rotation, customer secrets are now encrypted with **per-tenant Data
Encryption Keys (DEKs)** — a self-hosted software KMS, no external service. Each
user/org gets a random DEK, stored **wrapped** under the master keyring (the KEK)
in `tenant_data_keys`; exchange API keys and bot inline keys are encrypted under
the tenant DEK (`src/security/tenant_keys.rs`). This isolates blast radius: a
leaked tenant DEK exposes only that tenant.

Two key hierarchies, each rotatable:
- **KEK rotation** (above): re-wrap the small DEKs via `reencrypt_to_primary` on
  each `tenant_data_keys.dek_wrapped` — no customer secret is touched. Do this
  after a keyring change; until then the old KEK must stay in the ring (it still
  decrypts wrapped DEKs).
- **DEK rotation** (per tenant, future): mint a new DEK version and re-encrypt
  that tenant's secrets. The `tenant_data_keys.version` column is reserved for it.

Back-compat: secrets written before this feature carry no `dek_version` and
decrypt via the legacy master-key/keyring path; the next write (rotate a vault
credential, update a bot's keys) migrates them to the DEK.

## Notes & limitations

- Per-tenant DEKs are in place for vault credentials + bot inline keys.
  **Webhook signing secrets** still use the master-key/keyring path (lower value;
  HMAC signing, not fund-moving) — a follow-up.
- An external KMS (AWS KMS/Vault) is intentionally NOT required — everything runs
  on the existing host. A `KekProvider` seam can slot one in later if desired.
- Argon2id-on-hot-path and reveal-secret-to-client (older readiness items) are
  already resolved: new records use HKDF-SHA256; `/api/credentials/{id}/reveal`
  returns metadata only (secrets are write-only).
