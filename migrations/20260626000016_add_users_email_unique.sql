-- Enforce case-insensitive email uniqueness on users.
--
-- SAML JIT provisioning keys accounts by LOWER(email); without a unique
-- constraint two concurrent first-logins of the same new user could create
-- duplicate accounts. This index is the hard backstop behind the
-- `ON CONFLICT DO NOTHING` insert in jit_provision_user.
--
-- Partial (WHERE email IS NOT NULL) so legacy rows with a NULL email are
-- unaffected. NOT created CONCURRENTLY because migrations run inside a
-- transaction; on a large existing table run the CONCURRENTLY variant by
-- hand first if lock duration is a concern.
--
-- NOTE: if this migration fails with a unique-violation, the users table
-- already contains case-insensitive duplicate emails that must be merged or
-- cleaned up before email-based SSO identity can be trusted.
CREATE UNIQUE INDEX IF NOT EXISTS idx_users_email_lower
    ON users (LOWER(email))
    WHERE email IS NOT NULL;
