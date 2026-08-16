-- Per-organization SAML 2.0 Identity Provider (IdP) configuration.
--
-- This is Phase 1 of SAML SSO: data model + config endpoints + SP
-- metadata XML so customers can pre-stage their IdP integration and
-- hand the SP metadata to their security team. The actual AuthnRequest
-- and ACS handshake land in a follow-up release.
--
-- SP entity_id and ACS URL are computed at runtime from
-- `SAML_ISSUER_BASE_URL` + org_id, not stored — so a custom-domain
-- deployment swap doesn't require a DB migration.

CREATE TABLE IF NOT EXISTS org_saml_idp_configs (
    org_id UUID PRIMARY KEY REFERENCES organizations(org_id) ON DELETE CASCADE,
    is_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    -- IdP-side identifiers + endpoints
    idp_entity_id TEXT NOT NULL,
    idp_sso_url TEXT NOT NULL,
    idp_slo_url TEXT,
    -- PEM-encoded X.509 certificate for verifying SAMLResponse signatures.
    -- Stored as-is; the handshake step parses it on each verify.
    idp_x509_certificate TEXT NOT NULL,
    -- NameID format hint the IdP should send. We default to the most
    -- portable / commonly-supported value.
    name_id_format TEXT NOT NULL DEFAULT
        'urn:oasis:names:tc:SAML:1.1:nameid-format:emailAddress',
    -- Mapping from SAML assertion attributes to internal user fields.
    -- Shape: `{"email": "email", "first_name": "givenName", ...}`.
    -- Free-form JSON so adding new mappings doesn't need a migration.
    attribute_mapping JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_by UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT org_saml_idp_entity_not_blank
        CHECK (length(trim(idp_entity_id)) > 0),
    CONSTRAINT org_saml_idp_sso_url_not_blank
        CHECK (length(trim(idp_sso_url)) > 0),
    CONSTRAINT org_saml_idp_cert_not_blank
        CHECK (length(trim(idp_x509_certificate)) > 0)
);
