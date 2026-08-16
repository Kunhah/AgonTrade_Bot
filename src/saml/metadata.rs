// SP metadata XML generation.
//
// Output conforms to SAML 2.0 Metadata Spec (OASIS SSTC sstc-saml-
// metadata-2.0-os.pdf, section 2.4.2). The XML is what a customer
// hands to their IdP admin so they can register EpochalQuant as a
// Service Provider on their side.
//
// We deliberately keep the schema minimal:
//   - One EntityDescriptor / SPSSODescriptor
//   - One AssertionConsumerService binding (HTTP-POST)
//   - WantAssertionsSigned=true so the IdP cannot send unsigned data
//   - AuthnRequestsSigned=false for now (Phase 2 may flip this once
//     we mint an SP signing key)
//
// No KeyDescriptor / X509Certificate element yet: it's only required
// when the SP signs its AuthnRequest, which Phase 1 doesn't do.

use uuid::Uuid;

use crate::saml::{sp_acs_url_for, sp_entity_id_for, sp_sls_url_for};

pub fn sp_metadata_xml(org_id: Uuid, name_id_format: &str) -> String {
    let entity_id = xml_escape(&sp_entity_id_for(org_id));
    let acs_url = xml_escape(&sp_acs_url_for(org_id));
    let sls_url = xml_escape(&sp_sls_url_for(org_id));
    let name_id_format = xml_escape(name_id_format);
    // SingleLogoutService advertises where the IdP should POST the
    // LogoutResponse after honoring an SP-initiated LogoutRequest.
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<md:EntityDescriptor xmlns:md="urn:oasis:names:tc:SAML:2.0:metadata"
                     entityID="{entity_id}">
  <md:SPSSODescriptor AuthnRequestsSigned="false"
                      WantAssertionsSigned="true"
                      protocolSupportEnumeration="urn:oasis:names:tc:SAML:2.0:protocol">
    <md:NameIDFormat>{name_id_format}</md:NameIDFormat>
    <md:AssertionConsumerService
        Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"
        Location="{acs_url}"
        index="0"
        isDefault="true"/>
    <md:SingleLogoutService
        Binding="urn:oasis:names:tc:SAML:2.0:bindings:HTTP-POST"
        Location="{sls_url}"/>
  </md:SPSSODescriptor>
</md:EntityDescriptor>
"#
    )
}

fn xml_escape(s: &str) -> String {
    // The five required XML 1.0 character entity references. We don't
    // accept arbitrary text here (the inputs are computed URLs +
    // OASIS-registered NameID format URNs) — this is belt-and-braces.
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            _ => out.push(c),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixed_org() -> Uuid {
        Uuid::parse_str("11111111-2222-3333-4444-555555555555").unwrap()
    }

    #[test]
    fn metadata_xml_contains_entity_id_and_acs_url() {
        let xml = sp_metadata_xml(fixed_org(), crate::saml::DEFAULT_NAME_ID_FORMAT);
        let entity = sp_entity_id_for(fixed_org());
        let acs = sp_acs_url_for(fixed_org());
        assert!(
            xml.contains(&format!(r#"entityID="{entity}""#)),
            "missing entityID attribute"
        );
        assert!(
            xml.contains(&format!(r#"Location="{acs}""#)),
            "missing ACS Location attribute"
        );
        assert!(xml.contains("HTTP-POST"), "missing POST binding");
        assert!(
            xml.contains("WantAssertionsSigned=\"true\""),
            "should require signed assertions"
        );
    }

    #[test]
    fn metadata_xml_advertises_single_logout_service() {
        let xml = sp_metadata_xml(fixed_org(), crate::saml::DEFAULT_NAME_ID_FORMAT);
        let sls = crate::saml::sp_sls_url_for(fixed_org());
        assert!(
            xml.contains("<md:SingleLogoutService"),
            "missing SingleLogoutService element"
        );
        assert!(
            xml.contains(&format!(r#"Location="{sls}""#)),
            "missing SLS Location"
        );
    }

    #[test]
    fn metadata_xml_starts_with_xml_declaration() {
        let xml = sp_metadata_xml(fixed_org(), crate::saml::DEFAULT_NAME_ID_FORMAT);
        assert!(xml.starts_with(r#"<?xml version="1.0""#));
    }

    #[test]
    fn xml_escape_handles_five_required_entities() {
        assert_eq!(xml_escape("a & b"), "a &amp; b");
        assert_eq!(xml_escape("<a>"), "&lt;a&gt;");
        assert_eq!(xml_escape("\"x\""), "&quot;x&quot;");
        assert_eq!(xml_escape("'y'"), "&apos;y&apos;");
        // Combined
        assert_eq!(
            xml_escape("<a href=\"&q\">'1'</a>"),
            "&lt;a href=&quot;&amp;q&quot;&gt;&apos;1&apos;&lt;/a&gt;"
        );
    }

    #[test]
    fn xml_escape_preserves_unicode() {
        // Non-ASCII is fine in XML 1.0; we only escape the five
        // required entities.
        assert_eq!(xml_escape("Açãö"), "Açãö");
    }

    #[test]
    fn metadata_name_id_format_is_escaped_inline() {
        // Synthesize a malicious-looking NameID format that contains
        // XML metacharacters. The escape should neutralize them.
        let xml = sp_metadata_xml(fixed_org(), "urn:test:<inject>");
        assert!(xml.contains("&lt;inject&gt;"));
        assert!(!xml.contains("<inject>"));
    }
}
