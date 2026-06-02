from __future__ import annotations

from typing import Any, Optional

from epochalquant._http import HttpClient
from epochalquant.types import SamlIdpConfig


class SamlResource:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    def get(self, org_id: str) -> SamlIdpConfig:
        return self._http.request("GET", f"/api/orgs/{org_id}/sso/saml")

    def upsert(
        self,
        org_id: str,
        *,
        idp_entity_id: str,
        idp_sso_url: str,
        idp_x509_certificate: str,
        idp_slo_url: Optional[str] = None,
        name_id_format: Optional[str] = None,
        attribute_mapping: Optional[dict[str, Any]] = None,
        is_enabled: Optional[bool] = None,
    ) -> SamlIdpConfig:
        body: dict[str, Any] = {
            "idp_entity_id": idp_entity_id,
            "idp_sso_url": idp_sso_url,
            "idp_x509_certificate": idp_x509_certificate,
        }
        if idp_slo_url is not None:
            body["idp_slo_url"] = idp_slo_url
        if name_id_format is not None:
            body["name_id_format"] = name_id_format
        if attribute_mapping is not None:
            body["attribute_mapping"] = attribute_mapping
        if is_enabled is not None:
            body["is_enabled"] = is_enabled
        return self._http.request(
            "PUT", f"/api/orgs/{org_id}/sso/saml", body=body
        )

    def patch(
        self,
        org_id: str,
        **fields: Any,
    ) -> SamlIdpConfig:
        """Partial patch. Pass `idp_slo_url=None` to clear the SLO URL."""
        return self._http.request(
            "PATCH", f"/api/orgs/{org_id}/sso/saml", body=fields
        )

    def delete(self, org_id: str) -> None:
        self._http.request("DELETE", f"/api/orgs/{org_id}/sso/saml")

    def metadata_xml(self, org_id: str) -> str:
        """SP metadata XML to hand to your IdP team."""
        result = self._http.request(
            "GET",
            f"/api/orgs/{org_id}/sso/saml/metadata.xml",
            headers={"Accept": "application/samlmetadata+xml"},
        )
        return result if isinstance(result, str) else str(result)
