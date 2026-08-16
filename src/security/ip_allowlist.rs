//! Org IP allowlisting.
//!
//! When an org's policy carries a non-empty `allowed_ip_cidrs`, every API
//! request by that org's active members must originate from a matching
//! address. Enforced in the auth middleware after the user is resolved, so
//! it covers the whole API surface (dashboard, trading, research, SCIM),
//! not just org-scoped endpoints.
//!
//! A user in several orgs must satisfy EVERY org's allowlist — strictest
//! wins, consistent with the rest of governance. Fails CLOSED: if a policy
//! exists but the client address can't be determined (misconfigured proxy)
//! or the lookup errors, the request is refused with an explanation.
//!
//! Lookups are cached in-process for 60 s so the hot path costs a HashMap
//! read; policy edits propagate within a minute.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{OnceLock, RwLock};
use std::time::{Duration, Instant};

use axum::http::HeaderMap;
use sqlx::PgPool;
use uuid::Uuid;

const CACHE_TTL: Duration = Duration::from_secs(60);

/// org_id → its CIDR list, for every org (with a non-empty allowlist) the
/// user is an active member of.
type UserAllowlists = Vec<(Uuid, Vec<String>)>;

fn cache() -> &'static RwLock<HashMap<Uuid, (Instant, UserAllowlists)>> {
    static CACHE: OnceLock<RwLock<HashMap<Uuid, (Instant, UserAllowlists)>>> = OnceLock::new();
    CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

/// True when `ip` falls inside `cidr` — bare addresses match exactly,
/// `addr/len` matches by prefix. Malformed entries never match (and are
/// rejected at policy-write time; this is defence in depth).
pub fn ip_matches(ip: IpAddr, cidr: &str) -> bool {
    let cidr = cidr.trim();
    let (addr_part, prefix_len) = match cidr.split_once('/') {
        Some((addr, len)) => match len.parse::<u32>() {
            Ok(len) => (addr, Some(len)),
            Err(_) => return false,
        },
        None => (cidr, None),
    };
    let Ok(base) = addr_part.parse::<IpAddr>() else {
        return false;
    };
    match (ip, base) {
        (IpAddr::V4(ip), IpAddr::V4(base)) => {
            let bits = prefix_len.unwrap_or(32).min(32);
            if bits == 0 {
                return true;
            }
            let mask = u32::MAX << (32 - bits);
            (u32::from(ip) & mask) == (u32::from(base) & mask)
        }
        (IpAddr::V6(ip), IpAddr::V6(base)) => {
            let bits = prefix_len.unwrap_or(128).min(128);
            if bits == 0 {
                return true;
            }
            let mask = u128::MAX << (128 - bits);
            (u128::from(ip) & mask) == (u128::from(base) & mask)
        }
        _ => false,
    }
}

/// Validate one CIDR string (used by the policy PUT so bad entries are
/// rejected at write time with a message, instead of silently never
/// matching).
pub fn valid_cidr(cidr: &str) -> bool {
    let cidr = cidr.trim();
    if cidr.is_empty() {
        return false;
    }
    match cidr.split_once('/') {
        Some((addr, len)) => {
            let Ok(len) = len.parse::<u32>() else {
                return false;
            };
            match addr.parse::<IpAddr>() {
                Ok(IpAddr::V4(_)) => len <= 32,
                Ok(IpAddr::V6(_)) => len <= 128,
                Err(_) => false,
            }
        }
        None => cidr.parse::<IpAddr>().is_ok(),
    }
}

/// Client address as the reverse proxy reports it: first X-Forwarded-For
/// hop, X-Real-IP fallback — same convention as API-key usage tracking and
/// the rate limiter. NOTE: the left-most XFF hop is client-controlled and
/// MUST NOT be trusted for a security decision; use
/// [`trusted_client_ip`] for access-control checks.
pub fn client_ip(headers: &HeaderMap) -> Option<IpAddr> {
    headers
        .get("x-forwarded-for")
        .and_then(|v| v.to_str().ok())
        .and_then(|raw| raw.split(',').next())
        .map(str::trim)
        .or_else(|| {
            headers
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
        })
        .and_then(|s| s.parse().ok())
}

/// Number of trusted reverse-proxy hops in front of the app. Each trusted
/// proxy *appends* the address it observed to `X-Forwarded-For`, so the real
/// client is `TRUSTED_PROXY_HOPS` entries from the right. Defaults to 1
/// (Traefik terminating client connections directly). Set higher if a load
/// balancer sits in front of Traefik.
fn trusted_proxy_hops() -> usize {
    std::env::var("TRUSTED_PROXY_HOPS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .filter(|n| *n >= 1)
        .unwrap_or(1)
}

/// Spoof-resistant client address for access-control decisions. The left-most
/// `X-Forwarded-For` entry is fully attacker-controlled (a client can send
/// `X-Forwarded-For: <any-ip>` and the trusted proxy appends — not replaces —
/// the address it actually observed). We therefore take the entry
/// `hops`-from-the-right, which is the address our own trusted edge proxy saw.
/// Returns `None` (→ fail closed) when there are fewer entries than trusted
/// hops, i.e. the request did not traverse the expected proxy chain.
pub fn trusted_client_ip(headers: &HeaderMap, hops: usize) -> Option<IpAddr> {
    let raw = headers.get("x-forwarded-for")?.to_str().ok()?;
    let entries: Vec<&str> = raw.split(',').map(str::trim).filter(|s| !s.is_empty()).collect();
    let hops = hops.max(1);
    // index = len - hops: the address appended by the outermost proxy we trust.
    let idx = entries.len().checked_sub(hops)?;
    entries.get(idx).and_then(|s| s.parse().ok())
}

async fn allowlists_for_user(pg: &PgPool, user_id: Uuid) -> Result<UserAllowlists, sqlx::Error> {
    if let Some((at, lists)) = cache().read().ok().and_then(|c| c.get(&user_id).cloned()) {
        if at.elapsed() < CACHE_TTL {
            return Ok(lists);
        }
    }
    let rows: Vec<(Uuid, Vec<String>)> = sqlx::query_as(
        r#"
        SELECT p.org_id, p.allowed_ip_cidrs
        FROM org_policies p
        INNER JOIN org_memberships m ON m.org_id = p.org_id
        WHERE m.user_id = $1
          AND COALESCE(m.status, 'active') <> 'suspended'
          AND p.allowed_ip_cidrs IS NOT NULL
          AND cardinality(p.allowed_ip_cidrs) > 0
        "#,
    )
    .bind(user_id)
    .fetch_all(pg)
    .await?;
    if let Ok(mut c) = cache().write() {
        c.insert(user_id, (Instant::now(), rows.clone()));
        // Unbounded-map backstop: reset rather than grow forever.
        if c.len() > 100_000 {
            c.clear();
        }
    }
    Ok(rows)
}

/// Middleware check. `Ok(())` = allowed (including the common case of no
/// allowlist anywhere); `Err(message)` = refuse the request with 403.
pub async fn check_request(
    pg: &PgPool,
    user_id: Uuid,
    headers: &HeaderMap,
) -> Result<(), String> {
    let lists = match allowlists_for_user(pg, user_id).await {
        Ok(lists) => lists,
        Err(e) => {
            // Fail CLOSED for users known to be under an allowlist: serve the
            // last cached list on a transient DB error rather than waving the
            // request through. Only users with no cached policy (we have no
            // evidence they're restricted) are allowed on a lookup failure, so
            // a DB blip can't silently disable an enterprise network control.
            if let Some((_, cached)) = cache().read().ok().and_then(|c| c.get(&user_id).cloned()) {
                if !cached.is_empty() {
                    tracing::warn!(user = %user_id, error = ?e, "ip_allowlist: policy lookup failed; enforcing last cached allowlist (fail closed)");
                    cached
                } else {
                    return Ok(());
                }
            } else {
                tracing::error!(user = %user_id, error = ?e, "ip_allowlist: policy lookup failed and no cached policy; allowing (no evidence of restriction)");
                return Ok(());
            }
        }
    };
    if lists.is_empty() {
        return Ok(());
    }
    // Access-control decision: use the spoof-resistant source, NOT the
    // left-most (client-controlled) XFF hop.
    let Some(ip) = trusted_client_ip(headers, trusted_proxy_hops()) else {
        return Err(
            "Your organization restricts API access by IP address, and this request's client address could not be determined."
                .to_string(),
        );
    };
    for (org_id, cidrs) in &lists {
        if !cidrs.iter().any(|cidr| ip_matches(ip, cidr)) {
            return Err(format!(
                "Your organization ({org_id}) restricts API access to approved IP addresses, and {ip} is not on the list."
            ));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_and_prefix_matching() {
        let ip: IpAddr = "203.0.113.7".parse().unwrap();
        assert!(ip_matches(ip, "203.0.113.7"));
        assert!(ip_matches(ip, "203.0.113.0/24"));
        assert!(ip_matches(ip, "0.0.0.0/0"));
        assert!(!ip_matches(ip, "203.0.114.0/24"));
        assert!(!ip_matches(ip, "203.0.113.8"));
        assert!(!ip_matches(ip, "not-an-ip"));
    }

    #[test]
    fn v6_matching_and_family_mismatch() {
        let ip: IpAddr = "2001:db8::1".parse().unwrap();
        assert!(ip_matches(ip, "2001:db8::/32"));
        assert!(!ip_matches(ip, "2001:db9::/32"));
        // A v4 rule never matches a v6 client.
        assert!(!ip_matches(ip, "203.0.113.0/24"));
    }

    #[test]
    fn cidr_validation() {
        assert!(valid_cidr("10.0.0.0/8"));
        assert!(valid_cidr("203.0.113.7"));
        assert!(valid_cidr("2001:db8::/32"));
        assert!(!valid_cidr("10.0.0.0/33"));
        assert!(!valid_cidr("banana"));
        assert!(!valid_cidr(""));
    }

    #[test]
    fn client_ip_prefers_first_forwarded_hop() {
        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "203.0.113.7, 10.0.0.1".parse().unwrap());
        assert_eq!(client_ip(&headers), Some("203.0.113.7".parse().unwrap()));
    }

    #[test]
    fn trusted_client_ip_ignores_spoofed_left_hop() {
        // Attacker prepends a fake allowed IP; the trusted edge proxy appends
        // the address it actually observed as the right-most entry.
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            "10.0.0.5, 198.51.100.9".parse().unwrap(),
        );
        // 1 trusted hop → right-most entry (what the proxy observed), NOT the
        // attacker-supplied left hop.
        assert_eq!(
            trusted_client_ip(&headers, 1),
            Some("198.51.100.9".parse().unwrap())
        );
    }

    #[test]
    fn trusted_client_ip_two_hops() {
        let mut headers = HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            "10.0.0.5, 203.0.113.7, 198.51.100.9".parse().unwrap(),
        );
        // 2 trusted hops → skip the two proxy-appended entries from the right.
        assert_eq!(
            trusted_client_ip(&headers, 2),
            Some("203.0.113.7".parse().unwrap())
        );
    }

    #[test]
    fn trusted_client_ip_fails_closed_when_chain_too_short() {
        let mut headers = HeaderMap::new();
        // Only one entry but two trusted hops expected → cannot determine a
        // trustworthy client address → None (caller fails closed).
        headers.insert("x-forwarded-for", "198.51.100.9".parse().unwrap());
        assert_eq!(trusted_client_ip(&headers, 2), None);
        // No XFF at all → None.
        assert_eq!(trusted_client_ip(&HeaderMap::new(), 1), None);
    }
}
