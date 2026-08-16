//! Low-level HTTP client. Wraps `reqwest::Client` with bearer auth,
//! retry, and error translation; resource modules call `request<T>()`
//! with a typed shape rather than touching reqwest directly.

use std::sync::Arc;
use std::time::Duration;

use reqwest::header::{HeaderMap, HeaderName, HeaderValue, ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use reqwest::{Method, StatusCode};
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::errors::Error;
use crate::resources::{
    ApiKeysResource, AuditResource, BrandingResource, DesksResource, LimitsResource,
    ReportsResource, SamlResource, SlaResource, WebhooksResource,
};

pub const DEFAULT_BASE_URL: &str = "https://api.epochalquant.com";
pub const DEFAULT_TIMEOUT_SECONDS: u64 = 30;
pub const DEFAULT_MAX_RETRIES: u32 = 2;
const SDK_USER_AGENT: &str = concat!("epochalquant-sdk-rs/", env!("CARGO_PKG_VERSION"));

/// Low-level HTTP client used by every resource module.
#[derive(Clone)]
pub struct HttpClient {
    inner: Arc<HttpClientInner>,
}

struct HttpClientInner {
    api_key: String,
    base_url: String,
    max_retries: u32,
    http: reqwest::Client,
}

impl HttpClient {
    pub fn base_url(&self) -> &str {
        &self.inner.base_url
    }

    pub async fn request<Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
    ) -> Result<Resp, Error> {
        self.request_with::<(), Resp>(method, path, None, &[]).await
    }

    pub async fn request_with_body<Body: Serialize, Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        body: &Body,
    ) -> Result<Resp, Error> {
        self.request_with::<Body, Resp>(method, path, Some(body), &[]).await
    }

    pub async fn request_with_query<Resp: DeserializeOwned>(
        &self,
        method: Method,
        path: &str,
        query: &[(&str, String)],
    ) -> Result<Resp, Error> {
        self.request_with::<(), Resp>(method, path, None, query).await
    }

    /// Issue a request that we don't care about the body of (DELETE).
    pub async fn request_empty(&self, method: Method, path: &str) -> Result<(), Error> {
        // 204 No Content + empty bodies are surfaced as the unit-type
        // payload `()` which serde_json::from_str rejects. Route
        // through a custom branch that drops the body.
        let url = self.build_url(path)?;
        let max_attempts = self.inner.max_retries + 1;
        for attempt in 1..=max_attempts {
            let response = self
                .inner
                .http
                .request(method.clone(), url.clone())
                .headers(self.headers(false))
                .send()
                .await;
            match response {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(());
                    }
                    let retry_after = header_value(resp.headers(), "retry-after");
                    let body = resp.text().await.unwrap_or_default();
                    let err = Error::from_response(status.as_u16(), retry_after.as_deref(), body);
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, err.retry_after_hint()).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(e) => {
                    let err: Error = e.into();
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, None).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        unreachable!("retry loop always returns")
    }

    async fn request_with<Body, Resp>(
        &self,
        method: Method,
        path: &str,
        body: Option<&Body>,
        query: &[(&str, String)],
    ) -> Result<Resp, Error>
    where
        Body: Serialize,
        Resp: DeserializeOwned,
    {
        let url = self.build_url(path)?;
        let max_attempts = self.inner.max_retries + 1;
        for attempt in 1..=max_attempts {
            let mut req = self
                .inner
                .http
                .request(method.clone(), url.clone())
                .headers(self.headers(body.is_some()))
                .query(query);
            if let Some(payload) = body {
                req = req.json(payload);
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return decode_response::<Resp>(resp).await;
                    }
                    let retry_after = header_value(resp.headers(), "retry-after");
                    let body_text = resp.text().await.unwrap_or_default();
                    let err = Error::from_response(
                        status.as_u16(),
                        retry_after.as_deref(),
                        body_text,
                    );
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, err.retry_after_hint()).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(e) => {
                    let err: Error = e.into();
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, None).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        unreachable!("retry loop always returns")
    }

    /// Plain-text request — used by the SAML metadata XML endpoint
    /// and the CSV report endpoint. Goes through the same retry +
    /// error-mapping path as JSON requests.
    pub async fn request_text(
        &self,
        method: Method,
        path: &str,
        accept: Option<&str>,
        query: &[(&str, String)],
    ) -> Result<String, Error> {
        let url = self.build_url(path)?;
        let max_attempts = self.inner.max_retries + 1;
        for attempt in 1..=max_attempts {
            let mut req = self
                .inner
                .http
                .request(method.clone(), url.clone())
                .header(
                    AUTHORIZATION,
                    HeaderValue::from_str(&format!("Bearer {}", self.inner.api_key))
                        .expect("api_key is ASCII"),
                )
                .header(USER_AGENT, HeaderValue::from_static(SDK_USER_AGENT))
                .query(query);
            if let Some(a) = accept {
                if let Ok(value) = HeaderValue::from_str(a) {
                    req = req.header(ACCEPT, value);
                }
            }
            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    if status.is_success() {
                        return Ok(resp.text().await?);
                    }
                    let retry_after = header_value(resp.headers(), "retry-after");
                    let body_text = resp.text().await.unwrap_or_default();
                    let err = Error::from_response(
                        status.as_u16(),
                        retry_after.as_deref(),
                        body_text,
                    );
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, err.retry_after_hint()).await;
                        continue;
                    }
                    return Err(err);
                }
                Err(e) => {
                    let err: Error = e.into();
                    if attempt < max_attempts && err.is_retryable() {
                        sleep_for_backoff(attempt, None).await;
                        continue;
                    }
                    return Err(err);
                }
            }
        }
        unreachable!("retry loop always returns")
    }

    fn build_url(&self, path: &str) -> Result<reqwest::Url, Error> {
        let path = if path.starts_with('/') {
            path.to_string()
        } else {
            format!("/{path}")
        };
        let full = format!("{}{}", self.inner.base_url, path);
        Ok(reqwest::Url::parse(&full)?)
    }

    fn headers(&self, has_body: bool) -> HeaderMap {
        let mut h = HeaderMap::with_capacity(4);
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {}", self.inner.api_key))
                .expect("api_key is ASCII"),
        );
        h.insert(ACCEPT, HeaderValue::from_static("application/json"));
        h.insert(USER_AGENT, HeaderValue::from_static(SDK_USER_AGENT));
        if has_body {
            h.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
        }
        h
    }
}

async fn decode_response<T: DeserializeOwned>(resp: reqwest::Response) -> Result<T, Error> {
    // 204 → empty body. If the caller asked for `()` we can satisfy it;
    // otherwise serde_json will fail with a helpful error.
    if resp.status() == StatusCode::NO_CONTENT {
        let empty = "null".to_string();
        return serde_json::from_str::<T>(&empty).map_err(Into::into);
    }
    let text = resp.text().await?;
    if text.is_empty() {
        return serde_json::from_str::<T>("null").map_err(Into::into);
    }
    serde_json::from_str::<T>(&text).map_err(Into::into)
}

fn header_value(headers: &HeaderMap, name: &str) -> Option<String> {
    headers
        .get(HeaderName::from_bytes(name.as_bytes()).ok()?)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string())
}

/// Exponential backoff with full jitter; honors `Retry-After`.
async fn sleep_for_backoff(attempt: u32, retry_after_seconds: Option<u64>) {
    if let Some(seconds) = retry_after_seconds {
        let bounded = seconds.min(60);
        tokio::time::sleep(Duration::from_secs(bounded)).await;
        return;
    }
    let base_ms: u64 = 500u64.saturating_mul(1u64 << (attempt.saturating_sub(1)).min(6)).min(8_000);
    let jitter_ms = rand::random::<u64>() % base_ms.max(1);
    tokio::time::sleep(Duration::from_millis(jitter_ms)).await;
}

// -- Builder + top-level client ---------------------------------------------

/// Configurable builder for [`EpochalQuantClient`].
pub struct EpochalQuantClientBuilder {
    api_key: String,
    base_url: String,
    timeout: Duration,
    max_retries: u32,
    http: Option<reqwest::Client>,
}

impl EpochalQuantClientBuilder {
    pub fn new(api_key: impl Into<String>) -> Self {
        Self {
            api_key: api_key.into(),
            base_url: DEFAULT_BASE_URL.to_string(),
            timeout: Duration::from_secs(DEFAULT_TIMEOUT_SECONDS),
            max_retries: DEFAULT_MAX_RETRIES,
            http: None,
        }
    }

    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Inject a pre-built `reqwest::Client`. Used by tests against
    /// `wiremock` so we avoid spawning a second TLS stack per test.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    pub fn build(self) -> Result<EpochalQuantClient, Error> {
        if self.api_key.is_empty() {
            return Err(Error::Config("api_key is required".to_string()));
        }
        let http = match self.http {
            Some(c) => c,
            None => reqwest::Client::builder()
                .timeout(self.timeout)
                .build()
                .map_err(|e| Error::Config(format!("failed to build HTTP client: {e}")))?,
        };
        let base_url = self.base_url.trim_end_matches('/').to_string();
        let inner = HttpClientInner {
            api_key: self.api_key,
            base_url,
            max_retries: self.max_retries,
            http,
        };
        Ok(EpochalQuantClient {
            http: HttpClient {
                inner: Arc::new(inner),
            },
        })
    }
}

/// Top-level SDK entry point. Composes the HTTP layer with every
/// resource module.
#[derive(Clone)]
pub struct EpochalQuantClient {
    http: HttpClient,
}

impl EpochalQuantClient {
    pub fn new(api_key: impl Into<String>) -> Result<Self, Error> {
        EpochalQuantClientBuilder::new(api_key).build()
    }

    pub fn builder(api_key: impl Into<String>) -> EpochalQuantClientBuilder {
        EpochalQuantClientBuilder::new(api_key)
    }

    pub fn raw(&self) -> &HttpClient {
        &self.http
    }

    pub fn api_keys(&self) -> ApiKeysResource<'_> {
        ApiKeysResource::new(&self.http)
    }
    pub fn audit(&self) -> AuditResource<'_> {
        AuditResource::new(&self.http)
    }
    pub fn branding(&self) -> BrandingResource<'_> {
        BrandingResource::new(&self.http)
    }
    pub fn desks(&self) -> DesksResource<'_> {
        DesksResource::new(&self.http)
    }
    pub fn limits(&self) -> LimitsResource<'_> {
        LimitsResource::new(&self.http)
    }
    pub fn reports(&self) -> ReportsResource<'_> {
        ReportsResource::new(&self.http)
    }
    pub fn saml(&self) -> SamlResource<'_> {
        SamlResource::new(&self.http)
    }
    pub fn sla(&self) -> SlaResource<'_> {
        SlaResource::new(&self.http)
    }
    pub fn webhooks(&self) -> WebhooksResource<'_> {
        WebhooksResource::new(&self.http)
    }
}
