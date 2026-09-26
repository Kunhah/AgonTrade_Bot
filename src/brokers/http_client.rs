use reqwest::Client;
use std::sync::OnceLock;
use std::time::Duration;

/// Process-wide HTTP client for venue REST calls.
///
/// This returns a clone of ONE shared client rather than a fresh one per call.
/// `reqwest::Client` is an `Arc` internally, so the clone is a refcount bump
/// and — crucially — every caller shares the same connection pool.
///
/// Building a client per caller was costing real CPU on two counts. A
/// `ClientBuilder::build` constructs a whole TLS configuration, which includes
/// loading and parsing the system root-certificate store; and a private pool
/// starts empty, so the client's first request to a venue always pays a full
/// TCP + TLS handshake (an ECDHE key exchange plus certificate-chain
/// verification) no matter how many warm sockets the process already holds to
/// that host.
///
/// Neither cost was paid once. Brokers are constructed *per operation* all over
/// the codebase — `load_bot_and_broker` on every protective-exit check,
/// `create_broker_for_bot` on the order path, `BrokerFactory::create_broker` in
/// request handlers — so a deployment with N bots on a short monitor cadence
/// was rebuilding the TLS stack and re-handshaking N times per pass and never
/// reusing a socket. Sharing the client makes broker construction a few string
/// allocations and turns those handshakes back into pooled keep-alive requests.
///
/// The settings below are identical for every current caller, which is what
/// makes one shared instance correct. Authentication is per-request (signed
/// headers/query strings), never client state, so no credential can leak
/// between brokers through the shared pool.
pub fn build_low_latency_client() -> Client {
    static SHARED: OnceLock<Client> = OnceLock::new();
    SHARED
        .get_or_init(|| {
            Client::builder()
                .tcp_nodelay(true)
                // Now a process-wide budget rather than a per-broker one. Kept
                // generous because every venue's traffic shares it and idle
                // sockets are what save the handshakes above.
                .pool_max_idle_per_host(32)
                .pool_idle_timeout(Duration::from_secs(90))
                .connect_timeout(Duration::from_secs(3))
                .timeout(Duration::from_secs(10))
                .build()
                .expect("failed to build reqwest client")
        })
        .clone()
}
