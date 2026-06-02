// Parsing + format errors for API keys.

#[derive(Debug, thiserror::Error)]
pub enum ApiKeyError {
    #[error("authorization header missing eq_live_ prefix")]
    BadFormat,
    #[error("token too short for the expected prefix+tail layout")]
    BadLength,
    #[error("API key not found, expired, or revoked")]
    NotFound,
    #[error("hash verification failed")]
    HashMismatch,
    #[error("API key is revoked")]
    Revoked,
    #[error("API key is expired")]
    Expired,
    #[error(transparent)]
    Db(#[from] sqlx::Error),
}
