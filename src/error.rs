use thiserror::Error;

/// Errors returned by the ClickHouse HTTP client.
#[derive(Debug, Error)]
pub enum ChError {
    /// The HTTP request itself failed (connection refused, DNS error, etc.).
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    /// The middleware layer failed (e.g. all retries exhausted).
    #[error("Middleware error: {0}")]
    Middleware(#[from] reqwest_middleware::Error),

    /// Arrow serialization or deserialization failed.
    #[error("Arrow serialization error: {0}")]
    Arrow(#[from] arrow::error::ArrowError),

    /// ClickHouse returned a non-success HTTP response with an error message.
    #[error("ClickHouse error: {0}")]
    ClickHouse(String),

    /// Failed to parse a URL.
    #[error("URL parse error: {0}")]
    Url(#[from] url::ParseError),

    /// Configuration validation failed.
    #[error("Configuration error: {0}")]
    Config(String),
}

/// Convenience alias for `Result<T, ChError>`.
pub type ChResult<T> = Result<T, ChError>;
