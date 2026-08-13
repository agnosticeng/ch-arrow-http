use bon::Builder;
use serde::{Deserialize, Serialize};

use crate::error::{ChError, ChResult};
use crate::types::ChSettings;

const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 5_000;
const DEFAULT_RETRY_MAX_RETRIES: u32 = 3;
const DEFAULT_RETRY_MIN_INTERVAL_MS: u64 = 1_000;
const DEFAULT_RETRY_MAX_INTERVAL_MS: u64 = 10_000;
const DEFAULT_USER_AGENT: &str = "ch-arrow-http/0.1.0";

/// Configuration for the ClickHouse HTTP client.
///
/// Can be built via the builder, parsed from a URL, or deserialized from
/// JSON/YAML/TOML.
#[derive(Debug, Clone, Builder, Serialize, Deserialize)]
#[serde(default)]
pub struct ChConfig {
    /// ClickHouse HTTP endpoint URL (e.g. `http://localhost:8123`).
    #[builder(into, default = "http://localhost:8123")]
    #[serde(default = "default_url")]
    pub url: String,

    /// ClickHouse username.
    #[builder(into, default = "default")]
    #[serde(default = "default_username")]
    pub username: String,

    /// ClickHouse password. Empty string means no password.
    #[builder(into, default = "")]
    #[serde(default)]
    pub password: String,

    /// ClickHouse settings passed as URL query parameters.
    ///
    /// The `database` setting selects the default database, e.g.
    /// `?database=system`. Each entry (including `database`) is appended to
    /// every request URL as-is.
    #[builder(default)]
    #[serde(default)]
    pub settings: ChSettings,

    /// Compression method for data transfer.
    ///
    /// Used to compress Arrow IPC payloads sent to ClickHouse (INSERT) and to
    /// tell ClickHouse to compress query responses. Defaults to [`Lz4`], which
    /// maps to the Arrow IPC `LZ4_FRAME` codec — matching ClickHouse's default.
    ///
    /// See [`CompressionMethod`](crate::types::CompressionMethod) for available options.
    #[builder(default)]
    #[serde(default)]
    pub compression: crate::types::CompressionMethod,

    /// HTTP request timeout in milliseconds.
    #[builder(default = DEFAULT_TIMEOUT_MS)]
    #[serde(default = "default_timeout_ms")]
    pub timeout_ms: u64,

    /// TCP connect timeout in milliseconds.
    #[builder(default = DEFAULT_CONNECT_TIMEOUT_MS)]
    #[serde(default = "default_connect_timeout_ms")]
    pub connect_timeout_ms: u64,

    /// Maximum number of retry attempts for transient failures.
    #[builder(default = DEFAULT_RETRY_MAX_RETRIES)]
    #[serde(default = "default_retry_max_retries")]
    pub retry_max_retries: u32,

    /// Minimum backoff interval between retries in milliseconds.
    #[builder(default = DEFAULT_RETRY_MIN_INTERVAL_MS)]
    #[serde(default = "default_retry_min_interval_ms")]
    pub retry_min_interval_ms: u64,

    /// Maximum backoff interval between retries in milliseconds.
    #[builder(default = DEFAULT_RETRY_MAX_INTERVAL_MS)]
    #[serde(default = "default_retry_max_interval_ms")]
    pub retry_max_interval_ms: u64,

    /// HTTP User-Agent header value.
    #[builder(into, default = DEFAULT_USER_AGENT)]
    #[serde(default = "default_user_agent")]
    pub user_agent: String,
}

impl Default for ChConfig {
    fn default() -> Self {
        ChConfig {
            url: default_url(),
            username: default_username(),
            password: String::new(),
            settings: ChSettings::default(),
            compression: crate::types::CompressionMethod::default(),
            timeout_ms: DEFAULT_TIMEOUT_MS,
            connect_timeout_ms: DEFAULT_CONNECT_TIMEOUT_MS,
            retry_max_retries: DEFAULT_RETRY_MAX_RETRIES,
            retry_min_interval_ms: DEFAULT_RETRY_MIN_INTERVAL_MS,
            retry_max_interval_ms: DEFAULT_RETRY_MAX_INTERVAL_MS,
            user_agent: DEFAULT_USER_AGENT.to_owned(),
        }
    }
}

fn default_url() -> String {
    "http://localhost:8123".to_owned()
}

fn default_username() -> String {
    "default".to_owned()
}

fn default_timeout_ms() -> u64 {
    DEFAULT_TIMEOUT_MS
}

fn default_connect_timeout_ms() -> u64 {
    DEFAULT_CONNECT_TIMEOUT_MS
}

fn default_retry_max_retries() -> u32 {
    DEFAULT_RETRY_MAX_RETRIES
}

fn default_retry_min_interval_ms() -> u64 {
    DEFAULT_RETRY_MIN_INTERVAL_MS
}

fn default_retry_max_interval_ms() -> u64 {
    DEFAULT_RETRY_MAX_INTERVAL_MS
}

fn default_user_agent() -> String {
    DEFAULT_USER_AGENT.to_owned()
}

impl ChConfig {
    /// Parse a `ChConfig` from a ClickHouse-style connection URL.
    ///
    /// The URL format is:
    /// `http[s]://[user[:password]@]host[:port][/path][?setting1=value1&...]`
    ///
    /// The path is passed through untouched — it allows hosting the
    /// ClickHouse endpoint behind a reverse proxy on a non-root prefix. It is
    /// **not** interpreted as a database name; use the `database` query
    /// parameter for that, e.g. `http://localhost:8123/?database=system`.
    ///
    /// Username defaults to `"default"` and every query-string entry,
    /// including `database`, becomes a `ChSettings` entry passed as-is.
    pub fn from_url(url: &str) -> ChResult<Self> {
        let u = url::Url::parse(url)?;

        let scheme = u.scheme();
        if scheme != "http" && scheme != "https" {
            return Err(ChError::Config(format!(
                "unsupported URL scheme: {scheme}, expected http or https"
            )));
        }

        let username = u.username();
        let username = if username.is_empty() {
            "default"
        } else {
            username
        };

        let password = u.password().unwrap_or("");

        let settings: ChSettings = u
            .query_pairs()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect();

        Ok(ChConfig::builder()
            .url(url.to_owned())
            .username(username.to_owned())
            .password(password.to_owned())
            .settings(settings)
            .build())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn from_url_full() {
        let config =
            ChConfig::from_url("http://admin:secret@host:8443/?database=mydb&max_threads=4")
                .unwrap();
        assert_eq!(config.username, "admin");
        assert_eq!(config.password, "secret");
        assert_eq!(config.settings.0.get("database").unwrap(), "mydb");
        assert_eq!(config.settings.0.get("max_threads").unwrap(), "4");
    }

    #[test]
    fn from_url_minimal() {
        let config = ChConfig::from_url("http://localhost:8123").unwrap();
        assert_eq!(config.username, "default");
        assert_eq!(config.password, "");
        assert_eq!(config.url, "http://localhost:8123");
        assert!(config.settings.is_empty());
    }

    #[test]
    fn from_url_database_setting() {
        let config = ChConfig::from_url("http://chost:8123/?database=somedb").unwrap();
        assert_eq!(config.username, "default");
        assert_eq!(config.settings.0.get("database").unwrap(), "somedb");
    }

    #[test]
    fn from_url_path_is_not_database() {
        let config = ChConfig::from_url("http://proxy:8080/clickhouse?database=system").unwrap();
        assert_eq!(config.url, "http://proxy:8080/clickhouse?database=system");
        assert_eq!(config.settings.0.get("database").unwrap(), "system");
    }

    #[test]
    fn from_url_rejects_bad_scheme() {
        let err = ChConfig::from_url("clickhouse://localhost:8123").unwrap_err();
        assert!(err.to_string().contains("scheme"));
    }

    #[test]
    fn from_url_empty_path() {
        let config = ChConfig::from_url("http://host:8123/").unwrap();
        assert_eq!(config.url, "http://host:8123/");
        assert!(config.settings.is_empty());
    }

    #[test]
    fn builder_defaults() {
        let config = ChConfig::builder().build();
        assert_eq!(config.url, "http://localhost:8123");
        assert_eq!(config.username, "default");
        assert_eq!(config.timeout_ms, 30_000);
    }

    #[test]
    fn builder_custom() {
        let config = ChConfig::builder()
            .url("https://secure:8443")
            .username("admin")
            .password("s3cret")
            .settings(vec![("database".to_string(), "analytics".to_string())].into())
            .timeout_ms(60_000)
            .retry_max_retries(5)
            .build();
        assert_eq!(config.url, "https://secure:8443");
        assert_eq!(config.settings.0.get("database").unwrap(), "analytics");
        assert_eq!(config.retry_max_retries, 5);
    }

    #[test]
    fn serde_roundtrip() {
        let config = ChConfig::from_url("http://u:p@h:8123/?database=db&k=v").unwrap();
        let json = serde_json::to_string(&config).unwrap();
        let deserialized: ChConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(deserialized.url, config.url);
        assert_eq!(deserialized.username, config.username);
        assert_eq!(deserialized.settings.0.get("k").unwrap(), "v");
        assert_eq!(deserialized.settings.0.get("database").unwrap(), "db");
    }

    #[test]
    fn serde_defaults() {
        let config: ChConfig = serde_json::from_str("{}").unwrap();
        assert_eq!(config.url, "http://localhost:8123");
        assert_eq!(config.username, "default");
        assert_eq!(config.timeout_ms, 30_000);
    }
}
