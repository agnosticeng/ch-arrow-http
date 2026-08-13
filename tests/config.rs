use ch_arrow_http::ChConfig;

#[test]
fn from_url_full() {
    let config = ChConfig::from_url(
        "http://admin:secret@clickhouse.example.com:8443/?database=mydb&max_threads=4&compression=lz4",
    )
    .unwrap();

    assert_eq!(
        config.url,
        "http://admin:secret@clickhouse.example.com:8443/?database=mydb&max_threads=4&compression=lz4"
    );
    assert_eq!(config.username, "admin");
    assert_eq!(config.password, "secret");
    assert_eq!(config.settings.0.get("database").unwrap(), "mydb");
    assert_eq!(config.settings.0.get("max_threads").unwrap(), "4");
    assert_eq!(config.settings.0.get("compression").unwrap(), "lz4");
}

#[test]
fn from_url_minimal() {
    let config = ChConfig::from_url("http://localhost:8123").unwrap();
    assert_eq!(config.url, "http://localhost:8123");
    assert_eq!(config.username, "default");
    assert_eq!(config.password, "");
    assert!(config.settings.is_empty());
}

#[test]
fn from_url_database_setting() {
    let config = ChConfig::from_url("http://chost:8123/?database=somedb").unwrap();
    assert_eq!(config.username, "default");
    assert_eq!(config.password, "");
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
    let result = ChConfig::from_url("clickhouse://localhost:8123");
    assert!(result.is_err());
    let err = result.unwrap_err().to_string();
    assert!(err.contains("scheme"));
}

#[test]
fn from_url_password_only() {
    let config = ChConfig::from_url("http://:secret@host:8123").unwrap();
    assert_eq!(config.username, "default");
    assert_eq!(config.password, "secret");
}

#[test]
fn from_url_empty_path() {
    let config = ChConfig::from_url("http://host:8123/").unwrap();
    assert_eq!(config.url, "http://host:8123/");
    assert!(config.settings.is_empty());
}

#[test]
fn serde_json_roundtrip() {
    let config = ChConfig::from_url("http://user:pass@host:8123/?database=db&timeout=10").unwrap();
    let json = serde_json::to_string(&config).unwrap();
    let deserialized: ChConfig = serde_json::from_str(&json).unwrap();

    assert_eq!(deserialized.url, config.url);
    assert_eq!(deserialized.username, config.username);
    assert_eq!(deserialized.password, config.password);
    assert_eq!(deserialized.settings.0.get("timeout").unwrap(), "10");
    assert_eq!(deserialized.settings.0.get("database").unwrap(), "db");
}

#[test]
fn builder_defaults() {
    let config = ChConfig::builder().build();
    assert_eq!(config.url, "http://localhost:8123");
    assert_eq!(config.username, "default");
    assert_eq!(config.password, "");
    assert!(config.settings.is_empty());
    assert_eq!(config.timeout_ms, 30_000);
    assert_eq!(config.connect_timeout_ms, 5_000);
    assert_eq!(config.retry_max_retries, 3);
    assert_eq!(config.user_agent, "ch-arrow-http/0.1.0");
}

#[test]
fn builder_custom_values() {
    use ch_arrow_http::CompressionMethod;

    let config = ChConfig::builder()
        .url("https://secure:8443")
        .username("admin")
        .password("s3cret")
        .settings(
            vec![("database".to_string(), "analytics".to_string())]
                .into_iter()
                .collect(),
        )
        .timeout_ms(60_000)
        .retry_max_retries(5)
        .user_agent("my-app/1.0")
        .compression(CompressionMethod::Lz4)
        .build();

    assert_eq!(config.url, "https://secure:8443");
    assert_eq!(config.username, "admin");
    assert_eq!(config.password, "s3cret");
    assert_eq!(config.settings.0.get("database").unwrap(), "analytics");
    assert_eq!(config.timeout_ms, 60_000);
    assert_eq!(config.retry_max_retries, 5);
    assert_eq!(config.user_agent, "my-app/1.0");
    assert_eq!(config.compression, CompressionMethod::Lz4);
}

#[test]
fn serde_json_defaults() {
    let json = r#"{}"#;
    let config: ChConfig = serde_json::from_str(json).unwrap();
    assert_eq!(config.url, "http://localhost:8123");
    assert_eq!(config.username, "default");
    assert_eq!(config.timeout_ms, 30_000);
}

#[test]
fn serde_json_partial() {
    let json = r#"{"url": "https://ch:8443/mydb", "username": "admin", "timeout_ms": 5000}"#;
    let config: ChConfig = serde_json::from_str(json).unwrap();
    assert_eq!(config.url, "https://ch:8443/mydb");
    assert_eq!(config.username, "admin");
    assert!(config.settings.is_empty());
    assert_eq!(config.timeout_ms, 5_000);
    assert_eq!(config.retry_max_retries, 3);
}
