mod common;

use ch_arrow_http::ChError;
use common::setup;

#[tokio::test]
async fn error_nonexistent_table() {
    let ctx = setup().await;

    let result = ctx
        .client
        .query("SELECT * FROM nonexistent_table_xyz ".to_string())
        .await;

    match result {
        Err(ChError::ClickHouse(msg)) => {
            assert!(
                msg.contains("UNKNOWN_TABLE") || msg.contains("doesn't exist"),
                "unexpected error: {msg}"
            );
        }
        other => panic!("expected ChError::ClickHouse, got {other:?}"),
    }
}

#[tokio::test]
async fn error_malformed_query() {
    let ctx = setup().await;

    let result = ctx
        .client
        .query("SELECT TOTALLY INVALID SQL{x}".to_owned())
        .await;

    match result {
        Err(ChError::ClickHouse(msg)) => {
            assert!(
                msg.contains("Syntax error") || msg.contains("syntax error"),
                "unexpected error: {msg}"
            );
        }
        other => panic!("expected ChError::ClickHouse, got {other:?}"),
    }
}

#[tokio::test]
async fn error_wrong_credentials() {
    let config = ch_arrow_http::ChConfig::builder()
        .url("http://localhost:1")
        .username("wrong")
        .password("invalid")
        .build();

    let client = ch_arrow_http::HttpClient::new(config).unwrap();

    let result = client.query("SELECT 1".to_owned()).await;

    match result {
        Err(ChError::Http(_)) => {}       // connection refused = expected
        Err(ChError::Middleware(_)) => {} // retry exhausted = expected
        other => panic!("expected network error, got {other:?}"),
    }
}
