mod common;

use ch_arrow_http::ChConfig;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
struct IdRow {
    id: u32,
}

#[tokio::test]
async fn settings_with_insert_block_size() {
    let ctx = common::setup().await;

    ctx.execute("CREATE TABLE {table} (id UInt32) ENGINE = Memory")
        .await
        .unwrap();

    let mut settings_map = std::collections::HashMap::new();
    settings_map.insert("max_insert_block_size".to_string(), "1".to_string());
    let settings: ch_arrow_http::ChSettings = settings_map.into_iter().collect();

    let config = ChConfig::builder()
        .url(&ctx.http_url)
        .username("default")
        .password(&ctx.password)
        .database("default")
        .settings(settings)
        .build();

    let client = ch_arrow_http::HttpClient::new(config).unwrap();

    use serde_arrow::schema::SchemaLike;
    let fields = Vec::<arrow_schema::FieldRef>::from_type::<IdRow>(
        serde_arrow::schema::TracingOptions::default(),
    )
    .unwrap();
    let schema = std::sync::Arc::new(arrow_schema::Schema::new(fields));
    let batch = serde_arrow::to_record_batch(
        &schema.fields,
        &vec![IdRow { id: 1 }, IdRow { id: 2 }, IdRow { id: 3 }],
    )
    .unwrap();

    use futures::StreamExt;
    let mut stream = client
        .insert(format!("INSERT INTO {}", ctx.table_name), batch)
        .await
        .unwrap();
    while let Some(result) = stream.next().await {
        result.unwrap();
    }
}
