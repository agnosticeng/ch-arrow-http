mod common;

use common::setup;
use serde::{Deserialize, Serialize};
use serde_arrow::schema::{SchemaLike, TracingOptions};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct MetricRow {
    ts: u64,
    metric: String,
    value: f64,
}

async fn create_metrics_table(ctx: &common::TestContext) {
    ctx.create_table(
        "CREATE TABLE {table} (ts UInt64, metric String, value Float64) ENGINE = Memory",
    )
    .await
    .unwrap();
}

#[tokio::test]
async fn insert_many_two_batches() {
    let ctx = setup().await;
    create_metrics_table(&ctx).await;

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<MetricRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let batch1 = serde_arrow::to_record_batch(
        &schema.fields,
        &vec![
            MetricRow {
                ts: 1,
                metric: "cpu".into(),
                value: 0.5,
            },
            MetricRow {
                ts: 2,
                metric: "cpu".into(),
                value: 0.8,
            },
        ],
    )
    .unwrap();

    let batch2 = serde_arrow::to_record_batch(
        &schema.fields,
        &vec![
            MetricRow {
                ts: 3,
                metric: "mem".into(),
                value: 0.3,
            },
            MetricRow {
                ts: 4,
                metric: "mem".into(),
                value: 0.6,
            },
        ],
    )
    .unwrap();

    ctx.insert_many("INSERT INTO {table}", vec![batch1, batch2])
        .await
        .unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {} ORDER BY ts ", ctx.table_name))
        .await
        .unwrap();

    let rows: Vec<MetricRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].ts, 1);
    assert_eq!(rows[1].ts, 2);
    assert_eq!(rows[2].ts, 3);
    assert_eq!(rows[3].ts, 4);
}

#[tokio::test]
async fn insert_many_empty() {
    let ctx = setup().await;
    create_metrics_table(&ctx).await;

    ctx.insert_many("INSERT INTO {table}", vec![])
        .await
        .unwrap();
}

#[tokio::test]
async fn insert_many_single_batch() {
    let ctx = setup().await;
    create_metrics_table(&ctx).await;

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<MetricRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let batch = serde_arrow::to_record_batch(
        &schema.fields,
        &vec![MetricRow {
            ts: 42,
            metric: "test".into(),
            value: 1.0,
        }],
    )
    .unwrap();

    ctx.insert_many("INSERT INTO {table}", vec![batch])
        .await
        .unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT count(*) as cnt FROM {}", ctx.table_name))
        .await
        .unwrap();

    let cnt: Vec<common::CountRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(cnt, vec![common::CountRow { cnt: 1 }]);
}
