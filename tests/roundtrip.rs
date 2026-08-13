mod common;

use common::setup;
use serde::{Deserialize, Serialize};
use serde_arrow::schema::{SchemaLike, TracingOptions};
use std::sync::Arc;

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct TestRow {
    id: u32,
    name: String,
    score: f64,
    active: bool,
}

#[tokio::test]
async fn roundtrip_basic() {
    let ctx = setup().await;

    let fields =
        Vec::<arrow_schema::FieldRef>::from_type::<TestRow>(TracingOptions::default()).unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![
        TestRow {
            id: 1,
            name: "alice".into(),
            score: 95.5,
            active: true,
        },
        TestRow {
            id: 2,
            name: "bob".into(),
            score: 87.0,
            active: false,
        },
        TestRow {
            id: 3,
            name: "carol".into(),
            score: 100.0,
            active: true,
        },
    ];

    ctx.create_table("CREATE TABLE {table} (id UInt32, name String, score Float64, active UInt8) ENGINE = Memory")
    .await
    .unwrap();

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<TestRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}

#[tokio::test]
async fn roundtrip_nullable() {
    let ctx = setup().await;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct NullableRow {
        id: u32,
        label: Option<String>,
        value: Option<f64>,
    }

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<NullableRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![
        NullableRow {
            id: 1,
            label: Some("hello".into()),
            value: Some(42.0),
        },
        NullableRow {
            id: 2,
            label: None,
            value: Some(0.0),
        },
        NullableRow {
            id: 3,
            label: Some("world".into()),
            value: None,
        },
        NullableRow {
            id: 4,
            label: None,
            value: None,
        },
    ];

    ctx.create_table("CREATE TABLE {table} (id UInt32, label Nullable(String), value Nullable(Float64)) ENGINE = Memory")
    .await
    .unwrap();

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<NullableRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}
