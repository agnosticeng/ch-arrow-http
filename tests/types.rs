mod common;

use common::setup;
use serde::{Deserialize, Serialize};
use serde_arrow::schema::{SchemaLike, TracingOptions};
use std::sync::Arc;

#[tokio::test]
async fn type_integers() {
    let ctx = setup().await;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct IntRow {
        a: u8,
        b: u16,
        c: u32,
        d: u64,
        e: i32,
        f: i64,
    }

    ctx.create_table("CREATE TABLE {table} (a UInt8, b UInt16, c UInt32, d UInt64, e Int32, f Int64) ENGINE = Memory")
    .await
    .unwrap();

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<IntRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![IntRow {
        a: 255,
        b: 65535,
        c: 4000000,
        d: 9000000000,
        e: -1000,
        f: 100000000000,
    }];

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<IntRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}

#[tokio::test]
async fn type_floats() {
    let ctx = setup().await;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct FloatRow {
        a: f32,
        b: f64,
    }

    ctx.create_table("CREATE TABLE {table} (a Float32, b Float64) ENGINE = Memory")
        .await
        .unwrap();

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<FloatRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![FloatRow {
        a: std::f32::consts::PI,
        b: std::f64::consts::E,
    }];

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<FloatRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}

#[tokio::test]
async fn type_strings() {
    let ctx = setup().await;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct StringRow {
        a: String,
        b: String,
    }

    ctx.create_table("CREATE TABLE {table} (a String, b String) ENGINE = Memory")
        .await
        .unwrap();

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<StringRow>(
        TracingOptions::default().enums_without_data_as_strings(true),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![StringRow {
        a: "hello".into(),
        b: "world 🌍".into(),
    }];

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<StringRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}

#[tokio::test]
async fn type_arrays() {
    let ctx = setup().await;

    #[derive(Debug, Serialize, Deserialize, PartialEq)]
    struct ArrayRow {
        id: u32,
        tags: Vec<String>,
        scores: Vec<i32>,
    }

    ctx.create_table(
        "CREATE TABLE {table} (id UInt32, tags Array(String), scores Array(Int32)) ENGINE = Memory",
    )
    .await
    .unwrap();

    let fields = Vec::<arrow_schema::FieldRef>::from_type::<ArrayRow>(
        TracingOptions::default()
            .enums_without_data_as_strings(true)
            .sequence_as_large_list(false),
    )
    .unwrap();
    let schema = Arc::new(arrow_schema::Schema::new(fields));

    let rows = vec![ArrayRow {
        id: 1,
        tags: vec!["a".into(), "b".into(), "c".into()],
        scores: vec![10, 20, 30],
    }];

    let batch = serde_arrow::to_record_batch(&schema.fields, &rows).unwrap();
    ctx.insert("INSERT INTO {table}", batch).await.unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    let result_rows: Vec<ArrayRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(rows, result_rows);
}
