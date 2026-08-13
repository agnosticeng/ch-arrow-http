mod common;

use common::setup;
use serde::Deserialize;

#[derive(Debug, Deserialize, PartialEq)]
struct CountRow {
    cnt: u64,
}

#[tokio::test]
async fn execute_create_and_drop() {
    let ctx = setup().await;

    ctx.execute("CREATE TABLE {table} (id UInt32, name String) ENGINE = Memory")
        .await
        .unwrap();

    ctx.execute("DROP TABLE IF EXISTS {table}").await.unwrap();
}

#[tokio::test]
async fn execute_insert_no_return() {
    let ctx = setup().await;

    ctx.execute("CREATE TABLE {table} (id UInt32, val String) ENGINE = Memory")
        .await
        .unwrap();

    ctx.execute("INSERT INTO {table} VALUES (1, 'hello')")
        .await
        .unwrap();

    let result = ctx
        .client
        .query_collect(format!("SELECT count(*) as cnt FROM {}", ctx.table_name))
        .await
        .unwrap();

    let cnt: Vec<CountRow> = serde_arrow::from_record_batch(&result).unwrap();
    assert_eq!(cnt, vec![CountRow { cnt: 1 }]);
}

#[tokio::test]
async fn execute_alter() {
    let ctx = setup().await;

    ctx.execute("CREATE TABLE {table} (id UInt32) ENGINE = MergeTree() ORDER BY id")
        .await
        .unwrap();

    ctx.execute("ALTER TABLE {table} ADD COLUMN name String")
        .await
        .unwrap();
}
