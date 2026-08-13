mod common;

use common::setup;

#[tokio::test]
async fn query_yields_multiple_batches() {
    let ctx = setup().await;

    let mut cursor = ctx
        .client
        .query("SELECT number FROM system.numbers LIMIT 300000".into())
        .await
        .unwrap();

    // The schema arrives with the first bytes of the body, so it is not
    // available until the cursor is first polled.
    assert!(cursor.schema().is_none());

    let mut rows = 0usize;
    let mut batches = 0usize;
    while let Some(batch) = cursor.next().await.unwrap() {
        batches += 1;
        rows += batch.num_rows();
    }

    assert_eq!(rows, 300_000);
    assert!(batches > 1, "expected multiple batches, got {batches}");

    let schema = cursor.schema().unwrap();
    assert_eq!(schema.fields().len(), 1);
    assert_eq!(schema.field(0).name(), "number");
}

#[tokio::test]
async fn query_can_be_consumed_as_a_stream() {
    let ctx = setup().await;

    let mut cursor = ctx
        .client
        .query("SELECT number FROM system.numbers LIMIT 5".into())
        .await
        .unwrap();

    let mut rows = 0usize;
    while let Some(batch) = futures::StreamExt::next(&mut cursor).await {
        rows += batch.unwrap().num_rows();
    }
    assert_eq!(rows, 5);
}

#[tokio::test]
async fn query_empty_result_is_not_an_error() {
    let ctx = setup().await;

    ctx.create_table("CREATE TABLE {table} (id UInt32, name String) ENGINE = Memory")
        .await
        .unwrap();

    let mut cursor = ctx
        .client
        .query(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    assert!(cursor.schema().is_none());
    assert!(cursor.next().await.unwrap().is_none());

    let schema = cursor.schema().unwrap();
    let names: Vec<_> = schema.fields().iter().map(|f| f.name()).collect();
    assert_eq!(names, vec!["id", "name"]);
}

#[tokio::test]
async fn query_collect_empty_result_returns_zero_row_batch() {
    let ctx = setup().await;

    ctx.create_table("CREATE TABLE {table} (id UInt32, name String) ENGINE = Memory")
        .await
        .unwrap();

    let batch = ctx
        .client
        .query_collect(format!("SELECT * FROM {}", ctx.table_name))
        .await
        .unwrap();

    assert_eq!(batch.num_rows(), 0);
    assert_eq!(batch.num_columns(), 2);
}

#[tokio::test]
async fn query_collect_merged() {
    let ctx = setup().await;

    let mut cursor = ctx
        .client
        .query("SELECT number FROM system.numbers LIMIT 5".into())
        .await
        .unwrap();

    let merged = cursor.collect_merged().await.unwrap();
    assert_eq!(merged.num_rows(), 5);
    assert_eq!(merged.num_columns(), 1);
}
