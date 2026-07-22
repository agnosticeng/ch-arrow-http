use arrow::record_batch::RecordBatch;
use ch_arrow_http::{ChConfig, ChResult, HttpClient};
use futures::StreamExt;
use serde::Deserialize;
use testcontainers::ImageExt;
use testcontainers::runners::AsyncRunner;
use testcontainers_modules::clickhouse::CLICKHOUSE_PORT;
use testcontainers_modules::clickhouse::ClickHouse;

#[derive(Debug, Deserialize, PartialEq)]
#[allow(dead_code)]
pub struct CountRow {
    pub cnt: u64,
}

#[allow(dead_code)]
pub struct TestContext {
    pub client: HttpClient,
    pub table_name: String,
    pub http_url: String,
    pub password: String,
    _container: testcontainers::ContainerAsync<ClickHouse>,
}

#[allow(dead_code)]
impl TestContext {
    pub async fn execute(&self, query: &str) -> ChResult<()> {
        let query = query.replace("{table}", &self.table_name);
        self.client.execute(query).await
    }

    pub async fn create_table(&self, ddl: &str) -> ChResult<()> {
        let query = ddl.replace("{table}", &self.table_name);
        self.execute(&query).await
    }

    pub async fn insert(&self, query: &str, batch: RecordBatch) -> ChResult<()> {
        let query = query.replace("{table}", &self.table_name);
        let mut stream = self.client.insert(query, batch).await?;
        while let Some(result) = stream.next().await {
            result?;
        }
        Ok(())
    }

    pub async fn insert_many(&self, query: &str, batches: Vec<RecordBatch>) -> ChResult<()> {
        let query = query.replace("{table}", &self.table_name);
        let mut stream = self.client.insert_many(query, batches).await?;
        while let Some(result) = stream.next().await {
            result?;
        }
        Ok(())
    }
}

pub async fn setup() -> TestContext {
    let container = ClickHouse::default()
        .with_tag("26.3.17.56-alpine")
        .with_env_var("CLICKHOUSE_PASSWORD", "test")
        .start()
        .await
        .expect("Failed to start ClickHouse container. Is Docker running?");
    let port = container
        .get_host_port_ipv4(CLICKHOUSE_PORT)
        .await
        .expect("Failed to get host port");
    let base_url = format!("http://localhost:{port}");
    let url = format!("http://default:test@localhost:{port}");
    let config = ChConfig::from_url(&url).expect("Failed to create config from URL");
    let client = HttpClient::new(config).expect("Failed to create HTTP client");
    let table_name = format!(
        "test_{}",
        uuid::Uuid::new_v4().to_string().replace('-', "_")
    );

    TestContext {
        client,
        table_name,
        http_url: base_url,
        password: "test".to_string(),
        _container: container,
    }
}
