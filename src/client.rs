use std::hash::Hasher;
use std::sync::Arc;
use std::time::Duration;

use arrow::ipc::reader::StreamReader;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::ipc::CompressionType;
use arrow::record_batch::RecordBatch;
use futures::stream::{self, Stream};
use reqwest::StatusCode;
use reqwest_middleware::{ClientBuilder, ClientWithMiddleware};
use reqwest_retry::policies::ExponentialBackoff;
use reqwest_retry::{RetryTransientMiddleware, Retryable, RetryableStrategy};
use twox_hash::XxHash64;

use crate::config::ChConfig;
use crate::error::{ChError, ChResult};
use crate::types::CompressionMethod;

struct DefaultRetryStrategy;

impl RetryableStrategy for DefaultRetryStrategy {
    fn handle(
        &self,
        res: &Result<reqwest::Response, reqwest_middleware::Error>,
    ) -> Option<Retryable> {
        match res {
            Ok(r) if r.status().is_server_error() => {
                tracing::warn!("retrying on server error: {}", r.status());
                Some(Retryable::Transient)
            }
            Ok(r) if r.status() == StatusCode::TOO_MANY_REQUESTS => {
                tracing::warn!("retrying on 429");
                Some(Retryable::Transient)
            }
            Ok(r) if !r.status().is_success() => {
                tracing::warn!("fatal status code: {}", r.status());
                Some(Retryable::Fatal)
            }
            Ok(_) => None,
            Err(e) => {
                tracing::warn!("network error: {e}");
                Some(Retryable::Transient)
            }
        }
    }
}

fn append_format(sql: &str) -> String {
    if sql.contains("FORMAT") {
        sql.to_owned()
    } else {
        format!("{sql} FORMAT ArrowStream")
    }
}

fn query_id(data: &[u8], query: &str) -> String {
    let mut hasher = XxHash64::default();
    hasher.write(data);
    hasher.write(query.as_bytes());
    format!("{:016x}", hasher.finish())
}

/// ClickHouse HTTP client for the Arrow Stream format.
///
/// Communicates with ClickHouse via HTTP POST using the Arrow IPC Stream
/// wire format. Write operations are idempotency-safe — a deterministic
/// `query_id` is derived from the request body and SQL, and sent as a URL
/// parameter so ClickHouse can deduplicate retries.
///
/// Transient failures (5xx, 429, network errors) are automatically retried
/// with exponential backoff. Non-transient 4xx errors are treated as fatal
/// and returned immediately.
#[derive(Clone)]
pub struct HttpClient {
    inner: ClientWithMiddleware,
    config: Arc<ChConfig>,
    base_url: String,
}

impl HttpClient {
    /// Create a new `HttpClient` from the given configuration.
    ///
    /// Sets up the HTTP client with timeouts, user-agent, and a retry
    /// middleware that uses exponential backoff with the configured bounds.
    pub fn new(config: ChConfig) -> ChResult<Self> {
        let u = url::Url::parse(&config.url)?;

        let scheme = u.scheme();
        let host = u.host_str().unwrap_or("localhost");
        let port = u.port().unwrap_or(match scheme {
            "https" => 8443,
            _ => 8123,
        });
        let path = u.path();

        // Preserve the path: it allows hosting ClickHouse behind a reverse
        // proxy on a non-root prefix (e.g. `/clickhouse`).
        let base_url = format!("{}://{}:{}{}", scheme, host, port, path);

        let retry_policy = ExponentialBackoff::builder()
            .retry_bounds(
                Duration::from_millis(config.retry_min_interval_ms),
                Duration::from_millis(config.retry_max_interval_ms),
            )
            .build_with_max_retries(config.retry_max_retries);

        let reqwest_client = reqwest::Client::builder()
            .timeout(Duration::from_millis(config.timeout_ms))
            .connect_timeout(Duration::from_millis(config.connect_timeout_ms))
            .user_agent(&config.user_agent)
            .build()?;

        let inner = ClientBuilder::new(reqwest_client)
            .with(RetryTransientMiddleware::new_with_policy_and_strategy(
                retry_policy,
                DefaultRetryStrategy,
            ))
            .build();

        Ok(HttpClient {
            inner,
            config: Arc::new(config),
            base_url,
        })
    }

    fn build_url(&self, query: &str, query_id: Option<&str>) -> ChResult<url::Url> {
        let mut url = url::Url::parse(&self.base_url)
            .map_err(|e| ChError::Config(format!("invalid base URL: {e}")))?;

        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("query", query);
            if let Some(qid) = query_id {
                pairs.append_pair("query_id", qid);
            }
            for (key, value) in &self.config.settings {
                pairs.append_pair(key, value);
            }
            if !self.config.settings.0.contains_key("output_format_arrow_compression_method") {
                let value = match self.config.compression {
                    CompressionMethod::Lz4 => "lz4_frame",
                    CompressionMethod::Zstd => "zstd",
                    CompressionMethod::None => "none",
                };
                pairs.append_pair("output_format_arrow_compression_method", value);
            }
        }

        Ok(url)
    }

    fn headers(&self) -> reqwest::header::HeaderMap {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert(
            "X-ClickHouse-User",
            reqwest::header::HeaderValue::from_str(&self.config.username).unwrap(),
        );
        if !self.config.password.is_empty() {
            headers.insert(
                "X-ClickHouse-Key",
                reqwest::header::HeaderValue::from_str(&self.config.password).unwrap(),
            );
        }
        headers
    }

    /// Insert a single `RecordBatch` into ClickHouse.
    ///
    /// A `FORMAT ArrowStream` clause is automatically appended to the SQL.
    /// A deterministic `query_id` is computed from the serialized batch and
    /// SQL and sent as a URL parameter, making retries safe against duplicate
    /// data.
    ///
    /// Returns a stream that yields a single `Ok(())` on success.
    pub async fn insert(
        &self,
        query: String,
        batch: RecordBatch,
    ) -> ChResult<impl Stream<Item = ChResult<()>>> {
        let query = append_format(&query);
        let body = serialize_batch(&batch, self.config.compression)?;
        let qid = query_id(&body, &query);
        let url = self.build_url(&query, Some(&qid))?;

        let response = self
            .inner
            .post(url)
            .headers(self.headers())
            .header("Content-Type", "application/vnd.apache.arrow.stream")
            .body(body)
            .send()
            .await?;

        check_response(response).await?;

        Ok(stream::once(futures::future::ready(Ok(()))))
    }

    /// Insert multiple `RecordBatch` values into ClickHouse in a single request.
    ///
    /// The batches are serialised into a single Arrow IPC Stream. A
    /// `FORMAT ArrowStream` clause is automatically appended to the SQL.
    /// A deterministic `query_id` is computed from the combined body and SQL.
    ///
    /// Returns a stream that yields a single `Ok(())` on success.
    /// An empty batch list is a no-op that returns `Ok(())` immediately.
    pub async fn insert_many(
        &self,
        query: String,
        batches: Vec<RecordBatch>,
    ) -> ChResult<impl Stream<Item = ChResult<()>>> {
        if batches.is_empty() {
            return Ok(stream::once(futures::future::ready(Ok(()))));
        }

        let query = append_format(&query);
        let body = serialize_batches(&batches, self.config.compression)?;
        let qid = query_id(&body, &query);
        let url = self.build_url(&query, Some(&qid))?;

        let response = self
            .inner
            .post(url)
            .headers(self.headers())
            .header("Content-Type", "application/vnd.apache.arrow.stream")
            .body(body)
            .send()
            .await?;

        check_response(response).await?;

        Ok(stream::once(futures::future::ready(Ok(()))))
    }

    /// Execute a query that does not return data (DDL, mutations, etc.).
    ///
    /// A deterministic `query_id` is computed from the SQL and sent as a
    /// URL parameter, making retries safe.
    pub async fn execute(&self, query: String) -> ChResult<()> {
        let qid = query_id(b"", &query);
        let url = self.build_url(&query, Some(&qid))?;

        let response = self
            .inner
            .post(url)
            .headers(self.headers())
            .header("Content-Length", "0")
            .send()
            .await?;

        check_response(response).await?;

        Ok(())
    }

    /// Run a SELECT query and return the result as a single `RecordBatch`.
    ///
    /// ClickHouse returns data in Arrow IPC Stream format. Binary and
    /// LargeBinary columns are automatically cast to Utf8 and
    /// LargeList(Binary) to LargeList(Utf8) for convenience.
    ///
    /// No `query_id` is sent — reads are inherently idempotent.
    pub async fn query(&self, query: String) -> ChResult<RecordBatch> {
        let url = self.build_url(&query, None)?;

        let response = self
            .inner
            .post(url)
            .headers(self.headers())
            .header("X-ClickHouse-Format", "ArrowStream")
            .header("Content-Length", "0")
            .send()
            .await?;

        let status = response.status();
        if !status.is_success() {
            let text = response.text().await?;
            return Err(ChError::ClickHouse(format!("HTTP {status}: {text}")));
        }

        let body = response.bytes().await?;
        let batch = deserialize_stream(&body)?;
        cast_binary_to_string(&batch)
    }
}

fn serialize_batch(batch: &RecordBatch, compression: CompressionMethod) -> ChResult<Vec<u8>> {
    let mut buf = Vec::new();
    let codec = match compression {
        CompressionMethod::Lz4 => Some(CompressionType::LZ4_FRAME),
        CompressionMethod::Zstd => Some(CompressionType::ZSTD),
        CompressionMethod::None => None,
    };
    let options = IpcWriteOptions::default().try_with_compression(codec)?;
    let mut writer = StreamWriter::try_new_with_options(&mut buf, &batch.schema(), options)?;
    writer.write(batch)?;
    writer.finish()?;
    Ok(buf)
}

fn serialize_batches(batches: &[RecordBatch], compression: CompressionMethod) -> ChResult<Vec<u8>> {
    if batches.is_empty() {
        return Ok(Vec::new());
    }
    let mut buf = Vec::new();
    let codec = match compression {
        CompressionMethod::Lz4 => Some(CompressionType::LZ4_FRAME),
        CompressionMethod::Zstd => Some(CompressionType::ZSTD),
        CompressionMethod::None => None,
    };
    let options = IpcWriteOptions::default().try_with_compression(codec)?;
    let mut writer = StreamWriter::try_new_with_options(&mut buf, &batches[0].schema(), options)?;
    for batch in batches {
        writer.write(batch)?;
    }
    writer.finish()?;
    Ok(buf)
}

fn deserialize_stream(data: &[u8]) -> ChResult<RecordBatch> {
    let reader = StreamReader::try_new(data, None)?;
    let batches: Vec<RecordBatch> = reader.collect::<Result<Vec<_>, _>>()?;

    if batches.is_empty() {
        return Err(ChError::ClickHouse("query returned no batches".to_string()));
    }

    if batches.len() == 1 {
        return Ok(batches.into_iter().next().unwrap());
    }

    let schema = batches[0].schema();
    arrow::compute::concat_batches(&schema, &batches).map_err(ChError::Arrow)
}

/// Cast Binary and LargeBinary columns to Utf8 / LargeList(Utf8).
///
/// ClickHouse returns String columns as Binary over the Arrow wire format.
/// This function casts them back to the more ergonomic Utf8 type so that
/// downstream code can work with `&str` instead of `&[u8]`.
pub fn cast_binary_to_string(batch: &RecordBatch) -> ChResult<RecordBatch> {
    let schema = batch.schema();
    let mut new_columns = Vec::with_capacity(batch.num_columns());
    let mut new_fields = Vec::with_capacity(batch.num_columns());

    for (i, field) in schema.fields().iter().enumerate() {
        let col = batch.column(i);
        let (casted_col, casted_field) = cast_field_to_string(col, field)?;
        new_columns.push(casted_col);
        new_fields.push(casted_field);
    }

    let new_schema = arrow_schema::Schema::new(new_fields);
    Ok(RecordBatch::try_new(Arc::new(new_schema), new_columns)?)
}

fn cast_field_to_string(
    col: &arrow::array::ArrayRef,
    field: &arrow_schema::FieldRef,
) -> ChResult<(arrow::array::ArrayRef, arrow_schema::FieldRef)> {
    match field.data_type() {
        arrow_schema::DataType::Binary => {
            let casted = arrow::compute::kernels::cast::cast(col, &arrow_schema::DataType::Utf8)?;
            let new_field = arrow_schema::Field::new(
                field.name(),
                arrow_schema::DataType::Utf8,
                field.is_nullable(),
            );
            Ok((casted, Arc::new(new_field)))
        }
        arrow_schema::DataType::List(inner)
            if inner.data_type() == &arrow_schema::DataType::Binary =>
        {
            let inner_utf8 =
                arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, inner.is_nullable());
            let casted = arrow::compute::kernels::cast::cast(
                col,
                &arrow_schema::DataType::List(Arc::new(inner_utf8.clone())),
            )?;
            let new_field = arrow_schema::Field::new(
                field.name(),
                arrow_schema::DataType::List(Arc::new(inner_utf8)),
                field.is_nullable(),
            );
            Ok((casted, Arc::new(new_field)))
        }
        arrow_schema::DataType::LargeList(inner)
            if inner.data_type() == &arrow_schema::DataType::Binary =>
        {
            let inner_utf8 =
                arrow_schema::Field::new("item", arrow_schema::DataType::Utf8, inner.is_nullable());
            let casted = arrow::compute::kernels::cast::cast(
                col,
                &arrow_schema::DataType::LargeList(Arc::new(inner_utf8.clone())),
            )?;
            let new_field = arrow_schema::Field::new(
                field.name(),
                arrow_schema::DataType::LargeList(Arc::new(inner_utf8)),
                field.is_nullable(),
            );
            Ok((casted, Arc::new(new_field)))
        }
        _ => Ok((col.clone(), field.clone())),
    }
}

async fn check_response(response: reqwest::Response) -> ChResult<()> {
    let status = response.status();
    if !status.is_success() {
        let text = response.text().await?;
        return Err(ChError::ClickHouse(format!("HTTP {status}: {text}")));
    }

    let body = response.bytes().await?;
    if !body.is_empty() {
        let text = String::from_utf8_lossy(&body);
        if text.contains("Code:") || text.contains("DB::Exception") {
            return Err(ChError::ClickHouse(text.to_string()));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Int32Array, StringArray};
    use arrow::datatypes::{DataType, Field};
    use arrow::record_batch::RecordBatch;
    use std::sync::Arc;

    fn test_batch() -> RecordBatch {
        let schema = Arc::new(arrow_schema::Schema::new(vec![
            Field::new("id", DataType::Int32, false),
            Field::new("name", DataType::Utf8, false),
        ]));
        let id = Int32Array::from(vec![1, 2, 3]);
        let name = StringArray::from(vec!["a", "b", "c"]);
        RecordBatch::try_new(schema, vec![Arc::new(id), Arc::new(name)]).unwrap()
    }

    #[test]
    fn base_url_preserves_proxy_path() {
        let config = crate::ChConfig::from_url("http://proxy:8080/clickhouse?database=system").unwrap();
        let client = HttpClient::new(config).unwrap();
        assert_eq!(client.base_url, "http://proxy:8080/clickhouse");
    }

    #[test]
    fn base_url_root() {
        let config = crate::ChConfig::from_url("http://localhost:8123").unwrap();
        let client = HttpClient::new(config).unwrap();
        assert_eq!(client.base_url, "http://localhost:8123/");
    }

    #[test]
    fn build_url_passes_database_setting() {
        let config = crate::ChConfig::from_url("http://localhost:8123/?database=system").unwrap();
        let client = HttpClient::new(config).unwrap();
        let url = client.build_url("SELECT 1", None).unwrap();
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(pairs.get("database").unwrap(), "system");
        assert_eq!(pairs.get("query").unwrap(), "SELECT 1");
    }

    #[test]
    fn serialize_deserialize_roundtrip() {
        let batch = test_batch();
        // Without compression
        let bytes = serialize_batch(&batch, CompressionMethod::None).unwrap();
        let deserialized = deserialize_stream(&bytes).unwrap();
        assert_eq!(deserialized.num_rows(), 3);
        assert_eq!(deserialized.num_columns(), 2);

        let id_col = deserialized
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.values(), &[1, 2, 3]);
    }

    #[test]
    fn serialize_deserialize_roundtrip_lz4() {
        let batch = test_batch();
        let bytes = serialize_batch(&batch, CompressionMethod::Lz4).unwrap();
        let deserialized = deserialize_stream(&bytes).unwrap();
        assert_eq!(deserialized.num_rows(), 3);
        assert_eq!(deserialized.num_columns(), 2);

        let id_col = deserialized
            .column(0)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(id_col.values(), &[1, 2, 3]);
    }

    #[test]
    fn serialize_deserialize_roundtrip_zstd() {
        let batch = test_batch();
        let bytes = serialize_batch(&batch, CompressionMethod::Zstd).unwrap();
        let deserialized = deserialize_stream(&bytes).unwrap();
        assert_eq!(deserialized.num_rows(), 3);
        assert_eq!(deserialized.num_columns(), 2);
    }

    #[test]
    fn compressed_payload_is_not_larger() {
        let batch = test_batch();
        let uncompressed = serialize_batch(&batch, CompressionMethod::None).unwrap();
        let compressed = serialize_batch(&batch, CompressionMethod::Lz4).unwrap();
        assert!(compressed.len() <= uncompressed.len() + 64,
            "compressed payload ({} bytes) should not be significantly larger than uncompressed ({} bytes)",
            compressed.len(), uncompressed.len());
    }

    #[test]
    fn serialize_batches_roundtrip() {
        let batch = test_batch();
        let batches = vec![batch.clone(), batch.clone()];
        let bytes = serialize_batches(&batches, CompressionMethod::None).unwrap();
        let deserialized = deserialize_stream(&bytes).unwrap();
        assert_eq!(deserialized.num_rows(), 6);
    }

    #[test]
    fn serialize_batches_empty() {
        let bytes = serialize_batches(&[], CompressionMethod::None).unwrap();
        assert!(bytes.is_empty());
    }

    #[test]
    fn deserialize_empty_stream() {
        let result = deserialize_stream(&[]);
        assert!(result.is_err());
    }
}