use std::future::poll_fn;
use std::hash::Hasher;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use arrow::buffer::Buffer;
use arrow::ipc::CompressionType;
use arrow::ipc::reader::StreamDecoder;
use arrow::ipc::writer::{IpcWriteOptions, StreamWriter};
use arrow::record_batch::RecordBatch;
use bytes::Bytes;
use futures::stream::{self, Stream, StreamExt};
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
            "https" => 443,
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
        self.build_url_with_settings(query, query_id, &[])
    }

    fn build_url_with_settings(
        &self,
        query: &str,
        query_id: Option<&str>,
        extra: &[(&str, &str)],
    ) -> ChResult<url::Url> {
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
            for (key, value) in extra {
                if !self.config.settings.0.contains_key(*key) {
                    pairs.append_pair(key, value);
                }
            }
            if !self
                .config
                .settings
                .0
                .contains_key("output_format_arrow_compression_method")
            {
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

    /// Run a SELECT query and stream the result as Arrow `RecordBatch` values.
    ///
    /// The query is sent immediately and the HTTP status is checked here; a
    /// non-successful response (or network failure) is returned as an error.
    /// On success a [`QueryCursor`] is returned that decodes the Arrow IPC
    /// Stream batches lazily, one at a time, as they arrive over the wire.
    ///
    /// String columns are returned as Arrow `Utf8` (the `String` type) by
    /// sending `output_format_arrow_string_as_string=1` unless it is overridden
    /// via the configured settings. On servers that ignore this setting they
    /// arrive as `Binary`.
    ///
    /// A result set with zero rows is a valid empty stream: the cursor yields
    /// no batches and does not error.
    ///
    /// No `query_id` is sent — reads are inherently idempotent.
    pub async fn query(&self, query: String) -> ChResult<QueryCursor> {
        let url = self.build_url_with_settings(
            &query,
            None,
            &[("output_format_arrow_string_as_string", "1")],
        )?;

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

        Ok(QueryCursor {
            buffer: Buffer::default(),
            decoder: StreamDecoder::new(),
            chunks: Box::pin(response.bytes_stream()),
            done: false,
        })
    }

    /// Run a SELECT query and return the result as a single `RecordBatch`.
    ///
    /// This is a convenience wrapper around [`Self::query`] that collects all
    /// batches into one. A result set with zero rows returns a zero-row
    /// `RecordBatch` (with the result schema, when known) instead of an error.
    ///
    /// No `query_id` is sent — reads are inherently idempotent.
    pub async fn query_collect(&self, query: String) -> ChResult<RecordBatch> {
        self.query(query).await?.collect_merged().await
    }
}

/// Cursor over the result batches of a [`HttpClient::query`] call.
///
/// Decodes Arrow IPC Stream batches lazily as they arrive over the HTTP
/// connection. The cursor also implements [`Stream`] with
/// `Item = ChResult<RecordBatch>`, so it can be consumed with `next().await`
/// or composed with `StreamExt` combinators.
#[must_use = "poll the cursor (or call `next()`) to decode the result batches"]
pub struct QueryCursor {
    /// Leftover bytes from the last chunk that were not consumed by the decoder.
    buffer: Buffer,
    /// Incremental Arrow IPC Stream decoder.
    decoder: StreamDecoder,
    /// Remaining bytes of the HTTP response body.
    chunks: Pin<Box<dyn Stream<Item = Result<Bytes, reqwest::Error>> + Send>>,
    /// Whether the cursor is exhausted (also latched after an error).
    done: bool,
}

impl QueryCursor {
    /// Return the response schema, if it is available.
    ///
    /// The schema arrives in the first bytes of the response body, so it is
    /// `None` until the first call to [`Self::next`] (or until the stream is
    /// polled) has decoded it. Returns `None` if the query produced no result
    /// set at all.
    pub fn schema(&self) -> Option<arrow_schema::SchemaRef> {
        self.decoder.schema()
    }

    /// Read the next batch of records. Cancel-safe.
    pub async fn next(&mut self) -> ChResult<Option<RecordBatch>> {
        match poll_fn(|cx| self.poll_next_unpin(cx)).await {
            Some(Ok(batch)) => Ok(Some(batch)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    /// Collect the full response into a vector of [`RecordBatch`] values.
    ///
    /// # Note: Not Cancel-Safe
    /// Cancelling the `Future` created by this method will discard any batches
    /// that have already been read.
    pub async fn collect(&mut self) -> ChResult<Vec<RecordBatch>> {
        let mut out = Vec::new();
        while let Some(batch) = self.next().await? {
            out.push(batch);
        }
        Ok(out)
    }

    /// Collect the full response and merge it into a single [`RecordBatch`].
    ///
    /// This copies the whole dataset into a new allocation, so it is less
    /// efficient than [`Self::collect`] when the result is large.
    ///
    /// An empty result set yields a zero-row `RecordBatch` carrying the
    /// response schema (or an empty schema if none was received).
    ///
    /// # Note: Not Cancel-Safe
    /// Cancelling the `Future` created by this method will discard any batches
    /// that have already been read.
    pub async fn collect_merged(&mut self) -> ChResult<RecordBatch> {
        let batches = self.collect().await?;

        if batches.is_empty() {
            let schema = self
                .schema()
                .unwrap_or_else(|| Arc::new(arrow_schema::Schema::empty()));
            return Ok(RecordBatch::new_empty(schema));
        }

        if batches.len() == 1 {
            return Ok(batches.into_iter().next().unwrap());
        }

        let schema = batches[0].schema();
        arrow::compute::concat_batches(&schema, &batches).map_err(ChError::Arrow)
    }
}

impl Stream for QueryCursor {
    type Item = ChResult<RecordBatch>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();

        if this.done {
            return Poll::Ready(None);
        }

        loop {
            if this.buffer.is_empty() {
                match ready!(this.chunks.as_mut().poll_next(cx)) {
                    Some(Ok(bytes)) => {
                        this.buffer = Buffer::from(bytes);
                        continue;
                    }
                    Some(Err(e)) => {
                        this.done = true;
                        return Poll::Ready(Some(Err(ChError::Http(e))));
                    }
                    None => {
                        let res = this.decoder.finish();
                        this.done = true;
                        return match res {
                            Ok(()) => Poll::Ready(None),
                            Err(e) => Poll::Ready(Some(Err(ChError::Arrow(e)))),
                        };
                    }
                }
            }

            match this.decoder.decode(&mut this.buffer) {
                Ok(Some(batch)) => return Poll::Ready(Some(Ok(batch))),
                Ok(None) => continue,
                Err(e) => {
                    this.done = true;
                    return Poll::Ready(Some(Err(ChError::Arrow(e))));
                }
            }
        }
    }
}

impl std::fmt::Debug for QueryCursor {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("QueryCursor")
            .field("buffer", &self.buffer)
            .field("decoder", &self.decoder)
            .field("done", &self.done)
            .finish_non_exhaustive()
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

#[cfg(test)]
fn decode_ipc(data: &[u8]) -> ChResult<Vec<RecordBatch>> {
    let mut decoder = StreamDecoder::new();
    let mut buffer = Buffer::from(data);
    let mut batches = Vec::new();

    loop {
        match decoder.decode(&mut buffer) {
            Ok(Some(batch)) => batches.push(batch),
            Ok(None) => break,
            Err(e) => return Err(ChError::Arrow(e)),
        }
    }

    decoder.finish()?;
    Ok(batches)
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
        let config =
            crate::ChConfig::from_url("http://proxy:8080/clickhouse?database=system").unwrap();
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
    fn base_url_https_defaults_to_443() {
        let config = crate::ChConfig::from_url("https://localhost").unwrap();
        let client = HttpClient::new(config).unwrap();
        assert_eq!(client.base_url, "https://localhost:443/");
    }

    #[test]
    fn base_url_http_defaults_to_8123() {
        let config = crate::ChConfig::from_url("http://localhost").unwrap();
        let client = HttpClient::new(config).unwrap();
        assert_eq!(client.base_url, "http://localhost:8123/");
    }

    #[test]
    fn base_url_https_explicit_port_is_preserved() {
        let config = crate::ChConfig::from_url("https://localhost:443").unwrap();
        let client = HttpClient::new(config).unwrap();
        assert_eq!(client.base_url, "https://localhost:443/");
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
    fn query_url_defaults_string_as_string() {
        let config = crate::ChConfig::from_url("http://localhost:8123").unwrap();
        let client = HttpClient::new(config).unwrap();
        let url = client
            .build_url_with_settings(
                "SELECT 1",
                None,
                &[("output_format_arrow_string_as_string", "1")],
            )
            .unwrap();
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(
            pairs.get("output_format_arrow_string_as_string").unwrap(),
            "1"
        );
    }

    #[test]
    fn query_url_respects_user_string_setting() {
        let config = crate::ChConfig::from_url(
            "http://localhost:8123/?output_format_arrow_string_as_string=0",
        )
        .unwrap();
        let client = HttpClient::new(config).unwrap();
        let url = client
            .build_url_with_settings(
                "SELECT 1",
                None,
                &[("output_format_arrow_string_as_string", "1")],
            )
            .unwrap();
        let pairs: std::collections::HashMap<_, _> = url.query_pairs().into_owned().collect();
        assert_eq!(
            pairs.get("output_format_arrow_string_as_string").unwrap(),
            "0"
        );
    }

    #[test]
    fn serialize_deserialize_roundtrip() {
        let batch = test_batch();
        // Without compression
        let bytes = serialize_batch(&batch, CompressionMethod::None).unwrap();
        let batches = decode_ipc(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        let deserialized = &batches[0];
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
        let batches = decode_ipc(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        let deserialized = &batches[0];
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
        let batches = decode_ipc(&bytes).unwrap();
        assert_eq!(batches.len(), 1);
        let deserialized = &batches[0];
        assert_eq!(deserialized.num_rows(), 3);
        assert_eq!(deserialized.num_columns(), 2);
    }

    #[test]
    fn compressed_payload_is_not_larger() {
        let batch = test_batch();
        let uncompressed = serialize_batch(&batch, CompressionMethod::None).unwrap();
        let compressed = serialize_batch(&batch, CompressionMethod::Lz4).unwrap();
        assert!(
            compressed.len() <= uncompressed.len() + 64,
            "compressed payload ({} bytes) should not be significantly larger than uncompressed ({} bytes)",
            compressed.len(),
            uncompressed.len()
        );
    }

    #[test]
    fn serialize_batches_roundtrip() {
        let batch = test_batch();
        let batches = vec![batch.clone(), batch.clone()];
        let bytes = serialize_batches(&batches, CompressionMethod::None).unwrap();
        let deserialized = decode_ipc(&bytes).unwrap();
        assert_eq!(deserialized.len(), 2);
        assert_eq!(deserialized.iter().map(|b| b.num_rows()).sum::<usize>(), 6);
    }

    #[test]
    fn serialize_batches_empty() {
        let bytes = serialize_batches(&[], CompressionMethod::None).unwrap();
        assert!(bytes.is_empty());
    }

    #[test]
    fn decode_ipc_empty_stream() {
        let batches = decode_ipc(&[]).unwrap();
        assert!(batches.is_empty());
    }
}
