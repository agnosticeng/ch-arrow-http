//! ClickHouse HTTP client for the Apache Arrow Stream format.
//!
//! Communicates with ClickHouse via HTTP POST using the Arrow IPC Stream
//! wire format (`ArrowStream`). All data is exchanged as Arrow `RecordBatch`
//! values — no native ClickHouse TCP protocol is required.
//!
//! # Idempotent writes
//!
//! Write operations (`insert`, `insert_many`, `execute`) compute a
//! deterministic `query_id` from the request payload and SQL using xxhash64,
//! and send it as a URL parameter. ClickHouse deduplicates by `query_id`,
//! so retries triggered by transient failures never produce duplicate data.
//!
//! # Retry
//!
//! Transient failures (5xx, 429, network errors) are automatically retried
//! with exponential backoff. Non-transient 4xx errors are treated as fatal.
//! Retry parameters (max retries, min/max backoff) are configured through
//! [`ChConfig`].
//!
//! # Example
//!
//! ```rust,no_run
//! use ch_arrow_http::{ChConfig, HttpClient};
//! use arrow::record_batch::RecordBatch;
//! use futures::StreamExt;
//!
//! # async fn example() -> Result<(), Box<dyn std::error::Error>> {
//! let config = ChConfig::from_url("http://localhost:8123")?;
//! let client = HttpClient::new(config)?;
//!
//! let batch = /* ... */ RecordBatch::new_empty(std::sync::Arc::new(
//!     arrow::datatypes::Schema::empty()
//! ));
//!
//! // Insert data
//! let mut stream = client.insert("INSERT INTO my_table".into(), batch).await?;
//! while let Some(result) = stream.next().await {
//!     result?;
//! }
//!
//! // Stream query results batch-by-batch
//! let mut cursor = client.query("SELECT * FROM my_table".into()).await?;
//! let mut total_rows = 0usize;
//! while let Some(batch) = cursor.next().await? {
//!     total_rows += batch.num_rows();
//! }
//!
//! // Or collect into a single batch
//! let result = client.query_collect("SELECT * FROM my_table".into()).await?;
//! println!("{} rows", result.num_rows());
//! # Ok(())
//! # }
//! ```

mod client;
mod config;
mod error;
mod types;

pub use client::HttpClient;
pub use client::QueryCursor;
pub use config::ChConfig;
pub use error::{ChError, ChResult};
pub use types::{ChSettings, CompressionMethod};
