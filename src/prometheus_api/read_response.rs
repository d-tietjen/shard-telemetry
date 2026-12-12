//! Shared admission and encoding for the compatibility HTTP read transports.

use std::future::Future;
use std::io::{self, Write};
use std::sync::Arc;

use axum::body::{Body, Bytes};
use axum::http::{HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use futures_util::StreamExt;
use serde::Serialize;

use crate::production::{ReadAdmission, ReadExecutionError};

pub(crate) async fn finish_read(
    admission: Arc<ReadAdmission>,
    response: impl Future<Output = Response>,
    timeout: impl FnOnce() -> Response,
) -> Response {
    let deadline = tokio::time::Instant::from_std(admission.deadline());
    match tokio::time::timeout_at(deadline, admission.scope_http(response)).await {
        Ok(response) => response.map(|body| {
            Body::from_stream(
                body.into_data_stream()
                    .map(move |item| item.map(|bytes| admission.hold_bytes(bytes))),
            )
        }),
        Err(_) => timeout(),
    }
}

pub(crate) async fn read_worker<T: Send + 'static>(
    worker: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ReadExecutionError> {
    let admission = ReadAdmission::current_http();
    ReadAdmission::spawn_blocking(admission.as_ref(), worker).await
}

pub(crate) fn worker_failure(error: ReadExecutionError, operation: &str) -> (StatusCode, String) {
    match error {
        ReadExecutionError::Deadline => (
            StatusCode::GATEWAY_TIMEOUT,
            "query deadline exceeded".into(),
        ),
        ReadExecutionError::Worker(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("{operation} worker failed: {error}"),
        ),
    }
}

// Keep input, intermediate representations, and output from each consuming
// the whole transport lease. Output limits apply before growing the buffer.
pub(crate) fn wire_bytes_limit() -> Option<usize> {
    ReadAdmission::current_http().map(|admission| admission.reserved_bytes() / 4)
}

pub(crate) fn json_response(
    data: impl Serialize,
    limit_error: impl FnOnce() -> Response,
) -> Response {
    let Some(limit) = wire_bytes_limit() else {
        return (StatusCode::OK, axum::Json(data)).into_response();
    };
    let mut output = ReadOutput {
        bytes: Vec::new(),
        limit,
    };
    if serde_json::to_writer(&mut output, &data).is_err() {
        return limit_error();
    }
    (
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        )],
        Bytes::from(output.bytes),
    )
        .into_response()
}

struct ReadOutput {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for ReadOutput {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let end = self
            .bytes
            .len()
            .checked_add(bytes.len())
            .filter(|end| *end <= self.limit)
            .ok_or_else(|| io::Error::other("query response exceeds the read allowance"))?;
        if end > self.bytes.capacity() {
            let capacity = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(end)
                .min(self.limit);
            self.bytes
                .try_reserve_exact(capacity - self.bytes.len())
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
