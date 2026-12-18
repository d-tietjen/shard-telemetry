use super::*;
use crate::production::ReadAdmission;

pub(crate) fn analytics_stream_response(
    store: Arc<dyn LokiStore>,
    request: AnalyticsScanRequest,
    admission: Option<Arc<ReadAdmission>>,
    connection: Option<crate::loki_api::QueryConnection>,
) -> Response {
    let relation = request.relation.name();
    let content_type = match request.wire_format {
        AnalyticsWireFormat::ArrowStream => "application/vnd.apache.arrow.stream",
        AnalyticsWireFormat::RowBinary => "application/octet-stream",
        AnalyticsWireFormat::JsonLines => "application/x-ndjson",
    };
    let (sender, receiver) = mpsc::channel(8);
    let (body, response_activity) = match &admission {
        Some(admission) => {
            let (body, activity) = deadline_body(receiver, admission, connection);
            (body, Some(activity))
        }
        None => (Body::from_stream(ReceiverStream::new(receiver)), None),
    };
    tokio::task::spawn_blocking(move || {
        ReadAdmission::with_current(admission.as_ref(), || {
            let mut sink =
                ChannelWriter::new(sender.clone(), STREAM_CHUNK_BYTES, response_activity);
            let result = match request.wire_format {
                AnalyticsWireFormat::ArrowStream => write_arrow_stream(store, &request, &mut sink),
                AnalyticsWireFormat::RowBinary => {
                    write_rowbinary_stream(store, &request, &mut sink)
                }
                AnalyticsWireFormat::JsonLines => {
                    write_jsonlines_stream(store, &request, &mut sink)
                }
            };
            let result = result.and_then(|()| sink.finish().map_err(rowbinary_error));
            if let Err(error) = result {
                let _ = sender.blocking_send(Err(io::Error::other(error.to_string())));
            }
        });
    });
    let mut response = Response::new(body);
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response.headers_mut().insert(
        HeaderName::from_static("x-shardtelemetry-schema-version"),
        HeaderValue::from_static("1"),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-shardtelemetry-relation"),
        HeaderValue::from_static(relation),
    );
    response.headers_mut().insert(
        HeaderName::from_static("x-shardtelemetry-clickhouse-target"),
        HeaderValue::from_static(CLICKHOUSE_COMPATIBILITY_TARGET),
    );
    response
}

pub(super) type StreamItem = Result<Bytes, io::Error>;

// Only the receiving end can abandon an analytics request. Response frames
// already handed to HTTP can outlive it and must keep their own byte leases.
struct PendingBody {
    channel: mpsc::Receiver<StreamItem>,
    read: std::sync::Weak<ReadAdmission>,
}

impl Drop for PendingBody {
    fn drop(&mut self) {
        if let Some(read) = self.read.upgrade() {
            read.cancel();
        }
    }
}

struct DeadlineReceiver {
    receiver: std::sync::Mutex<Option<PendingBody>>,
    waker: futures_util::task::AtomicWaker,
}

pub(super) fn deadline_body(
    receiver: mpsc::Receiver<StreamItem>,
    admission: &Arc<ReadAdmission>,
    connection: Option<crate::loki_api::QueryConnection>,
) -> (Body, std::sync::Weak<()>) {
    use std::task::Poll;

    let receiver = Arc::new(DeadlineReceiver {
        receiver: std::sync::Mutex::new(Some(PendingBody {
            channel: receiver,
            read: Arc::downgrade(admission),
        })),
        waker: futures_util::task::AtomicWaker::new(),
    });
    let deadline = tokio::time::Instant::from(admission.deadline());
    let pending_receiver = Arc::downgrade(&receiver);
    let activity = Arc::new(());
    let response_activity = Arc::downgrade(&activity);
    let pending_response = response_activity.clone();
    #[cfg(feature = "s3-read-observations")]
    let mut response = crate::read_profile::Response(admission.profile.get().cloned());
    #[cfg(feature = "s3-read-observations")]
    let query = admission.profile.get().map(Arc::downgrade);
    let task = tokio::spawn(async move {
        tokio::time::sleep_until(deadline).await;
        #[cfg(feature = "s3-read-observations")]
        if pending_response.upgrade().is_some()
            && let Some(query) = query.and_then(|w| w.upgrade())
        {
            query.abandon("deadline");
        }
        // A socket blocked flushing a frame might never poll the body again.
        // An old worker's lease alone does not keep the response active.
        if let Some(connection) = connection
            && pending_response.upgrade().is_some()
        {
            connection.expire();
        }
        if let Some(receiver) = pending_receiver.upgrade() {
            receiver
                .receiver
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            receiver.waker.wake();
        }
    });
    admission.cancel_task_on_drop(task.abort_handle());

    let mut activity = Some(activity);
    let body = Body::from_stream(futures_util::stream::poll_fn(move |cx| {
        if activity.is_none() {
            return Poll::Ready(None);
        }
        receiver.waker.register(cx.waker());
        let mut guard = receiver
            .receiver
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        match guard.as_mut() {
            Some(receiver) => {
                let result = receiver.channel.poll_recv(cx);
                if matches!(result, Poll::Ready(None)) {
                    // Normal EOF. Do not cancel a successful query.
                    receiver.read = std::sync::Weak::new();
                }
                if matches!(result, Poll::Ready(None) | Poll::Ready(Some(Err(_)))) {
                    #[cfg(feature = "s3-read-observations")]
                    if let Some(query) = response.0.take()
                        && matches!(result, Poll::Ready(Some(Err(_))))
                    {
                        query.abandon("error");
                    }
                    guard.take();
                    activity.take();
                }
                result
            }
            None => {
                #[cfg(feature = "s3-read-observations")]
                if let Some(query) = response.0.take() {
                    query.abandon("deadline");
                }
                activity.take();
                Poll::Ready(Some(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "query deadline exceeded",
                ))))
            }
        }
    }));
    (body, response_activity)
}

pub(super) fn write_rowbinary_stream(
    store: Arc<dyn LokiStore>,
    request: &AnalyticsScanRequest,
    writer: &mut dyn Write,
) -> Result<(), LokiApiError> {
    if request.cardinality_only {
        let row = rowbinary_default_value(request.columns[0]);
        let mut batch = Vec::with_capacity(row.len() * DEFAULT_SCAN_BATCH_ROWS);
        for _ in 0..DEFAULT_SCAN_BATCH_ROWS {
            batch.extend_from_slice(&row);
        }
        store.scan_analytics_cardinality(request, &mut |count| {
            let mut remaining = count;
            while remaining > 0 {
                let rows = remaining.min(DEFAULT_SCAN_BATCH_ROWS as u64) as usize;
                writer
                    .write_all(&batch[..rows * row.len()])
                    .map_err(rowbinary_error)?;
                remaining -= rows as u64;
            }
            Ok(())
        })?;
        return Ok(());
    }
    if store.scan_analytics_rowbinary(request, writer)? {
        return Ok(());
    }
    store.scan_analytics(request, &mut |rows| {
        for row in rows {
            write_rowbinary_row(writer, row, &request.columns)?;
        }
        Ok(())
    })
}

pub(super) fn write_jsonlines_stream(
    store: Arc<dyn LokiStore>,
    request: &AnalyticsScanRequest,
    writer: &mut dyn Write,
) -> Result<(), LokiApiError> {
    debug_assert!(!request.cardinality_only);
    if !request.group_by.is_empty() {
        return store.scan_analytics_grouped(request, &mut |groups| {
            for group in groups {
                serde_json::to_writer(&mut *writer, group)
                    .map_err(|error| LokiApiError::internal(error.to_string()))?;
                writer.write_all(b"\n").map_err(rowbinary_error)?;
            }
            Ok(())
        });
    }
    const JSON_WRITE_BATCH_BYTES: usize = 64 * 1024;
    let mut encoded_row = Vec::with_capacity(1024);
    let mut encoded_batch = Vec::with_capacity(JSON_WRITE_BATCH_BYTES);
    store.scan_analytics(request, &mut |rows| {
        for row in rows {
            encoded_row.clear();
            write_jsonlines_row(&mut encoded_row, row, &request.columns)?;
            if !encoded_batch.is_empty()
                && encoded_batch.len().saturating_add(encoded_row.len()) > JSON_WRITE_BATCH_BYTES
            {
                writer.write_all(&encoded_batch).map_err(rowbinary_error)?;
                encoded_batch.clear();
            }
            encoded_batch.extend_from_slice(&encoded_row);
        }
        Ok(())
    })?;
    if !encoded_batch.is_empty() {
        writer.write_all(&encoded_batch).map_err(rowbinary_error)?;
    }
    Ok(())
}
