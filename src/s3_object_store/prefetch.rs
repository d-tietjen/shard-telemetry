//! One outstanding S3 response owned by a bounded reader. Ordinary operations
//! still wait immediately. Only the scan planner may keep a ticket across work.
use super::*;

pub(super) struct Submitted<T> {
    pub(super) receiver: std::sync::mpsc::Receiver<TelemetryResult<T>>,
    pub(super) deadline: Option<Instant>,
    pub(super) publication: bool,
}

impl<T> Submitted<T> {
    pub(super) fn finish(self) -> TelemetryResult<T> {
        let Self {
            receiver,
            deadline,
            publication,
        } = self;
        let result = match deadline {
            Some(deadline) => receiver
                .recv_timeout(deadline.saturating_duration_since(Instant::now()))
                .map_err(|error| match error {
                    RecvTimeoutError::Timeout => read_deadline_error(),
                    RecvTimeoutError::Disconnected => abandoned_operation(),
                })?,
            None => receiver.recv().map_err(|_| abandoned_operation())?,
        };
        match result {
            Err(TelemetryError::ObjectStoreUnavailable(message)) if !publication => {
                Err(TelemetryError::ObjectStore(message))
            }
            result => result,
        }
    }
}

pub(crate) struct Transfer {
    pub(crate) bytes: Vec<u8>,
    pub(crate) timing: SpanTiming,
}

pub(crate) struct SpanTiming {
    pub(crate) start: Instant,
    pub(crate) headers: Instant,
    pub(crate) end: Instant,
}

pub(crate) struct PendingSpan {
    task: Submitted<Transfer>,
    // Dropping the ticket when another frame fails wakes the transport.
    // The transport owns its read permit until it drops the response stream.
    _stop: oneshot::Sender<()>,
}

impl PendingSpan {
    pub(crate) fn finish(self) -> TelemetryResult<Transfer> {
        self.task.finish()
    }
}

impl S3ObjectStore {
    pub(crate) fn prefetch_span(
        &self,
        key: &str,
        range: Range<u64>,
        buffer: Vec<u8>,
    ) -> TelemetryResult<PendingSpan> {
        let (stop, stopped) = oneshot::channel();
        let task = self.submit_span(key, range, buffer, Some(stopped))?;
        Ok(PendingSpan { task, _stop: stop })
    }

    /// Stream a dense range into the scan's buffer. Check the returned
    /// extent before reading any body and never grow past the requested end.
    pub(crate) fn read_span(
        &self,
        key: &str,
        range: Range<u64>,
        buffer: Vec<u8>,
    ) -> TelemetryResult<Vec<u8>> {
        Ok(self.submit_span(key, range, buffer, None)?.finish()?.bytes)
    }

    fn submit_span(
        &self,
        key: &str,
        range: Range<u64>,
        mut buffer: Vec<u8>,
        stop: Option<oneshot::Receiver<()>>,
    ) -> TelemetryResult<Submitted<Transfer>> {
        let len = range
            .end
            .checked_sub(range.start)
            .and_then(|len| usize::try_from(len).ok())
            .ok_or(TelemetryError::RecordTooLarge)?;
        let path = self.object_path(key)?;
        let key = key.to_owned();
        let start = Instant::now();
        self.submit_read(move |store| {
            let fetch = provider!(Get, async move {
                let options = object_store::GetOptions::new().with_range(Some(range.clone()));
                let result = store
                    .get_opts(&path, options)
                    .await
                    .map_err(|error| cloud_error("read range", &key, error))?;
                let invalid = || {
                    TelemetryError::ObjectStore(
                        "S3 response does not match the requested scan extent".into(),
                    )
                };
                if result.range != range {
                    return Err(invalid());
                }
                let headers = Instant::now();
                buffer.clear();
                buffer
                    .try_reserve_exact(len)
                    .map_err(|_| TelemetryError::RecordTooLarge)?;
                let mut stream = result.into_stream();
                while let Some(bytes) = stream
                    .try_next()
                    .await
                    .map_err(|error| cloud_error("read range body", &key, error))?
                {
                    if bytes.len() > len - buffer.len() {
                        return Err(invalid());
                    }
                    buffer.extend_from_slice(&bytes);
                }
                if buffer.len() != len {
                    return Err(invalid());
                }
                Ok(Transfer {
                    bytes: buffer,
                    timing: SpanTiming {
                        start,
                        headers,
                        end: Instant::now(),
                    },
                })
            });
            Box::pin(async move {
                match stop {
                    Some(stop) => tokio::select! {
                        biased;
                        _ = stop => Err(read_cancelled()),
                        result = fetch => result,
                    },
                    None => fetch.await,
                }
            })
        })
    }
}
