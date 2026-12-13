//! Admission and payload ownership for opt-in S3 publication limits.

use std::sync::{Arc, Condvar, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::oneshot;

use super::{
    MULTIPART_CHUNK_BYTES, MULTIPART_CONCURRENCY, MULTIPART_QUEUE_CHUNKS,
    S3ObjectStorePublicationLimits,
};
use crate::{TelemetryError, TelemetryResult};

#[derive(Clone, Copy)]
pub(super) struct MultipartWindow {
    pub(super) in_flight: usize,
    pub(super) queued: usize,
}

impl MultipartWindow {
    pub(super) const LEGACY: Self = Self {
        in_flight: MULTIPART_CONCURRENCY,
        queued: MULTIPART_QUEUE_CHUNKS,
    };

    fn fitting(available: usize) -> Option<Self> {
        let chunks = available / MULTIPART_CHUNK_BYTES;
        if chunks < 3 {
            return None;
        }
        if available >= Self::LEGACY.buffer_bytes() {
            return Some(Self::LEGACY);
        }
        // One queued chunk and one currently owned by the blocking reader.
        Some(Self {
            in_flight: (chunks - 2).min(MULTIPART_CONCURRENCY),
            queued: 1,
        })
    }

    fn buffer_bytes(self) -> usize {
        (self.in_flight + self.queued + 1) * MULTIPART_CHUNK_BYTES
    }
}

pub(super) enum PublicationRequest {
    Bytes(usize),
    File,
}

#[derive(Default)]
struct UsedPublicationCapacity {
    #[cfg(test)]
    peak_bytes: usize,
    bytes: usize,
    uploads: usize,
}

pub(super) struct PublicationBudget {
    limits: S3ObjectStorePublicationLimits,
    used: Mutex<UsedPublicationCapacity>,
    released: Condvar,
    wait_timeout: Duration,
}

impl PublicationBudget {
    pub(super) fn new(
        limits: S3ObjectStorePublicationLimits,
        wait_timeout: Duration,
    ) -> TelemetryResult<Self> {
        if limits.max_upload_bytes < S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES
            || limits.max_concurrent_uploads == 0
        {
            return Err(TelemetryError::InvalidConfiguration(format!(
                "S3 publication requires at least {} upload bytes and one concurrent upload",
                S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES
            )));
        }
        Ok(Self {
            limits,
            used: Mutex::new(UsedPublicationCapacity::default()),
            released: Condvar::new(),
            wait_timeout,
        })
    }

    #[cfg(test)]
    pub(super) fn snapshot(&self) -> (usize, usize, usize) {
        let used = self.used.lock().expect("publication capacity");
        (used.bytes, used.uploads, used.peak_bytes)
    }

    pub(super) fn reserve(
        self: &Arc<Self>,
        request: PublicationRequest,
    ) -> TelemetryResult<Arc<PublicationReservation>> {
        let minimum_bytes = match request {
            PublicationRequest::Bytes(bytes) => bytes,
            PublicationRequest::File => S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES,
        };
        if minimum_bytes > self.limits.max_upload_bytes {
            return Err(backpressure(
                "upload payload exceeds the configured byte reserve",
            ));
        }
        let used = self
            .used
            .lock()
            .map_err(|_| backpressure("upload budget is unavailable"))?;
        let (mut used, timeout) = self
            .released
            .wait_timeout_while(used, self.wait_timeout, |used| {
                used.uploads >= self.limits.max_concurrent_uploads
                    || minimum_bytes > self.limits.max_upload_bytes - used.bytes
            })
            .map_err(|_| backpressure("upload budget is unavailable"))?;
        if timeout.timed_out() {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "S3 publication backpressure: timed out waiting for upload capacity".into(),
            ));
        }
        let available = self.limits.max_upload_bytes - used.bytes;
        let (bytes, multipart) = match request {
            PublicationRequest::Bytes(bytes) => (bytes, None),
            PublicationRequest::File => {
                let window = MultipartWindow::fitting(available).ok_or_else(|| {
                    backpressure("multipart upload buffers exceed available bytes")
                })?;
                (window.buffer_bytes(), Some(window))
            }
        };
        used.bytes += bytes;
        used.uploads += 1;
        #[cfg(test)]
        {
            used.peak_bytes = used.peak_bytes.max(used.bytes);
        }
        Ok(Arc::new(PublicationReservation {
            budget: Arc::clone(self),
            bytes,
            multipart,
        }))
    }
}

fn backpressure(reason: &str) -> TelemetryError {
    TelemetryError::ObjectStore(format!("S3 publication backpressure: {reason}"))
}

pub(super) struct PublicationReservation {
    budget: Arc<PublicationBudget>,
    bytes: usize,
    multipart: Option<MultipartWindow>,
}

impl PublicationReservation {
    pub(super) fn multipart_window(&self) -> MultipartWindow {
        self.multipart.unwrap_or(MultipartWindow::LEGACY)
    }

    pub(super) fn retain_payload(
        self: &Arc<Self>,
        bytes: Vec<u8>,
        released: Option<oneshot::Sender<()>>,
    ) -> Bytes {
        Bytes::from_owner(ReservedPayload {
            bytes,
            _reservation: Arc::clone(self),
            _released: released,
        })
    }
}

impl Drop for PublicationReservation {
    fn drop(&mut self) {
        let mut used = self
            .budget
            .used
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        used.bytes -= self.bytes;
        used.uploads -= 1;
        drop(used);
        self.budget.released.notify_all();
    }
}

struct ReservedPayload {
    bytes: Vec<u8>,
    // Provider and retry copies of Bytes retain the same allocation and charge.
    _reservation: Arc<PublicationReservation>,
    // Dropping the final payload owner also wakes the multipart slot waiter.
    _released: Option<oneshot::Sender<()>>,
}

impl AsRef<[u8]> for ReservedPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
