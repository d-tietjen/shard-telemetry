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
    // The idle allocation counts against the same cap as all active bodies.
    idle: Vec<u8>,
}

pub(super) struct PublicationBudget {
    limits: S3ObjectStorePublicationLimits,
    used: Mutex<UsedPublicationCapacity>,
    released: Condvar,
    wait_timeout: Duration,
    file_lane: Option<usize>,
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
            file_lane: None,
        })
    }

    /// Embedded publishers already budget the queue and staging separately.
    /// Each worker has room for one retryable file body or one part at a time.
    pub(super) fn restrict_transfers(
        &mut self,
        workers: usize,
        bytes: usize,
    ) -> TelemetryResult<()> {
        if workers == 0
            || workers > self.limits.max_concurrent_uploads
            || bytes > self.limits.max_upload_bytes
            || bytes / workers < MULTIPART_CHUNK_BYTES
        {
            return Err(TelemetryError::InvalidConfiguration(
                "insufficient embedded S3 transfer capacity".into(),
            ));
        }
        self.limits.max_concurrent_uploads = workers;
        self.limits.max_upload_bytes = bytes;
        self.file_lane = Some((bytes / workers).min(MultipartWindow::LEGACY.buffer_bytes()));
        Ok(())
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
            PublicationRequest::File => self
                .file_lane
                .unwrap_or(S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES),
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
            PublicationRequest::File if self.file_lane.is_some() => (minimum_bytes, None),
            PublicationRequest::File => {
                let window = MultipartWindow::fitting(available).ok_or_else(|| {
                    backpressure("multipart upload buffers exceed available bytes")
                })?;
                (window.buffer_bytes(), Some(window))
            }
        };
        let buffer = if matches!(request, PublicationRequest::File) && used.idle.capacity() <= bytes
        {
            std::mem::take(&mut used.idle)
        } else {
            if used.idle.capacity() > available - bytes {
                used.idle = Vec::new();
            }
            Vec::new()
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
            buffer: Mutex::new(buffer),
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
    buffer: Mutex<Vec<u8>>,
}

impl PublicationReservation {
    pub(super) fn file_limit(&self) -> usize {
        self.bytes
    }

    pub(super) fn serial_parts(&self) -> bool {
        self.budget.file_lane.is_some()
    }

    pub(super) fn file_buffer(&self, size: usize) -> Vec<u8> {
        let mut buffer =
            std::mem::take(&mut *self.buffer.lock().unwrap_or_else(PoisonError::into_inner));
        // Drop an undersized backing allocation before acquiring a larger one.
        if buffer.capacity() < size {
            drop(buffer);
            return vec![0; size];
        }
        buffer.resize(size, 0);
        buffer
    }

    pub(super) fn discard_buffer(&self) {
        *self.buffer.lock().unwrap_or_else(PoisonError::into_inner) = Vec::new();
    }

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
            reservation: Arc::clone(self),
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
        let buffer = self
            .buffer
            .get_mut()
            .unwrap_or_else(PoisonError::into_inner);
        if buffer.capacity() > used.idle.capacity() {
            used.idle = std::mem::take(buffer);
        } else {
            // Release the losing allocation before another worker can spend
            // the returned capacity.
            drop(std::mem::take(buffer));
        }
        used.bytes -= self.bytes;
        used.uploads -= 1;
        drop(used);
        self.budget.released.notify_all();
    }
}

struct ReservedPayload {
    bytes: Vec<u8>,
    // Provider and retry copies of Bytes retain the same allocation and charge.
    reservation: Arc<PublicationReservation>,
    // Dropping the final payload owner also wakes the multipart slot waiter.
    _released: Option<oneshot::Sender<()>>,
}

impl Drop for ReservedPayload {
    fn drop(&mut self) {
        // A pipelined multipart reader needs its entire window. Only recycle
        // a complete file body or the one outstanding part of a serial reader.
        if self._released.is_none() || self.reservation.serial_parts() {
            *self
                .reservation
                .buffer
                .lock()
                .unwrap_or_else(PoisonError::into_inner) = std::mem::take(&mut self.bytes);
        }
    }
}

impl AsRef<[u8]> for ReservedPayload {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
