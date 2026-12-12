//! Range authentication for existing immutable control objects.

use std::io::{self, BufRead, Read};
use std::mem::size_of;
use std::ops::Range;
use std::time::Instant;

use crate::production::ReadAdmission;
use crate::{TelemetryError, TelemetryResult};

use super::{TelemetryObjectStore, valid_checksum, validate_object_key};

#[derive(Clone, Copy)]
pub(super) struct LegacyControlLimits {
    /// Hard limit on the complete catalog-declared extent of one object.
    pub(super) max_object_bytes: u64,
    /// Maximum bytes in one exact provider range.
    pub(super) max_chunk_bytes: usize,
    /// Available work for this reader, including its digest table and range copies.
    /// The caller budgets its own decoder state and any simultaneously open objects.
    pub(super) max_work_bytes: usize,
    /// Shared absolute cutoff for initial authentication and subsequent reads.
    pub(super) deadline: Instant,
}

/// An authenticated catalog extent that can be parsed without materializing it.
/// A later read checks the digest of each fetched chunk before exposing it.
pub(super) struct VerifiedLegacyControl<'a, S: ?Sized> {
    store: &'a S,
    key: &'a str,
    bytes: u64,
    chunk_bytes: u64,
    hashes: Vec<blake3::Hash>,
    deadline: Instant,
}

impl<'a, S: TelemetryObjectStore + ?Sized> VerifiedLegacyControl<'a, S> {
    pub(super) fn verify(
        store: &'a S,
        key: &'a str,
        expected_bytes: u64,
        expected_blake3: &str,
        limits: LegacyControlLimits,
    ) -> TelemetryResult<Self> {
        validate_object_key(key)?;
        if expected_bytes == 0 || !valid_checksum(expected_blake3) {
            return Err(TelemetryError::CorruptTier(
                "legacy control object has invalid length or checksum".into(),
            ));
        }
        if expected_bytes > limits.max_object_bytes || limits.max_chunk_bytes == 0 {
            return Err(capacity_error());
        }
        let chunk_bytes = u64::try_from(limits.max_chunk_bytes)
            .unwrap_or(u64::MAX)
            .min(expected_bytes);
        let count =
            usize::try_from(expected_bytes.div_ceil(chunk_bytes)).map_err(|_| capacity_error())?;
        let chunk_capacity = usize::try_from(chunk_bytes).map_err(|_| capacity_error())?;
        // The provider may retain a transport buffer and a copy while handing
        // back a range. This also covers whole-object and per-chunk hash state.
        let scratch = chunk_capacity
            .saturating_mul(3)
            .saturating_add(2 * size_of::<blake3::Hasher>());
        check_work(count, scratch, limits.max_work_bytes)?;
        let deadline = ReadAdmission::current()
            .map_or(limits.deadline, |read| limits.deadline.min(read.deadline()));
        check_deadline(deadline)?;

        let mut hashes = Vec::new();
        hashes
            .try_reserve_exact(count)
            .map_err(|_| capacity_error())?;
        check_work(hashes.capacity(), scratch, limits.max_work_bytes)?;
        let mut verified = Self {
            store,
            key,
            bytes: expected_bytes,
            chunk_bytes,
            hashes,
            deadline,
        };
        // Authenticate the exact extent from the catalog. In particular, the
        // local adapter's metadata lookup would itself hash the physical file
        // with a separate buffer and would not honor this reader's work limit.
        let mut whole = blake3::Hasher::new();
        let mut offset = 0;
        while offset < expected_bytes {
            let range = verified.range_at(offset);
            offset = range.end;
            let bytes = verified.read_exact_range(range)?;
            whole.update(&bytes);
            verified.hashes.push(blake3::hash(&bytes));
        }
        check_deadline(deadline)?;
        if whole.finalize().to_hex().as_str() != expected_blake3 {
            return Err(TelemetryError::CorruptTier(
                "legacy control object checksum failed".into(),
            ));
        }
        Ok(verified)
    }

    /// Starts an ordered pass. The mutable borrow permits only one live chunk.
    pub(super) fn reader(&mut self) -> LegacyControlReader<'_, 'a, S> {
        LegacyControlReader {
            object: self,
            buffer: Vec::new(),
            position: 0,
            offset: 0,
            next_hash: 0,
            failure: None,
        }
    }

    fn range_at(&self, offset: u64) -> Range<u64> {
        offset..offset.saturating_add(self.chunk_bytes).min(self.bytes)
    }

    fn read_exact_range(&self, range: Range<u64>) -> TelemetryResult<Vec<u8>> {
        check_deadline(self.deadline)?;
        let expected = range.end - range.start;
        let bytes = self.store.get_range(self.key, range)?;
        check_deadline(self.deadline)?;
        if u64::try_from(bytes.len()).ok() != Some(expected) {
            return Err(TelemetryError::CorruptTier(
                "legacy control range returned an unexpected length".into(),
            ));
        }
        Ok(bytes)
    }
}

pub(super) struct LegacyControlReader<'reader, 'object, S: ?Sized> {
    object: &'reader mut VerifiedLegacyControl<'object, S>,
    buffer: Vec<u8>,
    position: usize,
    offset: u64,
    next_hash: usize,
    failure: Option<TelemetryError>,
}

impl<S: TelemetryObjectStore + ?Sized> LegacyControlReader<'_, '_, S> {
    /// Preserves the domain error after a consumer wraps the reader's I/O error.
    pub(super) fn failure(&self) -> Option<&TelemetryError> {
        self.failure.as_ref()
    }

    pub(super) fn take_failure(&mut self) -> Option<TelemetryError> {
        self.failure.take()
    }

    fn refill(&mut self) -> TelemetryResult<()> {
        // Release the old allocation before asking the provider for another range.
        self.buffer = Vec::new();
        self.position = 0;
        if self.offset == self.object.bytes {
            return Ok(());
        }
        let range = self.object.range_at(self.offset);
        let end = range.end;
        let bytes = self.object.read_exact_range(range)?;
        if self.object.hashes.get(self.next_hash) != Some(&blake3::hash(&bytes)) {
            return Err(TelemetryError::CorruptTier(
                "legacy control range checksum changed after verification".into(),
            ));
        }
        check_deadline(self.object.deadline)?;
        self.buffer = bytes;
        self.offset = end;
        self.next_hash += 1;
        Ok(())
    }
}

impl<S: TelemetryObjectStore + ?Sized> Read for LegacyControlReader<'_, '_, S> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        if output.is_empty() {
            return Ok(0);
        }
        let mut bytes = self.fill_buf()?;
        let copied = bytes.read(output)?;
        self.consume(copied);
        Ok(copied)
    }
}

impl<S: TelemetryObjectStore + ?Sized> BufRead for LegacyControlReader<'_, '_, S> {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if let Some(error) = self.failure() {
            return Err(as_io_error(error));
        }
        let ready = check_deadline(self.object.deadline).and_then(|()| {
            if self.position == self.buffer.len() {
                self.refill()
            } else {
                Ok(())
            }
        });
        if let Err(error) = ready {
            let io_error = as_io_error(&error);
            self.failure = Some(error);
            return Err(io_error);
        }
        Ok(&self.buffer[self.position..])
    }

    fn consume(&mut self, bytes: usize) {
        self.position = self.position.saturating_add(bytes).min(self.buffer.len());
    }
}

fn check_work(hashes: usize, scratch: usize, maximum: usize) -> TelemetryResult<()> {
    if hashes
        .saturating_mul(size_of::<blake3::Hash>())
        .saturating_add(scratch)
        > maximum
    {
        return Err(capacity_error());
    }
    Ok(())
}

fn capacity_error() -> TelemetryError {
    TelemetryError::InvalidQuery("native query capacity exceeded for legacy control object".into())
}

fn check_deadline(deadline: Instant) -> TelemetryResult<()> {
    if Instant::now() >= deadline {
        return Err(TelemetryError::QueryWorkerUnavailable(
            "legacy control read deadline exceeded".into(),
        ));
    }
    Ok(())
}

fn as_io_error(error: &TelemetryError) -> io::Error {
    let kind = match error {
        TelemetryError::CorruptTier(_) => io::ErrorKind::InvalidData,
        TelemetryError::QueryWorkerUnavailable(_) => io::ErrorKind::TimedOut,
        _ => io::ErrorKind::Other,
    };
    io::Error::new(kind, error.clone())
}

#[cfg(test)]
mod tests;
