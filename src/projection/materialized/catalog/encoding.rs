//! Serialize directly into the selected directory's bounded object buffer.

use super::*;
use std::io::{self, ErrorKind, Write};

struct Frame {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for Frame {
    fn write(&mut self, chunk: &[u8]) -> io::Result<usize> {
        let len = self.bytes.len();
        if chunk.len() > self.limit - len {
            return Err(ErrorKind::WriteZero.into());
        }
        // Vec's normal growth can cross the object limit even for a valid
        // edit. Grow geometrically up to the space left after restart costs.
        if len + chunk.len() > self.bytes.capacity() {
            let next = self
                .bytes
                .capacity()
                .saturating_mul(2)
                .max(len + chunk.len());
            self.bytes
                .try_reserve_exact(next.min(self.limit) - len)
                .map_err(|_| ErrorKind::OutOfMemory)?;
        }
        self.bytes.extend_from_slice(chunk);
        Ok(chunk.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Directory {
    pub(super) fn encode(&self, budget: usize) -> Result<Option<Vec<u8>>, LokiApiError> {
        // Recovery and user edits both advance the revision. Preserve enough
        // space for wider offsets on all temporary triggers before writing.
        let Some(limit) = self.restart_growth().and_then(|n| budget.checked_sub(n)) else {
            return Ok(None);
        };
        if limit < blake3::OUT_LEN {
            return Ok(None);
        }
        let mut frame = Frame {
            bytes: Vec::new(),
            limit,
        };
        if frame.bytes.try_reserve_exact(limit.min(512)).is_err() {
            return Ok(None);
        }
        frame.bytes.resize(blake3::OUT_LEN, 0);
        if let Err(error) = serde_json::to_writer(&mut frame, self) {
            return match error.io_error_kind() {
                Some(ErrorKind::WriteZero | ErrorKind::OutOfMemory) => Ok(None),
                _ => Err(api_error(corrupt())),
            };
        }
        let (digest, body) = frame.bytes.split_at_mut(blake3::OUT_LEN);
        digest.copy_from_slice(blake3::hash(body).as_bytes());
        Ok(Some(frame.bytes))
    }
}
