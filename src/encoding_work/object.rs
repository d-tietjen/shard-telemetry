//! The diskless writer cannot loan an arbitrary heap to a native compressor.
//! Emit the ordinary formats' literal representations. Neither emitter creates
//! a codec context, a history window, or a table proportional to its input.
use std::io::{self, Write};

use crate::{TelemetryError, TelemetryResult};

// Keep the producer's Vec in the work allowance until this allocation
// completes. Each block has its own Arc header and trailing alignment.
pub(crate) fn retain_block(
    bytes: Vec<u8>,
    left: &mut usize,
) -> TelemetryResult<std::sync::Arc<[u8]>> {
    *left = left
        .checked_sub(crate::telemetry::arc_slice_bytes(bytes.len()))
        .ok_or(TelemetryError::RecordTooLarge)?;
    Ok(bytes.into())
}

pub(crate) fn reserve<T>(count: usize, left: &mut usize) -> TelemetryResult<Vec<T>> {
    let bytes = count
        .checked_mul(size_of::<T>())
        .ok_or(TelemetryError::RecordTooLarge)?;
    *left = left
        .checked_sub(bytes)
        .ok_or(TelemetryError::RecordTooLarge)?;
    let mut result = Vec::new();
    result
        .try_reserve_exact(count)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    let extra = (result.capacity() - count)
        .checked_mul(size_of::<T>())
        .ok_or(TelemetryError::RecordTooLarge)?;
    *left = left
        .checked_sub(extra)
        .ok_or(TelemetryError::RecordTooLarge)?;
    Ok(result)
}

// Standalone Pco v3, wrapped v4.1, uniform u64, no size hint. Each chunk
// contains one Classic page, no delta, ANS log zero and one bin starting at
// zero with 64 offset bits. This is also in the bounded timestamp reader's
// accepted subset. All multi-byte words and bit fields are little endian.
pub(crate) fn numbers(values: &[u64], limit: usize) -> TelemetryResult<Vec<u8>> {
    const HEADER: &[u8] = b"pco!\x03\x02\x00\x04\x01";
    const CHUNK: usize = 1 << 24;
    const META: u128 = (1 << 12) | (64 << 91);
    let len = values
        .len()
        .saturating_mul(8)
        .saturating_add(values.len().div_ceil(CHUNK) * 17)
        .saturating_add(HEADER.len() + 1);
    let mut left = limit;
    let mut bytes = reserve(len, &mut left)?;
    bytes.extend_from_slice(HEADER);
    for chunk in values.chunks(CHUNK) {
        bytes.push(2);
        bytes.extend_from_slice(&((chunk.len() - 1) as u32).to_le_bytes()[..3]);
        bytes.extend_from_slice(&META.to_le_bytes()[..13]);
        for value in chunk {
            bytes.extend_from_slice(&value.to_le_bytes());
        }
    }
    bytes.push(0);
    debug_assert_eq!(bytes.len(), len);
    Ok(bytes)
}

struct Count(usize);

impl Write for Count {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0 = self
            .0
            .checked_sub(buf.len())
            .ok_or(io::ErrorKind::WriteZero)?;
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

// All writer sidecars use concrete, known-length sequences. Counting and
// writing borrow the same immutable values and use the same Serde settings.
pub(crate) fn measure<T: serde::Serialize + ?Sized>(
    value: &T,
    limit: usize,
) -> TelemetryResult<usize> {
    let mut count = Count(limit);
    rmp_serde::encode::write(&mut count, value).map_err(|_| TelemetryError::RecordTooLarge)?;
    Ok(limit - count.0)
}

const BLOCK: usize = 128 << 10;

// Zstandard, four-byte content size, at most 128 KiB of window. A raw block
// header is emitted only as its data arrives, even across Serde calls.
struct Frame {
    out: Vec<u8>,
    left: usize,
    block: usize,
}

impl Frame {
    fn new(size: usize, prefix: &[u8], limit: usize) -> TelemetryResult<Self> {
        let content = u32::try_from(size).map_err(|_| TelemetryError::RecordTooLarge)?;
        let bytes = size
            .saturating_add(10 + 3 * size.div_ceil(BLOCK).max(1))
            .saturating_add(prefix.len());
        let mut left = limit;
        let mut out = reserve(bytes, &mut left)?;
        out.extend_from_slice(prefix);
        let window = size.clamp(1024, BLOCK).next_power_of_two();
        let descriptor = ((window.ilog2() - 10) as u8) << 3;
        out.extend_from_slice(&[0x28, 0xb5, 0x2f, 0xfd, 0x80, descriptor]);
        out.extend_from_slice(&content.to_le_bytes());
        if size == 0 {
            out.extend_from_slice(&[1, 0, 0]);
        }
        Ok(Self {
            out,
            left: size,
            block: 0,
        })
    }

    fn finish(self) -> TelemetryResult<Vec<u8>> {
        if self.left != 0 {
            return Err(TelemetryError::RecordTooLarge);
        }
        Ok(self.out)
    }
}

impl Write for Frame {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        if buf.len() > self.left {
            return Err(io::ErrorKind::WriteZero.into());
        }
        if self.block == 0 && !buf.is_empty() {
            self.block = self.left.min(BLOCK);
            let header = ((self.block as u32) << 3) | u32::from(self.left == self.block);
            self.out.extend_from_slice(&header.to_le_bytes()[..3]);
        }
        let n = self.block.min(buf.len());
        self.out.extend_from_slice(&buf[..n]);
        self.left -= n;
        self.block -= n;
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn frame(source: &[u8], limit: usize) -> TelemetryResult<Vec<u8>> {
    let mut frame = Frame::new(source.len(), &[], limit)?;
    frame
        .write_all(source)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    frame.finish()
}

pub(crate) fn packed<T: serde::Serialize + ?Sized>(
    value: &T,
    size: usize,
    prefix: &[u8],
    limit: usize,
) -> TelemetryResult<Vec<u8>> {
    let mut frame = Frame::new(size, prefix, limit)?;
    rmp_serde::encode::write(&mut frame, value).map_err(|_| TelemetryError::RecordTooLarge)?;
    frame.finish()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn object_codec_charges_each_retained_arc_including_padding() {
        let word = size_of::<usize>();
        for len in 1..=2 * word {
            let size = (2 * word + len).next_multiple_of(word);
            let mut left = 2 * size - 1;
            let first = vec![7; len];
            let second = first.clone();
            let observed = allocation_counter::measure(|| {
                let block = retain_block(first, &mut left).expect("first fits");
                assert_eq!(left, size - 1);
                assert!(matches!(
                    retain_block(second, &mut left),
                    Err(TelemetryError::RecordTooLarge)
                ));
                assert_eq!(block.len(), len);
            });
            assert_eq!(observed.bytes_total, size as u64);
            assert_eq!(left, size - 1);
        }
    }

    #[test]
    fn object_codec_literals_fit_exactly_and_use_ordinary_readers() {
        for size in [0, 1, BLOCK - 1, BLOCK, BLOCK + 1, 2 * BLOCK + 17] {
            let raw = (0..size).map(|i| i as u8).collect::<Vec<_>>();
            let len = size + 10 + 3 * size.div_ceil(BLOCK).max(1);
            let observed = allocation_counter::measure(|| {
                let bytes = frame(&raw, len).expect("exact fit");
                assert_eq!(bytes.capacity(), len);
                assert!(frame(&raw, len - 1).is_err());
            });
            assert_eq!(observed.bytes_total, len as u64);
            let bytes = frame(&raw, len).expect("frame");
            assert_eq!(zstd::bulk::decompress(&bytes, size).expect("reader"), raw);
        }
        let values = [0, 1, 17, u64::MAX, 0, 1 << 63].repeat(260);
        let len = 27 + 8 * values.len();
        let bytes = numbers(&values, len).expect("exact fit");
        assert!(numbers(&values, len - 1).is_err());
        assert_eq!(
            pco::standalone::simple_decompress::<u64>(&bytes).expect("reader"),
            values
        );
        assert!(pco::standalone::simple_decompress::<u64>(&bytes[..len - 1]).is_err());
    }
}
