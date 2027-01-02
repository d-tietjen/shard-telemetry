//! The placed encoder shares a byte allowance across live intermediate
//! buffers. Standalone codecs retain the existing unbounded call surface.
use std::io::{self, Cursor, Write};

use crate::{TelemetryError, TelemetryResult};
pub(crate) mod object;

// Keep the first limiting check through logger admission. The public codecs
// have always reported both limits as RecordTooLarge. No second encoding or
// unbounded size probe is needed to distinguish them.
#[derive(Debug)]
pub(crate) enum EncodeError {
    Capacity,
    FormatLimit,
    Other(TelemetryError),
}

impl EncodeError {
    // Use for calls constrained by a caller's remaining byte allowance.
    pub(crate) fn workspace(error: TelemetryError) -> Self {
        match error {
            TelemetryError::RecordTooLarge => Self::Capacity,
            other => Self::Other(other),
        }
    }

    pub(crate) fn into_telemetry(self) -> TelemetryError {
        match self {
            Self::Capacity | Self::FormatLimit => TelemetryError::RecordTooLarge,
            Self::Other(other) => other,
        }
    }
}

impl From<TelemetryError> for EncodeError {
    // Unbudgeted codec checks enforce format widths and fixed size limits.
    fn from(error: TelemetryError) -> Self {
        match error {
            TelemetryError::RecordTooLarge => Self::FormatLimit,
            other => Self::Other(other),
        }
    }
}

pub(crate) fn remaining(limit: usize, live: usize) -> TelemetryResult<usize> {
    if limit == usize::MAX {
        return Ok(limit);
    }
    limit
        .checked_sub(live)
        .filter(|n| *n != 0)
        .ok_or(TelemetryError::RecordTooLarge)
}

// MessagePack can expand a byte sequence, including an attribute stored
// as a sequence of high-valued u8s. Check each write before growing.
struct Limited {
    bytes: Vec<u8>,
    cap: usize,
    refused: bool,
}

impl Write for Limited {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let used = self.bytes.len();
        let needed = used.saturating_add(bytes.len());
        if needed > self.cap {
            self.refused = true;
            return Err(io::ErrorKind::WriteZero.into());
        }
        let old = self.bytes.capacity();
        if needed > old {
            // Large slices reserve exactly what they need. For repeated
            // small writes don't double away the space left for compression.
            let grow = old.clamp(128, 4096);
            let target = needed.max(old.saturating_add(grow)).min(self.cap);
            self.bytes
                .try_reserve_exact(target - used)
                .map_err(|_| io::ErrorKind::OutOfMemory)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

pub(crate) fn messagepack<T: serde::Serialize + ?Sized>(
    value: &T,
    limit: usize,
) -> TelemetryResult<Vec<u8>> {
    if limit == usize::MAX {
        return rmp_serde::to_vec(value)
            .map_err(|err| TelemetryError::CompressionFailed(err.to_string()));
    }
    let mut out = Limited {
        bytes: Vec::new(),
        cap: limit,
        refused: false,
    };
    rmp_serde::encode::write(&mut out, value).map_err(|err| {
        if out.refused {
            TelemetryError::RecordTooLarge
        } else {
            TelemetryError::CompressionFailed(err.to_string())
        }
    })?;
    Ok(out.bytes)
}

pub(crate) enum Prefix {
    None,
    Length,
    TagAndLength(u8),
}

pub(crate) fn packed<T: serde::Serialize + ?Sized>(
    value: &T,
    codec: &mut zstd::bulk::Compressor<'_>,
    limit: usize,
    prefix: Prefix,
) -> TelemetryResult<Vec<u8>> {
    let bytes = messagepack(value, limit)?;
    compressed(&bytes, codec, remaining(limit, bytes.capacity())?, prefix)
}

// The source is already charged. Give Zstd the remaining capacity. For a
// highly compressible block the usual compress_bound can exceed this space.
pub(crate) fn compressed(
    source: &[u8],
    codec: &mut zstd::bulk::Compressor<'_>,
    limit: usize,
    prefix: Prefix,
) -> TelemetryResult<Vec<u8>> {
    let header: usize = match prefix {
        Prefix::None => 0,
        Prefix::Length => 4,
        Prefix::TagAndLength(_) => 5,
    };
    let maximum = zstd::zstd_safe::compress_bound(source.len());
    let space = remaining(limit, header)?.min(maximum);
    let mut out = Vec::new();
    out.try_reserve_exact(header + space)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    if let Prefix::TagAndLength(tag) = prefix {
        out.push(tag);
    }
    if header != 0 {
        out.extend_from_slice(
            &u32::try_from(source.len())
                .map_err(|_| TelemetryError::RecordTooLarge)?
                .to_le_bytes(),
        );
    }
    let mut dest = Cursor::new(out);
    dest.set_position(header as u64);
    let written = codec.compress_to_buffer(source, &mut dest).map_err(|err| {
        if space < maximum {
            TelemetryError::RecordTooLarge
        } else {
            TelemetryError::CompressionFailed(err.to_string())
        }
    })?;
    let out = dest.into_inner();
    debug_assert_eq!(out.len(), header + written);
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expansion_and_compressed_output_share_a_single_limit() {
        let limit = 64 << 10;
        let mut codec = zstd::bulk::Compressor::new(1).expect("compressor");
        let description = "x".repeat(48 << 10);
        let raw = messagepack(&description, limit).expect("fits");
        let framed = compressed(&raw, &mut codec, limit - raw.capacity(), Prefix::Length)
            .expect("compressible");
        assert!(raw.capacity() + framed.capacity() <= limit);
        assert_eq!(
            framed[4..],
            codec.compress(&raw).expect("same compressed bytes")
        );
        assert_eq!(&framed[..4], &(raw.len() as u32).to_le_bytes());
        assert!(matches!(
            compressed(&raw, &mut codec, 5, Prefix::Length),
            Err(TelemetryError::RecordTooLarge)
        ));
        let bytes = vec![0xff_u8; 48 << 10];
        assert!(matches!(
            messagepack(&bytes, limit),
            Err(TelemetryError::RecordTooLarge)
        ));
        eprintln!(
            "scratch {} bytes, serialized {} + output {}, larger representation refused",
            limit,
            raw.capacity(),
            framed.capacity()
        );
    }
}
