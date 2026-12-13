//! Keep large metric indexes on the spool, preserving the signal index wire format.
use super::*;

pub(crate) enum SignalRecovery {
    Inline(Vec<u8>),
    Staged { entries: usize, bytes: usize },
}

impl SignalRecovery {
    pub(crate) fn stage_metric(
        directory: &Path,
        entries: usize,
        encode: impl FnOnce(&mut std::io::BufWriter<&mut File>) -> std::io::Result<()>,
    ) -> TelemetryResult<Self> {
        let mut bytes = 0;
        write_atomically(&directory.join("signal.index"), |file| {
            // The exact MessagePack length is only known after encoding. Fill
            // it in before hashing, while the file is still private.
            file.write_all(&[0; SIGNAL_INDEX_HEADER_BYTES])?;
            {
                let mut writer = std::io::BufWriter::with_capacity(64 * 1024, &mut *file);
                encode(&mut writer)?;
                writer.flush()?;
            }
            let len = file.stream_position()? - SIGNAL_INDEX_HEADER_BYTES as u64;
            bytes = usize::try_from(len).map_err(std::io::Error::other)?;
            file.rewind()?;
            file.write_all(SIGNAL_INDEX_MAGIC)?;
            file.write_all(&[TelemetrySignal::Metrics as u8, 0, 0, 0])?;
            file.write_all(&len.to_le_bytes())?;
            file.rewind()?;
            let mut hash = blake3::Hasher::new();
            hash.update_reader(&mut *file)?;
            file.write_all(hash.finalize().as_bytes())
        })?;
        Ok(Self::Staged { entries, bytes })
    }
}
