//! Explicit import may use the ordinary LRU. A publisher may use only slack.

use super::*;

impl SsdObjectCache {
    /// Admit an immutable staging file to the SSD, evicting old chunks as needed.
    /// The publisher uses a separate, best-effort, non-evicting policy.
    pub fn admit_file(&self, artifact: &TierArtifact, source: &Path) -> TelemetryResult<()> {
        let source_metadata = hash_file(source)?;
        if source_metadata.bytes != artifact.bytes
            || source_metadata.content_digest != artifact.checksum
        {
            return Err(changed_artifact());
        }
        let mut file = File::open(source)
            .map_err(|error| storage_io("open SSD-cache admission source", error))?;
        let size = usize::try_from(artifact.bytes.min(self.config.chunk_bytes))
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        let mut buffer = vec![0; size];
        let object = object_id(&artifact.object_key, &artifact.checksum);
        let mut offset = 0;
        while offset < artifact.bytes {
            let len = (artifact.bytes - offset).min(size as u64);
            let bytes = &mut buffer[..len as usize];
            file.read_exact(bytes)
                .map_err(|error| storage_io("read SSD-cache admission source", error))?;
            let key = CacheKey::new(object, &(offset..offset + len));
            self.install_chunk(&key, bytes, Fill::Import)?;
            offset += len;
        }
        Ok(())
    }

    pub(super) fn has_space(&self, required: u64) -> bool {
        self.state.try_lock().is_ok_and(|state| {
            state.entries.len() < self.config.directory_limit()
                && required <= self.config.max_bytes.saturating_sub(state.used_bytes)
        })
    }

    fn fits_warm(&self, len: u64) -> bool {
        let chunks = len.div_ceil(self.config.chunk_bytes);
        // A tiny read granularity must not strand an uploader in a long loop
        // of optional file synchronizations.
        chunks <= 16
            && len <= self.config.max_read_bytes
            && self.has_space(len.saturating_add(chunks * CACHE_HEADER_BYTES as u64))
    }

    pub(in crate::tier) fn warm_bytes(
        &self,
        key: &str,
        checksum: &str,
        bytes: &[u8],
        spare: &impl Fn() -> usize,
    ) -> TelemetryResult<()> {
        if bytes.is_empty() || spare() == 0 || !self.fits_warm(bytes.len() as u64) {
            return Ok(());
        }
        let mut offset = 0;
        let size = usize::try_from(self.config.chunk_bytes).unwrap_or(usize::MAX);
        let object = object_id(key, checksum);
        for chunk in bytes.chunks(size) {
            if spare() == 0 {
                break;
            }
            let end = offset + chunk.len() as u64;
            let cache_key = CacheKey::new(object, &(offset..end));
            self.install_chunk(&cache_key, chunk, Fill::Warm)?;
            offset = end;
        }
        Ok(())
    }

    pub(in crate::tier) fn warm_file(
        &self,
        artifact: &TierArtifact,
        path: &Path,
        scratch: &mut Vec<u8>,
        spare: &impl Fn() -> usize,
    ) -> TelemetryResult<()> {
        // Read a small staged file once. Verify the same bytes that enter the
        // cache before exposing any part of them. Larger files stay on demand.
        if artifact.bytes == 0
            || artifact.bytes > spare().min(4 * 1024 * 1024) as u64
            || !self.fits_warm(artifact.bytes)
        {
            return Ok(());
        }
        let mut file =
            File::open(path).map_err(|error| storage_io("open published file", error))?;
        if file
            .metadata()
            .map_err(|error| storage_io("inspect published file", error))?
            .len()
            != artifact.bytes
        {
            return Err(changed_artifact());
        }
        let len = artifact.bytes as usize;
        scratch.clear();
        scratch.reserve_exact(len);
        scratch.resize(len, 0);
        file.read_exact(scratch)
            .map_err(|error| storage_io("read published file", error))?;
        if blake3::hash(scratch).to_hex().as_str() != artifact.checksum {
            return Err(changed_artifact());
        }
        self.warm_bytes(&artifact.object_key, &artifact.checksum, scratch, spare)
    }
}

fn changed_artifact() -> TelemetryError {
    TelemetryError::CorruptTier(
        "published artifact source changed before SSD-cache admission".into(),
    )
}
