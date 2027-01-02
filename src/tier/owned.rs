//! A sealed payload can accompany a file-backed index or an entirely owned pair.

use super::*;
use bytes::Bytes;

pub(crate) struct StagedGroup {
    pub(crate) source: TierGroupSource,
    pub(crate) payload: Option<SealedPack>,
    // An owned index requires an owned payload. No path is opened for this pair.
    pub(super) index: Option<Vec<u8>>,
}

impl StagedGroup {
    pub(crate) fn with_payload(source: TierGroupSource, payload: Option<SealedPack>) -> Self {
        Self {
            source,
            payload,
            index: None,
        }
    }

    pub(crate) fn in_memory(
        signal: TelemetrySignal,
        sequence: u64,
        checkpoint: TierCheckpoint,
        blocks: Vec<TierBlockEntry>,
        payload: SealedPack,
        index: Vec<u8>,
    ) -> Self {
        let (data_name, index_name) = if signal == TelemetrySignal::Logs {
            ("payload.pack", "query-index.sltqix")
        } else {
            ("signal.payload", "signal.index")
        };
        let descriptor = |kind, name: &str| TierArtifactSource {
            kind,
            name: name.to_owned(),
            path: PathBuf::new(),
        };
        let source = TierGroupSource {
            group_sequence: sequence,
            checkpoint,
            blocks,
            artifacts: vec![
                descriptor(TierArtifactKind::PayloadPack, data_name),
                descriptor(TierArtifactKind::QueryIndex, index_name),
            ],
        };
        Self {
            source,
            payload: Some(payload),
            index: Some(index),
        }
    }
}

impl From<TierGroupSource> for StagedGroup {
    fn from(source: TierGroupSource) -> Self {
        Self {
            source,
            payload: None,
            index: None,
        }
    }
}

// Includes the source handle, any Arc-backed signal wrapper, and both the
// provider body and its retry/release handles. One multipart window at a
// time can reference any frame. The fixed job allowance pays for its fence.
const HANDLE_BYTES: usize = 256;

#[derive(Clone, Copy)]
pub(crate) struct PackPlan<'a> {
    store: &'a SharedTelemetryObjectStore,
    allowance: usize,
}

impl SharedTelemetryObjectStore {
    pub(crate) fn plan_pack(
        &self,
        warm: bool,
        reserve: impl FnOnce() -> usize,
    ) -> Option<PackPlan<'_>> {
        // Cache warming needs the original files. A custom store always gets
        // its existing file contract, even if the user configured an endpoint.
        if warm || !self.can_upload_chunks() {
            return None;
        }
        let allowance = reserve();
        (allowance > 0).then_some(PackPlan {
            store: self,
            allowance,
        })
    }
}

impl PackPlan<'_> {
    pub(crate) fn begin(self, blocks: usize) -> Option<SealedPack> {
        let handles = blocks.checked_mul(HANDLE_BYTES)?;
        if blocks == 0 || handles > self.allowance {
            return None;
        }
        let mut chunks = Vec::new();
        chunks.try_reserve_exact(blocks).ok()?;
        Some(SealedPack {
            store: self.store.clone(),
            chunks,
            charge: handles,
            allowance: self.allowance,
        })
    }
}

pub(crate) struct SealedPack {
    store: SharedTelemetryObjectStore,
    chunks: Vec<Bytes>,
    charge: usize,
    allowance: usize,
}

impl SealedPack {
    pub(crate) fn charge(&self) -> usize {
        self.charge
    }

    // Resident frames are already funded by their stripe. New compressed
    // outputs must fit at allocation capacity, even if their length is tiny.
    pub(crate) fn retain(&mut self, extra: usize, chunk: impl FnOnce() -> Bytes) -> bool {
        let Some(remaining) = (self.allowance - self.charge).checked_sub(extra) else {
            return false;
        };
        if self.chunks.len() == self.chunks.capacity() {
            // The owner cannot know the number of winning groups until
            // compaction finishes. Grow only within the unused grant and
            // charge spare slots too. Spill before taking the next buffer.
            let slots = self.chunks.len().min(remaining / HANDLE_BYTES);
            if slots == 0 || self.chunks.try_reserve_exact(slots).is_err() {
                return false;
            }
            self.charge += slots * HANDLE_BYTES;
        }
        self.charge += extra;
        self.chunks.push(chunk());
        true
    }

    pub(crate) fn into_chunks(self) -> Vec<Bytes> {
        self.chunks
    }

    pub(super) fn metadata(&self) -> TelemetryResult<ObjectMetadata> {
        let mut hash = blake3::Hasher::new();
        let mut bytes = 0u64;
        for chunk in &self.chunks {
            hash.update(chunk);
            bytes = bytes
                .checked_add(chunk.len() as u64)
                .ok_or(TelemetryError::RecordTooLarge)?;
        }
        let content_digest = hash.finalize().to_hex().to_string();
        Ok(ObjectMetadata {
            bytes,
            version_token: content_digest.clone(),
            content_digest,
        })
    }

    pub(super) fn upload(
        self,
        key: &str,
        expected: &ObjectMetadata,
    ) -> TelemetryResult<ObjectMetadata> {
        self.store.put_chunks(key, self.chunks, expected)
    }
}
