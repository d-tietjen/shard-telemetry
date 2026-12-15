//! Reconstruct complete indexed appends from a selected immutable log group.
//! The original checkpoint certifies every input append. It is never advanced.
use super::*;
use crate::ingest_pack::{compress_structural, decompress_scan_frame};
use crate::stripe::IndexedFrameAppend;
use crate::tier_ingest::{TierIngestIndexReader, write_tier_ingest_group};
use bytes::Bytes;
use shard_stream_core::{LogicalOffset, PlacementSequence};
use shard_stream_engine::DurableSinkCheckpoint;

struct Spool {
    payload: PathBuf,
    index: PathBuf,
}

impl Spool {
    fn new(dir: &Path) -> Self {
        // The embedded data directory is exclusively leased to this reader.
        // One fixed pair bounds residue after a crash and is truncated on retry.
        Self {
            payload: dir.join("repack.payload"),
            index: dir.join("repack.sltqix"),
        }
    }

    fn artifacts(&self) -> Vec<TierArtifactSource> {
        vec![
            TierArtifactSource {
                kind: TierArtifactKind::PayloadPack,
                name: "payload.pack".into(),
                path: self.payload.clone(),
            },
            TierArtifactSource {
                kind: TierArtifactKind::QueryIndex,
                name: "query-index.sltqix".into(),
                path: self.index.clone(),
            },
        ]
    }
}

impl Drop for Spool {
    fn drop(&mut self) {
        for path in [&self.payload, &self.index] {
            let _ = fs::remove_file(path);
        }
    }
}

struct Input {
    appends: Vec<IndexedFrameAppend>,
    summaries: Vec<(u64, u64)>,
}

impl Input {
    fn read(
        manifest: &TierGroupManifest,
        partition: TopicPartition,
        index: &[u8],
        payload: Bytes,
        work: NativeQueryWorkLimits,
        mut spare: usize,
    ) -> TelemetryResult<Option<Self>> {
        let headers = manifest
            .blocks
            .len()
            .saturating_mul(size_of::<IndexedFrameAppend>() + size_of::<(u64, u64)>());
        let Some(remaining) = spare.checked_sub(headers) else {
            return Ok(None);
        };
        spare = remaining;
        let mut reader = TierIngestIndexReader::cached(index, work, false)?;
        let checkpoint = DurableSinkCheckpoint {
            topic_partition: partition,
            next_placement_sequence: PlacementSequence::new(
                manifest.checkpoint.next_placement_sequence,
            ),
            next_offset: LogicalOffset::new(manifest.checkpoint.next_offset),
        };
        let mut appends = Vec::with_capacity(manifest.blocks.len());
        let mut summaries = Vec::with_capacity(manifest.blocks.len());
        let mut frames = Vec::new();
        let mut structural = Vec::new();
        for block in &manifest.blocks {
            let decoded = reader.read_repack_frame(block)?;
            if let Some(summary) = decoded.summary {
                summary.validate(&decoded.frame.index)?;
                summaries.push((block.first_offset, block.last_offset));
            }
            let cold = decoded.frame;
            // Reserve restored structural data, a compressed copy, decoded
            // indexes, frame headers and vector growth before retaining a frame.
            let cost = cold
                .structural_bytes
                .saturating_mul(3)
                .saturating_add(cold.index.cache_bytes())
                .saturating_add(decoded.tenant.len())
                .saturating_add(1024);
            let Some(remaining) = spare.checked_sub(cost) else {
                return Ok(None);
            };
            spare = remaining;
            let start =
                usize::try_from(cold.payload_offset).map_err(|_| TelemetryError::RecordTooLarge)?;
            let end = usize::try_from(
                cold.payload_offset
                    .checked_add(cold.payload_bytes)
                    .ok_or(TelemetryError::RecordTooLarge)?,
            )
            .map_err(|_| TelemetryError::RecordTooLarge)?;
            if end > payload.len() || checksum_bytes(&payload[start..end]) != cold.payload_checksum
            {
                return Err(TelemetryError::CorruptTier(
                    "repack input frame checksum mismatch".into(),
                ));
            }
            let mut frame = cold.with_payload(payload.slice(start..end));
            if frame.templates.is_some() {
                // The encoder's plain fallback cannot reference the retired
                // dictionary. Restore the independent source representation.
                decompress_scan_frame(&frame, &mut structural)?;
                frame.compressed = compress_structural(&structural)?.into();
                frame.templates = None;
            }
            frames.push(frame);
            if decoded.last_in_append {
                appends.push(IndexedFrameAppend {
                    tenant: Arc::from(decoded.tenant),
                    first_offset: decoded.first_offset,
                    last_offset: decoded.last_offset,
                    record_count: decoded.record_count,
                    frames: std::mem::take(&mut frames),
                    next_checkpoint: Some(checkpoint),
                });
            }
        }
        reader.finish()?;
        Ok(Some(Self { appends, summaries }))
    }

    /// A regrouped frame covering any previously summarized append must
    /// still support summary reads. Reject optional encoder fallbacks here.
    fn accepts(
        &self,
        path: &Path,
        blocks: &[TierBlockEntry],
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<bool> {
        let bytes = fs::metadata(path)
            .map_err(|error| storage_io("stat repacked index", error))?
            .len();
        if bytes > work.max_control_object_bytes as u64 {
            return Ok(false);
        }
        let encoded = fs::read(path).map_err(|error| storage_io("read repacked index", error))?;
        let mut reader = TierIngestIndexReader::cached(&encoded, work, false)?;
        let mut summaries = self.summaries.as_slice();
        let mut rows = 0u64;
        for block in blocks {
            let decoded = reader.read_repack_frame(block)?;
            if let Some(summary) = decoded.summary {
                summary.validate(&decoded.frame.index)?;
            }
            while summaries
                .first()
                .is_some_and(|&(_, end)| end < block.first_offset)
            {
                summaries = &summaries[1..];
            }
            if decoded.summary.is_none()
                && summaries
                    .first()
                    .is_some_and(|&(start, _)| start <= block.last_offset)
            {
                return Ok(false);
            }
            rows = rows.saturating_add(u64::from(block.record_count));
        }
        reader.finish()?;
        Ok(rows
            == self
                .appends
                .iter()
                .map(|append| u64::from(append.record_count))
                .sum::<u64>())
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    pub(crate) fn repack(
        &mut self,
        item: Candidate,
        queue: &Queue,
        directory: &Path,
    ) -> TelemetryResult<Outcome> {
        self.reconcile_deferred_selection()?;
        if self.partition != item.partition
            || self.partition.topic_id != TelemetrySignal::Logs.topic_id()
            || self.root.generation != item.generation
        {
            return Ok(Outcome::Stale);
        }
        if queue.busy() {
            return Ok(Outcome::Deferred);
        }
        let Some(page_index) = self.root.pages.iter().position(|page| {
            (page.first_group_sequence..=page.last_group_sequence).contains(&item.sequence)
        }) else {
            return Ok(Outcome::Stale);
        };
        let reference = &self.root.pages[page_index];
        // Separate control, resident input and encoder allowances. Leave
        // space for page/root copies and publication metadata throughout.
        let mut work = queue.work;
        work.max_control_object_bytes = work.max_control_object_bytes.min(queue.bytes / 32);
        let control = work.max_control_object_bytes as u64;
        // Five superseded objects belong to this replacement. Leave room
        // for the writer to retire its next root and last page immediately.
        if self.root.retired_objects.len().saturating_add(7) > self.config.max_retired_objects
            || self.config.transaction_lease.as_millis() == 0
            || reference.page_bytes > control
            || item.payload > (queue.bytes / 16) as u64
        {
            return Ok(Outcome::Skipped);
        }
        let catalog = CatalogRecoveryBudget::new(queue.bytes / 8, 1)?;
        if catalog.retain_root(self).is_err() {
            return Ok(Outcome::Skipped);
        }
        self.verify_current_pointer()?;
        let page = {
            let bytes = self.store.get(&reference.page_key, reference.page_bytes)?;
            match catalog.check_json(&bytes, "repack page") {
                Err(TelemetryError::InvalidConfiguration(_)) => return Ok(Outcome::Skipped),
                result => result?,
            }
            self.decode_page(reference, &bytes)?
        };
        let Some(group_index) = page
            .groups
            .iter()
            .position(|group| group.group_sequence == item.sequence)
        else {
            return Ok(Outcome::Stale);
        };
        let entry = &page.groups[group_index];
        if entry.manifest_bytes > control
            || entry.payload_bytes != item.payload
            || entry.block_count as usize > (queue.bytes / 32) / size_of::<TierBlockEntry>()
        {
            return Ok(Outcome::Skipped);
        }
        let manifest = {
            let bytes = self.store.get(&entry.manifest_key, entry.manifest_bytes)?;
            let scratch = compact_manifest::recovery_scratch(entry, &bytes)?;
            if catalog.check(scratch, "repack manifest").is_err() {
                return Ok(Outcome::Skipped);
            }
            self.decode_group(entry, &bytes)?
        };
        let (Some(payload), Some(index)) = (
            manifest.artifact(TierArtifactKind::PayloadPack),
            manifest.artifact(TierArtifactKind::QueryIndex),
        ) else {
            return Ok(Outcome::Skipped);
        };
        if manifest.artifacts.len() != 2 || index.bytes > control || payload.bytes != item.payload {
            return Ok(Outcome::Skipped);
        }
        let old_bytes = entry.manifest_bytes + index.bytes + payload.bytes;
        let old_keys = vec![
            entry.manifest_key.clone(),
            payload.object_key.clone(),
            index.object_key.clone(),
        ];
        let Some(input) = Input::read(
            &manifest,
            self.partition,
            &self.read_artifact(index, index.bytes)?,
            self.read_artifact(payload, payload.bytes)?.into(),
            work,
            queue.bytes / 4,
        )?
        else {
            return Ok(Outcome::Skipped);
        };
        if queue.busy() {
            return Ok(Outcome::Interrupted);
        }
        let spool = Spool::new(directory);
        let blocks = write_tier_ingest_group(
            &input.appends,
            &spool.payload,
            &spool.index,
            Some((work, queue.bytes / 4)),
            None,
        )?;
        #[cfg(test)]
        eprintln!(
            "repack encoded old_blocks={} new_blocks={} old_payload={} new_payload={} old_summaries={}",
            manifest.blocks.len(),
            blocks.len(),
            payload.bytes,
            blocks.iter().map(|block| block.payload_bytes).sum::<u64>(),
            input.summaries.len()
        );
        if !input.accepts(&spool.index, &blocks, work)? {
            #[cfg(test)]
            eprintln!("repack declined replacement coverage");
            return Ok(Outcome::Skipped);
        }
        drop(input);
        #[cfg(test)]
        if let Some((ready, resume)) = queue.pause.lock().expect("test interleaving").take() {
            let _ = ready.send(());
            let _ = resume.recv_timeout(Duration::from_secs(15));
        }
        let source = TierGroupSource {
            group_sequence: item.sequence,
            checkpoint: entry.checkpoint,
            artifacts: spool.artifacts(),
            blocks,
        };
        let trial = Replacement {
            old_billable: queue
                .policy
                .billable([entry.manifest_bytes, index.bytes, payload.bytes]),
            page,
            page_index,
            group_index,
            old_keys,
            old_bytes,
            item,
            queue,
        };
        match self.publish_transaction(source, None, false, Some(trial), Vec::new())? {
            Some(selected) => Ok(Outcome::Published(old_bytes - selected.group_bytes())),
            None if queue.busy() => Ok(Outcome::Interrupted),
            None => Ok(Outcome::Skipped),
        }
    }
}
