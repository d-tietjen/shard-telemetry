//! Visit existing V1 catalog controls with bounded ordered parsing.

use std::io::BufRead;
use std::time::Instant;

use serde::de::IgnoredAny;

use super::legacy_control::{LegacyControlLimits, VerifiedLegacyControl};
use super::legacy_json::LegacyJson;
use super::*;

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    pub(super) fn for_each_legacy_page_group(
        &self,
        reference: &CatalogPageRef,
        work: crate::NativeQueryWorkLimits,
        deadline: Instant,
        visit: impl FnMut(&CatalogGroupEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        reference.validate()?;
        let plan = LegacyCatalogPlan::new(self.config, work, deadline);
        let mut verified = VerifiedLegacyControl::verify(
            &self.store,
            &reference.page_key,
            reference.page_bytes,
            &reference.page_checksum,
            plan.range,
        )?;
        let check = PageCheck {
            reference,
            shard_id: self.shard_id,
            partition: self.partition,
            groups_per_page: self.config.groups_per_page,
        };
        // Validate the complete page before any callback can load a manifest.
        // The second pass exposes only bytes authenticated against the first.
        check.visit(verified.reader(), plan.value_bytes, |_| Ok(()))?;
        check.visit(verified.reader(), plan.value_bytes, visit)
    }

    pub(super) fn open_large_query_manifest<'a>(
        &'a self,
        entry: &'a CatalogGroupEntry,
        work: crate::NativeQueryWorkLimits,
        deadline: Instant,
    ) -> TelemetryResult<QueryGroupLayout<'a, S>> {
        entry.validate()?;
        let plan = LegacyCatalogPlan::new(self.config, work, deadline);
        let mut verified = VerifiedLegacyControl::verify(
            &self.store,
            &entry.manifest_key,
            entry.manifest_bytes,
            &entry.manifest_checksum,
            plan.range,
        )?;
        if compact_manifest::compact(entry) {
            return compact_manifest::CompactGroup::open(
                self,
                entry,
                compact_manifest::Body::Ranges(verified),
                plan.artifact_bytes.saturating_mul(2),
            )
            .map(QueryGroupLayout::Compact);
        }
        let artifacts = validate_manifest(
            self,
            entry,
            LegacyJson::new(verified.reader(), plan.value_bytes),
            plan.artifact_bytes,
        )?;

        Ok(QueryGroupLayout::Legacy(LegacyQueryManifest {
            verified,
            artifacts,
            value_bytes: plan.value_bytes,
        }))
    }
}

pub(crate) struct LegacyQueryManifest<'a, S> {
    verified: VerifiedLegacyControl<'a, S>,
    pub(super) artifacts: Vec<TierArtifact>,
    value_bytes: usize,
}

impl<S: TelemetryObjectStore> LegacyQueryManifest<'_, S> {
    pub(super) fn visit_blocks(
        &mut self,
        mut visit: impl FnMut(&[TierArtifact], &TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        // The authenticated pass validated every descriptor and the artifacts
        // that follow them in the original V1 field order.
        let artifacts = &self.artifacts;
        let mut input = LegacyJson::new(self.verified.reader(), self.value_bytes);
        input.object(|field, input| match field {
            "blocks" => input.array(|input| {
                let block: TierBlockEntry = input.value()?;
                visit(artifacts, &block)
            }),
            "artifacts" => input.array(|input| input.value::<IgnoredAny>().map(drop)),
            _ => input.value::<IgnoredAny>().map(drop),
        })?;
        input.finish()
    }
}

struct LegacyCatalogPlan {
    range: LegacyControlLimits,
    value_bytes: usize,
    artifact_bytes: usize,
}

impl LegacyCatalogPlan {
    fn new(
        config: ObjectTierConfig,
        work: crate::NativeQueryWorkLimits,
        deadline: Instant,
    ) -> Self {
        // A page and manifest reader can be nested. Each gets half of the
        // control workspace and splits it between provider ranges/digests and
        // bounded JSON tokens, decoder scratch and typed fields.
        let workspace = work.max_control_object_bytes / 2;
        Self {
            range: LegacyControlLimits {
                max_object_bytes: config
                    .max_control_object_bytes
                    .max(ObjectTierConfig::default().max_control_object_bytes),
                max_chunk_bytes: (workspace / 16).min(256 * 1024),
                max_work_bytes: workspace / 2,
                deadline,
            },
            value_bytes: (workspace / 12).min(64 * 1024),
            artifact_bytes: workspace / 8,
        }
    }
}

struct PageCheck<'a> {
    reference: &'a CatalogPageRef,
    shard_id: ShardId,
    partition: TopicPartition,
    groups_per_page: usize,
}

impl PageCheck<'_> {
    fn visit(
        &self,
        reader: impl BufRead,
        value_bytes: usize,
        mut visit: impl FnMut(&CatalogGroupEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let mut input = LegacyJson::new(reader, value_bytes);
        let mut format_version = None;
        let mut page_sequence = None;
        let mut shard_id = None;
        let mut topic_id = None::<String>;
        let mut partition_id = None;
        let mut groups = None;
        input.object(|field, input| match field {
            "format_version" => input.value_once(&mut format_version),
            "page_sequence" => input.value_once(&mut page_sequence),
            "shard_id" => input.value_once(&mut shard_id),
            "topic_id" => input.value_once(&mut topic_id),
            "partition_id" => input.value_once(&mut partition_id),
            "groups" if groups.is_none() => {
                groups = Some(self.visit_groups(input, &mut visit)?);
                Ok(())
            }
            "groups" => Err(invalid_page()),
            _ => input.value::<IgnoredAny>().map(drop),
        })?;
        input.finish()?;
        if format_version != Some(TIER_FORMAT_VERSION)
            || page_sequence != Some(self.reference.page_sequence)
            || shard_id != Some(self.shard_id.get())
            || topic_id.as_deref() != Some(self.partition.topic_id.get().to_string().as_str())
            || partition_id != Some(self.partition.partition_id.get())
            || groups != Some(self.reference.group_count)
        {
            return Err(invalid_page());
        }
        Ok(())
    }

    fn visit_groups(
        &self,
        input: &mut LegacyJson<impl BufRead>,
        visit: &mut impl FnMut(&CatalogGroupEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<u32> {
        let mut count = 0;
        let mut previous = None::<(u64, TierCheckpoint)>;
        input.array(|input| {
            if count == self.reference.group_count || count as usize == self.groups_per_page {
                return Err(invalid_page());
            }
            let group: CatalogGroupEntry = input.value()?;
            group.validate()?;
            if previous.map_or(
                group.group_sequence != self.reference.first_group_sequence,
                |(sequence, checkpoint)| {
                    sequence >= group.group_sequence || !group.checkpoint.covers(checkpoint)
                },
            ) {
                return Err(invalid_page());
            }
            previous = Some((group.group_sequence, group.checkpoint));
            count += 1;
            visit(&group)
        })?;
        if previous
            != Some((
                self.reference.last_group_sequence,
                self.reference.last_checkpoint,
            ))
        {
            return Err(invalid_page());
        }
        Ok(count)
    }
}

fn invalid_page() -> TelemetryError {
    TelemetryError::CorruptTier("invalid legacy catalog page shape or group order".into())
}

fn validate_manifest<S>(
    tier: &TelemetryObjectTier<S>,
    entry: &CatalogGroupEntry,
    mut input: LegacyJson<impl BufRead>,
    artifact_bytes: usize,
) -> TelemetryResult<Vec<TierArtifact>> {
    let mut format_version = None;
    let mut group_sequence = None;
    let mut checkpoint = None;
    let mut shard_id = None;
    let mut topic_id = None::<String>;
    let mut partition_id = None;
    let mut blocks = None;
    let mut artifacts = None;
    let history = ObjectTierConfig::default();
    let block_limit = history
        .max_blocks_per_group
        .max(tier.config.max_blocks_per_group);
    input.object(|field, input| match field {
        "format_version" => input.value_once(&mut format_version),
        "group_sequence" => input.value_once(&mut group_sequence),
        "checkpoint" => input.value_once(&mut checkpoint),
        "shard_id" => input.value_once(&mut shard_id),
        "topic_id" => input.value_once(&mut topic_id),
        "partition_id" => input.value_once(&mut partition_id),
        "blocks" if blocks.is_none() => {
            blocks = Some(read_blocks(input, entry.block_count, block_limit)?);
            Ok(())
        }
        "artifacts" if artifacts.is_none() => {
            artifacts = Some(read_artifacts(input, artifact_bytes)?);
            Ok(())
        }
        "artifacts" | "blocks" => Err(invalid_manifest()),
        _ => input.value::<IgnoredAny>().map(drop),
    })?;
    input.finish()?;
    let blocks = blocks.ok_or_else(invalid_manifest)?;
    let artifacts = artifacts.ok_or_else(invalid_manifest)?;
    let payload = artifacts
        .iter()
        .find(|artifact| artifact.kind == TierArtifactKind::PayloadPack)
        .ok_or_else(invalid_manifest)?;
    if format_version != Some(TIER_FORMAT_VERSION)
        || group_sequence != Some(entry.group_sequence)
        || checkpoint != Some(entry.checkpoint)
        || shard_id != Some(tier.shard_id.get())
        || topic_id.as_deref() != Some(tier.partition.topic_id.get().to_string().as_str())
        || partition_id != Some(tier.partition.partition_id.get())
        || blocks.max_offset >= entry.checkpoint.next_offset
        || blocks.payload_end > payload.bytes
        || payload.bytes
            > history
                .max_group_payload_bytes
                .max(tier.config.max_group_payload_bytes)
    {
        return Err(invalid_manifest());
    }
    Ok(artifacts)
}

#[derive(Default)]
struct ManifestBlocks {
    max_offset: u64,
    payload_end: u64,
}

fn read_blocks(
    input: &mut LegacyJson<impl BufRead>,
    expected: u32,
    maximum: usize,
) -> TelemetryResult<ManifestBlocks> {
    let mut count = 0;
    let mut previous = None;
    let mut summary = ManifestBlocks::default();
    input.array(|input| {
        if count == expected || count as usize == maximum {
            return Err(invalid_manifest());
        }
        let block: TierBlockEntry = input.value()?;
        block.validate(u64::MAX)?;
        if previous.is_some_and(|id| id >= block.block_id)
            || block.payload_offset < summary.payload_end
        {
            return Err(invalid_manifest());
        }
        previous = Some(block.block_id);
        summary.max_offset = summary.max_offset.max(block.last_offset);
        summary.payload_end = block.payload_offset + block.payload_bytes;
        count += 1;
        Ok(())
    })?;
    if count == 0 || count != expected {
        return Err(invalid_manifest());
    }
    Ok(summary)
}

fn read_artifacts(
    input: &mut LegacyJson<impl BufRead>,
    maximum: usize,
) -> TelemetryResult<Vec<TierArtifact>> {
    let mut retained = 0_usize;
    let mut artifacts: Vec<TierArtifact> = Vec::new();
    input.array(|input| {
        let artifact: TierArtifact = input.value()?;
        validate_artifact(&artifact)?;
        if artifacts
            .iter()
            .any(|previous| previous.kind == artifact.kind && previous.name == artifact.name)
        {
            return Err(invalid_manifest());
        }
        retained = retained
            .saturating_add(std::mem::size_of::<TierArtifact>())
            .saturating_add(artifact.name.capacity())
            .saturating_add(artifact.object_key.capacity())
            .saturating_add(artifact.checksum_algorithm.capacity())
            .saturating_add(artifact.checksum.capacity());
        if retained > maximum {
            return Err(artifact_limit());
        }
        artifacts
            .try_reserve_exact(1)
            .map_err(|_| artifact_limit())?;
        artifacts.push(artifact);
        Ok(())
    })?;
    for kind in [TierArtifactKind::PayloadPack, TierArtifactKind::QueryIndex] {
        if artifacts
            .iter()
            .filter(|artifact| artifact.kind == kind)
            .count()
            != 1
        {
            return Err(invalid_manifest());
        }
    }
    Ok(artifacts)
}

fn artifact_limit() -> TelemetryError {
    TelemetryError::InvalidQuery(
        "native query capacity exceeded for legacy manifest artifacts".into(),
    )
}

fn invalid_manifest() -> TelemetryError {
    TelemetryError::CorruptTier("invalid legacy group manifest shape or block order".into())
}
