use super::*;

pub(super) fn append_sizes(tenant: &str, frames: &[IndexedIngestFrame]) -> (u64, usize) {
    let mut compressed = 0usize;
    let mut structural = 0usize;
    for frame in frames {
        compressed = compressed.saturating_add(frame.compressed.len());
        structural = structural.saturating_add(frame.structural_bytes);
    }
    (
        compressed as u64,
        crate::ingest_pack::log_append_work(tenant.len(), frames.len(), compressed, structural),
    )
}

impl LogStripe {
    /// Detached maintenance transfers only the publication handle. Queries
    /// continue to lease the selected generation while the worker does I/O.
    pub(crate) fn exchange_log_tier(
        &mut self,
        partition: TopicPartition,
        returning: Option<Box<TelemetryObjectTier<SharedTelemetryObjectStore>>>,
    ) -> TelemetryResult<Option<Box<TelemetryObjectTier<SharedTelemetryObjectStore>>>> {
        let tier = self
            .tier
            .as_mut()
            .and_then(|state| state.tiers.get_mut(&partition))
            .ok_or(TelemetryError::InvalidConfig("missing log partition tier"))?;
        if let Some(writer) = returning {
            *tier = *writer;
            Ok(None)
        } else {
            Ok(Some(Box::new(tier.take_writer())))
        }
    }

    /// Inline publication can reuse the owner's append allowance. A detached
    /// publisher also clamps this to its independently funded scratch space.
    pub(crate) fn set_group_scratch_bytes(&mut self, bytes: usize) {
        if let Some(tier) = self.tier.as_mut() {
            tier.group_scratch_bytes = bytes;
        }
    }

    pub(crate) fn visit_published_checkpoints(
        &self,
        mut visit: impl FnMut(TopicPartition, TierCheckpoint) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        if let Some(state) = &self.tier {
            for (&partition, tier) in &state.tiers {
                if let Some(checkpoint) = tier.durable_checkpoint() {
                    visit(partition, checkpoint)?;
                }
            }
        }
        Ok(())
    }

    /// Seals every active block and returns their immutable descriptors.
    pub fn seal_active_blocks(&mut self) -> TelemetryResult<Vec<BlockDescriptor>> {
        let active_blocks = std::mem::take(&mut self.active_blocks);
        let mut sealed = Vec::new();
        for (key, active) in active_blocks {
            sealed.extend(self.rebalance_block(key, active, true)?);
        }
        Ok(sealed)
    }

    /// Journal replay can rebuild an entire suffix before the first live seal.
    /// Account for those earlier appends before decoding the next frame.
    pub(crate) fn log_pack_admission(
        &self,
        partition: TopicPartition,
    ) -> (Option<ObjectTierConfig>, usize) {
        let Some(tier) = self
            .tier
            .as_ref()
            .filter(|tier| tier.config.log_pack_work_bytes.is_some())
        else {
            return (None, 0);
        };
        let pending = self
            .indexed_frame_partitions
            .get(&partition)
            .map_or(0, |resident| resident.pending_work);
        (Some(tier.config), pending)
    }

    pub(crate) fn next_log_seal(&self) -> Option<(std::time::Instant, TopicPartition)> {
        self.tier.as_ref()?.deadlines.first().copied()
    }

    pub(crate) fn defer_log_seal(&mut self, partition: TopicPartition) {
        if let Some(tier) = &mut self.tier
            && let Some(pending) = self.indexed_frame_partitions.get_mut(&partition)
            && let Some(previous) = pending.seal_at
        {
            tier.deadlines.remove(&(previous, partition));
            let at = std::time::Instant::now() + std::time::Duration::from_secs(1);
            tier.deadlines.insert((at, partition));
            pending.seal_at = Some(at);
        }
    }

    /// Explicit flush uses the same nonempty set as the owner timer.
    pub(crate) fn flush_log_partitions(&mut self) -> TelemetryResult<usize> {
        let mut published = 0usize;
        while let Some((_, partition)) = self.next_log_seal() {
            let count = self.offload_log_partition(partition, true)?;
            if count == 0 {
                return Err(TelemetryError::CorruptTier(
                    "pending log partition has no publishable frames".into(),
                ));
            }
            published = published.saturating_add(count);
        }
        Ok(published)
    }

    pub(crate) fn offload_log_partition(
        &mut self,
        partition: TopicPartition,
        force: bool,
    ) -> TelemetryResult<usize> {
        let mut count = 0;
        while let Some(plan) = self.log_plan(partition, force)? {
            let mut job = self.prepare_publication(partition, plan, usize::MAX)?;
            let result = job.publish(|| usize::MAX);
            self.install_publication(job);
            count += result?;
        }
        Ok(count)
    }

    pub(crate) fn log_plan(
        &self,
        partition: TopicPartition,
        force: bool,
    ) -> TelemetryResult<Option<LogPlan>> {
        let Some(state) = self.tier.as_ref() else {
            return Ok(None);
        };
        let config = state.config;
        let retry = state
            .tiers
            .get(&partition)
            .and_then(TelemetryObjectTier::sealed_retry_checkpoint);
        let Some(resident) = self.indexed_frame_partitions.get(&partition) else {
            return Ok(None);
        };
        if resident.sealed.is_some()
            || !due(
                config,
                force,
                resident.pending_work,
                resident.pending_frames,
                resident.pending_bytes,
            )
        {
            return Ok(None);
        }
        let remaining = &resident.appends;
        let mut selected_appends = 0usize;
        let mut selected_payload_bytes = 0u64;
        let mut selected_frames = 0usize;
        let mut selected_work = 0usize;
        for append in remaining {
            if append.next_checkpoint.is_none() {
                break;
            }
            let (append_payload_bytes, work) = append_sizes(&append.tenant, &append.frames);
            let append_frames = append.frames.len();
            if append_payload_bytes > config.max_group_payload_bytes - selected_payload_bytes
                || append_frames > config.max_blocks_per_group - selected_frames
            {
                if selected_appends == 0 {
                    return Err(TelemetryError::ObjectStore(
                        "one durable append exceeds the object-tier group limit".into(),
                    ));
                }
                break;
            }
            selected_appends += 1;
            selected_work = selected_work.saturating_add(work);
            selected_payload_bytes = selected_payload_bytes
                .checked_add(append_payload_bytes)
                .ok_or(TelemetryError::RecordTooLarge)?;
            selected_frames = selected_frames
                .checked_add(append_frames)
                .ok_or(TelemetryError::RecordTooLarge)?;
            // A quiet seal can be awaiting a CURRENT readback while later
            // appends arrive. Never merge them into the unresolved prefix.
            if retry.is_some_and(|boundary| {
                append.next_checkpoint.is_some_and(|next| {
                    boundary.next_offset == next.next_offset.get()
                        && boundary.next_placement_sequence == next.next_placement_sequence.get()
                })
            }) || selected_payload_bytes >= config.target_group_payload_bytes
                || selected_frames == config.max_blocks_per_group
            {
                break;
            }
        }
        if selected_appends == 0 {
            return Err(TelemetryError::CorruptTier(
                "pending log prefix lacks a checkpoint".into(),
            ));
        }

        Ok(Some(LogPlan {
            count: selected_appends,
            bytes: selected_payload_bytes,
            frames: selected_frames,
            work: selected_work,
            // Move the smaller side when a complete append crosses the hard
            // group limit. The common whole-vector transfer needs no array.
            split_bytes: selected_appends
                .min(remaining.len() - selected_appends)
                .saturating_mul(size_of::<IndexedFrameAppend>()),
        }))
    }

    pub(crate) fn prepare_publication(
        &mut self,
        partition: TopicPartition,
        plan: LogPlan,
        scratch: usize,
    ) -> TelemetryResult<LogPublication> {
        let state = self.tier.as_mut().expect("due log has a tier");
        let tier = state
            .tiers
            .get_mut(&partition)
            .ok_or(TelemetryError::InvalidConfig("missing log partition tier"))?;
        let pending = self
            .indexed_frame_partitions
            .get_mut(&partition)
            .expect("due log is resident");
        if let Some(deadline) = pending.seal_at {
            state.deadlines.remove(&(deadline, partition));
        }
        let count = plan.count;
        let prefix = if count == pending.appends.len() {
            std::mem::take(&mut pending.appends)
        } else if count <= pending.appends.len() - count {
            pending.appends.drain(..count).collect()
        } else {
            let tail = pending.appends.split_off(count);
            std::mem::replace(&mut pending.appends, tail)
        };
        let appends = Arc::new(prefix);
        pending.sealed = Some(Arc::clone(&appends));
        let scratch = scratch.min(state.group_scratch_bytes);
        Ok(LogPublication {
            partition,
            tier: tier.take_writer(),
            layout_hint: pending.layout_hint,
            spool_directory: state.spool_directory.clone(),
            warm_local_cache_on_publish: state.warm_local_cache_on_publish,
            control_cache: Arc::clone(&state.control_cache),
            payload_cache: Arc::clone(&state.payload_cache),
            grouping: self
                .native_query_work
                .filter(|_| scratch > 0)
                .map(|work| (work, scratch)),
            plan,
            appends,
            committed: false,
        })
    }

    pub(crate) fn install_publication(&mut self, job: LogPublication) {
        let partition = job.partition;
        let state = self
            .tier
            .as_mut()
            .expect("publishing tier remains attached");
        *state
            .tiers
            .get_mut(&partition)
            .expect("publishing partition remains attached") = job.tier;
        let pending = self
            .indexed_frame_partitions
            .get_mut(&partition)
            .expect("publishing partition remains resident");
        // A later group may fail after earlier groups committed. Retire exactly
        // that prefix and preserve the old deadline for any unsent suffix.
        pending.sealed = None;
        let mut prefix = Arc::try_unwrap(job.appends)
            .expect("only the owner and publisher share the append vector");
        if job.committed {
            pending.layout_hint = job.layout_hint;
            pending.pending_work -= job.plan.work;
            pending.pending_bytes -= job.plan.bytes;
            pending.pending_frames -= job.plan.frames;
            if pending.appends.is_empty() {
                prefix.clear();
                pending.appends = prefix;
            }
        } else if prefix.capacity() >= prefix.len() + pending.appends.len() {
            prefix.append(&mut pending.appends);
            pending.appends = prefix;
        } else {
            // The owner's original vector retains enough space after drain.
            pending.appends.append(&mut prefix);
            pending.appends.rotate_right(job.plan.count);
        }
        if pending.pending_frames == 0 {
            pending.seal_at = None;
        } else if let Some(deadline) = pending.seal_at {
            state.deadlines.insert((deadline, partition));
        }
    }

    pub(crate) fn reclaim_retired_object_generations(&mut self) -> TelemetryResult<()> {
        let Some(state) = self.tier.as_mut() else {
            return Ok(());
        };
        for tier in state.tiers.values_mut() {
            tier.reclaim_retired_objects()?;
        }
        Ok(())
    }

    pub(crate) fn retain_object_tier_since(
        &mut self,
        cutoff_timestamp_unix_nanos: u64,
    ) -> TelemetryResult<TierRetentionReport> {
        let Some(state) = self.tier.as_mut() else {
            return Ok(TierRetentionReport::default());
        };
        let mut total = TierRetentionReport::default();
        for tier in state.tiers.values_mut() {
            let report = tier.retain_since_timestamp(cutoff_timestamp_unix_nanos)?;
            total.retired_groups = total.retired_groups.saturating_add(report.retired_groups);
            total.retired_payload_bytes = total
                .retired_payload_bytes
                .saturating_add(report.retired_payload_bytes);
            total.retired_objects = total.retired_objects.saturating_add(report.retired_objects);
        }
        Ok(total)
    }

    pub(crate) fn retain_object_tier_to_payload_bytes(
        &mut self,
        max_payload_bytes_per_partition: u64,
    ) -> TelemetryResult<TierRetentionReport> {
        let Some(state) = self.tier.as_mut() else {
            return Ok(TierRetentionReport::default());
        };
        let mut total = TierRetentionReport::default();
        for tier in state.tiers.values_mut() {
            let report = tier.retain_to_payload_bytes(max_payload_bytes_per_partition)?;
            total.retired_groups = total.retired_groups.saturating_add(report.retired_groups);
            total.retired_payload_bytes = total
                .retired_payload_bytes
                .saturating_add(report.retired_payload_bytes);
            total.retired_objects = total.retired_objects.saturating_add(report.retired_objects);
        }
        Ok(total)
    }

    /// Marks a sealed block as durably written to the object tier.
    pub fn mark_block_offloaded(
        &mut self,
        block_id: BlockId,
        object_key: impl Into<Arc<str>>,
    ) -> TelemetryResult<()> {
        self.catalog.mark_offloaded(block_id, object_key)
    }

    /// Marks a sealed block as a byte range inside a durable object-tier pack.
    pub fn mark_block_offloaded_range(
        &mut self,
        block_id: BlockId,
        object_key: impl Into<Arc<str>>,
        object_offset: u64,
    ) -> TelemetryResult<()> {
        self.catalog
            .mark_offloaded_range(block_id, object_key, object_offset)
    }

    pub(super) fn resolve_dictionary(
        &mut self,
        placement_id: CompressionPlacementId,
    ) -> TelemetryResult<DictionarySelection> {
        let Some(dictionary_id) = self.placement_dictionaries.get(&placement_id).copied() else {
            return Ok(DictionarySelection {
                dictionary_id: None,
                payload: None,
            });
        };
        if let Some(payload) = self.dictionary_cache.get(dictionary_id) {
            return Ok(DictionarySelection {
                dictionary_id: Some(dictionary_id),
                payload: Some(payload),
            });
        }

        let payload = self
            .dictionary_snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.dictionary(dictionary_id))
            .ok_or(TelemetryError::MissingDictionary(dictionary_id))?;
        self.dictionary_cache
            .insert(dictionary_id, Arc::clone(&payload))?;
        Ok(DictionarySelection {
            dictionary_id: Some(dictionary_id),
            payload: Some(payload),
        })
    }

    pub(super) fn rebalance_block(
        &mut self,
        initial_key: ActiveBlockKey,
        initial_block: ActiveBlock,
        force_seal: bool,
    ) -> TelemetryResult<Vec<BlockDescriptor>> {
        if !self.block_collator.is_enabled() {
            let temperature = CompressionTemperature::new(0);
            let placement =
                CompressionPlacement::base(initial_key.source_compression_cohort, temperature);
            let score = CompressionBlockScore {
                temperature,
                shape_hash: 0,
                internal_variance_q8: 0,
                max_deviation: 0,
                source_bytes: initial_block.source_bytes,
                record_count: initial_block.records.len(),
            };
            return self
                .stage_active_block(initial_key, &initial_block, placement, score)
                .map(|descriptor| vec![descriptor]);
        }

        let mut work = vec![(initial_key, initial_block)];
        let mut sealed = Vec::new();
        while let Some((home_key, active)) = work.pop() {
            let home_dictionary_payload = active.dictionary_payload.clone();
            let next_pass = active.rebalance_passes.saturating_add(1);
            let locality_records = active
                .records
                .iter()
                .map(PendingRecord::locality)
                .collect::<Vec<_>>();
            let assignments = self.block_collator.collate(
                home_key.source_compression_cohort,
                home_key.placement_id,
                &locality_records,
            );
            let assignment_count = assignments.len();
            let mut records = active.records.into_iter().map(Some).collect::<Vec<_>>();

            for assignment in assignments {
                let placement = assignment.placement;
                let score = assignment.score;
                let group_records = assignment
                    .record_indices()
                    .map(|index| {
                        records[index]
                            .take()
                            .expect("collation membership contains each record once")
                    })
                    .collect::<Vec<_>>();
                let (target_key, dictionary_payload) =
                    if placement.placement_id == home_key.placement_id {
                        (home_key, home_dictionary_payload.clone())
                    } else {
                        let dictionary = self.resolve_dictionary(placement.placement_id)?;
                        (
                            ActiveBlockKey {
                                topic_partition: home_key.topic_partition,
                                source_compression_cohort: home_key.source_compression_cohort,
                                placement_id: placement.placement_id,
                                dictionary_id: dictionary.dictionary_id,
                            },
                            dictionary.payload,
                        )
                    };
                let mut group =
                    ActiveBlock::from_records(group_records, dictionary_payload, next_pass);

                if force_seal {
                    sealed.push(self.stage_active_block(target_key, &group, placement, score)?);
                    continue;
                }

                let merged_existing = if let Some(existing) = self.active_blocks.remove(&target_key)
                {
                    let mut existing = existing;
                    existing.append_block(group);
                    group = existing;
                    true
                } else {
                    false
                };
                if group.source_bytes < self.config.target_block_bytes {
                    self.active_blocks.insert(target_key, group);
                    continue;
                }

                let stable_home_block = !merged_existing
                    && assignment_count == 1
                    && target_key.placement_id == home_key.placement_id
                    && score.internal_variance_q8
                        <= self.config.compression_locality.split_variance_q8;
                if stable_home_block || group.rebalance_passes >= MAX_REBALANCE_PASSES {
                    sealed.push(self.stage_active_block(target_key, &group, placement, score)?);
                } else {
                    work.push((target_key, group));
                }
            }
            debug_assert!(records.iter().all(Option::is_none));
        }
        Ok(sealed)
    }

    pub(super) fn stage_active_block(
        &mut self,
        key: ActiveBlockKey,
        active: &ActiveBlock,
        placement: CompressionPlacement,
        score: CompressionBlockScore,
    ) -> TelemetryResult<BlockDescriptor> {
        let structural = encode_structural_records(&active.records)?;
        let structural_bytes = u64::try_from(structural.len()).unwrap_or(u64::MAX);
        let compressed = self.compressor.compress(
            &structural,
            key.dictionary_id,
            active.dictionary_payload.as_deref(),
        )?;
        let stored_bytes = u64::try_from(compressed.len()).unwrap_or(u64::MAX);
        if let Some(observer) = &self.realtime_dictionary {
            let _ = observer.observe_structural_block(key.placement_id, structural);
        }
        for pending in &active.records {
            if let Some(record) = self
                .partitions
                .get_mut(&pending.record.record_ref.topic_partition)
                .and_then(|partition| partition.record_mut(pending.record.record_ref.offset))
            {
                record.final_placement = Some(placement);
            }
        }
        Ok(self.catalog.seal(
            BlockDescriptor {
                block_id: BlockId::new(0),
                stream_shard_id: self.stream_shard_id,
                topic_partition: key.topic_partition,
                source_compression_cohort: key.source_compression_cohort,
                placement_id: key.placement_id,
                dictionary_id: key.dictionary_id,
                compression_codec: CompressionCodec::Zstd,
                compression_level: self.config.compression_level,
                first_offset: active.first_offset,
                last_offset: active.last_offset,
                record_count: active.record_count,
                source_bytes: active.source_bytes,
                structural_bytes,
                stored_bytes,
                min_timestamp_unix_nanos: active.min_timestamp_unix_nanos,
                max_timestamp_unix_nanos: active.max_timestamp_unix_nanos,
                compression_temperature: score.temperature.get(),
                compression_shape_hash: score.shape_hash,
                compression_temperature_variance_q8: score.internal_variance_q8,
                max_compression_temperature_deviation: score.max_deviation,
                object_key: None,
                object_offset: None,
            },
            Arc::from(compressed),
        ))
    }
}

fn due(config: ObjectTierConfig, force: bool, work: usize, frames: usize, bytes: u64) -> bool {
    frames != 0
        && (force
            || config
                .log_pack_work_bytes
                .is_some_and(|limit| work >= limit / 2)
            || bytes >= config.target_group_payload_bytes
            || frames >= config.max_blocks_per_group)
}

pub(crate) struct LogPlan {
    count: usize,
    pub(crate) frames: usize,
    work: usize,
    pub(crate) bytes: u64,
    pub(crate) split_bytes: usize,
}

/// One immutable prefix with exclusive ownership of its catalog transaction.
pub(crate) struct LogPublication {
    partition: TopicPartition,
    tier: TelemetryObjectTier<SharedTelemetryObjectStore>,
    spool_directory: PathBuf,
    warm_local_cache_on_publish: bool,
    control_cache: Arc<SsdObjectCache>,
    payload_cache: Arc<SsdObjectCache>,
    grouping: Option<(crate::NativeQueryWorkLimits, usize)>,
    layout_hint: Option<crate::tier_ingest::LayoutHint>,
    appends: Arc<Vec<IndexedFrameAppend>>,
    plan: LogPlan,
    committed: bool,
}

impl LogPublication {
    // Keep the exact same encoder and retries for local, background and
    // placed writers. A placed owner seals before yielding the catalog writer.
    pub(crate) fn stage(
        &mut self,
        reserve: impl FnOnce() -> usize,
    ) -> TelemetryResult<crate::tier::StagedGroup> {
        let partition = self.partition;
        let sources = self.appends.as_slice();
        let checkpoint = sources[self.plan.count - 1]
            .next_checkpoint
            .expect("selected checkpointed append has a next checkpoint");
        let tier = &mut self.tier;
        let group_sequence = tier
            .root()
            .pages
            .last()
            .map_or(0, |page| page.last_group_sequence.saturating_add(1));
        let group_directory = self.spool_directory.join(format!(
            "topic-{}-partition-{}/group-{group_sequence:020}",
            partition.topic_id.get(),
            partition.partition_id.get()
        ));
        let payload_path = group_directory.join("payload.pack");
        let query_index_path = group_directory.join("query-index.sltqix");
        let grouping = self.grouping;
        let hint = self
            .layout_hint
            .filter(|h| h.compatible(tier.root(), sources));
        let plan = tier
            .object_store()
            .plan_pack(self.warm_local_cache_on_publish, reserve);
        let (blocks, payload) = seal_tier_ingest_group(
            sources,
            &payload_path,
            &query_index_path,
            grouping,
            hint,
            plan,
        )?;
        self.layout_hint =
            crate::tier_ingest::LayoutHint::from_group(group_sequence, sources, &blocks);
        let source = TierGroupSource {
            group_sequence,
            checkpoint: TierCheckpoint {
                next_placement_sequence: checkpoint.next_placement_sequence.get(),
                next_offset: checkpoint.next_offset.get(),
            },
            blocks,
            artifacts: vec![
                TierArtifactSource {
                    kind: TierArtifactKind::PayloadPack,
                    name: "payload.pack".into(),
                    path: payload_path,
                },
                TierArtifactSource {
                    kind: TierArtifactKind::QueryIndex,
                    name: "query-index.sltqix".into(),
                    path: query_index_path,
                },
            ],
        };
        Ok(crate::tier::StagedGroup::with_payload(source, payload))
    }

    pub(crate) fn publish(&mut self, spare: impl Fn() -> usize) -> TelemetryResult<usize> {
        let source = self.stage(|| 0)?;
        self.publish_staged(source, spare)
    }

    pub(crate) fn publish_staged(
        &mut self,
        source: crate::tier::StagedGroup,
        spare: impl Fn() -> usize,
    ) -> TelemetryResult<usize> {
        let [payload_path, query_index_path] = source.source.staged_paths()?;
        let group_directory = payload_path
            .parent()
            .ok_or_else(|| TelemetryError::ObjectStore("missing staged group directory".into()))?;
        let selected = self.tier.publish_sealed_group(source, None)?;
        self.committed = true;
        if self.warm_local_cache_on_publish
            && let Some(selected) = selected
            && let Err(error) = selected.warm(&self.control_cache, &self.payload_cache, spare)
        {
            eprintln!("optional cache warming failed for a published log group: {error}");
        }
        remove_published_spool_file(&payload_path);
        remove_published_spool_file(&query_index_path);
        let _ = fs::remove_dir(group_directory);
        if let Some(parent) = group_directory.parent() {
            let _ = fs::remove_dir(parent);
        }
        Ok(1)
    }
}
