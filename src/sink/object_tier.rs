use super::*;

pub(super) fn seal_native_signal_boundary(
    stripe: &mut TelemetryStripeState,
    partition: TopicPartition,
) -> TelemetryResult<()> {
    if stripe.native_resident.is_some() {
        // Replay uses the same partition sealing cadence as live indexing.
        if partition.topic_id == crate::TRACES_TOPIC_ID {
            let append_time = stripe.traces.partition_append_time(partition);
            stripe.traces.seal_partition(partition, append_time)?;
        } else if partition.topic_id == crate::METRICS_TOPIC_ID {
            stripe.metrics.seal_partition(partition)?;
        }
    }
    Ok(())
}

pub(super) fn offload_signal_partition(
    stripe: &mut TelemetryStripeState,
    partition: TopicPartition,
    checkpoint: DurableSinkCheckpoint,
    force: bool,
) -> TelemetryResult<usize> {
    let Some(plan) = signal_plan(stripe, partition, checkpoint, force)? else {
        return Ok(0);
    };
    let mut job = plan.prepare(stripe)?;
    let result = job.publish();
    job.install(stripe);
    result
}

pub(super) struct SignalPlan {
    partition: TopicPartition,
    signal: TelemetrySignal,
    checkpoint: DurableSinkCheckpoint,
    count: usize,
    pub(super) bytes: u64,
    recovery: Option<crate::metric::CheckpointPlan>,
}

fn stats<'a>(
    payloads: impl Iterator<Item = &'a crate::SignalTierPayload>,
) -> TelemetryResult<(usize, u64, u64)> {
    payloads
        .into_iter()
        .try_fold((0, 0_u64, 0_u64), |(count, total, latest), payload| {
            let total = total
                .checked_add(payload.payload.len() as u64)
                .ok_or(TelemetryError::RecordTooLarge)?;
            Ok((
                count + 1,
                total,
                latest.max(payload.max_timestamp_unix_nanos),
            ))
        })
}

pub(super) fn signal_plan(
    stripe: &mut TelemetryStripeState,
    partition: TopicPartition,
    checkpoint: DurableSinkCheckpoint,
    force: bool,
) -> TelemetryResult<Option<SignalPlan>> {
    let signal = if partition.topic_id == crate::TRACES_TOPIC_ID {
        TelemetrySignal::Traces
    } else if partition.topic_id == crate::METRICS_TOPIC_ID {
        TelemetrySignal::Metrics
    } else {
        return Ok(None);
    };
    let Some(state) = stripe.signal_tiers.get(&signal) else {
        return Ok(None);
    };
    let Some(tier) = state.tiers.get(&partition) else {
        return Ok(None);
    };
    // A valid lane gap can advance the incoming offset. The pending
    // selection still belongs to the original sealed frontier.
    let retry = tier.sealed_retry_checkpoint();
    let checkpoint = retry.map_or(checkpoint, |sealed| DurableSinkCheckpoint {
        topic_partition: partition,
        next_placement_sequence: shard_stream_core::PlacementSequence::new(
            sealed.next_placement_sequence,
        ),
        next_offset: LogicalOffset::new(sealed.next_offset),
    });
    seal_native_signal_boundary(stripe, partition)?;
    let state = stripe
        .signal_tiers
        .get(&signal)
        .ok_or(TelemetryError::InvalidConfig(
            "native signal tier disappeared",
        ))?;
    let (mut count, mut bytes, latest) = match signal {
        TelemetrySignal::Traces => stats(stripe.traces.pending_partition(partition))?,
        TelemetrySignal::Metrics => stats(stripe.metrics.pending_partition(partition))?,
        TelemetrySignal::Logs => unreachable!("selected above"),
    };
    let config = state.config;
    if !force
        && retry.is_none()
        && bytes < config.target_group_payload_bytes
        && count < (config.max_blocks_per_group / 2).max(1)
    {
        return Ok(None);
    }

    if stripe.native_resident.is_none() {
        (count, bytes, _) = match signal {
            TelemetrySignal::Traces => {
                stripe.traces.seal_partition(partition, latest)?;
                stats(stripe.traces.pending_partition(partition))?
            }
            TelemetrySignal::Metrics => {
                stripe.metrics.seal_partition(partition)?;
                stats(stripe.metrics.pending_partition(partition))?
            }
            TelemetrySignal::Logs => unreachable!("selected above"),
        };
    }
    if count == 0 {
        if force
            && stripe
                .checkpoint_affinity
                .get()
                .is_some_and(|affinity| affinity.owns(partition, stripe.stream_shard_id))
        {
            let tier = stripe
                .signal_tiers
                .get_mut(&signal)
                .and_then(|state| state.tiers.get_mut(&partition))
                .ok_or(TelemetryError::InvalidConfig(
                    "native signal tier disappeared",
                ))?;
            let next = TierCheckpoint {
                next_placement_sequence: checkpoint.next_placement_sequence.get(),
                next_offset: checkpoint.next_offset.get(),
            };
            if tier
                .durable_checkpoint()
                .is_some_and(|previous| previous != next)
            {
                // This boundary has already indexed successfully. Sealing an
                // empty partition leaves only a durable frontier to advance.
                tier.advance_checkpoint_only(next)?;
            }
        }
        return Ok(None);
    }
    if count > config.max_blocks_per_group || bytes > config.max_group_payload_bytes {
        return Err(TelemetryError::ObjectStore(format!(
            "complete {signal:?} partition boundary needs {count} blocks and {bytes} bytes, exceeding the configured object group bound"
        )));
    }
    Ok(Some(SignalPlan {
        partition,
        signal,
        checkpoint,
        count,
        bytes,
        recovery: (signal == TelemetrySignal::Metrics)
            .then(|| stripe.metrics.checkpoint_plan(partition)),
    }))
}

impl SignalPlan {
    pub(super) fn work_bytes(&self) -> usize {
        let recovery = self
            .recovery
            .as_ref()
            .map_or(0, crate::metric::CheckpointPlan::work_bytes);
        self.count
            .saturating_mul(std::mem::size_of::<crate::SignalTierPayload>())
            .saturating_add(recovery)
    }

    pub(super) fn prepare(
        self,
        stripe: &mut TelemetryStripeState,
    ) -> TelemetryResult<SignalPublication> {
        let Self {
            signal,
            partition,
            checkpoint,
            count,
            recovery,
            ..
        } = self;
        let mut payloads = Vec::with_capacity(count);
        match signal {
            TelemetrySignal::Traces => {
                payloads.extend(stripe.traces.pending_partition(partition).cloned())
            }
            TelemetrySignal::Metrics => {
                payloads.extend(stripe.metrics.pending_partition(partition).cloned())
            }
            TelemetrySignal::Logs => unreachable!("selected above"),
        }
        payloads.sort_unstable_by_key(|payload| payload.resident_id);
        let state = stripe
            .signal_tiers
            .get_mut(&signal)
            .expect("signal tier was checked above");
        let tier = state
            .tiers
            .get_mut(&partition)
            .expect("selected signal tier");
        let group_sequence = tier
            .root()
            .pages
            .last()
            .map_or(0, |page| page.last_group_sequence.saturating_add(1));
        let group_directory = state.spool_directory.join(format!(
            "topic-{:032x}-partition-{}/group-{group_sequence:020}",
            partition.topic_id.get(),
            partition.partition_id.get()
        ));
        let recovery_state = match recovery {
            Some(plan) => plan.prepare(&stripe.metrics, partition, &group_directory)?,
            None => crate::tier::SignalRecovery::Inline(Vec::new()),
        };
        let tier = tier.take_writer();
        Ok(SignalPublication {
            signal,
            partition,
            checkpoint,
            payloads,
            recovery_state,
            tier,
            group_directory,
            group_sequence,
            committed: false,
            warm_local_cache_on_publish: state.warm_local_cache_on_publish,
            control_cache: Arc::clone(&state.control_cache),
            payload_cache: Arc::clone(&state.payload_cache),
        })
    }
}

pub(super) struct SignalPublication {
    signal: TelemetrySignal,
    partition: TopicPartition,
    checkpoint: DurableSinkCheckpoint,
    payloads: Vec<crate::SignalTierPayload>,
    recovery_state: crate::tier::SignalRecovery,
    tier: TelemetryObjectTier<SharedTelemetryObjectStore>,
    group_directory: PathBuf,
    group_sequence: u64,
    committed: bool,
    warm_local_cache_on_publish: bool,
    control_cache: Arc<SsdObjectCache>,
    payload_cache: Arc<SsdObjectCache>,
}

impl SignalPublication {
    pub(super) fn publish(&mut self) -> TelemetryResult<usize> {
        let tier = &mut self.tier;
        let signal = self.signal;
        let checkpoint = self.checkpoint;
        let group_sequence = self.group_sequence;
        let first_block_id = tier.root().next_block_id;
        let source = crate::tier::stage_signal_files(
            &self.group_directory,
            "signal",
            signal,
            group_sequence,
            first_block_id,
            TierCheckpoint {
                next_placement_sequence: checkpoint.next_placement_sequence.get(),
                next_offset: checkpoint.next_offset.get(),
            },
            &self.payloads,
            match &self.recovery_state {
                crate::tier::SignalRecovery::Inline(bytes) => Some(bytes.as_slice()),
                crate::tier::SignalRecovery::Staged { .. } => None,
            },
        )?;
        let staged_paths = source
            .artifacts
            .iter()
            .map(|artifact| artifact.path.clone())
            .collect::<Vec<_>>();
        let manifest = tier.publish_sealed_group(
            source,
            (signal == TelemetrySignal::Metrics).then_some(&self.recovery_state),
        )?;
        self.committed = true;
        if self.warm_local_cache_on_publish
            && let Some(manifest) = manifest
            && let Err(error) = (|| -> TelemetryResult<()> {
                let entry = tier
                    .latest_group_cached(&self.control_cache)?
                    .ok_or_else(|| {
                        TelemetryError::CorruptTier(
                            "published signal group is missing from its catalog".into(),
                        )
                    })?;
                let _ = tier.load_group_cached(&entry, &self.control_cache)?;
                for (artifact, source_path) in manifest.artifacts.iter().zip(&staged_paths) {
                    match artifact.kind {
                        TierArtifactKind::PayloadPack => {
                            self.payload_cache.admit_file(artifact, source_path)?;
                        }
                        TierArtifactKind::QueryIndex => {
                            self.control_cache.admit_file(artifact, source_path)?;
                        }
                        TierArtifactKind::Dictionary | TierArtifactKind::DictionaryCatalog => {}
                    }
                }
                Ok(())
            })()
        {
            eprintln!("optional cache warming failed for a published signal group: {error}");
        }
        for path in staged_paths {
            if let Err(error) = fs::remove_file(&path)
                && error.kind() != std::io::ErrorKind::NotFound
            {
                eprintln!(
                    "shard-telemetry retained published signal spool {} after cleanup failed: {error}",
                    path.display()
                );
            }
        }
        let _ = fs::remove_dir(&self.group_directory);
        Ok(1)
    }

    pub(super) fn install(self, stripe: &mut TelemetryStripeState) {
        let state = stripe
            .signal_tiers
            .get_mut(&self.signal)
            .expect("publishing tier remains attached");
        *state
            .tiers
            .get_mut(&self.partition)
            .expect("publishing partition remains attached") = self.tier;
        if !self.committed {
            return;
        }
        let resident_ids = self
            .payloads
            .iter()
            .map(|payload| payload.resident_id)
            .collect::<Vec<_>>();
        match self.signal {
            TelemetrySignal::Traces => stripe.traces.release_published_blocks(&resident_ids),
            TelemetrySignal::Metrics => stripe.metrics.release_published_chunks(&resident_ids),
            TelemetrySignal::Logs => unreachable!("signal was selected above"),
        }
    }
}

pub(super) fn flush_object_tiers(
    stripe: &mut TelemetryStripeState,
    publisher: Option<&Publisher>,
    checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
) -> TelemetryResult<usize> {
    let mut published = if let Some(pool) = publisher {
        let mut total = 0usize;
        while let Some((_, partition)) = stripe.logs.next_log_seal() {
            let count = pool.flush(stripe, partition, None)?;
            if count == 0 {
                return Err(TelemetryError::CorruptTier(
                    "pending log partition has no publishable frames".into(),
                ));
            }
            total = total.saturating_add(count);
        }
        total
    } else {
        stripe.logs.flush_log_partitions()?
    };
    let checkpoints = checkpoints
        .lock()
        .map_err(|_| TelemetryError::StorageIo("sink checkpoint lock is poisoned".into()))?
        .clone();
    let mut partitions = stripe
        .signal_tiers
        .values()
        .flat_map(|state| state.tiers.keys().copied())
        .collect::<Vec<_>>();
    partitions.sort_unstable();
    for partition in partitions {
        if stripe.incomplete_signal_index.contains(&partition) {
            // Another lane's journal pressure cannot select a partially
            // applied signal batch using an earlier completed watermark.
            continue;
        }
        let Some(checkpoint) = stripe
            .indexed_publications
            .get(&partition)
            .map(|publication| publication.next)
            .or_else(|| checkpoints.get(&partition).copied())
        else {
            continue;
        };
        published = published.saturating_add(match publisher {
            Some(pool) => pool.flush(stripe, partition, Some(checkpoint))?,
            None => offload_signal_partition(stripe, partition, checkpoint, true)?,
        });
    }
    stripe.logs.reclaim_retired_object_generations()?;
    for state in stripe.signal_tiers.values_mut() {
        for tier in state.tiers.values_mut() {
            tier.reclaim_retired_objects()?;
        }
    }
    Ok(published)
}

pub(super) fn release_journal_publications(
    stripe: &TelemetryStripeState,
    journal: &SinkJournal,
) -> TelemetryResult<()> {
    let release = |topic_partition, checkpoint: TierCheckpoint| {
        journal.release_published(DurableSinkCheckpoint {
            topic_partition,
            next_placement_sequence: shard_stream_core::PlacementSequence::new(
                checkpoint.next_placement_sequence,
            ),
            next_offset: shard_stream_core::LogicalOffset::new(checkpoint.next_offset),
        })
    };
    stripe.logs.visit_published_checkpoints(release)?;
    for state in stripe.signal_tiers.values() {
        for (&partition, tier) in &state.tiers {
            if let Some(checkpoint) = tier.durable_checkpoint() {
                release(partition, checkpoint)?;
            }
        }
    }
    Ok(())
}

pub(super) fn retain_object_tiers(
    stripe: &mut TelemetryStripeState,
    signal_cutoffs: [u64; 3],
    max_payload_bytes_per_partition: Option<u64>,
) -> TelemetryResult<TierRetentionReport> {
    stripe
        .correlations
        .retain_since_signal_timestamps(signal_cutoffs);
    let mut total = stripe.logs.retain_object_tier_since(signal_cutoffs[0])?;
    if let Some(max_payload_bytes) = max_payload_bytes_per_partition {
        add_retention_report(
            &mut total,
            stripe
                .logs
                .retain_object_tier_to_payload_bytes(max_payload_bytes)?,
        );
    }
    for (signal, state) in &mut stripe.signal_tiers {
        let cutoff = match signal {
            TelemetrySignal::Logs => signal_cutoffs[0],
            TelemetrySignal::Traces => signal_cutoffs[1],
            TelemetrySignal::Metrics => signal_cutoffs[2],
        };
        for tier in state.tiers.values_mut() {
            let report = tier.retain_since_timestamp(cutoff)?;
            add_retention_report(&mut total, report);
            if let Some(max_payload_bytes) = max_payload_bytes_per_partition {
                let report = tier.retain_to_payload_bytes(max_payload_bytes)?;
                add_retention_report(&mut total, report);
            }
        }
    }
    Ok(total)
}

pub(super) fn add_retention_report(total: &mut TierRetentionReport, report: TierRetentionReport) {
    total.retired_groups = total.retired_groups.saturating_add(report.retired_groups);
    total.retired_payload_bytes = total
        .retired_payload_bytes
        .saturating_add(report.retired_payload_bytes);
    total.retired_objects = total.retired_objects.saturating_add(report.retired_objects);
}

pub(super) fn for_each_signal_tier_payload(
    state: &SignalTierState,
    partitions: &[TopicPartition],
    range: TierQueryRange,
    correlation: Option<&CorrelationQuery>,
    work: Option<crate::NativeQueryWorkLimits>,
    mut visit: impl FnMut(&[u8]) -> TelemetryResult<()>,
) -> TelemetryResult<()> {
    let expected_codec = match state.signal {
        TelemetrySignal::Traces => "trace-native",
        TelemetrySignal::Metrics => "metric-native",
        TelemetrySignal::Logs => return Ok(()),
    };
    for partition in partitions {
        let Some(tier) = state.tiers.get(partition) else {
            continue;
        };
        let mut payload = None;
        tier.for_each_query_group_block_cached(
            range,
            &state.control_cache,
            correlation.map(|query| (query, state.signal)),
            work,
            |group, artifacts, block| {
                let matches_block = block.compression_codec == expected_codec
                    && range.signal_identity.is_none_or(|identity| {
                        block
                            .min_signal_identity
                            .zip(block.max_signal_identity)
                            .is_some_and(|(minimum, maximum)| {
                                identity >= minimum && identity <= maximum
                            })
                    })
                    && range
                        .min_timestamp_unix_nanos
                        .is_none_or(|minimum| block.max_timestamp_unix_nanos >= minimum)
                    && range
                        .max_timestamp_unix_nanos
                        .is_none_or(|maximum| block.min_timestamp_unix_nanos <= maximum)
                    && correlation.is_none_or(|query| {
                        block.correlation_filter.as_ref().is_some_and(|filter| {
                            if state.signal == TelemetrySignal::Traces {
                                block
                                    .min_signal_identity
                                    .zip(block.max_signal_identity)
                                    .is_some_and(|(minimum, maximum)| {
                                        filter.may_match_trace_block(query, minimum, maximum)
                                    })
                            } else {
                                filter.may_match(query)
                            }
                        })
                    });
                if !matches_block {
                    return Ok(());
                }
                if payload
                    .as_ref()
                    .is_none_or(|(sequence, _, _)| *sequence != group.group_sequence)
                {
                    let artifact = artifacts
                        .iter()
                        .find(|artifact| artifact.kind == TierArtifactKind::PayloadPack)
                        .ok_or_else(|| {
                            TelemetryError::CorruptTier("group has no payload pack".into())
                        })?;
                    payload = Some((
                        group.group_sequence,
                        artifact.object_key.clone(),
                        ObjectMetadata {
                            bytes: artifact.bytes,
                            version_token: artifact.checksum.clone(),
                            content_digest: artifact.checksum.clone(),
                        },
                    ));
                }
                let (_, object_key, metadata) = payload.as_ref().expect("group payload descriptor");
                if let Some(work) = work {
                    work.encoded(usize::try_from(block.payload_bytes).unwrap_or(usize::MAX))?;
                    work.rows(usize::try_from(block.record_count).unwrap_or(usize::MAX))?;
                }
                let end = block
                    .payload_offset
                    .checked_add(block.payload_bytes)
                    .ok_or(TelemetryError::RecordTooLarge)?;
                let encoded = state.payload_cache.read_shared_ranges_with_metadata(
                    tier.object_store(),
                    object_key,
                    metadata,
                    std::slice::from_ref(&(block.payload_offset..end)),
                )?;
                for payload in encoded {
                    if blake3::hash(payload.as_ref()).to_hex().as_str() != block.payload_checksum {
                        return Err(TelemetryError::CorruptTier(format!(
                            "signal block {} payload checksum failed",
                            block.block_id
                        )));
                    }
                    visit(payload.as_ref())?;
                }
                Ok(())
            },
        )?;
    }
    Ok(())
}
