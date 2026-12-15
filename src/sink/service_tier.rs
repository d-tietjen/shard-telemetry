use super::*;

impl TelemetryService {
    pub(crate) fn observe_repacks(&self, queue: &Arc<crate::tier::repack::Queue>) {
        if let Some(store) = &self.object_store {
            store.observe_repacks(queue);
        }
    }

    pub(crate) fn with_repack_tier<T>(
        &self,
        partition: TopicPartition,
        trial: impl FnOnce(&mut TelemetryObjectTier<SharedTelemetryObjectStore>) -> TelemetryResult<T>,
    ) -> TelemetryResult<T> {
        let shard = self.owner_shard_for_partition(partition)?;
        let sender = self.worker_sender(shard)?;
        let exchange = |returning| {
            let (response, receiver) = sync_channel(1);
            sender
                .send(SinkCommand::ExchangeLogTier {
                    partition,
                    returning,
                    response,
                })
                .map_err(|error| error.query_error(|| "log maintenance owner stopped".into()))?;
            receiver.recv().map_err(|_| {
                TelemetryError::QueryWorkerUnavailable(
                    "log maintenance owner stopped during exchange".into(),
                )
            })?
        };
        let mut tier = exchange(None)?.expect("log owner transfers its publication handle");
        let result = trial(&mut tier);
        // Return even a failed transaction. Its reservation and any uncertain
        // CURRENT outcome must accompany the owner into recovery.
        exchange(Some(tier))?;
        result
    }

    /// Returns shared S3 publication usage without dispatching work to stripes.
    #[must_use]
    pub fn publication_stats(&self) -> Option<PublicationStats> {
        self.publisher.as_ref().map(|pool| pool.stats())
    }

    /// Records the standalone engine's verified partition-affine topics.
    ///
    /// A rotating topic or an independently attached engine cannot infer
    /// this proof from the set of catalogs opened on a physical stripe.
    pub(crate) fn certify_checkpoint_affinity(
        &self,
        shard_count: NonZeroU32,
        topics: BTreeSet<TopicId>,
    ) -> TelemetryResult<()> {
        self.checkpoint_affinity
            .set(CheckpointAffinity {
                shard_count,
                topics,
            })
            .map_err(|_| TelemetryError::InvalidConfig("checkpoint affinity is already configured"))
    }

    /// Forces every owner stripe to publish complete pending append boundaries.
    pub fn flush_object_tier(&self) -> TelemetryResult<usize> {
        let workers = self.worker_senders()?;
        let mut responses = Vec::with_capacity(workers.len());
        for (shard_id, sender) in workers {
            let (response, receiver) = sync_channel(1);
            sender
                .send(SinkCommand::Flush { response })
                .map_err(|error| {
                    error.query_error(|| {
                        format!("stripe {shard_id} stopped before accepting a flush")
                    })
                })?;
            responses.push((shard_id, receiver));
        }
        responses
            .into_iter()
            .try_fold(0usize, |total, (shard_id, receiver)| {
                let published = receiver.recv().map_err(|_| {
                    TelemetryError::QueryWorkerUnavailable(format!(
                        "stripe {shard_id} stopped while flushing"
                    ))
                })??;
                Ok(total.saturating_add(published))
            })
    }

    /// Snapshots the confirmed immutable source offset on each affine owner.
    pub(crate) fn selected_source_offsets(
        &self,
        shard_count: NonZeroU32,
    ) -> TelemetryResult<HashMap<TopicPartition, LogicalOffset>> {
        let mut offsets = HashMap::new();
        // Collect one owner at a time so replies cannot accumulate across the
        // worker registry. Each reported partition has only one affine owner.
        for (shard_id, sender) in self.worker_senders()? {
            let (response, receiver) = sync_channel(1);
            sender
                .send(SinkCommand::SelectedSourceOffsets {
                    shard_count,
                    response,
                })
                .map_err(|error| {
                    error.query_error(|| {
                        format!("stripe {shard_id} stopped before accepting a catalog snapshot")
                    })
                })?;
            let selected = receiver.recv().map_err(|_| {
                TelemetryError::QueryWorkerUnavailable(format!(
                    "stripe {shard_id} stopped during catalog snapshot"
                ))
            })??;
            offsets.extend(selected);
        }
        Ok(offsets)
    }

    /// Applies bounded physical retention to every signal catalog in parallel.
    pub fn retain_object_tier_since(
        &self,
        cutoff_timestamp_unix_nanos: u64,
    ) -> TelemetryResult<TierRetentionReport> {
        self.retain_object_tier(cutoff_timestamp_unix_nanos, None)
    }

    /// Applies time and optional per-partition payload-cap retention to every
    /// signal catalog in parallel.
    pub fn retain_object_tier(
        &self,
        cutoff_timestamp_unix_nanos: u64,
        max_payload_bytes_per_partition: Option<u64>,
    ) -> TelemetryResult<TierRetentionReport> {
        self.retain_object_tier_for_signal_windows(
            [cutoff_timestamp_unix_nanos; 3],
            max_payload_bytes_per_partition,
        )
    }

    /// Applies independent log, trace, and metric cutoffs on every owner.
    pub(crate) fn retain_object_tier_for_signal_windows(
        &self,
        signal_cutoffs: [u64; 3],
        max_payload_bytes_per_partition: Option<u64>,
    ) -> TelemetryResult<TierRetentionReport> {
        let workers = self.worker_senders()?;
        let mut responses = Vec::with_capacity(workers.len());
        for (shard_id, sender) in workers {
            let (response, receiver) = sync_channel(1);
            sender
                .send(SinkCommand::RetainObjectTier {
                    signal_cutoffs,
                    max_payload_bytes_per_partition,
                    response,
                })
                .map_err(|error| {
                    error.query_error(|| {
                        format!("stripe {shard_id} stopped before accepting object retention")
                    })
                })?;
            responses.push((shard_id, receiver));
        }
        responses.into_iter().try_fold(
            TierRetentionReport::default(),
            |mut total, (shard_id, receiver)| {
                let report = receiver.recv().map_err(|_| {
                    TelemetryError::QueryWorkerUnavailable(format!(
                        "stripe {shard_id} stopped during object retention"
                    ))
                })??;
                total.retired_groups = total.retired_groups.saturating_add(report.retired_groups);
                total.retired_payload_bytes = total
                    .retired_payload_bytes
                    .saturating_add(report.retired_payload_bytes);
                total.retired_objects =
                    total.retired_objects.saturating_add(report.retired_objects);
                Ok(total)
            },
        )
    }

    /// Returns compressed bytes still resident while awaiting a complete group.
    pub fn retained_payload_bytes(&self) -> TelemetryResult<u64> {
        let workers = self.worker_senders()?;
        let mut responses = Vec::with_capacity(workers.len());
        for (shard_id, sender) in workers {
            let (response, receiver) = sync_channel(1);
            sender
                .send(SinkCommand::RetainedPayloadBytes { response })
                .map_err(|error| {
                    error.query_error(|| {
                        format!("stripe {shard_id} stopped before reporting resident bytes")
                    })
                })?;
            responses.push((shard_id, receiver));
        }
        responses
            .into_iter()
            .try_fold(0u64, |total, (shard_id, receiver)| {
                let bytes = receiver.recv().map_err(|_| {
                    TelemetryError::QueryWorkerUnavailable(format!(
                        "stripe {shard_id} stopped while reporting resident bytes"
                    ))
                })??;
                Ok(total.saturating_add(bytes))
            })
    }
}
