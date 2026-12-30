use super::*;
use crate::sink_journal::JournalRecoveryAdmission;

struct JournalRecoveryPlan {
    bytes: usize,
    pending_bytes_per_stripe: usize,
    partitions: usize,
    max_append_bytes: usize,
}

impl JournalRecoveryPlan {
    fn new(
        recovery_bytes: usize,
        shards: usize,
        partitions: usize,
        max_append_bytes: usize,
    ) -> TelemetryResult<Self> {
        let checkpoint_bytes = SinkJournal::recovery_checkpoint_bytes(partitions);
        let append_bytes = SinkJournal::single_append_recovery_bytes(max_append_bytes)?;
        let maps_and_scratch = checkpoint_bytes
            .saturating_add(SinkJournal::recovery_scratch_bytes())
            .saturating_mul(shards);
        let minimum = maps_and_scratch.saturating_add(append_bytes.saturating_mul(shards));
        let bytes = (recovery_bytes / 4).max(minimum);
        if shards == 0 || bytes >= recovery_bytes {
            return Err(TelemetryError::InvalidConfiguration(
                "recovery allowance cannot fit the journal topology and one append per stripe"
                    .into(),
            ));
        }
        Ok(Self {
            bytes,
            pending_bytes_per_stripe: (bytes - maps_and_scratch) / shards,
            partitions,
            max_append_bytes,
        })
    }
}

impl TelemetrySinkFactory {
    /// Creates a factory with one stripe available for each physical shard.
    pub fn new(
        shard_ids: impl IntoIterator<Item = ShardId>,
        config: OtlpSinkConfig,
    ) -> TelemetryResult<Self> {
        Self::new_with_optional_dictionary_catalog(shard_ids, config, None, None, None)
    }

    pub(crate) fn new_with_catalog_recovery_limit(
        shard_ids: impl IntoIterator<Item = ShardId>,
        config: OtlpSinkConfig,
        max_bytes: usize,
        max_append_bytes: usize,
    ) -> TelemetryResult<Self> {
        let shard_ids = shard_ids.into_iter().collect::<Vec<_>>();
        let shards = shard_ids.len();
        Self::new_with_optional_dictionary_catalog(
            shard_ids,
            config,
            None,
            None,
            Some((shards, max_bytes, max_append_bytes)),
        )
    }

    /// Creates a sink factory whose stripe workers adopt immutable dictionary
    /// publications once per durable append batch.
    pub fn with_dictionary_catalog(
        shard_ids: impl IntoIterator<Item = ShardId>,
        config: OtlpSinkConfig,
        dictionary_catalog: Arc<DictionaryCatalog>,
    ) -> TelemetryResult<Self> {
        Self::new_with_optional_dictionary_catalog(
            shard_ids,
            config,
            Some(dictionary_catalog),
            None,
            None,
        )
    }

    /// Creates sink workers that continuously sample sealed blocks and adopt
    /// admitted immutable dictionary generations at durable append boundaries.
    pub fn with_realtime_dictionary(
        shard_ids: impl IntoIterator<Item = ShardId>,
        config: OtlpSinkConfig,
        trainer: &RealtimeDictionaryTrainer,
    ) -> TelemetryResult<Self> {
        Self::new_with_optional_dictionary_catalog(
            shard_ids,
            config,
            Some(trainer.catalog()),
            Some(trainer.observer()),
            None,
        )
    }

    fn new_with_optional_dictionary_catalog(
        shard_ids: impl IntoIterator<Item = ShardId>,
        config: OtlpSinkConfig,
        dictionary_catalog: Option<Arc<DictionaryCatalog>>,
        realtime_dictionary: Option<RealtimeDictionaryObserver>,
        catalog_recovery: Option<(usize, usize, usize)>,
    ) -> TelemetryResult<Self> {
        config.validate()?;
        let mut available = HashMap::new();
        let mut recovered_checkpoints = HashMap::new();
        let mut recovered_transactions = Vec::new();
        let mut journals = HashMap::new();
        let mut bounded_journal_shards = Vec::new();
        let checkpoint_affinity = Arc::new(OnceLock::new());
        let object_store = config.object_tier.as_ref().map(|tier| tier.store.clone());
        let journal_recovery = if config.state_directory.is_some()
            && let Some((shards, bytes, max_append_bytes)) = catalog_recovery
        {
            let tier = config
                .object_tier
                .as_ref()
                .ok_or(TelemetryError::InvalidConfig(
                    "bounded sink journal recovery requires an immutable object tier",
                ))?;
            Some(JournalRecoveryPlan::new(
                bytes,
                shards,
                tier.partitions.len(),
                max_append_bytes,
            )?)
        } else {
            None
        };
        let catalog_startup = config
            .object_tier
            .as_ref()
            .map(|tier| {
                let startup = CatalogStartup::new(tier.store.clone(), tier.partitions.len())?
                    .with_query_work_limits(config.native_query_work);
                match catalog_recovery {
                    Some((shards, max_bytes, _)) => {
                        let namespaces = shards.checked_mul(tier.partitions.len()).ok_or(
                            TelemetryError::InvalidConfig(
                                "catalog recovery topology exceeds the address space",
                            ),
                        )?;
                        let reserved = journal_recovery.as_ref().map_or(0, |journal| journal.bytes);
                        startup.with_recovery_limit(max_bytes - reserved, namespaces)
                    }
                    None => Ok(startup),
                }
            })
            .transpose()?;
        let tier_caches = config
            .object_tier
            .as_ref()
            .map(|tier| {
                Ok::<_, TelemetryError>(TierCaches {
                    control: Arc::new(SsdObjectCache::open(
                        &tier.control_cache_directory,
                        tier.control_cache,
                    )?),
                    payload: Arc::new(SsdObjectCache::open(
                        &tier.payload_cache_directory,
                        tier.payload_cache,
                    )?),
                })
            })
            .transpose()?;
        for shard_id in shard_ids {
            let mut logs = match &dictionary_catalog {
                Some(dictionary_catalog) => LogStripe::with_dictionary_catalog(
                    shard_id,
                    config.stripe.clone(),
                    Arc::clone(dictionary_catalog),
                )?,
                None => LogStripe::new(shard_id, config.stripe.clone())?,
            };
            logs.set_query_work_limits(config.native_query_work);
            if let Some(observer) = &realtime_dictionary {
                logs.attach_realtime_dictionary(observer.clone());
            }
            if let (Some(tier), Some(caches), Some(startup)) =
                (&config.object_tier, &tier_caches, &catalog_startup)
            {
                let log_partitions = tier
                    .partitions
                    .iter()
                    .copied()
                    .filter(|partition| partition.topic_id == TelemetrySignal::Logs.topic_id())
                    .collect::<Vec<_>>();
                if !log_partitions.is_empty() {
                    for checkpoint in logs.attach_object_tier(
                        startup,
                        tier.spool_directory.clone(),
                        (Arc::clone(&caches.control), Arc::clone(&caches.payload)),
                        &log_partitions,
                        tier.tier,
                        tier.warm_local_cache_on_publish,
                    )? {
                        merge_recovered_checkpoint(&mut recovered_checkpoints, checkpoint)?;
                    }
                    if let Some(resident) = config.native_resident {
                        logs.set_group_scratch_bytes(resident.append_work.max_winner_bytes);
                    }
                }
            }
            if let Some(directory) = &config.state_directory {
                if catalog_recovery.is_some() {
                    bounded_journal_shards.push(shard_id);
                } else {
                    let (journal, recovered) = SinkJournal::open(
                        directory,
                        shard_id,
                        config.max_journal_bytes,
                        config.journal_sync_each_append,
                    )?;
                    recovered_transactions.extend(
                        recovered
                            .into_iter()
                            .map(|transaction| (shard_id, transaction)),
                    );
                    journals.insert(shard_id, Arc::new(journal));
                }
            }
            let mut signal_tiers = HashMap::new();
            let mut metrics =
                MetricStripe::new(config.signals.metrics.head_memory_bytes_per_stripe)?;
            if let (Some(tier), Some(caches), Some(startup)) =
                (&config.object_tier, &tier_caches, &catalog_startup)
            {
                for signal in [TelemetrySignal::Traces, TelemetrySignal::Metrics] {
                    let mut native_tier = tier.tier;
                    if let Some(resident) = config.native_resident {
                        native_tier.target_group_payload_bytes = native_tier
                            .target_group_payload_bytes
                            .min(resident.publication_target_bytes());
                        native_tier.max_group_payload_bytes = native_tier
                            .max_group_payload_bytes
                            .min(resident.max_payload_bytes_per_partition);
                    }
                    if let Some(opened) = SignalTierState::open(
                        signal,
                        shard_id,
                        startup,
                        tier,
                        caches,
                        native_tier,
                        &mut metrics,
                    )? {
                        for checkpoint in opened.checkpoints {
                            merge_recovered_checkpoint(&mut recovered_checkpoints, checkpoint)?;
                        }
                        signal_tiers.insert(signal, opened.state);
                    }
                }
            }
            let mut traces = TraceStripe::new(config.signals.traces.head_memory_bytes_per_stripe)?;
            traces.set_query_work_limits(config.native_query_work);
            metrics.set_query_work_limits(config.native_query_work);
            traces.set_resident_payload_limit(
                config
                    .native_resident
                    .map(|resident| resident.max_payload_bytes_per_partition),
            );
            metrics.set_resident_payload_limit(
                config
                    .native_resident
                    .map(|resident| resident.max_payload_bytes_per_partition),
            );
            let stripe = TelemetryStripeState {
                stream_shard_id: shard_id,
                logs,
                traces,
                metrics,
                correlations: CorrelationIndex::new(config.correlations),
                log_partitions: config.signals.logs.logical_partitions.get(),
                signal_tiers,
                indexed_publications: HashMap::new(),
                incomplete_signal_index: HashSet::default(),
                checkpoint_affinity: Arc::clone(&checkpoint_affinity),
                router: TelemetryRouter::from_config(&config.signals),
                native_query_work: config.native_query_work,
                native_resident: config.native_resident,
            };
            if available.insert(shard_id, stripe).is_some() {
                return Err(TelemetryError::DuplicateStripe(shard_id));
            }
        }
        if available.is_empty() {
            return Err(TelemetryError::InvalidConfig(
                "log sink requires at least one shard",
            ));
        }
        if let (Some(directory), Some(journal)) = (&config.state_directory, &journal_recovery) {
            // The selected catalogs cannot consume any journal headroom.
            let budget = crate::tier::CatalogRecoveryBudget::new(journal.bytes, 0)?;
            // Compare every journal against the complete immutable catalog
            // checkpoint map, including checkpoints from later shards.
            let admission = JournalRecoveryAdmission {
                budget: &budget,
                catalog_checkpoints: &recovered_checkpoints,
                max_append_bytes: journal.max_append_bytes,
                max_pending_bytes: journal.pending_bytes_per_stripe,
                max_checkpoint_entries: journal.partitions,
            };
            for shard_id in bounded_journal_shards {
                let (journal, recovered) = SinkJournal::open_with_recovery_admission(
                    directory,
                    shard_id,
                    config.max_journal_bytes,
                    config.journal_sync_each_append,
                    Some(admission),
                )?;
                recovered_transactions.extend(
                    recovered
                        .into_iter()
                        .map(|transaction| (shard_id, transaction)),
                );
                journals.insert(shard_id, Arc::new(journal));
            }
        }
        if let Some(startup) = catalog_startup {
            startup.report();
        }
        recovered_transactions.sort_unstable_by_key(|(_, transaction)| {
            (
                transaction.expected.topic_partition.topic_id,
                transaction.expected.topic_partition.partition_id,
                transaction.expected.next_placement_sequence,
            )
        });
        for (shard_id, transaction) in recovered_transactions {
            let actual = recovered_checkpoints
                .get(&transaction.expected.topic_partition)
                .copied()
                .unwrap_or_else(|| {
                    DurableSinkCheckpoint::initial(transaction.expected.topic_partition)
                });
            if checkpoint_covers(actual, transaction.next) {
                continue;
            }
            if !checkpoint_allows_lane_gap(actual, transaction.expected) {
                return Err(TelemetryError::CorruptSinkJournal(
                    "recovered checkpoint chain conflicts across stripes".into(),
                ));
            }
            let stripe = available
                .get_mut(&shard_id)
                .ok_or(TelemetryError::UnknownStripe(shard_id))?;
            for append in &transaction.appends {
                index_payload(
                    stripe,
                    append.topic_partition,
                    append.first_offset,
                    None,
                    &append.payload,
                    None,
                    None,
                    false,
                    (transaction.expected, transaction.next),
                )?;
            }
            seal_native_signal_boundary(stripe, transaction.next.topic_partition)?;
            recovered_checkpoints.insert(transaction.next.topic_partition, transaction.next);
        }
        let validated_signal_cache = if let Some(resident) = config.native_resident {
            let owners = u64::from(
                config
                    .signals
                    .traces
                    .physical_stripes
                    .get()
                    .max(config.signals.metrics.physical_stripes.get()),
            );
            ValidatedSignalCache::bounded(resident.cache_bytes(owners))
        } else {
            ValidatedSignalCache::default()
        };
        let active_log_partition_cache = config
            .native_query_work
            .is_none()
            .then(|| Arc::new(Mutex::new(ActiveLogPartitionCache::default())));
        Ok(Self {
            config,
            available: Mutex::new(available),
            writer: None,
            checkpoints: Arc::new(Mutex::new(recovered_checkpoints)),
            journals: Mutex::new(journals),
            query_workers: Arc::new(RwLock::new(QueryWorkerRegistry::default())),
            correlation_buffers: Arc::new(Mutex::new(CorrelationBufferPool::default())),
            active_log_partition_cache,
            checkpoint_affinity,
            validated_signal_cache: Arc::new(validated_signal_cache),
            native_validation: Mutex::new(()),
            journal_max_append_bytes: journal_recovery.map(|plan| plan.max_append_bytes),
            tier_caches,
            object_store,
            publisher: None,
        })
    }

    pub(crate) fn with_background_publication(
        mut self,
        workers: usize,
        budget: usize,
        payload_limit: u64,
        lease: Option<Arc<crate::storage_format::DataDirectoryLease>>,
    ) -> TelemetryResult<Self> {
        if self.writer.is_some()
            && let Some(tier) = &self.config.object_tier
            && Publisher::group_handoff_limit(tier.tier.max_blocks_per_group) > budget / 2
        {
            return Err(TelemetryError::InvalidConfig(
                "max_blocks_per_group exceeds the placed writer handoff budget",
            ));
        }
        self.publisher = Some(Arc::new(Publisher::new(
            workers,
            budget,
            payload_limit,
            self.writer.is_some(),
            lease,
        )?));
        Ok(self)
    }

    /// Returns a cloneable coordinator for querying the owner-only stripe
    /// workers after they have been opened by shard-stream.
    #[must_use]
    pub fn service(&self) -> TelemetryService {
        TelemetryService {
            projections: self
                .config
                .object_tier
                .as_ref()
                .zip(self.tier_caches.as_ref())
                .map(|(tier, caches)| {
                    Arc::new(crate::projection::Storage::new(
                        tier,
                        Arc::clone(&caches.control),
                        Arc::clone(&caches.payload),
                        self.config.native_query_work,
                    ))
                }),
            max_ingest_bytes: self
                .config
                .signals
                .maximum_ingest_bytes(self.config.native_resident),
            native_query_work: self.config.native_query_work,
            native_resident: self.config.native_resident,
            workers: Arc::clone(&self.query_workers),
            correlation_buffers: Arc::clone(&self.correlation_buffers),
            active_log_partition_cache: self.active_log_partition_cache.clone(),
            checkpoint_affinity: Arc::clone(&self.checkpoint_affinity),
            tier_caches: self.tier_caches.clone(),
            object_store: self.object_store.clone(),
            publisher: self.publisher.clone(),
            router: TelemetryRouter::from_config(&self.config.signals),
        }
    }
}

impl DurableAppendSinkFactory for TelemetrySinkFactory {
    fn validate_append(&self, payload: &[u8], record_count: NonZeroU32) -> EngineResult<()> {
        if self
            .journal_max_append_bytes
            .is_some_and(|limit| payload.len() > limit)
        {
            return Err(EngineError::InvalidConfig(
                "append exceeds the sink journal recovery allowance".into(),
            ));
        }
        let _materialization = if let Some(resident) = self.config.native_resident {
            if payload.len() > resident.append_work.max_encoded_block_bytes {
                return Err(EngineError::InvalidConfig(
                    "native append exceeds the resident encoded input allowance".into(),
                ));
            }
            resident
                .append_work
                .rows(record_count.get() as usize)
                .map_err(log_error_to_engine)?;
            resident
                .append_work
                .winners(record_count.get() as usize)
                .map_err(log_error_to_engine)?;
            Some(self.native_validation.lock().map_err(|_| {
                EngineError::DurableSinkUnavailable("native append preflight lock poisoned".into())
            })?)
        } else {
            None
        };
        if !TelemetryEnvelope::is_encoded(payload) {
            return Err(EngineError::InvalidConfig(
                "durable telemetry appends require the STEL envelope".into(),
            ));
        }
        let envelope = crate::envelope::TelemetryEnvelope::decode_view(payload)
            .map_err(log_error_to_engine)?;
        if envelope.item_count != record_count.get() {
            return Err(EngineError::InvalidConfig(format!(
                "STEL envelope contains {} items, request reserved {}",
                envelope.item_count,
                record_count.get()
            )));
        }
        let decoded_count = match envelope.signal {
            TelemetrySignal::Logs => {
                if self.config.object_tier.is_some() || self.config.native_resident.is_some() {
                    crate::ingest_pack::validate_publishable_ingest_pack(
                        envelope.payload,
                        envelope.item_count,
                        self.config.native_resident.map(|r| r.append_work),
                        self.config.object_tier.as_ref().map(|tier| tier.tier),
                        envelope.tenant.len(),
                        0,
                    )
                } else {
                    validate_ingest_pack(envelope.payload, envelope.item_count)
                }
                .map_err(log_error_to_engine)?;
                envelope.item_count as usize
            }
            TelemetrySignal::Traces => {
                let records = if let Some(resident) = self.config.native_resident {
                    crate::trace::decode_trace_block_with_work_limits(
                        envelope.payload,
                        None,
                        Some(resident.append_work),
                    )
                } else {
                    decode_trace_block(envelope.payload)
                }
                .map_err(log_error_to_engine)?;
                let charge = if let Some(resident) = self.config.native_resident {
                    resident
                        .charge_records(&records, |record| {
                            crate::encode_trace_block(std::slice::from_ref(record))
                        })
                        .map_err(log_error_to_engine)?
                } else {
                    envelope.payload.len()
                };
                let decoded_count = records.len();
                if decoded_count == envelope.item_count as usize {
                    self.validated_signal_cache.insert(
                        envelope.checksum,
                        charge,
                        ValidatedSignalPayload::Traces(records),
                    );
                }
                decoded_count
            }
            TelemetrySignal::Metrics => {
                let records = if let Some(resident) = self.config.native_resident {
                    crate::metric::decode_metric_chunk_with_work_limits(
                        envelope.payload,
                        Some(resident.append_work),
                    )
                } else {
                    decode_metric_chunk(envelope.payload)
                }
                .map_err(log_error_to_engine)?;
                let charge = if let Some(resident) = self.config.native_resident {
                    resident
                        .charge_records(&records, |record| {
                            crate::encode_metric_chunk(std::slice::from_ref(record))
                        })
                        .map_err(log_error_to_engine)?
                } else {
                    envelope.payload.len()
                };
                let decoded_count = records.len();
                if decoded_count == envelope.item_count as usize {
                    self.validated_signal_cache.insert(
                        envelope.checksum,
                        charge,
                        ValidatedSignalPayload::Metrics(records),
                    );
                }
                decoded_count
            }
        };
        if decoded_count != envelope.item_count as usize {
            return Err(EngineError::InvalidConfig(
                "STEL signal payload item count mismatch".into(),
            ));
        }
        Ok(())
    }

    fn load_checkpoint(
        &self,
        topic_partition: TopicPartition,
    ) -> EngineResult<Option<DurableSinkCheckpoint>> {
        self.checkpoints
            .lock()
            .map(|checkpoints| checkpoints.get(&topic_partition).copied())
            .map_err(|_| {
                EngineError::DurableSinkUnavailable(
                    "shard-telemetry checkpoint lock poisoned".into(),
                )
            })
    }

    #[cfg(unix)]
    fn load_checkpoint_until(
        &self,
        topic_partition: TopicPartition,
        work: &shard_stream_engine::NativeResumeWork,
    ) -> shard_stream_engine::NativeResumeCallbackResult<Option<DurableSinkCheckpoint>> {
        super::bounded_callback::load_checkpoint_until(&self.checkpoints, topic_partition, work)
    }

    fn open_shard(&self, shard_id: ShardId) -> EngineResult<Arc<dyn DurableAppendSink>> {
        let stripe = self
            .available
            .lock()
            .map_err(|_| {
                EngineError::CorruptState("shard-telemetry sink factory lock poisoned".into())
            })?
            .remove(&shard_id)
            .ok_or(EngineError::UnknownShard(shard_id))?;
        let (sender, receiver) = sink_command_channel(
            self.config.queue_slots,
            self.publisher.is_some()
                || self.config.native_query_work.is_some()
                || self.config.native_resident.is_some(),
        );
        let checkpoints = Arc::clone(&self.checkpoints);
        let journal = self
            .journals
            .lock()
            .map_err(|_| EngineError::CorruptState("shard-telemetry journal lock poisoned".into()))?
            .remove(&shard_id);
        let active_log_partition_cache = self.active_log_partition_cache.clone();
        let validated_signal_cache = Arc::clone(&self.validated_signal_cache);
        let publisher = self.publisher.clone();
        let (placement, ready) = self
            .writer
            .clone()
            .map(|plan| {
                let (tx, rx) = std::sync::mpsc::sync_channel(0);
                ((plan, tx), rx)
            })
            .unzip();
        let worker = thread::Builder::new()
            .name(format!("shard-telemetry-index-{shard_id}"))
            .spawn(move || {
                if let Some((plan, started)) = placement {
                    let result = plan.bind(shard_id.get() as usize);
                    let ok = result.is_ok();
                    if started.send(result).is_err() || !ok {
                        return;
                    }
                }
                run_sink_worker(
                    stripe,
                    checkpoints,
                    journal,
                    active_log_partition_cache,
                    validated_signal_cache,
                    receiver,
                    publisher,
                )
            })
            .map_err(|error| {
                EngineError::InvalidConfig(format!("failed to spawn shard-telemetry sink: {error}"))
            })?;
        if let Some(rx) = ready
            && let Err(error) = rx
                .recv()
                .unwrap_or_else(|_| Err("writer exited during placement".into()))
        {
            let _ = worker.join();
            return Err(EngineError::InvalidConfig(error));
        }
        self.query_workers
            .write()
            .map_err(|_| {
                EngineError::CorruptState("shard-telemetry query registry poisoned".into())
            })?
            .insert(shard_id, sender.clone());
        Ok(Arc::new(ShardTelemetryStripeSink {
            state: ShardSinkOwner::Legacy(Arc::new(SinkState {
                shard_id,
                sender: Mutex::new(Some(sender)),
                worker: Mutex::new(Some(worker)),
                query_workers: Arc::clone(&self.query_workers),
            })),
        }))
    }
}
