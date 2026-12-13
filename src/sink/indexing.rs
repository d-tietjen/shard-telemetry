use crate::sink_journal::LegacyJournalAppendOutcome;

use super::*;

/// An immediate result is returned for a conflict. Otherwise the complete
/// indexed transaction stays pinned until any due publication has settled.
pub(super) fn index_apply(
    stripe: &mut TelemetryStripeState,
    checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
    journal: Option<&SinkJournal>,
    validated_signal_cache: &ValidatedSignalCache,
    command: &mut SinkApplyCommand,
    publisher: Option<&Publisher>,
    can_flush: bool,
) -> EngineResult<Option<DurableSinkApply>> {
    let expected = command.expected;
    let next = command.next;
    let appends = command.appends.as_slice();
    if expected.topic_partition != next.topic_partition {
        return Err(EngineError::DurableSinkCheckpoint(
            "expected and next checkpoints refer to different partitions".into(),
        ));
    }
    if appends
        .iter()
        .any(|append| append.topic_partition() != expected.topic_partition)
    {
        return Err(EngineError::DurableSinkCheckpoint(
            "sink transaction contains appends from another partition".into(),
        ));
    }

    let actual = checkpoints
        .lock()
        .map_err(|_| {
            EngineError::DurableSinkUnavailable("shard-telemetry checkpoint lock poisoned".into())
        })?
        .get(&expected.topic_partition)
        .copied()
        .unwrap_or_else(|| DurableSinkCheckpoint::initial(expected.topic_partition));
    if !checkpoint_allows_lane_gap(actual, expected) {
        return Ok(Some(DurableSinkApply::CheckpointConflict(actual)));
    }

    if let Some(indexed) = stripe.indexed_publications.get(&expected.topic_partition) {
        if !indexed.matches(expected, appends, next) {
            return Err(EngineError::DurableSinkCheckpoint(
                "retry does not match the already indexed publication boundary".into(),
            ));
        }
    } else {
        // A previous explicit flush may have lost its CURRENT response.
        // Confirm those immutable chunks before changing a metric accumulator
        // or appending another span to the same resident partition.
        let partition = expected.topic_partition;
        if partition.topic_id != crate::LOGS_TOPIC_ID
            && stripe.signal_tiers.values().any(|state| {
                state
                    .tiers
                    .get(&partition)
                    .is_some_and(|tier| tier.sealed_retry_checkpoint().is_some())
            })
        {
            if !can_flush {
                // Outstanding completions can hold the permits this retry
                // needs. Return to the owner loop so it can retire them.
                return Err(EngineError::DurableSinkUnavailable(
                    "another partition is publishing".into(),
                ));
            }
            match publisher {
                Some(pool) => pool.flush(stripe, partition, Some(expected)),
                None => offload_signal_partition(stripe, partition, expected, true),
            }
            .map_err(log_error_to_engine)?;
        }
        if let Some(journal) = journal {
            append_to_journal(stripe, checkpoints, journal, command, publisher, can_flush)?;
        }
        // StreamEngine validated this unchanged payload before delivery.
        // Remember successful full indexing before any fallible offload:
        // sealed payloads outlive evictable span retry state during an outage.
        let signal_partition = matches!(
            next.topic_partition.topic_id,
            crate::TRACES_TOPIC_ID | crate::METRICS_TOPIC_ID
        );
        if signal_partition {
            stripe.incomplete_signal_index.insert(next.topic_partition);
        }
        index_durable_appends(
            stripe,
            appends,
            validated_signal_cache,
            true,
            expected,
            next,
        )
        .map_err(log_error_to_engine)?;
        if signal_partition {
            stripe.incomplete_signal_index.remove(&next.topic_partition);
        }
        stripe.indexed_publications.insert(
            expected.topic_partition,
            IndexedPublication {
                expected,
                next,
                appends: std::mem::take(&mut command.appends),
            },
        );
    }
    Ok(None)
}

pub(super) fn inline_publication(
    stripe: &mut TelemetryStripeState,
    next: DurableSinkCheckpoint,
) -> EngineResult<usize> {
    let published_logs = stripe
        .logs
        .offload_log_partition(next.topic_partition, false)
        .map_err(log_error_to_engine)?;
    let published_signals = if matches!(
        next.topic_partition.topic_id,
        crate::TRACES_TOPIC_ID | crate::METRICS_TOPIC_ID
    ) {
        offload_signal_partition(stripe, next.topic_partition, next, false)
            .map_err(log_error_to_engine)?
    } else {
        0
    };
    Ok(published_logs.saturating_add(published_signals))
}

pub(super) fn finish_apply(
    stripe: &mut TelemetryStripeState,
    checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
    journal: Option<&SinkJournal>,
    next: DurableSinkCheckpoint,
    published: usize,
) -> EngineResult<DurableSinkApply> {
    if published != 0
        && let Some(journal) = journal
    {
        release_journal_publications(stripe, journal).map_err(log_error_to_engine)?;
    }
    checkpoints
        .lock()
        .map_err(|_| {
            EngineError::DurableSinkUnavailable("shard-telemetry checkpoint lock poisoned".into())
        })?
        .insert(next.topic_partition, next);
    stripe.indexed_publications.remove(&next.topic_partition);
    Ok(DurableSinkApply::Applied)
}

fn append_to_journal(
    stripe: &mut TelemetryStripeState,
    checkpoints: &Mutex<HashMap<TopicPartition, DurableSinkCheckpoint>>,
    journal: &SinkJournal,
    command: &SinkApplyCommand,
    publisher: Option<&Publisher>,
    can_flush: bool,
) -> EngineResult<()> {
    let append = || {
        journal
            .append(command.expected, &command.appends, command.next)
            .map_err(log_error_to_engine)
    };
    if matches!(append()?, LegacyJournalAppendOutcome::Appended) {
        return Ok(());
    }

    // A previous publication can have selected CURRENT and still returned an
    // error after selection. Credit actual selected boundaries before a flush.
    release_journal_publications(stripe, journal).map_err(log_error_to_engine)?;
    if matches!(append()?, LegacyJournalAppendOutcome::Appended) {
        return Ok(());
    }
    if !can_flush {
        return Err(EngineError::DurableSinkUnavailable(
            "journal is waiting for an active publication".into(),
        ));
    }
    let publication = flush_object_tiers(stripe, publisher, checkpoints);
    release_journal_publications(stripe, journal).map_err(log_error_to_engine)?;
    match append()? {
        LegacyJournalAppendOutcome::Appended => Ok(()),
        LegacyJournalAppendOutcome::RequiresPublication {
            pending_bytes,
            requested_bytes,
            limit_bytes,
        } => {
            if let Err(error) = publication {
                return Err(EngineError::DurableSinkUnavailable(error.to_string()));
            }
            Err(EngineError::DurableSinkUnavailable(format!(
                "journal recovery reserve is full: {pending_bytes} retained, {requested_bytes} requested, {limit_bytes} allowed",
            )))
        }
    }
}

pub(super) fn index_durable_appends(
    stripe: &mut TelemetryStripeState,
    appends: &[DurableAppend],
    validated_signal_cache: &ValidatedSignalCache,
    already_validated: bool,
    expected: DurableSinkCheckpoint,
    next: DurableSinkCheckpoint,
) -> TelemetryResult<()> {
    for append in appends {
        if append.physical_shard_id != stripe.stream_shard_id {
            return Err(TelemetryError::WrongStripe {
                expected: stripe.stream_shard_id,
                observed: append.physical_shard_id,
            });
        }
        let topic_partition =
            TopicPartition::new(append.reservation.topic_id, append.reservation.partition_id);
        index_payload(
            stripe,
            topic_partition,
            append.reservation.first_offset,
            Some(append.reservation.record_count.get()),
            &append.payload,
            append.transient_context.as_deref(),
            Some(validated_signal_cache),
            already_validated,
            (expected, next),
        )?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) fn index_payload(
    stripe: &mut TelemetryStripeState,
    topic_partition: TopicPartition,
    first_offset: shard_stream_core::LogicalOffset,
    expected_count: Option<u32>,
    payload: &Bytes,
    transient_context: Option<&[u8]>,
    validated_signal_cache: Option<&ValidatedSignalCache>,
    already_validated: bool,
    checkpoints: (DurableSinkCheckpoint, DurableSinkCheckpoint),
) -> TelemetryResult<()> {
    if !TelemetryEnvelope::is_encoded(payload) {
        return Err(TelemetryError::InvalidTelemetryEnvelope(
            "durable telemetry append is not a STEL envelope",
        ));
    }
    let envelope = if already_validated {
        crate::envelope::TelemetryEnvelope::decode_view_after_validation(payload)?
    } else {
        crate::envelope::TelemetryEnvelope::decode_view(payload)?
    };
    if envelope.signal.topic_id() != topic_partition.topic_id {
        return Err(TelemetryError::InvalidTelemetryEnvelope(
            "signal does not match its shard-stream topic",
        ));
    }
    if expected_count.is_some_and(|count| count != envelope.item_count) {
        return Err(TelemetryError::InvalidTelemetryEnvelope(
            "durable reservation count disagrees with envelope",
        ));
    }
    let cached_signal = match envelope.signal {
        TelemetrySignal::Logs => None,
        TelemetrySignal::Traces | TelemetrySignal::Metrics => {
            validated_signal_cache.and_then(|cache| cache.take(envelope.checksum))
        }
    };
    match envelope.signal {
        TelemetrySignal::Logs => {
            let (tier, pending_work) = stripe.logs.log_pack_admission(topic_partition);
            if stripe.native_resident.is_some() || tier.is_some() {
                crate::ingest_pack::validate_publishable_ingest_pack(
                    envelope.payload,
                    envelope.item_count,
                    stripe.native_resident.map(|resident| resident.append_work),
                    tier,
                    envelope.tenant.len(),
                    pending_work,
                )?;
            }
            // `decode_indexed_ingest_frames` validates every compressed group
            // before publishing its frame metadata. Repeating that checksum
            // scan here only burns CPU on the live path; the same validation
            // remains active during recovery through the stripe apply path.
            let payload_start = payload.len().checked_sub(envelope.payload.len()).ok_or(
                TelemetryError::InvalidTelemetryEnvelope("log payload is outside its envelope"),
            )?;
            stripe.logs.apply_checkpointed_ingest_pack(
                Arc::from(envelope.tenant),
                topic_partition,
                first_offset,
                envelope.item_count,
                payload.slice(payload_start..),
                transient_context,
                already_validated,
                checkpoints,
            )?;
        }
        TelemetrySignal::Traces => {
            let records = match cached_signal {
                Some(ValidatedSignalPayload::Traces(records)) => records,
                _ => {
                    if let Some(resident) = stripe.native_resident {
                        crate::trace::decode_trace_block_with_work_limits(
                            envelope.payload,
                            None,
                            Some(resident.append_work),
                        )?
                    } else {
                        decode_trace_block(envelope.payload)?
                    }
                }
            };
            validate_relative_offsets(
                records.iter().map(|record| record.record_ref.offset),
                envelope.item_count,
            )?;
            for mut record in records {
                record.stream_shard_id = stripe.stream_shard_id;
                record.record_ref = crate::TelemetryRecordRef::for_signal(
                    TelemetrySignal::Traces,
                    topic_partition,
                    absolute_offset(topic_partition, first_offset, record.record_ref.offset)?,
                );
                let append_time = record.end_time_unix_nanos().unwrap_or(u64::MAX);
                let outcome = stripe.traces.apply_ref(&record, append_time)?;
                if matches!(
                    outcome,
                    TraceApplyOutcome::Inserted | TraceApplyOutcome::Replaced
                ) {
                    stripe.correlations.index_span(&record);
                }
            }
        }
        TelemetrySignal::Metrics => {
            if envelope.routing_metadata.len() != 5 {
                return Err(TelemetryError::InvalidTelemetryEnvelope(
                    "metric routing metadata must contain partition and protocol",
                ));
            }
            let routed_partition = u32::from_le_bytes(
                envelope.routing_metadata[..4]
                    .try_into()
                    .expect("fixed metric partition bytes"),
            );
            if routed_partition != topic_partition.partition_id.get() {
                return Err(TelemetryError::InvalidTelemetryEnvelope(
                    "metric routing metadata partition mismatch",
                ));
            }
            let protocol = MetricIngestProtocol::from_wire(envelope.routing_metadata[4])?;
            let records = match cached_signal {
                Some(ValidatedSignalPayload::Metrics(records)) => records,
                _ => {
                    if let Some(resident) = stripe.native_resident {
                        crate::metric::decode_metric_chunk_with_work_limits(
                            envelope.payload,
                            Some(resident.append_work),
                        )?
                    } else {
                        decode_metric_chunk(envelope.payload)?
                    }
                }
            };
            validate_relative_offsets(
                records.iter().map(|record| record.record_ref.offset),
                envelope.item_count,
            )?;
            for mut record in records {
                record.stream_shard_id = stripe.stream_shard_id;
                record.record_ref = crate::TelemetryRecordRef::for_signal(
                    TelemetrySignal::Metrics,
                    topic_partition,
                    absolute_offset(topic_partition, first_offset, record.record_ref.offset)?,
                );
                let outcome = stripe.metrics.apply_ref(&record, protocol)?;
                if matches!(
                    outcome,
                    MetricApplyOutcome::Inserted
                        | MetricApplyOutcome::Replaced
                        | MetricApplyOutcome::OutOfOrder
                ) {
                    stripe.correlations.index_metric(&record);
                }
            }
        }
    }
    Ok(())
}
