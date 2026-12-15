use super::*;

impl DurableTelemetryStore {
    pub(super) fn append_telemetry_partition(
        &self,
        partition: &crate::NativePartitionAppend,
        wait_for_index: bool,
    ) -> Result<crate::NativePartitionAck, LokiApiError> {
        self.check_append_partitions(std::slice::from_ref(partition))?;
        let payload = partition
            .envelope
            .encode()
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        self.append_telemetry_partition_with_encoded_envelope(
            partition,
            Bytes::from(payload),
            wait_for_index,
        )
    }

    pub(super) fn append_telemetry_partition_with_encoded_envelope(
        &self,
        partition: &crate::NativePartitionAppend,
        payload: Bytes,
        wait_for_index: bool,
    ) -> Result<crate::NativePartitionAck, LokiApiError> {
        self.append_telemetry_partition_with_fields(
            partition.topic_partition,
            partition.envelope.item_count,
            payload,
            partition
                .transient_context
                .as_deref()
                .map(Bytes::copy_from_slice),
            wait_for_index,
        )
    }

    pub(super) fn append_telemetry_partition_with_fields(
        &self,
        topic_partition: TopicPartition,
        record_count: u32,
        payload: Bytes,
        transient_context: Option<Bytes>,
        wait_for_index: bool,
    ) -> Result<crate::NativePartitionAck, LokiApiError> {
        self.append_with_receipt(
            topic_partition,
            record_count,
            payload,
            transient_context,
            wait_for_index,
            None,
        )
    }

    pub(super) fn append_with_receipt(
        &self,
        topic_partition: TopicPartition,
        record_count: u32,
        payload: Bytes,
        transient_context: Option<Bytes>,
        wait_for_index: bool,
        receipt: Option<(u128, String)>,
    ) -> Result<crate::NativePartitionAck, LokiApiError> {
        self.check_append_encoded_sizes(std::iter::once(payload.len()))?;
        let dispatch = self
            .service
            .projections
            .as_ref()
            .map(|storage| storage.dispatch(topic_partition))
            .transpose()?
            .map(|dispatch| dispatch.with_store(self));
        let block = dispatch
            .as_ref()
            .filter(|guard| guard.active())
            .map(|guard| (guard, payload.clone()));
        let leader_epoch = self.append_gate.as_ref().map_or(Ok(None), |gate| {
            gate.append_leader_epoch(topic_partition)
                .map_err(LokiApiError::unavailable)
        })?;
        let request_id = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let request = AppendRequest {
            request_id: u128::from(request_id),
            topic_id: topic_partition.topic_id,
            partition_id: topic_partition.partition_id,
            record_count,
            payload,
            durability: self.append_durability,
            producer: None,
            atomic_group: None,
            leader_epoch,
            extension_context: None,
        };
        let appended = if let Some(transient_context) = transient_context {
            self.engine
                .append_with_durable_sink_context(request, transient_context)
        } else {
            self.engine.append(request)
        }
        .map_err(engine_error)?;
        if wait_for_index {
            let target = DurableSinkCheckpoint {
                topic_partition,
                next_placement_sequence: PlacementSequence::new(
                    appended
                        .placement
                        .sequence
                        .get()
                        .checked_add(1)
                        .ok_or_else(|| LokiApiError::internal("placement sequence exhausted"))?,
                ),
                next_offset: LogicalOffset::new(
                    appended
                        .last_offset
                        .get()
                        .checked_add(1)
                        .ok_or_else(|| LokiApiError::internal("logical offset exhausted"))?,
                ),
            };
            self.engine
                .wait_for_durable_sink_checkpoint(target)
                .map_err(engine_error)?;
        }
        let ack = crate::NativePartitionAck {
            topic_partition,
            first_offset: appended.first_offset.get(),
            last_offset: appended.last_offset.get(),
        };
        // Persist the retry identity before dispatch. Even interruption during
        // a target PUT must never turn an authenticated retry into a new insert.
        if let Some((id, digest)) = receipt {
            self.append_receipts
                .complete(
                    id,
                    digest,
                    crate::NativeTelemetryAppendAck {
                        partitions: vec![ack],
                    },
                )
                .map_err(|error| error.after_commit(ack))?;
        }
        if let Some((dispatch, bytes)) = block {
            dispatch
                .encoded(ack, &bytes)
                .map_err(|error| error.after_commit(ack))?;
        }
        Ok(ack)
    }

    pub(super) fn check_append_partitions(
        &self,
        partitions: &[crate::NativePartitionAppend],
    ) -> Result<(), LokiApiError> {
        self.check_append_partition_sizes(partitions)?;
        if partitions.is_empty() {
            return Ok(());
        }
        self.append_gate.as_ref().map_or(Ok(()), |gate| {
            gate.check_append_partitions(partitions)
                .map_err(LokiApiError::unavailable)
        })
    }

    pub(super) fn check_append_partition_sizes(
        &self,
        partitions: &[crate::NativePartitionAppend],
    ) -> Result<(), LokiApiError> {
        self.check_append_encoded_sizes(
            partitions
                .iter()
                .map(|partition| partition.envelope.encoded_len())
                .collect::<crate::TelemetryResult<Vec<_>>>()
                .map_err(|error| LokiApiError::bad_request(error.to_string()))?,
        )
    }

    pub(super) fn check_append_partition_encoded(
        &self,
        topic_partition: TopicPartition,
        record_count: u32,
        encoded_envelope: &[u8],
        transient_context: Option<&[u8]>,
        already_validated: bool,
    ) -> Result<(), LokiApiError> {
        self.check_append_encoded_sizes(std::iter::once(encoded_envelope.len()))?;
        let Some(gate) = &self.append_gate else {
            return Ok(());
        };
        let envelope = if already_validated {
            let view = crate::TelemetryEnvelope::decode_view_after_validation(encoded_envelope)
                .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
            crate::TelemetryEnvelope::new(
                view.signal,
                view.tenant,
                view.item_count,
                view.routing_metadata,
                view.payload,
            )
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?
        } else {
            crate::TelemetryEnvelope::decode(encoded_envelope)
                .map_err(|error| LokiApiError::bad_request(error.to_string()))?
        };
        if envelope.item_count != record_count {
            return Err(LokiApiError::bad_request(
                "native append metadata count disagrees with its envelope",
            ));
        }
        gate.check_append_partitions(&[crate::NativePartitionAppend {
            topic_partition,
            envelope,
            transient_context: transient_context.map(Arc::<[u8]>::from),
        }])
        .map_err(LokiApiError::unavailable)
    }

    pub(super) fn check_append_encoded_sizes(
        &self,
        sizes: impl IntoIterator<Item = usize>,
    ) -> Result<(), LokiApiError> {
        self.require_writable_source()?;
        let mut total = 0_usize;
        for size in sizes {
            if size > self.engine.maximum_batch_bytes() {
                return Err(LokiApiError::bad_request(
                    "telemetry envelope exceeds the configured engine append limit",
                ));
            }
            total = total.checked_add(size).ok_or_else(|| {
                LokiApiError::bad_request("telemetry batch encoding size exceeds usize")
            })?;
            if total > self.service.maximum_ingest_bytes() {
                return Err(LokiApiError::bad_request(
                    "telemetry batch exceeds the configured signal ingestion limit",
                ));
            }
        }
        Ok(())
    }
}
