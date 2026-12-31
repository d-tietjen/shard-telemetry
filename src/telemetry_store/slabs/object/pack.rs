//! Build the ordinary reader's payload/index pair directly from owner slots.
use super::*;
use crate::tier::{PackPlan, SignalRecovery, StagedGroup};
use crate::{MetricApplyOutcome, MetricIngestProtocol, MetricStripe, TelemetryRecordRef};

#[derive(Clone, Copy)]
pub(super) struct Boundary {
    pub topic: TopicPartition,
    pub sequence: u64,
    pub first_block: u64,
    pub first: u64,
    pub checkpoint: TierCheckpoint,
    pub budget: Budget,
}

pub(super) struct Pack {
    pub group: StagedGroup,
    pub recovery: Option<SignalRecovery>,
}

// The encoder can refer to a promoted field instead of writing an ID twice.
// After normalization a typed ID always has a matching field. Check all
// occurrences because a decoder can encounter a conflicting one first.
fn validate_log_identity(tenant: &str, event: &OtlpLogEvent) -> TelemetryResult<()> {
    if let Some(id) = event.trace_id {
        crate::TraceId::from_bytes(*id.as_bytes())?;
    }
    if let Some(id) = event.span_id {
        crate::SpanId::from_bytes(*id.as_bytes())?;
    }
    let mut trace: Option<&str> = None;
    let mut span: Option<&str> = None;
    for field in event.fields.iter() {
        let seen = match field.key.as_ref() {
            "otel.trace_id" if event.trace_id.is_some() => &mut trace,
            "otel.span_id" if event.span_id.is_some() => &mut span,
            crate::signal_ingest::TENANT_FIELD if field.value.as_ref() != tenant => {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "conflicting log tenant",
                ));
            }
            _ => continue,
        };
        if seen
            .replace(field.value.as_ref())
            .is_some_and(|prior| !prior.eq_ignore_ascii_case(&field.value))
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "conflicting promoted log ID",
            ));
        }
    }
    Ok(())
}

fn span_key(s: &crate::DurableSpan) -> (crate::TraceId, crate::SpanId, &str) {
    (s.trace_id, s.span_id, s.tenant.as_ref())
}

impl Boundary {
    pub fn build(
        self,
        jobs: &mut [Job],
        signal: TelemetrySignal,
        plan: PackPlan<'_>,
        previous: &[u8],
    ) -> TelemetryResult<Pack> {
        let (group, recovery) = match signal {
            TelemetrySignal::Logs => (self.logs(jobs, plan)?, None),
            TelemetrySignal::Traces => (self.traces(jobs, plan)?, None),
            TelemetrySignal::Metrics => {
                let (group, bytes) = self.metrics(jobs, plan, previous)?;
                (group, Some(SignalRecovery::Inline(bytes)))
            }
        };
        let rows = group
            .source
            .blocks
            .iter()
            .map(|b| u64::from(b.record_count))
            .sum::<u64>();
        if rows != self.checkpoint.next_offset - self.first {
            return Err(TelemetryError::InvalidBlockEncoding(
                "pack row count changed",
            ));
        }
        Ok(Pack { group, recovery })
    }

    fn logs(self, jobs: &mut [Job], plan: PackPlan<'_>) -> TelemetryResult<StagedGroup> {
        let mut appends = Vec::new();
        let mut offset = self.first;
        let mut frame_id = self.first_block;
        let mut room = self.budget.pack;
        for job in jobs {
            for (rows, frame) in job.slot.for_topic(self.topic) {
                let (bytes, context, count) = match (rows, frame.take()) {
                    (Rows::Logs(events), None) => {
                        crate::signal_ingest::normalize_log_fields(&job.tenant, events)?;
                        for event in events.iter() {
                            validate_log_identity(&job.tenant, event)?;
                        }
                        let mut payload = Vec::new();
                        let info =
                            crate::ingest_pack::append_ingest_pack(&mut payload, events, room)?;
                        let count = u32::try_from(events.len())
                            .map_err(|_| TelemetryError::RecordTooLarge)?;
                        room = room
                            .checked_sub(payload.capacity().saturating_add(info.capacity()))
                            .ok_or(TelemetryError::RecordTooLarge)?;
                        (
                            payload.into(),
                            (!info.is_empty()).then(|| info.into()),
                            count,
                        )
                    }
                    (Rows::Borrowed(_), Some(encoded)) => {
                        (encoded.payload, encoded.context, encoded.count)
                    }
                    _ => {
                        return Err(TelemetryError::InvalidBlockEncoding(
                            "unexpected log projection",
                        ));
                    }
                };
                let mut frames = crate::ingest_pack::decode_indexed_ingest_frames(
                    bytes,
                    context.as_deref(),
                    count,
                )?;
                for frame in &mut frames {
                    // Both typed events and borrowed logger frames are returned
                    // by native queries as signed nanoseconds. Validate the
                    // frame bound here without revisiting individual rows.
                    if i64::try_from(frame.max_timestamp_unix_nanos).is_err() {
                        return Err(TelemetryError::InvalidBlockEncoding(
                            "log timestamp exceeds native query range",
                        ));
                    }
                    frame.frame_id = frame_id;
                    frame_id = frame_id
                        .checked_add(1)
                        .ok_or(TelemetryError::RecordTooLarge)?;
                }
                let first_offset = LogicalOffset::new(offset);
                offset += u64::from(count);
                appends.push(crate::stripe::IndexedFrameAppend {
                    tenant: Arc::clone(&job.tenant),
                    first_offset,
                    last_offset: LogicalOffset::new(offset - 1),
                    record_count: count,
                    frames,
                    next_checkpoint: None,
                });
            }
        }
        let limits = crate::NativeQueryWorkLimits::for_fragment(
            self.budget.tier.max_control_object_bytes,
            1,
        );
        crate::tier_ingest::seal_log_memory(
            &appends,
            self.sequence,
            self.checkpoint,
            limits,
            self.budget.work / 2,
            plan,
        )
    }

    fn assign(self, reference: &mut TelemetryRecordRef, signal: TelemetrySignal, offset: &mut u64) {
        *reference =
            TelemetryRecordRef::for_signal(signal, self.topic, LogicalOffset::new(*offset));
        *offset += 1;
    }

    // A single publication must not acknowledge two versions of the same
    // span. Sort borrowed pointers across slots, preserving the source order.
    // This scratch is released before the encoder uses the work allowance.
    fn unique_spans(self, jobs: &mut [Job]) -> TelemetryResult<()> {
        let count = usize::try_from(self.checkpoint.next_offset - self.first)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        if count < 2 {
            return Ok(());
        }
        if count > self.budget.work / size_of::<&crate::DurableSpan>() {
            return Err(TelemetryError::RecordTooLarge);
        }
        let mut ordered = Vec::new();
        ordered
            .try_reserve_exact(count)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        for job in jobs {
            for (rows, _) in job.slot.for_topic(self.topic) {
                let Rows::Spans(spans) = rows else {
                    unreachable!()
                };
                if spans.len() > count - ordered.len() {
                    return Err(TelemetryError::InvalidBlockEncoding(
                        "unexpected span count",
                    ));
                }
                ordered.extend(spans.iter());
            }
        }
        if ordered.len() != count {
            return Err(TelemetryError::InvalidBlockEncoding(
                "unexpected span count",
            ));
        }
        ordered.sort_unstable_by_key(|&span| span_key(span));
        if ordered
            .windows(2)
            .any(|pair| span_key(pair[0]) == span_key(pair[1]))
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "conflicting spans in object batch",
            ));
        }
        Ok(())
    }

    fn traces(self, jobs: &mut [Job], plan: PackPlan<'_>) -> TelemetryResult<StagedGroup> {
        self.unique_spans(jobs)?;
        let mut offset = self.first;
        let mut blocks = Vec::new();
        let mut available = self.budget.pack;
        for job in jobs {
            for (rows, _) in job.slot.for_topic(self.topic) {
                let Rows::Spans(spans) = rows else {
                    unreachable!()
                };
                for span in spans.iter_mut() {
                    self.assign(&mut span.record_ref, TelemetrySignal::Traces, &mut offset);
                    span.stream_shard_id = ShardId::new(self.topic.partition_id.get());
                }
                let mut bytes = Vec::new();
                crate::trace::append_trace_block(
                    &mut bytes,
                    spans,
                    available.min(crate::trace::MAX_TRACE_SIDECAR_BYTES),
                )?;
                available = available
                    .checked_sub(bytes.len())
                    .ok_or(TelemetryError::RecordTooLarge)?;
                let id = 1 + blocks.len() as u64;
                blocks.push(crate::TraceStripe::block_payload(spans, id, bytes.into())?);
            }
        }
        crate::tier::stage_signal_memory(
            TelemetrySignal::Traces,
            self.sequence,
            self.first_block,
            self.checkpoint,
            &blocks,
            &[],
            plan,
        )
    }

    fn metrics(
        self,
        jobs: &mut [Job],
        plan: PackPlan<'_>,
        previous: &[u8],
    ) -> TelemetryResult<(StagedGroup, Vec<u8>)> {
        let mut offset = self.first;
        let mut stripe = MetricStripe::for_object_pack(
            self.budget.work / 4,
            self.budget.pack,
            self.budget.work / 4,
        )?;
        if !previous.is_empty() {
            stripe.restore_accumulator_checkpoints(previous)?;
        }
        for job in jobs {
            for (rows, _) in job.slot.for_topic(self.topic) {
                let Rows::Metrics(_, points) = rows else {
                    unreachable!()
                };
                for point in points {
                    self.assign(&mut point.record_ref, TelemetrySignal::Metrics, &mut offset);
                    point.stream_shard_id = ShardId::new(self.topic.partition_id.get());
                    match stripe.apply_ref(point, MetricIngestProtocol::Otlp)? {
                        MetricApplyOutcome::Inserted | MetricApplyOutcome::OutOfOrder => {}
                        _ => {
                            return Err(TelemetryError::InvalidBlockEncoding(
                                "conflicting metric samples in object batch",
                            ));
                        }
                    }
                }
            }
        }
        stripe.seal_partition(self.topic)?;
        let state = stripe.accumulator_checkpoints_for_partition(self.topic)?;
        if state.len() > self.budget.work / 32
            || state.len() as u64 > self.budget.tier.max_control_object_bytes
        {
            return Err(TelemetryError::RecordTooLarge);
        }
        let blocks = stripe.into_object_chunks();
        let group = crate::tier::stage_signal_memory(
            TelemetrySignal::Metrics,
            self.sequence,
            self.first_block,
            self.checkpoint,
            &blocks,
            &state,
            plan,
        )?;
        Ok((group, state))
    }
}
