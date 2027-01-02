//! Snapshot-only state. The producer retains its original fast-telemetry handles.

use super::*;
use crate::{MetricIngestProtocol, NativePartitionAppend, SeriesFingerprint, TelemetryRouter};
use ::fast_telemetry::MetricScope;
use std::num::NonZeroU16;

pub(super) struct Snapshot {
    registrations: usize,
    scopes: Vec<(MetricScope, ExportScope)>,
    batch: Batch,
}

struct ExportScope {
    base: Arc<ScopeContext>,
    distribution: Option<Arc<ScopeContext>>,
}

impl ExportScope {
    fn for_kind(&mut self, kind: &MetricKind) -> &Arc<ScopeContext> {
        if !matches!(kind, MetricKind::ExponentialHistogram { .. }) {
            return &self.base;
        }
        // The original visitor put 1 in bucket 0. Mixing it with the new
        // index -1 can make a cumulative bucket go backwards after reopen.
        // Share one marked scope across all distributions in this registry scope.
        self.distribution.get_or_insert_with(|| {
            Arc::new(ScopeContext {
                attributes: Arc::new(vec![TelemetryAttribute::new(
                    "fast_telemetry.distribution.layout",
                    TelemetryValue::String(Arc::from("otlp-scale-0-v1")),
                )]),
                ..self.base.as_ref().clone()
            })
        })
    }
}

struct Batch {
    resource: Arc<ResourceContext>,
    admitted: BTreeSet<SeriesFingerprint>,
    // Store one descriptor per accepted position, never one per historical label change.
    slots: Vec<Descriptor>,
    points: Vec<DurableMetricPoint>,
    metadata: Arc<Vec<TelemetryAttribute>>,
    exemplars: Arc<Vec<crate::MetricExemplar>>,
}

struct Descriptor {
    identity: Arc<MetricIdentity>,
    description: Arc<str>,
    fingerprint: SeriesFingerprint,
}

impl Descriptor {
    fn matches(
        &self,
        scope: &ScopeContext,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
        kind: &MetricKind,
    ) -> bool {
        let identity = &self.identity;
        identity.name.as_ref() == meta.name
            && identity.unit.as_ref() == meta.unit.unwrap_or_default()
            && self.description.as_ref() == meta.help
            && &identity.kind == kind
            && identity.scope.as_ref() == scope
            && identity
                .point_attributes
                .iter()
                .map(|attribute| {
                    let value = match &attribute.value {
                        Some(TelemetryValue::String(value)) => value.as_ref(),
                        _ => unreachable!("fast-telemetry labels are always strings"),
                    };
                    (attribute.key.as_ref(), value)
                })
                .eq(labels.iter().map(|label| (label.name, label.value)))
    }
}

impl Snapshot {
    pub(super) fn new(config: &FastTelemetryConfig) -> Self {
        Self {
            registrations: 0,
            scopes: Vec::new(),
            batch: Batch {
                resource: Arc::new(ResourceContext {
                    attributes: Arc::clone(&config.resource_attributes),
                    ..ResourceContext::default()
                }),
                admitted: BTreeSet::new(),
                slots: Vec::new(),
                points: Vec::new(),
                metadata: Arc::default(),
                exemplars: Arc::default(),
            },
        }
    }

    pub(super) fn export(
        &mut self,
        runtime: &Runtime,
        embedded: &EmbeddedTelemetryRuntime,
        config: &FastTelemetryConfig,
        timestamp: u64,
    ) -> Result<FastTelemetryExportReport, LokiApiError> {
        let mut report = self.collect(runtime, config, timestamp, None, &mut None);
        let count = self.batch.points.len();
        // Drop sampled values on both paths. A failed export must never
        // leak stale point values into the next cumulative snapshot.
        let result = self.batch.append(embedded, config);
        self.batch.points.clear();
        report.append_batches = result?;
        report.appended_points = count;
        Ok(report)
    }

    pub(super) fn object(
        &mut self,
        runtime: &Runtime,
        writer: &crate::ObjectWriter,
        config: &FastTelemetryConfig,
        timestamp: u64,
    ) -> Result<ObjectMetricSubmission, LokiApiError> {
        // Source construction did not know this writer's slot size. A small
        // resource DAG can expand past it before the first descriptor exists.
        let mut failure = crate::telemetry::object_depth::snapshot_resource(
            &self.batch.resource,
            writer.plan().slab_bytes,
        )
        .err()
        .map(|_| SnapshotLimit::Slot);
        let report = self.collect(runtime, config, timestamp, Some(writer), &mut failure);
        if report.observed_points != 0
            && let Some(limit) = failure
        {
            self.batch.points.clear();
            return Err(writer.refuse_snapshot(
                report.observed_points,
                report.dropped_points,
                limit,
            ));
        }
        let queued_points = self.batch.points.len();
        let receipt = if queued_points == 0 {
            None
        } else {
            let slots = &self.batch.slots;
            let samples = self
                .batch
                .points
                .drain(..)
                .enumerate()
                .map(|(i, point)| (point, slots[i].fingerprint));
            Some(writer.submit_snapshot(
                Arc::clone(&config.tenant),
                samples,
                report.dropped_points,
            )?)
        };
        Ok(ObjectMetricSubmission {
            observed_points: report.observed_points,
            dropped_points: report.dropped_points,
            queued_points,
            receipt,
        })
    }

    fn collect(
        &mut self,
        runtime: &Runtime,
        config: &FastTelemetryConfig,
        timestamp: u64,
        writer: Option<&crate::ObjectWriter>,
        failure: &mut Option<SnapshotLimit>,
    ) -> FastTelemetryExportReport {
        // Registration is append-only. Take the count first so a concurrent
        // registration is either seen now or forces a refresh on the next tick.
        let registrations = runtime.registered_metrics_len();
        if registrations != self.registrations {
            let mut scopes = runtime.scopes();
            scopes.sort_unstable();
            scopes.dedup();
            self.scopes.clear();
            self.scopes.extend(scopes.into_iter().map(|scope| {
                let context = Arc::new(ScopeContext {
                    name: Arc::from(scope.name()),
                    version: Arc::clone(&config.scope_version),
                    ..ScopeContext::default()
                });
                (
                    scope,
                    ExportScope {
                        base: context,
                        distribution: None,
                    },
                )
            }));
            self.registrations = registrations;
        }
        let mut report = FastTelemetryExportReport::default();
        for (scope, context) in &mut self.scopes {
            runtime.visit_metrics_for_scope(
                scope,
                &mut Visitor {
                    batch: &mut self.batch,
                    config,
                    writer,
                    failure,
                    scope: context,
                    timestamp,
                    report: &mut report,
                },
            );
        }
        let count = self.batch.points.len();
        self.batch.slots.truncate(count);
        report.admitted_series = self.batch.admitted.len();
        report
    }
}

impl Batch {
    fn append(
        &mut self,
        embedded: &EmbeddedTelemetryRuntime,
        config: &FastTelemetryConfig,
    ) -> Result<usize, LokiApiError> {
        if self.points.is_empty() {
            return Ok(0);
        }
        if embedded.writer_plan().is_some() {
            // The source runtime already aggregated its counters. Visit once,
            // then move each point with its cached fingerprint to exactly one
            // owner. Drain preserves the snapshot vector for the next tick.
            let slots = &self.slots;
            let points = self.points.drain(..).map(|point| {
                let series = slots[point.record_ref.offset.get() as usize].fingerprint;
                (point, series)
            });
            return embedded.append_writer_snapshot(points, config.wait_for_index);
        }
        let partitions = u16::try_from(embedded.telemetry_partition_count())
            .ok()
            .and_then(NonZeroU16::new)
            .ok_or_else(|| LokiApiError::configuration("invalid metric partition count"))?;
        let router = TelemetryRouter::new(partitions);
        // Temporary ordinals address the descriptor slots in visitation order.
        // Preserve that order for duplicate observations of a single series.
        let series = |point: &DurableMetricPoint| {
            self.slots[point.record_ref.offset.get() as usize].fingerprint
        };
        self.points
            .sort_unstable_by_key(|point| (series(point), point.record_ref.offset));
        let mut envelopes = Vec::new();
        for records in self.points.chunk_by_mut(|a, b| series(a) == series(b)) {
            if records[0].identity.name.is_empty() {
                return Err(LokiApiError::bad_request(
                    "metric event requires a nonempty name",
                ));
            }
            let partition = router.metric(&config.tenant, series(&records[0]));
            for (ordinal, point) in records.iter_mut().enumerate() {
                point.record_ref = TelemetryRecordRef::for_signal(
                    TelemetrySignal::Metrics,
                    partition,
                    LogicalOffset::new(ordinal as u64),
                );
            }
            let envelope = crate::signal_ingest::metric_envelope_from_records(
                partition,
                Arc::clone(&config.tenant),
                records,
                MetricIngestProtocol::Otlp,
            )
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
            envelopes.push(NativePartitionAppend {
                topic_partition: partition,
                envelope,
                transient_context: None,
            });
        }
        let ack = embedded.append_metric_snapshot(envelopes, config.wait_for_index)?;
        Ok(ack.partitions.len())
    }
}

pub(super) struct Visitor<'a> {
    batch: &'a mut Batch,
    pub(super) config: &'a FastTelemetryConfig,
    scope: &'a mut ExportScope,
    timestamp: u64,
    report: &'a mut FastTelemetryExportReport,
    writer: Option<&'a crate::ObjectWriter>,
    failure: &'a mut Option<SnapshotLimit>,
}

// Check borrowed label lengths before copying them into a new descriptor.
// Slot accounting also includes Arc layouts and capacity after construction.
fn labels_fit(meta: MetricMeta<'_>, labels: MetricLabels<'_>, mut left: usize) -> bool {
    for bytes in [
        meta.name.len(),
        meta.help.len(),
        meta.unit.unwrap_or_default().len(),
    ] {
        let Some(rest) = left.checked_sub(bytes) else {
            return false;
        };
        left = rest;
    }
    for label in labels.iter() {
        let Some(rest) = left
            .checked_sub(size_of::<TelemetryAttribute>())
            .and_then(|n| n.checked_sub(label.name.len()))
            .and_then(|n| n.checked_sub(label.value.len()))
        else {
            return false;
        };
        left = rest;
    }
    true
}

impl Visitor<'_> {
    pub(super) fn push(
        &mut self,
        meta: MetricMeta<'_>,
        labels: MetricLabels<'_>,
        kind: MetricKind,
        value: impl FnOnce() -> MetricValue,
    ) {
        let batch = &mut self.batch;
        self.report.observed_points += 1;
        let position = batch.points.len();
        // Continue counting observations and point-cap exclusions on a
        // failed tick, without materializing more descriptors or samples.
        if self.failure.is_some() {
            if self.report.observed_points - self.report.dropped_points
                > self.config.max_points_per_export
            {
                self.report.dropped_points += 1;
            }
            return;
        }
        if position >= self.config.max_points_per_export {
            self.report.dropped_points += 1;
            return;
        }
        if let Some(writer) = self.writer
            && !labels_fit(meta, labels, writer.plan().slab_bytes)
        {
            *self.failure = Some(SnapshotLimit::Slot);
            return;
        }
        let scope = self.scope.for_kind(&kind);
        if !batch
            .slots
            .get(position)
            .is_some_and(|cached| cached.matches(scope, meta, labels, &kind))
        {
            let attributes = labels
                .iter()
                .map(|label| {
                    TelemetryAttribute::new(
                        Arc::<str>::from(label.name),
                        TelemetryValue::String(Arc::from(label.value)),
                    )
                })
                .collect();
            let identity = Arc::new(MetricIdentity {
                tenant: Arc::clone(&self.config.tenant),
                resource: Arc::clone(&batch.resource),
                scope: Arc::clone(scope),
                name: Arc::from(meta.name),
                unit: Arc::from(meta.unit.unwrap_or_default()),
                kind,
                point_attributes: Arc::new(attributes),
            });
            let fingerprint = match self.writer {
                None => identity.fingerprint(),
                Some(writer) => match writer.snapshot_fingerprint(&identity) {
                    Ok(fingerprint) => fingerprint,
                    Err(limit) => {
                        *self.failure = Some(limit);
                        return;
                    }
                },
            };
            if batch.admitted.len() >= self.config.max_series
                && !batch.admitted.contains(&fingerprint)
            {
                self.report.dropped_points += 1;
                self.report.dropped_cardinality_points += 1;
                return;
            }
            batch.admitted.insert(fingerprint);
            let descriptor = Descriptor {
                identity,
                fingerprint,
                description: Arc::from(meta.help),
            };
            if let Some(slot) = batch.slots.get_mut(position) {
                *slot = descriptor;
            } else {
                batch.slots.push(descriptor);
            }
        }
        let descriptor = &batch.slots[position];
        batch.points.push(DurableMetricPoint {
            stream_shard_id: ShardId::new(0),
            record_ref: TelemetryRecordRef::for_signal(
                TelemetrySignal::Metrics,
                TopicPartition::new(METRICS_TOPIC_ID, LogicalPartitionId::new(0)),
                LogicalOffset::new(position as u64),
            ),
            identity: Arc::clone(&descriptor.identity),
            description: Arc::clone(&descriptor.description),
            metadata: Arc::clone(&batch.metadata),
            start_time_unix_nanos: 0,
            timestamp_unix_nanos: self.timestamp,
            flags: 0,
            value: value(),
            exemplars: Arc::clone(&batch.exemplars),
        });
    }
}

#[cfg(test)]
mod tests;
