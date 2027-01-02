use super::*;
use crate::telemetry::object_depth::{self, Limit};

// Before routing, any untouched owner could supply a fresh slot. Otherwise
// use the largest remaining allowance. Final checkout and size checks still
// apply to the actual owner and include all row and vector storage.
fn traversal_room(slots: &Batch<'_>) -> usize {
    if slots.first.is_none() || slots.rest.len() + 1 < slots.owners.len() {
        slots.owners[0].bytes
    } else {
        slots
            .leases()
            .map(|lease| lease.slab.heap_room())
            .max()
            .unwrap_or(0)
    }
}

fn reject(slots: &mut Batch<'_>, limit: Limit) -> LokiApiError {
    match limit {
        Limit::Nesting => {
            slots.admission.pressure = Some(Pressure::Nesting);
            LokiApiError::bad_request("object writer value nesting exceeds 64 containers")
        }
        Limit::Bytes => {
            slots.admission.pressure = Some(Pressure::SlotBytes);
            full()
        }
    }
}

// Adapter groups know the full attempted count, including rows after the
// failure. A caller-driven fill can only count pushes actually attempted.
#[cfg(any(feature = "fast-telemetry", feature = "eden-logger"))]
fn group_rows(signal: TelemetrySignal, count: usize) -> [u64; SIGNALS.len()] {
    let mut rows = [0; SIGNALS.len()];
    rows[signal_index(signal)] = count as u64;
    rows
}

/// A caller-owned fill. Dropping a fill without submitting returns every
/// slot to its original pool without exporting any rows.
pub struct ObjectWriterBatch<'a> {
    writer: &'a ObjectWriter,
    tenant: &'a str,
    slots: Option<Batch<'a>>,
    projection: Option<conversion::Grant<'a>>,
    rows: [u64; SIGNALS.len()],
}

impl ObjectWriterBatch<'_> {
    fn fill(
        &mut self,
        signal: TelemetrySignal,
        project: bool,
        add: impl FnOnce(&mut Batch<'_>, TelemetryRouter, &str) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let slots = self
            .slots
            .as_mut()
            .ok_or_else(|| LokiApiError::bad_request("object batch already rejected"))?;
        // Include the failing push exactly once, even if it never reached
        // checkout. Later calls on an invalidated fill stop above.
        self.rows[signal_index(signal)] += 1;
        let fill = || {
            if project && self.projection.is_none() {
                let bytes = self.writer.plan.slab_bytes;
                let keep = if slots.admission.best_effort {
                    bytes
                } else {
                    0
                };
                self.projection = Some(
                    self.writer
                        .conversion
                        .reserve(bytes, keep)
                        .inspect_err(|_| slots.admission.pressure = Some(Pressure::Projection))?,
                );
            }
            add(slots, self.writer.router, self.tenant)
        };
        if let Err(e) = fill() {
            self.writer
                .stats
                .refuse(self.rows, Filtered::default(), slots.admission, &e);
            self.slots = None;
            self.projection = None;
            return Err(e);
        }
        Ok(())
    }

    fn check(
        &mut self,
        signal: TelemetrySignal,
        walk: impl FnOnce(usize) -> Result<(), Limit>,
    ) -> Result<(), LokiApiError> {
        if let Some(slots) = &self.slots
            && let Err(limit) = walk(traversal_room(slots))
        {
            return self.fill(signal, false, |slots, _, _| Err(reject(slots, limit)));
        }
        Ok(())
    }

    /// Borrow a log and retain its shared fields only after validation.
    /// The caller keeps the original, including on rejection.
    /// Body, record, resource and scope values allow at most 64 nested
    /// arrays or maps. An excessive depth rejects the whole fill.
    pub fn push_log(&mut self, log: &OtlpLogEvent) -> Result<(), LokiApiError> {
        // A busy routing pool must not turn a permanent size refusal into
        // a retry. Bound expansion first, then account for the whole row.
        let tenant = self.tenant;
        self.check(TelemetrySignal::Logs, |left| {
            object_depth::log(log, left)?;
            if encode::log_heap(log, tenant)
                .checked_add(size_of::<OtlpLogEvent>())
                .is_none_or(|size| size > left)
            {
                return Err(Limit::Bytes);
            }
            Ok(())
        })?;
        let project = log.trace_id.is_none() && self.writer.lanes.len() > 1;
        self.fill(TelemetrySignal::Logs, project, |b, r, t| {
            b.logs_with_scratch(r, [log.clone()], t, b.owners[0].bytes)
        })
    }

    /// Move a span into the same trace partition used by embedded ingestion.
    pub fn push_span(&mut self, span: OtlpSpanEvent) -> Result<(), LokiApiError> {
        self.check(TelemetrySignal::Traces, |left| span.check_object_slot(left))?;
        self.fill(TelemetrySignal::Traces, false, |b, r, t| {
            if span.tenant() != t {
                return Err(LokiApiError::bad_request("span tenant differs from batch"));
            }
            b.spans(r, [span])
        })
    }

    /// Borrow a metric point. Only series identity affects routing.
    /// The caller keeps the original, including on rejection.
    /// Identity, metadata and exemplar values allow at most 64 nested
    /// arrays or maps. An excessive depth rejects the whole fill.
    pub fn push_metric(&mut self, point: &DurableMetricPoint) -> Result<(), LokiApiError> {
        self.check(TelemetrySignal::Metrics, |left| {
            object_depth::metric(point, left)
        })?;
        // With one owner we know the destination before fingerprinting.
        // Budget best-effort scratch in that exclusive slot so a held fill
        // cannot tie up the writer's sole shared conversion allowance.
        let local = self.writer.lanes.len() == 1
            && self.slots.as_ref().is_some_and(|b| b.admission.best_effort);
        self.fill(TelemetrySignal::Metrics, !local, |b, r, t| {
            if point.identity.tenant.as_ref() != t {
                return Err(LokiApiError::bad_request(
                    "metric tenant differs from batch",
                ));
            }
            let fingerprint = if local {
                b.checkout(partition(0, TelemetrySignal::Metrics))?
                    .fingerprint(&point.identity)
            } else {
                point.identity.try_fingerprint(b.owners[0].bytes)
            };
            let series = fingerprint.ok_or_else(|| {
                b.admission.pressure = Some(Pressure::Projection);
                LokiApiError::bad_request("metric sort keys exceed routing space")
            })?;
            b.point(r, point.clone(), Some(series))
        })
    }

    /// Transfer the slots without waiting for a PUT. An error during fill
    /// invalidates the entire batch. Each partition reports its own outcome.
    pub fn submit(self) -> Result<ObjectReceipt, LokiApiError> {
        self.transfer(None)
    }

    /// Submit a replayable batch. Use strictly increasing IDs per archive
    /// across tenants. The most recent ID can be retried with identical
    /// content after restart. Older IDs and changed payloads are refused.
    /// The logger and metric adapters have separate ID sequences.
    pub fn submit_with_id(self, id: u128) -> Result<ObjectReceipt, LokiApiError> {
        self.transfer(Some((Source::Batch, id)))
    }

    fn transfer(self, key: Option<(Source, u128)>) -> Result<ObjectReceipt, LokiApiError> {
        let slots = self
            .slots
            .ok_or_else(|| LokiApiError::bad_request("object batch already rejected"))?;
        let admission = slots.admission;
        self.writer
            .enqueue(Arc::from(self.tenant), slots, key, self.projection)
            .inspect_err(|error| {
                self.writer
                    .stats
                    .refuse(self.rows, Filtered::default(), admission, error)
            })
    }
}

impl ObjectWriter {
    fn slots(&self, tenant: &str) -> Result<Batch<'_>, LokiApiError> {
        if tenant.is_empty() || tenant.len() > plan::MAX_TENANT {
            return Err(LokiApiError::bad_request(
                "object writer requires a tenant of 1 to 512 bytes",
            ));
        }
        self.pool
            .batch()
            .ok_or_else(|| LokiApiError::configuration("missing object writer slots"))
    }

    /// Start a fill with access to every owner slot, including the last.
    /// No slots are checked out until the first row is pushed.
    pub fn batch<'a>(&'a self, tenant: &'a str) -> Result<ObjectWriterBatch<'a>, LokiApiError> {
        self.start_batch(tenant, false)
    }

    /// Start a lower-priority fill for logs, spans or metrics. Each touched
    /// owner keeps its last slot for [Self::batch], logger groups and metric
    /// snapshots. The caller chooses the class for the entire fill. A refusal
    /// rejects every row in that fill and counts them in [Self::stats].
    ///
    /// This uses the existing memory limit. One shared routing allowance
    /// stays available to priority fills. On a single owner, best-effort
    /// metric routing uses free slot space to sort canonical attribute
    /// keys until the series fingerprint is computed.
    ///
    /// Exporters seal each class separately. With every slot occupied,
    /// queued best-effort rows blocking later priority work on the same
    /// partition can receive [ObjectDisposition::Refused] before sealing.
    /// An outstanding publication always runs to its own outcome.
    pub fn best_effort_batch<'a>(
        &'a self,
        tenant: &'a str,
    ) -> Result<ObjectWriterBatch<'a>, LokiApiError> {
        self.start_batch(tenant, true)
    }

    fn start_batch<'a>(
        &'a self,
        tenant: &'a str,
        best_effort: bool,
    ) -> Result<ObjectWriterBatch<'a>, LokiApiError> {
        let mut slots = self.slots(tenant)?;
        slots.admission.best_effort = best_effort;
        Ok(ObjectWriterBatch {
            writer: self,
            tenant,
            slots: Some(slots),
            projection: None,
            rows: [0; SIGNALS.len()],
        })
    }

    fn enqueue(
        &self,
        tenant: Arc<str>,
        slots: Batch<'_>,
        key: Option<(Source, u128)>,
        projection: Option<conversion::Grant<'_>>,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let rows = slots
            .leases()
            .flat_map(|lane| lane.slab.selected_rows())
            .map(|(_, n)| n as u64)
            .sum::<u64>();
        if rows == 0 {
            return Err(LokiApiError::bad_request("empty object submission"));
        }
        let claim = key
            .map(|(kind, id)| {
                // Reuse the fill's grant. A keyed batch needing no other
                // conversion still charges its streaming hash scratch.
                let _scratch = match projection {
                    Some(grant) => grant,
                    None => self.conversion.reserve(self.plan.slab_bytes, 0)?,
                };
                identity::claim(&slots, &tenant, kind, id)
            })
            .transpose()?;
        // Serialize keyed dispatch across lanes. No producer holds this lock
        // while hashing rows, sealing a pack, or waiting on the transport.
        let _order = if let Some(claim) = claim {
            let mut history = self
                .history
                .lock()
                .map_err(|_| LokiApiError::unavailable("object writer history unavailable"))?;
            history.admit(claim).map_err(LokiApiError::bad_request)?;
            Some(history)
        } else {
            None
        };
        let (tx, rx) = mpsc::sync_channel((1 + slots.rest.len()) * SIGNALS.len());
        let admitted = Instant::now();
        self.stats.admit(rows);
        for mut lease in slots.first.into_iter().chain(slots.rest) {
            let mut remaining = [0; SIGNALS.len()];
            let mut owner = 0;
            for (topic, n) in lease.slab.selected_rows() {
                owner = topic.partition_id.get() as usize;
                let i = SIGNALS
                    .iter()
                    .position(|s| s.topic_id() == topic.topic_id)
                    .expect("router supplied a telemetry signal");
                remaining[i] += n as u64;
            }
            // No pool slot is returned until this job reaches its terminal state.
            lease.owner = None;
            let job = Job {
                claim,
                admitted,
                best_effort: slots.admission.best_effort,
                tenant: Arc::clone(&tenant),
                owner,
                pool: Arc::clone(&self.pool),
                slot: std::mem::take(&mut lease.slab),
                remaining,
                results: tx.clone(),
                stats: Arc::clone(&self.stats),
            };
            if let Err(e) = self.lanes[owner].try_send(Command::Slot(job)) {
                let command = match e {
                    mpsc::TrySendError::Full(c) | mpsc::TrySendError::Disconnected(c) => c,
                };
                if let Command::Slot(mut job) = command {
                    job.refuse(Refusal::Unavailable);
                }
            }
        }
        Ok(ObjectReceipt { rx, rows })
    }

    #[cfg(any(feature = "fast-telemetry", feature = "eden-logger"))]
    fn submit_group<'a>(
        &'a self,
        tenant: Arc<str>,
        rows: [u64; SIGNALS.len()],
        filtered: Filtered,
        key: Option<(Source, u128)>,
        fill: impl FnOnce(&mut Batch<'_>) -> Result<Option<conversion::Grant<'a>>, LokiApiError>,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let mut admission = Admission::default();
        let submit = || {
            let mut slots = self.slots(&tenant)?;
            let projection = fill(&mut slots).inspect_err(|_| admission = slots.admission)?;
            self.enqueue(tenant, slots, key, projection)
        };
        submit().inspect_err(|error| self.stats.refuse(rows, filtered, admission, error))
    }

    // The snapshot visitor retains its descriptors independently. A new
    // descriptor must borrow charged sort space before fingerprinting.
    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn snapshot_fingerprint(
        &self,
        identity: &Arc<crate::MetricIdentity>,
    ) -> Result<SeriesFingerprint, crate::fast_telemetry::SnapshotLimit> {
        use crate::fast_telemetry::SnapshotLimit;
        let bytes = self.plan.slab_bytes;
        if crate::metric::estimated_metric_identity_bytes(identity) > bytes {
            return Err(SnapshotLimit::Slot);
        }
        let _scratch = self
            .conversion
            .reserve(bytes, 0)
            .map_err(|_| SnapshotLimit::Busy)?;
        identity
            .try_fingerprint(bytes)
            .ok_or(SnapshotLimit::Projection)
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn refuse_snapshot(
        &self,
        report: &crate::FastTelemetryExportReport,
        limit: crate::fast_telemetry::SnapshotLimit,
    ) -> LokiApiError {
        use crate::fast_telemetry::SnapshotLimit;
        let (pressure, error) = match limit {
            SnapshotLimit::Slot => (Pressure::SlotBytes, full()),
            SnapshotLimit::Projection => (
                Pressure::Projection,
                LokiApiError::bad_request("snapshot sort keys exceed routing space"),
            ),
            SnapshotLimit::Busy => (
                Pressure::Projection,
                LokiApiError::unavailable("object writer projection budget in use"),
            ),
        };
        let admission = Admission {
            best_effort: false,
            pressure: Some(pressure),
        };
        let rows = group_rows(
            TelemetrySignal::Metrics,
            report.observed_points - report.dropped_points,
        );
        self.stats
            .refuse(rows, Filtered::snapshot(report), admission, &error);
        error
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn record_snapshot_drops(&self, report: &crate::FastTelemetryExportReport) {
        self.stats.dropped(Filtered::snapshot(report));
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn submit_snapshot(
        &self,
        tenant: Arc<str>,
        timestamp: u64,
        points: impl ExactSizeIterator<Item = (DurableMetricPoint, SeriesFingerprint)>,
        report: &crate::FastTelemetryExportReport,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let rows = group_rows(TelemetrySignal::Metrics, points.len());
        self.submit_group(
            tenant,
            rows,
            Filtered::snapshot(report),
            Some((Source::Snapshot, timestamp.into())),
            |slots| {
                for (point, series) in points {
                    object_depth::metric(&point, traversal_room(slots))
                        .map_err(|limit| reject(slots, limit))?;
                    slots.point(self.router, point, Some(series))?;
                }
                Ok(None)
            },
        )
    }

    /// Borrow one logger group and encode it on the destination owners.
    /// Use increasing IDs across tenants. The latest ID can be replayed with identical contents.
    /// The projection is consumed before return. Keep the receipt until
    /// selection if the producer needs durable confirmation.
    /// A competing projection can cause a retryable availability error.
    /// Exceeding the configured logical limit or the entire projection
    /// pool yields a bad request before encoding.
    #[cfg(feature = "eden-logger")]
    pub fn submit_logger(
        &self,
        config: &crate::EdenLoggerConfig,
        id: u128,
        input: crate::EdenLogGroup<'_>,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let rows = group_rows(TelemetrySignal::Logs, input.record_count());
        let tenant = Arc::clone(&config.tenant);
        self.submit_group(
            tenant,
            rows,
            Filtered::default(),
            Some((Source::Logger, id)),
            |slots| {
                input.validate_projection(config)?;
                slots.admission.pressure = Some(Pressure::LoggerBatchLimit);
                let mut projection = self.conversion.logger();
                let mut failure = None;
                let result = crate::eden_logger::with_bounded_rows(
                    self.router,
                    config,
                    id,
                    input,
                    |needed| projection.resize(needed, &mut failure),
                    |cohort, routed| {
                        slots.admission.pressure = None;
                        for (topic, projection) in &routed {
                            slots
                                .checkout(*topic)?
                                .borrowed(*topic, projection.rows.len(), projection.retained())
                                .inspect_err(|_| {
                                    slots.admission.pressure = Some(Pressure::SlotBytes)
                                })?;
                        }
                        slots.run(|slot| {
                            slot.encode(true, |topic, rows, limit| {
                                let Rows::Borrowed(n) = rows else {
                                    unreachable!()
                                };
                                let index = routed
                                    .binary_search_by_key(&topic, |(t, _)| *t)
                                    .expect("checked out route");
                                let records = &routed[index].1.rows;
                                debug_assert_eq!(*n, records.len());
                                Encoded::projected(records, cohort, limit)
                            })
                        })
                    },
                );
                if let Some(cause) = failure {
                    slots.admission.pressure = Some(cause);
                } else if matches!(slots.admission.pressure, Some(Pressure::LoggerBatchLimit))
                    && result
                        .as_ref()
                        .is_err_and(|error| error.is_backend_unavailable())
                {
                    // The allocator refused a charged projection before checkout.
                    slots.admission.pressure = Some(Pressure::Projection);
                }
                result?;
                Ok(Some(projection))
            },
        )
    }
}
