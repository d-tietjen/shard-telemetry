use super::*;

/// A caller-owned fill. Dropping a fill without submitting returns every
/// slot to its original pool without exporting any rows.
pub struct ObjectWriterBatch<'a> {
    writer: &'a ObjectWriter,
    tenant: &'a str,
    slots: Option<Batch<'a>>,
    projection: Option<conversion::Grant<'a>>,
    rows: u64,
}

impl ObjectWriterBatch<'_> {
    fn fill(
        &mut self,
        project: bool,
        add: impl FnOnce(&mut Batch<'_>, TelemetryRouter, &str) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let slots = self
            .slots
            .as_mut()
            .ok_or_else(|| LokiApiError::bad_request("object batch already rejected"))?;
        self.rows += 1;
        let fill = || {
            if project && self.projection.is_none() {
                self.projection = Some(
                    self.writer
                        .conversion
                        .reserve(self.writer.plan.slab_bytes)?,
                );
            }
            add(slots, self.writer.router, self.tenant)
        };
        if let Err(e) = fill() {
            self.writer.stats.refuse(self.rows);
            self.slots = None;
            self.projection = None;
            return Err(e);
        }
        Ok(())
    }

    /// Move a log into the slot selected by its trace or resource identity.
    pub fn push_log(&mut self, log: OtlpLogEvent) -> Result<(), LokiApiError> {
        let project = log.trace_id.is_none() && self.writer.lanes.len() > 1;
        self.fill(project, |b, r, t| b.logs(r, [log], t))
    }

    /// Move a span into the same trace partition used by embedded ingestion.
    pub fn push_span(&mut self, span: OtlpSpanEvent) -> Result<(), LokiApiError> {
        self.fill(false, |b, r, t| {
            if span.tenant() != t {
                return Err(LokiApiError::bad_request("span tenant differs from batch"));
            }
            b.spans(r, [span])
        })
    }

    /// Add an owned metric point. Only series identity affects routing.
    pub fn push_metric(&mut self, point: DurableMetricPoint) -> Result<(), LokiApiError> {
        self.fill(true, |b, r, t| {
            if point.identity.tenant.as_ref() != t {
                return Err(LokiApiError::bad_request(
                    "metric tenant differs from batch",
                ));
            }
            b.point(r, point, None)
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
        self.writer
            .enqueue(Arc::from(self.tenant), slots, key, self.projection)
            .inspect_err(|_| self.writer.stats.refuse(self.rows))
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

    /// Start a fill. No slots are checked out until the first row is pushed.
    pub fn batch<'a>(&'a self, tenant: &'a str) -> Result<ObjectWriterBatch<'a>, LokiApiError> {
        Ok(ObjectWriterBatch {
            writer: self,
            tenant,
            slots: Some(self.slots(tenant)?),
            projection: None,
            rows: 0,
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
                    None => self.conversion.reserve(self.plan.slab_bytes)?,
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
            let mut remaining = [0; 3];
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
                    job.refuse("object exporter unavailable");
                }
            }
        }
        Ok(ObjectReceipt { rx, rows })
    }

    #[cfg(feature = "fast-telemetry")]
    pub(crate) fn submit_snapshot(
        &self,
        tenant: Arc<str>,
        timestamp: u64,
        points: impl ExactSizeIterator<Item = (DurableMetricPoint, SeriesFingerprint)>,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let count = points.len();
        let fill = || {
            let mut slots = self.slots(&tenant)?;
            for (point, series) in points {
                slots.point(self.router, point, Some(series))?;
            }
            self.enqueue(
                tenant,
                slots,
                Some((Source::Snapshot, u128::from(timestamp))),
                None,
            )
        };
        fill().inspect_err(|_| self.stats.refuse(count as u64))
    }

    /// Borrow one logger group and encode it on the destination owners.
    /// Use increasing IDs across tenants. The latest ID can be replayed with identical contents.
    /// The projection is consumed before return. Keep the receipt until
    /// selection if the producer needs durable confirmation.
    #[cfg(feature = "eden-logger")]
    pub fn submit_logger(
        &self,
        config: &crate::EdenLoggerConfig,
        id: u128,
        input: crate::EdenLogGroup<'_>,
    ) -> Result<ObjectReceipt, LokiApiError> {
        let mut config = config.clone();
        config.max_batch_bytes = config
            .max_batch_bytes
            .min(self.plan.slab_bytes * self.lanes.len());
        let fill = || {
            let mut slots = self.slots(&config.tenant)?;
            let projection = self.conversion.reserve(config.max_batch_bytes)?;
            crate::eden_logger::with_rows(self.router, &config, id, input, |cohort, routed| {
                for (&topic, projection) in &routed {
                    slots.checkout(topic)?.borrowed(
                        topic,
                        projection.rows.len(),
                        projection.retained(),
                    )?;
                }
                slots.run(|slot| {
                    slot.encode(true, |topic, rows, limit| {
                        let Rows::Borrowed(n) = rows else {
                            unreachable!()
                        };
                        let mut bytes = Vec::new();
                        let context = crate::ingest_pack::append_single_cohort_ingest_pack(
                            &mut bytes,
                            &routed[&topic].rows,
                            cohort,
                            limit,
                        )
                        .map_err(invalid)?;
                        Encoded::projected(*n, bytes, context)
                    })
                })
            })?;
            self.enqueue(
                Arc::clone(&config.tenant),
                slots,
                Some((Source::Logger, id)),
                Some(projection),
            )
        };
        fill().inspect_err(|_| self.stats.refuse(input.record_count() as u64))
    }
}
