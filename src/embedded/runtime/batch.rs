//! Direct producer fills. Only submission holds the runtime's drain gate.
use super::*;
use crate::telemetry_store::WriterBatch;

/// A producer's exclusive typed slots for one tenant. Fill this on the
/// producing thread. The first row on an owner checks out a slot there.
/// Further rows use the lease directly without synchronizing with a queue.
///
/// A failed push discards the whole uncommitted fill. Dropping the handle
/// without submitting returns its slots. There is no implicit timer or flush.
#[must_use = "submit the batch to durably append it"]
pub struct EmbeddedWriterBatch<'a> {
    runtime: &'a EmbeddedTelemetryRuntime,
    tenant: &'a str,
    router: crate::TelemetryRouter,
    slots: Option<WriterBatch<'a>>,
}

impl EmbeddedTelemetryRuntime {
    /// Begin filling a placed writer directly, without building a caller-side
    /// batch vector. Finish even a short batch explicitly with
    /// [EmbeddedWriterBatch::submit]. Idle fills do not block shutdown.
    pub fn writer_batch<'a>(
        &'a self,
        tenant: &'a str,
    ) -> Result<EmbeddedWriterBatch<'a>, LokiApiError> {
        if tenant.is_empty() {
            return Err(LokiApiError::bad_request("writer batch requires a tenant"));
        }
        let _lease = self.begin_ingest()?;
        let (router, slots) = self.store.writer_batch()?;
        Ok(EmbeddedWriterBatch {
            runtime: self,
            tenant,
            router,
            slots: Some(slots),
        })
    }
}

impl EmbeddedWriterBatch<'_> {
    fn fill(
        &mut self,
        push: impl FnOnce(
            &mut WriterBatch<'_>,
            crate::TelemetryRouter,
            &str,
        ) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let slots = self.slots.as_mut().ok_or_else(failed)?;
        if let Err(error) = push(slots, self.router, self.tenant) {
            self.slots = None;
            return Err(error);
        }
        Ok(())
    }

    /// Move an owned log into its stream or trace partition.
    pub fn push_log(&mut self, log: OtlpLogEvent) -> Result<(), LokiApiError> {
        self.fill(|slots, router, tenant| slots.logs(router, [log], tenant))
    }

    /// Retain the original trace and span identities.
    pub fn push_span(&mut self, span: OtlpSpanEvent) -> Result<(), LokiApiError> {
        self.fill(|slots, router, tenant| {
            if span.tenant() != tenant {
                return Err(LokiApiError::bad_request(
                    "span tenant differs from writer batch",
                ));
            }
            slots.spans(router, [span])
        })
    }

    /// Add a point to its series. For a fast telemetry runtime, use its
    /// exporter to visit each registered series once per interval.
    pub fn push_metric(&mut self, point: DurableMetricPoint) -> Result<(), LokiApiError> {
        self.fill(|slots, router, tenant| {
            if point.identity.tenant.as_ref() != tenant {
                return Err(LokiApiError::bad_request(
                    "metric tenant differs from writer batch",
                ));
            }
            slots.point(router, point, None)
        })
    }

    /// Synchronously acknowledge the local WAL and optionally the index.
    /// Validation covers the entire fill before the first append. As with
    /// other embedded appends, independent partitions can commit separately.
    pub fn submit(self, wait_for_index: bool) -> Result<NativeTelemetryAppendAck, LokiApiError> {
        let slots = self.slots.ok_or_else(failed)?;
        let _lease = self.runtime.begin_ingest()?;
        slots.submit(
            &self.runtime.store,
            self.tenant,
            wait_for_index,
            crate::InsertSettings::default(),
        )
    }
}

fn failed() -> LokiApiError {
    LokiApiError::bad_request("writer batch already rejected")
}
