//! At most one queued extent plus the one currently being consumed. Both
//! use the writer's existing object-store runtime and the query's read lease.
use super::*;

/// The two controls are available only to diagnostic builds. They never
/// override the reader's visibility, memory, transfer or deadline checks.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Policy {
    Serial,
    Fixed,
    Adaptive,
}

impl Policy {
    pub(super) fn for_counts() -> TelemetryResult<Self> {
        #[cfg(feature = "s3-read-observations")]
        if let Some(name) = std::env::var_os("ST_S3_READ_PLAN") {
            return match name.to_str() {
                Some("legacy") => Ok(Self::Serial),
                Some("gap-1m") => Ok(Self::Fixed),
                Some("adaptive") => Ok(Self::Adaptive),
                _ => Err(TelemetryError::InvalidConfiguration(
                    "ST_S3_READ_PLAN must be legacy, gap-1m or adaptive".into(),
                )),
            };
        }
        Ok(Self::Adaptive)
    }
}

pub(super) struct Pipeline<'a> {
    cache: &'a SsdObjectCache,
    pending: Option<(u64, crate::tier::Prefetched)>,
    frames: Vec<Selected>,
    model: plan::Model,
    fixed: bool,
    reuse: usize,
    deadline: Option<Instant>,
}

impl<'a> Pipeline<'a> {
    pub(super) fn new(
        cache: &'a SsdObjectCache,
        policy: Policy,
        budget: usize,
        deadline: Option<Instant>,
    ) -> Self {
        Self {
            cache,
            pending: None,
            frames: Vec::new(),
            model: plan::Model::default(),
            fixed: policy == Policy::Fixed,
            reuse: MAX_SCAN_SPAN.min(budget / PAYLOAD_COPIES),
            deadline,
        }
    }

    pub(super) fn finish(
        &mut self,
        buffer: &mut Vec<u8>,
        visit: &mut Visitor<'_>,
    ) -> TelemetryResult<()> {
        if let Some((base, request)) = self.pending.take() {
            check_log_read(self.deadline)?;
            let (bytes, timing) = request.finish(self.cache)?;
            self.model.observe(bytes.len() as u64, timing);
            deliver(self.frames.drain(..), &bytes, base, self.deadline, visit)?;
            *buffer = recycle_span(bytes, self.reuse);
        }
        Ok(())
    }

    pub(super) fn submit(
        &mut self,
        frames: &mut Vec<Selected>,
        ranges: &[Range<u64>],
        buffer: &mut Vec<u8>,
        payloads: &mut Payloads<'_, SharedTelemetryObjectStore>,
        visit: &mut Visitor<'_>,
    ) -> TelemetryResult<()> {
        debug_assert_eq!(ranges.len(), frames.len());
        let plan = self.model.plan(ranges, self.fixed);
        let mut rest = frames.drain(..);
        for batch in plan {
            check_log_read(self.deadline)?;
            let selected = &ranges[batch];
            let base = selected[0].start;
            let span = base..selected[selected.len() - 1].end;
            // The new GET overlaps its predecessor's transfer and decoding.
            // An early return drops its stop signal. No detached consumer
            // can install bytes, uncharge the lease or call the visitor.
            let queued = payloads.prefetch(
                span.clone(),
                buffer,
                #[cfg(feature = "s3-client-observations")]
                selected,
            )?;
            self.finish(buffer, visit)?;
            let current = rest.by_ref().take(selected.len());
            if let Some(request) = queued {
                self.frames
                    .try_reserve_exact(selected.len())
                    .map_err(|_| TelemetryError::RecordTooLarge)?;
                self.frames.extend(current);
                self.pending = Some((base, request));
            } else if selected.windows(2).any(|w| w[0].end != w[1].start) {
                // The cold plan can change between scans. A resident frame
                // must not force a GET for the hole before the next hit.
                // Batch the original ranges so only real misses are joined.
                for (i, frame) in current.enumerate() {
                    check_log_read(self.deadline)?;
                    frame.deliver(payloads.take(selected, i)?, visit)?;
                }
            } else {
                let bytes = payloads.span(
                    span,
                    None,
                    #[cfg(feature = "s3-client-observations")]
                    selected,
                )?;
                deliver(current, &bytes, base, self.deadline, visit)?;
            }
        }
        debug_assert_eq!(rest.len(), 0);
        Ok(())
    }
}

fn deliver(
    frames: impl Iterator<Item = Selected>,
    data: &Bytes,
    base: u64,
    deadline: Option<Instant>,
    visit: &mut Visitor<'_>,
) -> TelemetryResult<()> {
    for frame in frames {
        check_log_read(deadline)?;
        // The planner uses only the checked, increasing ranges admitted by
        // this same window. Gap bytes never enter the checksum or decoder.
        let start = (frame.cold.payload_offset - base) as usize;
        let end = start + frame.cold.payload_bytes as usize;
        frame.deliver(data.slice(start..end), visit)?;
    }
    Ok(())
}
