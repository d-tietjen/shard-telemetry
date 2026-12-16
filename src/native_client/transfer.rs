//! A single borrowed logger batch, negotiated on one leased connection.
//! A retry holds exactly the one immutable outstanding partition frame.

use std::num::NonZeroU16;

use ::eden_logger::declared::Batch;
use shard_stream_core::TopicPartition;
use tokio::time::{Instant, timeout_at};

use super::*;
use crate::eden_logger::RoutedLogs;
use crate::native_protocol::compact::{self, Allowance};
use crate::{EdenLogGroup, NativePartitionAck, TelemetryRouter};

mod encode;
#[cfg(test)]
mod tests;

/// Opt-in native transfer limits for one borrowed producer batch.
#[derive(Clone, Debug)]
pub struct NativeLogTransferConfig {
    /// Authenticated tenant. The receiver chooses the number of partitions.
    pub tenant: Arc<str>,
    /// Declared working set of the sender including routing, conversion, codec
    /// buffers, framing, receipts and the single outstanding retry.
    pub max_sender_bytes: usize,
    /// Complete transmitted frame including its 32-byte header. For peers that
    /// cannot advertise an allowance, configure this to their known limit.
    pub max_frame_bytes: usize,
    /// Additional row cap per exchange, for latency-sensitive producers.
    pub max_rows: usize,
    /// Split large typed slices at the storage page limit before compression.
    /// Disable to favor fewer round trips even when the page cannot be packed.
    pub prefer_typed_pages: bool,
    /// Deadline for the complete submission including setup and reconnect.
    /// Expiry stops the next send. Synchronous codec calls are not preempted.
    pub max_latency: Duration,
    /// Require the peer to acknowledge indexed visibility in addition to WAL.
    pub require_index: bool,
}

impl NativeLogTransferConfig {
    /// Uses a 32 MiB logical sender window and a 1 MiB frame limit.
    #[must_use]
    pub fn new(tenant: impl Into<Arc<str>>) -> Self {
        Self {
            tenant: tenant.into(),
            max_sender_bytes: 32 << 20,
            max_frame_bytes: 1 << 20,
            max_rows: compact::MAX_ROWS,
            prefer_typed_pages: true,
            max_latency: Duration::from_secs(30),
            require_index: true,
        }
    }
}

/// Format selected explicitly by the server's Describe response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NativeLogTransferFormat {
    /// A self-contained compact transfer with page-local dictionaries.
    Columns,
    /// Existing STB1 envelope and live index context for older peers.
    Envelopes,
}

/// One confirmed receipt per partition slice, including split batches.
#[derive(Debug)]
pub struct NativeLogTransferReport {
    /// Negotiated format. An unprofitable column trial keeps the original frame.
    pub format: NativeLogTransferFormat,
    /// One durable range per request in partition and original row order.
    pub confirmed: Vec<NativePartitionAck>,
    /// Number of confirmed SLP3 pages.
    pub typed_pages: usize,
    /// Number of retransmissions after a failed exchange.
    pub retries: usize,
}

/// Submission failures distinguish preflight from an ambiguous append. Keep
/// the input and retry only with identical contents, ID, routing and limits.
#[derive(Debug)]
pub enum NativeLogTransferError {
    /// Configuration, negotiation or routing failed before an append.
    Setup(NativeClientError),
    /// Even a one-record slice would exceed a byte allowance.
    RowTooLarge {
        /// Original source ordinal, before routing.
        ordinal: usize,
        /// Previously settled slices.
        confirmed: Vec<NativePartitionAck>,
    },
    /// Work stopped before every partition was confirmed.
    Interrupted {
        /// First unconfirmed slice's first original source ordinal.
        ordinal: usize,
        /// Affected logical partition.
        partition: TopicPartition,
        /// An attempted ID may have committed despite a lost response.
        attempted: Option<u128>,
        /// Previously settled slices.
        confirmed: Vec<NativePartitionAck>,
        /// Transport, server, conversion or deadline error.
        error: NativeClientError,
    },
}

impl fmt::Display for NativeLogTransferError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Setup(error) => write!(f, "native log setup failed: {error}"),
            Self::RowTooLarge { ordinal, .. } => {
                write!(f, "log row {ordinal} exceeds transfer limits")
            }
            Self::Interrupted { ordinal, error, .. } => {
                write!(f, "log transfer stopped at row {ordinal}: {error}")
            }
        }
    }
}

impl std::error::Error for NativeLogTransferError {}

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
struct Peer {
    partitions: NonZeroU16,
    indexed: bool,
    columns: Option<Allowance>,
}

// Reserve the control request, bounded replies, failure text and both headers
// while the candidate and its routing/acknowledgement buffers are still live.
const CONTROL: usize = 16 << 10;
const RESPONSE: usize = 4096;

fn expired() -> NativeClientError {
    NativeClientError::new("native log transfer deadline exceeded")
}

fn request_id(tenant: &str, id: u128, partition: TopicPartition, start: usize) -> u128 {
    let mut hash = blake3::Hasher::new();
    hash.update(b"shard-telemetry/native-log/v1\0");
    hash.update(&(tenant.len() as u64).to_le_bytes());
    hash.update(tenant.as_bytes());
    hash.update(&id.to_le_bytes());
    hash.update(&partition.partition_id.get().to_le_bytes());
    // Do not include the end or payload. A changed split or content must
    // conflict with the retained receipt for this starting ordinal.
    hash.update(&(start as u64).to_le_bytes());
    u128::from_le_bytes(hash.finalize().as_bytes()[..16].try_into().expect("digest"))
}

impl ShardTelemetryClient {
    async fn negotiate_logs(
        &self,
        lease: &mut ConnectionLease<'_>,
        deadline: Instant,
        require_index: bool,
    ) -> Result<Peer, NativeClientError> {
        let limit = RESPONSE.min(self.config.max_frame_bytes);
        if lease.connection.is_none() {
            *lease.connection = Some(
                timeout_at(deadline, self.open_connection_with_limit(limit))
                    .await
                    .map_err(|_| expired())??,
            );
        }
        let probe = NativeFrame::request(
            NativeOpcode::Describe,
            self.next_request_id(),
            compact::PROBE.to_vec(),
        )?;
        let stream = lease.stream_mut();
        #[cfg(feature = "native-client-observations")]
        let mut attempt = self.observe(stream, NativeExchangeKind::LogNegotiation);
        #[cfg(feature = "native-client-observations")]
        let stream = &mut attempt;
        let response = timeout_at(
            deadline,
            tokio::time::timeout(self.config.request_timeout, exchange(stream, probe, limit)),
        )
        .await
        .map_err(|_| expired())?
        .map_err(|_| expired())??;
        let (caps, columns) = Allowance::negotiate(&response)?;
        if caps.protocol_version != 1
            || !caps.append_v1
            || (require_index && !caps.append_queryable)
        {
            return Err(NativeClientError::new(
                "peer cannot honor the requested log append",
            ));
        }
        let partitions = NonZeroU16::new(caps.logical_partitions[0])
            .ok_or_else(|| NativeClientError::new("peer offered zero log partitions"))?;
        #[cfg(feature = "native-client-observations")]
        attempt.finish(true);
        Ok(Peer {
            partitions,
            indexed: caps.append_queryable,
            columns,
        })
    }

    /// Transfer a declared log batch directly over native TCP. Each slice is
    /// submitted now, with no coalescing delay. The first pool slot serializes
    /// these transfers so waiting callers allocate no routing or codec buffers.
    /// A disconnected exchange retries once with the same bytes and identity.
    /// Preserve the borrowed source across cancellation and uncertain outcomes.
    pub async fn append_eden_batch(
        &self,
        id: u128,
        batch: &Batch,
        options: &NativeLogTransferConfig,
    ) -> Result<NativeLogTransferReport, NativeLogTransferError> {
        self.append_eden_group(id, batch.into(), options).await
    }

    /// Transfer an ordered group of ordinary and declared events with their
    /// original resources, scopes and severities. The sender charges the source
    /// table and row references once against `max_sender_bytes`. Only the
    /// current partition slice is converted. Both negotiated formats carry
    /// self-contained context, so no dictionary survives on the connection.
    ///
    /// Keep the group, ID, routing and limits identical on retry. A confirmed
    /// slice remains committed if a later row exceeds the negotiated limits.
    /// A successful transfer confirms the requested durability on the writer.
    /// It does not wait for publication to object storage.
    pub async fn append_eden_group(
        &self,
        id: u128,
        group: EdenLogGroup<'_>,
        options: &NativeLogTransferConfig,
    ) -> Result<NativeLogTransferReport, NativeLogTransferError> {
        use NativeLogTransferError::{Interrupted, RowTooLarge, Setup};

        let setup = |message: &'static str| Setup(NativeClientError::new(message));
        let count = group.record_count();
        let auth = self.config.auth_token.as_ref().map_or(0, |s| s.len());
        if count == 0
            || count > u32::MAX as usize
            || options.tenant.is_empty()
            || options.tenant.len() > crate::native_protocol::MAX_TENANT_BYTES
            || options.max_rows == 0
            || options.max_latency.is_zero()
            || options.max_frame_bytes < NATIVE_FRAME_HEADER_BYTES + auth.max(4)
        {
            return Err(setup("invalid log transfer configuration or empty input"));
        }
        let deadline = Instant::now()
            .checked_add(options.max_latency)
            .ok_or_else(|| setup("invalid log transfer deadline"))?;
        let slot = timeout_at(deadline, self.connections[0].lock())
            .await
            .map_err(|_| Setup(expired()))?;
        let mut lease = ConnectionLease::new(slot);
        let Some(mut budget) = options
            .max_sender_bytes
            .checked_sub(CONTROL.saturating_add(auth))
        else {
            return Err(setup(
                "log transfer control buffers exceed sender allowance",
            ));
        };
        let peer = self
            .negotiate_logs(&mut lease, deadline, options.require_index)
            .await
            .map_err(Setup)?;
        let mut report = NativeLogTransferReport {
            format: if peer.columns.is_some() {
                NativeLogTransferFormat::Columns
            } else {
                NativeLogTransferFormat::Envelopes
            },
            confirmed: Vec::new(),
            typed_pages: 0,
            retries: 0,
        };
        // Prepay even the one-row-per-receipt case. Only allocate the
        // expected number of receipts once the first slice size is known.
        let receipts = count.saturating_mul(size_of::<NativePartitionAck>());
        budget = budget
            .checked_sub(receipts)
            .ok_or_else(|| setup("receipt directory exceeds sender allowance"))?;
        let routed = RoutedLogs::new(
            TelemetryRouter::new(peer.partitions),
            &options.tenant,
            id,
            group,
            budget,
        )
        .map_err(|e| {
            if count == 1 {
                RowTooLarge {
                    ordinal: 0,
                    confirmed: Vec::new(),
                }
            } else {
                Setup(NativeClientError::new(e.to_string()))
            }
        })?;
        let available = budget - routed.retained;
        let mut start = 0;
        let mut previous = None;
        let mut hint = 0;
        while start < count {
            let (partition, ordinal, remaining) = routed.slice(start);
            let retry_id = request_id(&options.tenant, id, partition, ordinal);
            if previous != Some(partition) {
                previous = Some(partition);
                hint = options.max_rows.min(compact::MAX_ROWS);
            }
            // A failed trial already established a smaller useful ceiling.
            // Do not repeatedly encode that oversized prefix on this route.
            let request = encode::Candidate {
                routed: &routed,
                options,
                peer,
                partition,
                budget: available,
            };
            let (frame, typed, rows) =
                match request.frame(start, remaining.min(hint), retry_id, deadline) {
                    Ok(Some(slice)) => slice,
                    Ok(None) => {
                        return Err(RowTooLarge {
                            ordinal,
                            confirmed: report.confirmed,
                        });
                    }
                    Err(error) => {
                        return Err(Interrupted {
                            ordinal,
                            partition,
                            attempted: None,
                            confirmed: report.confirmed,
                            error,
                        });
                    }
                };
            if Instant::now() >= deadline {
                return Err(Interrupted {
                    ordinal,
                    partition,
                    attempted: None,
                    confirmed: report.confirmed,
                    error: expired(),
                });
            }
            // Grow before sending so even an allocation failure returns the
            // complete confirmed prefix. The conversion and page buffers
            // have been dropped. Their window covers the old allocation
            // during a resize. If it cannot, allocate the full directory once.
            let used = report.confirmed.len();
            if used == report.confirmed.capacity() {
                let extra = if receipts > available / 2 {
                    count - used
                } else if used == 0 {
                    count.div_ceil(rows)
                } else {
                    used.min(count - start)
                };
                if report.confirmed.try_reserve_exact(extra).is_err()
                    || report.confirmed.capacity() > count
                {
                    return Err(Interrupted {
                        ordinal,
                        partition,
                        attempted: None,
                        confirmed: report.confirmed,
                        error: NativeClientError::new("cannot reserve partition receipts"),
                    });
                }
            }
            let result = self
                .send_slice(&mut lease, &frame, peer, deadline, &mut report.retries)
                .await
                .and_then(|response| {
                    let ack = NativeTelemetryAppendAck::decode(&response)?;
                    match ack.partitions.as_slice() {
                        [entry]
                            if entry.topic_partition == partition
                                && entry.last_offset.checked_sub(entry.first_offset)
                                    == Some(rows as u64 - 1) =>
                        {
                            Ok(*entry)
                        }
                        _ => Err(NativeClientError::new(
                            "wrong partition or offsets in log receipt",
                        )),
                    }
                });
            match result {
                Ok(ack) => report.confirmed.push(ack),
                Err(error) => {
                    return Err(Interrupted {
                        ordinal,
                        partition,
                        attempted: Some(retry_id),
                        confirmed: report.confirmed,
                        error,
                    });
                }
            }
            report.typed_pages += usize::from(typed);
            hint = rows;
            start += rows;
        }
        lease.preserve();
        Ok(report)
    }

    async fn send_slice(
        &self,
        lease: &mut ConnectionLease<'_>,
        frame: &NativeFrame,
        peer: Peer,
        deadline: Instant,
        retries: &mut usize,
    ) -> Result<Vec<u8>, NativeClientError> {
        let limit = RESPONSE.min(self.config.max_frame_bytes);
        for attempt in 0..=1 {
            if Instant::now() >= deadline {
                return Err(expired());
            }
            let stream = lease.stream_mut();
            #[cfg(feature = "native-client-observations")]
            let mut observed = self.observe(
                stream,
                NativeExchangeKind::LogSlice {
                    retry: attempt != 0,
                },
            );
            #[cfg(feature = "native-client-observations")]
            let stream = &mut observed;
            let exchange = exchange_frame(stream, frame, limit);
            let result = timeout_at(
                deadline,
                tokio::time::timeout(self.config.request_timeout, exchange),
            )
            .await
            .map_err(|_| expired())?
            .unwrap_or_else(|_| Err(expired()));
            #[cfg(feature = "native-client-observations")]
            observed.finish(result.is_ok());
            match result {
                Err(error) if attempt == 0 && error.status.is_none() => {
                    *lease.connection = None;
                    let replacement = self.negotiate_logs(lease, deadline, peer.indexed).await?;
                    if replacement != peer {
                        return Err(NativeClientError::new("log peer changed during retry"));
                    }
                    *retries += 1;
                }
                result => return result,
            }
        }
        unreachable!("second exchange always returns")
    }
}
