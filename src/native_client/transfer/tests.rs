//! Exercise the real listener, durable receipts, WAL and independent object reader.

use super::*;
use crate::{DurableTelemetryStore, LokiStore, NativeServerConfig};

mod fixture;
mod mixed;
use fixture::*;

fn client(address: SocketAddr) -> ShardTelemetryClient {
    ShardTelemetryClient::new(NativeClientConfig::new(address)).expect("client")
}

async fn deliver(
    server: &Server,
    options: &NativeLogTransferConfig,
    batch: &Batch,
    id: u128,
    legacy: bool,
    lose_first: bool,
) -> (NativeLogTransferReport, Traffic) {
    let relay = Relay::start(server.address, legacy, lose_first).await;
    let sender = authorized(relay.address);
    let result = sender
        .append_eden_batch(id, batch, options)
        .await
        .expect("transfer");
    drop(sender);
    let traffic = relay.finish().await;
    assert_eq!(traffic.setup, 2 * (1 + usize::from(lose_first)));
    assert_eq!(result.retries, usize::from(lose_first));
    assert_eq!(
        traffic.appends.len(),
        result.confirmed.len() + result.retries
    );
    if lose_first {
        let [a, b, ..] = traffic.appends.as_slice() else {
            panic!("missing retransmission")
        };
        assert_eq!((a.0, a.1, a.2), (b.0, b.1, b.2));
    }
    assert_eq!(
        result.format,
        if legacy {
            NativeLogTransferFormat::Envelopes
        } else {
            NativeLogTransferFormat::Columns
        }
    );
    (result, traffic)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn negotiated_pages_retry_on_reconnect_and_recover_across_restart() {
    let fixture = Fixture::new();
    let options = NativeLogTransferConfig::new(TENANT);
    let input = records(512, "worker", false);
    let changed = records(512, "another-source", false);
    let writer = fixture.store(false, 1);
    let server = Server::start(&writer, authenticated()).await;
    let denied = client(server.address)
        .append_eden_batch(BATCH, &input, &options)
        .await;
    assert!(matches!(
        denied,
        Err(NativeLogTransferError::Setup(NativeClientError {
            status: Some(NativeStatus::Unauthorized),
            ..
        }))
    ));
    let (report, traffic) = deliver(&server, &options, &input, BATCH, false, true).await;
    assert_eq!(report.typed_pages, 1);
    assert_eq!(report.confirmed.len(), 1);
    let (next, rotated) = deliver(&server, &options, &changed, BATCH + 1, false, false).await;
    assert_eq!(next.typed_pages, 1);
    assert_ne!(traffic.dictionaries[0], rotated.dictionaries[0]);
    assert_eq!(next.confirmed[0].first_offset, 512);
    let stale = authorized(server.address)
        .append_eden_batch(BATCH, &changed, &options)
        .await;
    assert!(matches!(
        stale,
        Err(NativeLogTransferError::Interrupted {
            error: NativeClientError {
                status: Some(NativeStatus::BadRequest),
                ..
            },
            ..
        })
    ));
    server.close(&writer).await;
    drop(writer);

    let restarted = fixture.store(false, 1);
    let server = Server::start(&restarted, authenticated()).await;
    let retry = authorized(server.address)
        .append_eden_batch(BATCH, &input, &options)
        .await
        .expect("retry");
    assert_eq!(retry.confirmed, report.confirmed);
    server.close(&restarted).await;
    restarted.flush(Duration::from_secs(30)).expect("publish");
    drop(restarted);
    let reader = fixture.store(true, 1);
    assert!(reader.is_read_only());
    exact(&reader, BATCH, &input, &report.confirmed);
    exact(&reader, BATCH + 1, &changed, &next.confirmed);

    let old = Fixture::new();
    let writer = old.store(false, 1);
    let server = Server::start(&writer, authenticated()).await;
    let (fallback, old_wire) = deliver(&server, &options, &input, BATCH, true, true).await;
    assert!(traffic.sent + traffic.received < old_wire.sent + old_wire.received);
    eprintln!(
        "typed retry bytes={} legacy retry bytes={}",
        traffic.sent + traffic.received,
        old_wire.sent + old_wire.received
    );
    server.close(&writer).await;
    writer
        .flush(Duration::from_secs(30))
        .expect("publish fallback");
    drop(writer);
    exact(&old.store(true, 1), BATCH, &input, &fallback.confirmed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn receiver_and_sender_split_before_write_and_report_the_first_impossible_row() {
    let fixture = Fixture::new();
    let writer = fixture.store(false, 4);
    let server = Server::start(
        &writer,
        NativeServerConfig {
            max_frame_bytes: 2048,
            ..authenticated()
        },
    )
    .await;
    let input = records(192, "worker", true);
    let other = NativeLogTransferConfig::new("other-tenant");
    let rejected = authorized(server.address)
        .append_eden_batch(BATCH, &input, &other)
        .await;
    assert!(matches!(
        rejected,
        Err(NativeLogTransferError::Interrupted {
            error: NativeClientError {
                status: Some(NativeStatus::Unauthorized),
                ..
            },
            ..
        })
    ));
    let mut options = NativeLogTransferConfig::new(TENANT);
    let (report, traffic) = deliver(&server, &options, &input, BATCH, false, false).await;
    assert!(report.confirmed.len() > 4);
    assert!(
        traffic
            .appends
            .iter()
            .all(|entry| entry.2 <= 2048 + NATIVE_FRAME_HEADER_BYTES)
    );
    assert!(
        report
            .confirmed
            .windows(2)
            .any(|pair| pair[0].topic_partition != pair[1].topic_partition)
    );
    let repeat = authorized(server.address)
        .append_eden_batch(BATCH, &input, &options)
        .await
        .expect("split retry");
    assert_eq!(repeat.confirmed, report.confirmed);

    options.max_rows = 3;
    let sample = records(16, "worker", true);
    let (small, _) = deliver(&server, &options, &sample, BATCH + 1, false, false).await;
    assert!(
        small
            .confirmed
            .iter()
            .all(|ack| ack.last_offset - ack.first_offset < 3)
    );
    options.max_frame_bytes = 140;
    let relay = Relay::start(server.address, false, false).await;
    let failed = authorized(relay.address)
        .append_eden_batch(BATCH + 2, &records(1, "x", true), &options)
        .await;
    assert!(
        matches!(failed, Err(NativeLogTransferError::RowTooLarge { ordinal: 0, confirmed }) if confirmed.is_empty())
    );
    assert!(relay.finish().await.appends.is_empty());
    options.max_frame_bytes = 1 << 20;
    options.max_sender_bytes = CONTROL + 4096;
    let failed = authorized(server.address)
        .append_eden_batch(BATCH + 2, &records(1, "x", true), &options)
        .await;
    assert!(
        matches!(failed, Err(NativeLogTransferError::RowTooLarge { ordinal: 0, confirmed }) if confirmed.is_empty())
    );
    options.max_sender_bytes = 32 << 20;
    options.max_latency = Duration::from_nanos(1);
    assert!(
        authorized(server.address)
            .append_eden_batch(BATCH + 2, &input, &options)
            .await
            .is_err()
    );
    server.close(&writer).await;
    writer.flush(Duration::from_secs(30)).expect("publish");
    drop(writer);
    let reader = fixture.store(true, 4);
    exact(&reader, BATCH, &input, &report.confirmed);
    exact(&reader, BATCH + 1, &sample, &small.confirmed);
    assert!(
        reader
            .query_eden_batch(TENANT, BATCH + 2, 192)
            .expect("no append")
            .is_empty()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_window_preserves_typed_pages_unless_the_sender_prefers_fewer_exchanges() {
    let input = records(4096, "worker", false);
    let mut options = NativeLogTransferConfig::new(TENANT);
    options.max_sender_bytes = 256 << 20;
    let fixture = Fixture::new();
    let writer = fixture.store(false, 1);
    let server = Server::start(&writer, authenticated()).await;
    let (pages, compact) = deliver(&server, &options, &input, BATCH, false, true).await;
    assert!(pages.confirmed.len() > 1);
    assert_eq!(pages.typed_pages, pages.confirmed.len());
    assert_eq!(pages.confirmed.capacity(), pages.confirmed.len());
    options.prefer_typed_pages = false;
    let (plain, large) = deliver(&server, &options, &input, BATCH + 1, false, true).await;
    assert_eq!(plain.confirmed.len(), 1);
    assert_eq!(plain.confirmed.capacity(), 1);
    assert_eq!(plain.typed_pages, 0);
    assert!(compact.sent + compact.received < large.sent + large.received);
    server.close(&writer).await;
    writer.flush(Duration::from_secs(30)).expect("publish");
    drop(writer);
    let reader = fixture.store(true, 1);
    exact(&reader, BATCH, &input, &pages.confirmed);
    exact(&reader, BATCH + 1, &input, &plain.confirmed);
}

fn page_frame(input: &Batch) -> (NativeFrame, bool) {
    let options = NativeLogTransferConfig::new(TENANT);
    let partitions = NonZeroU16::new(1).expect("partitions");
    let routed = RoutedLogs::new(
        TelemetryRouter::new(partitions),
        TENANT,
        BATCH,
        input,
        1 << 20,
    )
    .expect("route");
    let peer = Peer {
        partitions,
        indexed: true,
        columns: Some(Allowance {
            frame: 1 << 20,
            inbound: 64 << 20,
            append: 32 << 20,
        }),
    };
    let (partition, ordinal, count) = routed.slice(0);
    let candidate = encode::Candidate {
        routed: &routed,
        options: &options,
        peer,
        partition,
        budget: 32 << 20,
    };
    let (frame, typed, encoded) = candidate
        .frame(
            0,
            count,
            request_id(TENANT, BATCH, partition, ordinal),
            Instant::now() + options.max_latency,
        )
        .expect("encode")
        .expect("fits");
    assert_eq!(encoded, count);
    (frame, typed)
}

#[test]
fn one_wide_attribute_can_cross_the_page_limit_without_crossing_the_transfer_limit() {
    let data = vec![0x43; crate::structural::pack::MAX_FRAME + 1];
    let input = wide_record(&data);
    let (frame, typed) = page_frame(&input);
    assert!(!typed);
    let page = compact::ColumnBatch::parse(&frame.payload).expect("ordinary frame");
    assert!(page.typed > crate::structural::pack::MAX_FRAME);
    assert!(page.dictionary.is_empty());
    let deadline = std::time::Instant::now() + Duration::from_secs(10);
    let (restored, _) = page.into_append(deadline).expect("restore");
    let config = crate::EdenLoggerConfig {
        tenant: TENANT.into(),
        limits: ::eden_logger::declared::Limits {
            bytes: data.len() + pool_limits(1).bytes,
            ..pool_limits(1)
        },
        max_buffer_bytes: 32 << 20,
        max_batch_bytes: 32 << 20,
        wait_for_index: true,
    };
    let router = TelemetryRouter::new(NonZeroU16::new(1).expect("single partition"));
    let direct = crate::eden_logger::prepare(router, &config, BATCH, &input).expect("direct");
    assert!(restored.partitions == direct);
}

#[test]
fn conversion_keeps_the_same_bounded_prefix_as_a_fresh_slice() {
    let batch = records(257, "worker", false);
    let router = TelemetryRouter::new(NonZeroU16::new(1).expect("single partition"));
    let routed = RoutedLogs::new(router, TENANT, BATCH, &batch, 1 << 20).expect("route");
    assert!(routed.rows(0..257, 1).is_err());
    let prefix = routed.rows(0..257, 16 << 10).expect("partial conversion");
    let mut boundary = 257usize;
    while boundary > prefix.len() {
        boundary = boundary.div_ceil(2);
    }
    assert!(prefix.len() > 1 && prefix.len() < 257);
    assert_eq!(prefix.len(), boundary);
    let fresh = routed.rows(0..boundary, 1 << 20).expect("fresh prefix");
    let a = crate::encode_indexed_structural_records(&prefix).expect("bounded prefix");
    let b = crate::encode_indexed_structural_records(&fresh).expect("fresh prefix");
    assert_eq!(a.structural, b.structural);
    assert_eq!(a.embedded_index, b.embedded_index);
}

#[test]
fn plain_and_typed_transfers_reproduce_embedded_bytes_and_live_context() {
    let router = TelemetryRouter::new(NonZeroU16::new(1).expect("one partition"));
    for (count, typed) in [(1, false), (512, true)] {
        let input = records(count, "worker", false);
        let (frame, packed) = page_frame(&input);
        assert_eq!(typed, packed);
        let page = compact::ColumnBatch::parse(&frame.payload).expect("compact");
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let (restored, durable) = page.into_append(deadline).expect("restore");
        let config = crate::EdenLoggerConfig {
            tenant: TENANT.into(),
            limits: pool_limits(count),
            max_buffer_bytes: 32 << 20,
            max_batch_bytes: 32 << 20,
            wait_for_index: true,
        };
        let direct = crate::eden_logger::prepare(router, &config, BATCH, &input).expect("direct");
        assert!(durable == direct[0].envelope.encode().expect("STEL"));
        assert!(restored.partitions == direct);
    }
}

async fn negotiate(stream: &mut TcpStream) {
    let request =
        NativeFrame::request(NativeOpcode::Describe, 1, compact::PROBE.to_vec()).expect("probe");
    let mut response = exchange(stream, request, RESPONSE).await.expect("offer");
    assert!(Allowance::negotiate(&response).expect("caps").1.is_some());
    assert!(Allowance::negotiate(&response[..response.len() - 1]).is_err());
    response.push(0);
    assert!(Allowance::negotiate(&response).is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dictionary_truncation_and_expansion_refusal_leave_no_retry_receipt() {
    let (frame, packed) = page_frame(&records(512, "worker", false));
    assert!(packed);
    let page = compact::ColumnBatch::parse(&frame.payload).expect("compact");
    let limits = Allowance {
        frame: frame.payload.len() + NATIVE_FRAME_HEADER_BYTES,
        inbound: 64 << 20,
        append: 32 << 20,
    };
    let charge = page.charge(limits).expect("charge") + frame.payload.len();
    assert!(
        page.charge(Allowance {
            inbound: charge,
            ..limits
        })
        .is_ok()
    );
    assert!(
        page.charge(Allowance {
            inbound: charge - 1,
            ..limits
        })
        .is_err()
    );
    assert!(
        page.charge(Allowance {
            frame: limits.frame - 1,
            ..limits
        })
        .is_err()
    );
    assert!(
        page.charge(Allowance {
            append: 1,
            ..limits
        })
        .is_err()
    );
    let fixture = Fixture::new();
    let writer = fixture.store(false, 1);
    let start = |capacity| NativeServerConfig {
        max_frame_bytes: frame.payload.len(),
        max_inbound_bytes_total: capacity,
        ..NativeServerConfig::default()
    };
    let server = Server::start(&writer, start(charge - 1)).await;
    let mut stream = TcpStream::connect(server.address).await.expect("connect");
    let err = exchange_frame(&mut stream, &frame, RESPONSE)
        .await
        .expect_err("no negotiation");
    assert_eq!(err.status, Some(NativeStatus::Unsupported));
    negotiate(&mut stream).await;
    let err = exchange_frame(&mut stream, &frame, RESPONSE)
        .await
        .expect_err("one byte short");
    assert_eq!(err.status, Some(NativeStatus::BadRequest));
    drop(stream);
    server.close(&writer).await;

    let server = Server::start(&writer, start(charge)).await;
    let mut stream = TcpStream::connect(server.address).await.expect("connect");
    negotiate(&mut stream).await;
    for at in [6, 40, 44, 48, 52, 56, frame.payload.len()] {
        let mut bad = frame.payload.clone();
        if at == bad.len() {
            bad.pop();
        } else {
            bad[at] ^= 0x80;
        }
        let request = NativeFrame::request(NativeOpcode::Append, frame.header.request_id, bad)
            .expect("frame");
        let error = exchange(&mut stream, request, RESPONSE)
            .await
            .expect_err("malformed");
        assert_eq!(
            error.status,
            Some(NativeStatus::BadRequest),
            "mutation at {at}"
        );
    }
    let bytes = frame.encode();
    stream
        .write_all(&bytes[..bytes.len() - 1])
        .await
        .expect("short send");
    stream.shutdown().await.expect("disconnect");
    drop(stream);
    server.close(&writer).await;
    assert!(
        writer
            .query_eden_batch(TENANT, BATCH, 512)
            .expect("nothing appended")
            .is_empty()
    );
    let server = Server::start(&writer, start(charge)).await;
    let mut stream = TcpStream::connect(server.address).await.expect("connect");
    negotiate(&mut stream).await;
    let ack = exchange_frame(&mut stream, &frame, RESPONSE)
        .await
        .expect("exact allowance");
    let ack = NativeTelemetryAppendAck::decode(&ack).expect("receipt");
    assert_eq!(
        (
            ack.partitions[0].first_offset,
            ack.partitions[0].last_offset
        ),
        (0, 511)
    );
    drop(stream);
    server.close(&writer).await;
}

/// Local cost diagnostic. Run each budget in a fresh, single-core process so
/// process-level CPU, allocator and peak-memory counters remain attributable.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "explicit local transfer budget comparison"]
async fn measure_transfer_budget() {
    let parameter = |name: &str, default| {
        std::env::var(name).map_or(default, |value| {
            value.parse::<usize>().expect("integer parameter")
        })
    };
    let count = parameter("TRANSFER_ROWS", 2048);
    let mut options = NativeLogTransferConfig::new(TENANT);
    options.max_sender_bytes = parameter("TRANSFER_MEMORY", 32 << 20);
    options.max_frame_bytes = parameter("TRANSFER_FRAME", 1 << 20);
    options.max_rows = parameter("TRANSFER_MAX_ROWS", compact::MAX_ROWS);
    options.prefer_typed_pages = parameter("TRANSFER_PREFER_PAGES", 1) != 0;
    options.max_latency = Duration::from_secs(180);
    let legacy = parameter("TRANSFER_LEGACY", 0) == 1;
    let input = records(count, "worker", false);
    let mut digest = blake3::Hasher::new();
    for record in input.records() {
        digest.update(&record.timestamp_unix_nanos.to_le_bytes());
        digest.update(record.to_string().as_bytes());
        for (name, value) in record.labels() {
            digest.update(name.as_bytes());
            digest.update(value.as_bytes());
        }
    }
    let fixture = Fixture::new();
    let started = Instant::now();
    let writer = fixture.store(false, 1);
    let server = Server::start(&writer, authenticated()).await;
    let (report, traffic) = deliver(&server, &options, &input, BATCH, legacy, true).await;
    let acknowledged = started.elapsed();
    server.close(&writer).await;
    writer.flush(Duration::from_secs(60)).expect("publish");
    let settled = started.elapsed();
    let operations = writer
        .operational_metrics()
        .object_store
        .expect("object counts");
    let bytes = fixture.storage();
    drop(writer);
    let read_start = Instant::now();
    let reader = fixture.store(true, 1);
    assert!(reader.is_read_only());
    exact(&reader, BATCH, &input, &report.confirmed);
    let cold = read_start.elapsed();
    let read = reader
        .operational_metrics()
        .object_store
        .expect("read counts");
    let mut latency = traffic
        .appends
        .iter()
        .map(|entry| entry.3)
        .collect::<Vec<_>>();
    latency.sort_unstable();
    let mut slices = traffic.slice_us;
    slices.sort_unstable();
    let requests = |s: &crate::ObjectStoreStats| {
        s.put_requests
            + s.get_requests
            + s.range_requests
            + s.head_requests
            + s.compare_and_swaps
            + s.delete_requests
    };
    let wire = traffic.sent + traffic.received;
    let selected = serde_json::json!({
        "rows": count,
        "clock_message_label_blake3": digest.finalize().to_hex().to_string(),
        "mode": format!("{:?}", report.format),
        "sender_bytes": options.max_sender_bytes,
        "max_frame": options.max_frame_bytes,
        "peak_receiver_charge": traffic.receiver_peak,
        "peak_wire_bytes": traffic.appends.iter().map(|entry| entry.2).max(),
        "max_rows": options.max_rows,
        "prefer_typed_pages": options.prefer_typed_pages,
        "max_slice_rows": report.confirmed.iter().map(|a| a.last_offset - a.first_offset + 1).max(),
        "typed_pages": report.typed_pages,
        "receipt_capacity": report.confirmed.capacity(),
        "setup": traffic.setup,
        "append_requests": traffic.appends.len(),
        "retries": report.retries,
        "request_bytes": traffic.sent,
        "response_bytes": traffic.received,
        "wire_per_million": wire as u64 * 1_000_000 / count as u64,
        "settled_bytes": bytes,
        "settled_per_million": bytes * 1_000_000 / count as u64,
        "write_phase_object_requests": requests(&operations),
        "object_put_bytes": operations.put_bytes,
        "read_phase_object_requests": requests(&read),
        "read_phase_bytes": read.get_bytes + read.range_bytes,
        "ack_us": acknowledged.as_micros(),
        "settled_us": settled.as_micros(),
        "verified_us": cold.as_micros(),
        "settled_rows_per_second": count as f64 / settled.as_secs_f64(),
        "slice_p99_us": slices[(slices.len() * 99).div_ceil(100) - 1],
        "ack_p99_us": latency[(latency.len() * 99).div_ceil(100) - 1],
    });
    eprintln!("NATIVE_TRANSFER {selected}");
}

#[derive(Debug, Default)]
struct RefuseSecond(AtomicUsize);

impl crate::NativeRequestGate for RefuseSecond {
    fn check(&self) -> Result<(), String> {
        Ok(())
    }

    fn check_partitions(&self, partitions: &[crate::NativePartitionAppend]) -> Result<(), String> {
        assert_eq!(partitions.len(), 1);
        assert!(partitions[0].transient_context.is_some());
        if self.0.fetch_add(1, Ordering::Relaxed) == 1 {
            return Err("partition ownership changed".into());
        }
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn gated_partial_delivery_preserves_the_confirmed_prefix_on_retry() {
    let fixture = Fixture::new();
    let writer = fixture.store(false, 1);
    let config = NativeServerConfig {
        request_gate: Some(Arc::new(RefuseSecond::default())),
        ..authenticated()
    };
    let server = Server::start(&writer, config).await;
    let input = records(96, "worker", false);
    let mut options = NativeLogTransferConfig::new(TENANT);
    options.max_rows = 32;
    let sender = authorized(server.address);
    let failure = sender
        .append_eden_batch(BATCH, &input, &options)
        .await
        .expect_err("second request blocked");
    let NativeLogTransferError::Interrupted {
        ordinal: 32,
        attempted: Some(_),
        confirmed,
        error:
            NativeClientError {
                status: Some(NativeStatus::Unavailable),
                ..
            },
        ..
    } = failure
    else {
        panic!("wrong settlement {failure:?}")
    };
    assert_eq!(confirmed.len(), 1);
    let retry = sender
        .append_eden_batch(BATCH, &input, &options)
        .await
        .expect("remaining slices");
    assert_eq!(retry.confirmed[0], confirmed[0]);
    assert_eq!(retry.confirmed[2].last_offset, 95);
    drop(sender);
    server.close(&writer).await;
    writer.flush(Duration::from_secs(30)).expect("publish");
    drop(writer);
    exact(&fixture.store(true, 1), BATCH, &input, &retry.confirmed);
}
