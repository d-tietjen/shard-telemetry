//! Tiny loopback peers. They count independent bytes and never contact a service.
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::num::NonZeroU16;
use std::path::PathBuf;

use eden_logger::declared::{Context, Limits, Outcome, Sink};
use eden_logger::{LogAudience, LogLevel};
use serde_json::Value;
use sha2::{Digest, Sha256};
use shard_telemetry::{
    NATIVE_FRAME_HEADER_BYTES, NativeCapabilities, NativeClientConfig, NativeFrame,
    NativeFrameHeader, NativeOpcode, NativePartitionAck, NativeStatus, NativeTelemetryAppendAck,
    TelemetryRouter, encode_native_capabilities,
};

use super::*;
use crate::reads::{Probe, Reader};

struct Fragment(PathBuf);

impl Drop for Fragment {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.0);
    }
}

fn fixture(name: &str, peer: &TcpListener) -> Result<(Fragment, Wire)> {
    let path = std::env::temp_dir().join(format!("wire-{}-{name}.jsonl", std::process::id()));
    let http = Http::Observed(observed::Http::new(&path)?);
    let fragment = Fragment(path);
    assert!(observed::Http::new(&fragment.0).is_err());
    Ok((fragment, endpoint(peer, http)?))
}

fn endpoint(peer: &TcpListener, http: Http) -> Result<Wire> {
    let addr = peer.local_addr()?;
    Ok(Wire {
        runtime: config::runtime()?,
        native: None,
        http,
        token: "private-test-token".into(),
        tenant: "private-test-tenant".into(),
        receiver: format!("http://{addr}/v1/logs"),
        flush: format!("http://{addr}/flush"),
        timeout: Duration::from_secs(5),
    })
}

fn verify(fragment: &Fragment, wire: &Wire, traffic: &[(usize, usize)]) -> Result<Vec<Value>> {
    let summary = wire.finish_observer()?.expect("capture");
    let client = if wire.native.is_some() {
        "native+hyper-http1"
    } else {
        "hyper-http1"
    };
    assert_eq!(summary["client"], client);
    assert_eq!(summary["records"], traffic.len());
    let raw = fs::read_to_string(&fragment.0)?;
    let hash = summary["sha256"].as_str().expect("hex digest");
    assert_eq!(hash.len(), 64);
    for (i, byte) in Sha256::digest(raw.as_bytes()).iter().enumerate() {
        assert_eq!(u8::from_str_radix(&hash[2 * i..2 * i + 2], 16)?, *byte);
    }
    assert!(!raw.contains("private-test"));
    assert!(!raw.contains("Authorization"));
    let rows = raw
        .lines()
        .map(serde_json::from_str)
        .collect::<serde_json::Result<Vec<Value>>>()?;
    assert_eq!(rows.len(), traffic.len());
    let mut reads = (0_usize, 0_usize, 0_usize);
    for (i, (row, &(sent, received))) in rows.iter().zip(traffic).enumerate() {
        assert_eq!(row["sender_index"], i + 1);
        assert_eq!(row["sent_bytes"], sent);
        assert_eq!(row["received_bytes"], received);
        assert!(row.get("billable_transfer_bytes").is_none());
        assert!(row.get("useful_bytes").is_none());
        if row["phase"] == "active_reads" {
            assert_eq!(row["operation"], "NATIVE");
            assert_eq!(
                row["component"],
                if reads.0 == 0 {
                    "authentication"
                } else {
                    "payload"
                }
            );
            assert_eq!(row["retry"], false);
            reads = (reads.0 + 1, reads.1 + sent, reads.2 + received);
        }
    }
    if reads.0 == 0 {
        assert!(summary.get("active_reads").is_none());
    } else {
        assert_eq!(
            summary["active_reads"],
            serde_json::json!({
                "records":reads.0, "sent_bytes":reads.1, "received_bytes":reads.2,
            })
        );
        eprintln!(
            "{client} reader records / sent / received = {} / {} / {}",
            reads.0, reads.1, reads.2
        );
    }
    Ok(rows)
}

fn native_reply(
    socket: &mut TcpStream,
    op: NativeOpcode,
    payload: Vec<u8>,
    cut: bool,
) -> Result<(usize, usize)> {
    let mut header = [0; NATIVE_FRAME_HEADER_BYTES];
    socket.read_exact(&mut header)?;
    let request = NativeFrameHeader::decode(&header)?;
    assert_eq!(request.opcode, op);
    let n = u64::from(request.payload_len);
    assert_eq!(
        std::io::copy(&mut (&mut *socket).take(n), &mut std::io::sink())?,
        n
    );
    let mut reply =
        NativeFrame::response(op, request.request_id, NativeStatus::Ok, payload)?.encode();
    if cut {
        reply.truncate(7);
    }
    socket.write_all(&reply)?;
    Ok((header.len() + n as usize, reply.len()))
}

fn http_reply(socket: &mut TcpStream, size: usize, reply: &[u8]) -> Result<(usize, usize)> {
    let mut suffix = [0; 4];
    let mut bytes = 0;
    while suffix != *b"\r\n\r\n" {
        suffix.rotate_left(1);
        socket.read_exact(&mut suffix[3..])?;
        bytes += 1;
        assert!(bytes < 4096);
    }
    assert_eq!(
        std::io::copy(&mut (&mut *socket).take(size as u64), &mut std::io::sink())?,
        size as u64
    );
    socket.write_all(reply)?;
    Ok((bytes + size, reply.len()))
}

const FLUSH: &[u8] = b"HTTP/1.1 204 No Content\r\n\r\n";

fn reader(wire: &Wire, peer: &TcpListener) -> Result<Reader> {
    Ok(wire.reader(ShardTelemetryClient::new(
        NativeClientConfig::new(peer.local_addr()?)
            .with_auth_token(wire.token.as_str())
            .with_request_timeout(wire.timeout),
    )?))
}

fn page(peer: &TcpListener, reader: Reader, cut: bool) -> Result<[(usize, usize); 2]> {
    use shard_telemetry::{LokiEntry, NativeLogQueryPage, encode_native_log_query_page};
    let tenant = "private-test-tenant";
    let payload = encode_native_log_query_page(NativeLogQueryPage {
        tenant: tenant.into(),
        entries: vec![LokiEntry {
            timestamp_unix_nanos: 1,
            labels: Default::default(),
            line: "private-test-result".into(),
            structured_metadata: Default::default(),
        }],
        next_cursor: None,
    })?;
    let probe = Probe::start(60_000, tenant, 1, Default::default(), reader)?;
    let (mut socket, _) = peer.accept()?;
    socket.set_read_timeout(Some(Duration::from_secs(5)))?;
    let auth = native_reply(&mut socket, NativeOpcode::Authenticate, vec![], false)?;
    let reply = native_reply(&mut socket, NativeOpcode::QueryLogsPage, payload, cut)?;
    drop(socket);
    let summary = probe.finish()?;
    assert_eq!(summary["failures"], u64::from(cut), "{summary}");
    assert_eq!(summary["nonempty"], u64::from(!cut), "{summary}");
    Ok([auth, reply])
}

#[test]
fn reader_without_capture_and_with_interrupted_reply() -> Result<()> {
    let peer = TcpListener::bind("127.0.0.1:0")?;
    let plain = endpoint(&peer, Http::Original(Client::new()))?;
    page(&peer, reader(&plain, &peer)?, false)?;
    assert!(plain.finish_observer()?.is_none());
    let (fragment, wire) = fixture("read-error", &peer)?;
    let traffic = page(&peer, reader(&wire, &peer)?, true)?;
    let rows = verify(&fragment, &wire, &traffic)?;
    assert_eq!(rows[1]["failed"], true);
    assert_eq!(rows[1]["received_bytes"], 7);
    Ok(())
}

#[test]
fn capture_without_probe_keeps_only_sender_traffic() -> Result<()> {
    let peer = TcpListener::bind("127.0.0.1:0")?;
    let (fragment, wire) = fixture("no-reader", &peer)?;
    let server = std::thread::spawn(move || http_reply(&mut peer.accept()?.0, 0, FLUSH));
    wire.settle()?;
    let rows = verify(&fragment, &wire, &[server.join().expect("mock peer")?])?;
    assert_eq!(rows[0]["phase"], "flush");
    Ok(())
}

#[test]
fn native_reconnect_counts_setup_failed_reply_retransmission_and_flush() -> Result<()> {
    use NativeOpcode::{Append, Authenticate, Describe};
    let peer = TcpListener::bind("127.0.0.1:0")?;
    let (fragment, mut wire) = fixture("native", &peer)?;
    let client = wire.http.attach(ShardTelemetryClient::new(
        NativeClientConfig::new(peer.local_addr()?)
            .with_auth_token(wire.token.as_str())
            .with_request_timeout(wire.timeout),
    )?);
    let mut config = NativeLogTransferConfig::new(wire.tenant.as_str());
    config.max_latency = wire.timeout;
    wire.native = Some((client, config));
    let mut probe = Some(reader(&wire, &peer)?);
    let server = std::thread::spawn(move || -> Result<_> {
        let caps = encode_native_capabilities(&NativeCapabilities {
            protocol_version: 1,
            append_v1: true,
            logical_partitions: [1; 3],
            query_logs: true,
            query_metrics: false,
            query_traces: false,
            query_series: false,
            append_queryable: true,
        })?;
        let mut offer = b"STC2".to_vec();
        for n in [1_u32 << 20, 64 << 20, 64 << 20] {
            offer.extend_from_slice(&n.to_le_bytes());
        }
        offer.extend_from_slice(&caps);
        let ack = NativeTelemetryAppendAck {
            partitions: vec![NativePartitionAck {
                topic_partition: TelemetryRouter::new(NonZeroU16::MIN).log(
                    "private-test-tenant",
                    None,
                    b"",
                ),
                first_offset: 1,
                last_offset: 1,
            }],
        }
        .encode()?;
        let mut traffic = Vec::new();
        for initial in [true, false] {
            let (mut socket, _) = peer.accept()?;
            socket.set_read_timeout(Some(Duration::from_secs(5)))?;
            if !initial {
                // The original slice failed. Complete a probe on its own
                // socket before replying to the sender's reconnect.
                traffic.extend(page(&peer, probe.take().expect("reader"), false)?);
            }
            traffic.push(native_reply(&mut socket, Authenticate, vec![], false)?);
            if initial {
                traffic.push(native_reply(&mut socket, Describe, caps.clone(), false)?);
            }
            traffic.push(native_reply(&mut socket, Describe, offer.clone(), false)?);
            traffic.push(native_reply(&mut socket, Append, ack.clone(), initial)?);
        }
        traffic.push(http_reply(&mut peer.accept()?.0, 0, FLUSH)?);
        Ok(traffic)
    });
    let (client, config) = wire.native.as_ref().expect("client");
    wire.runtime.block_on(client.describe())?;
    let (sink, _reader) = Sink::new(Limits {
        templates: 0,
        batches: 1,
        records: 1,
        values: 8,
        bytes: 1024,
    })?;
    let mut batch = sink.batch(Default::default())?;
    let outcome = batch.push_raw(
        LogLevel::Info,
        LogAudience::Internal,
        Context {
            timestamp_unix_nanos: 1,
            ..Context::default()
        },
        "private-test-row",
    )?;
    assert_eq!(outcome, Outcome::Staged);
    let report = wire
        .runtime
        .block_on(client.append_eden_batch(42, &batch, config))?;
    assert_eq!((report.confirmed.len(), report.retries), (1, 1));
    wire.settle()?;
    let rows = verify(&fragment, &wire, &server.join().expect("mock peer")?)?;
    assert_eq!(rows[0]["phase"], "startup");
    assert_eq!(rows[1]["component"], "describe");
    assert_eq!(rows[2]["component"], "negotiation");
    assert_eq!(rows[3]["failed"], true);
    assert_eq!(rows[3]["received_bytes"], 7);
    assert_eq!(rows[4]["phase"], "active_reads");
    assert_eq!(rows[5]["phase"], "active_reads");
    assert_eq!(rows[6]["phase"], "ingest");
    assert_eq!(rows[6]["component"], "authentication");
    assert_eq!(rows[7]["component"], "negotiation");
    assert_eq!(rows[8]["retry"], true);
    assert_eq!(rows[8]["failed"], false);
    assert_eq!(rows[3]["sent_bytes"], rows[8]["sent_bytes"]);
    assert_eq!(rows[9]["phase"], "flush");
    Ok(())
}

#[test]
fn mapper_http_observes_keepalive_empty_receipt_and_a_truncated_response() -> Result<()> {
    let peer = TcpListener::bind("127.0.0.1:0")?;
    let (fragment, wire) = fixture("http", &peer)?;
    let [auth, query] = page(&peer, reader(&wire, &peer)?, false)?;
    let bytes = crate::mapping::otlp(&[crate::tests::row()], 4096)?;
    let size = bytes.len();
    let server = std::thread::spawn(move || -> Result<_> {
        let (mut socket, _) = peer.accept()?;
        socket.set_read_timeout(Some(Duration::from_secs(5)))?;
        let good = b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        let explicit = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n\x0a\x00";
        let short = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nxx";
        let first = http_reply(&mut socket, size, good)?;
        let second = http_reply(&mut socket, size, explicit)?;
        let third = http_reply(&mut socket, size, short)?;
        drop(socket);
        Ok([
            auth,
            query,
            first,
            second,
            third,
            http_reply(&mut peer.accept()?.0, 0, FLUSH)?,
        ])
    });
    assert_eq!(wire.send(bytes.clone())?, 0);
    assert_eq!(wire.send(bytes.clone())?, 2);
    assert!(wire.send(bytes).is_err());
    wire.settle()?;
    let rows = verify(&fragment, &wire, &server.join().expect("mock peer")?)?;
    assert_eq!(rows[0]["phase"], "active_reads");
    assert_eq!(rows[1]["phase"], "active_reads");
    let rows = &rows[2..];
    assert_eq!(rows[0]["operation"], "OTLP");
    assert_eq!(rows[0]["request_body_bytes"], size);
    assert_eq!(rows[0]["response_body_bytes"], 0);
    assert_eq!(rows[1]["response_body_bytes"], 2);
    assert_eq!(rows[2]["failed"], true);
    assert!(rows[2].get("response_body_bytes").is_none());
    assert_eq!(rows[3]["operation"], "HTTP");
    assert_eq!(rows[3]["phase"], "flush");
    Ok(())
}
