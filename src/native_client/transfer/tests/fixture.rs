use std::fs;
use std::path::{Path, PathBuf};

use ::eden_logger::declared::{
    Context, Kind, Limits, Outcome, Parameter, Render, Sink, Source, Template, Value,
};
use ::eden_logger::{LogAudience, LogLevel};
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

use super::*;
use crate::{EdenLogValue, EmbeddedMemoryProfile, EmbeddedTelemetryConfig, serve_native};

pub(super) const TENANT: &str = "example";
pub(super) const BATCH: u128 = 173;
const AUTH: &str = "synthetic-transfer-token";

pub(super) fn authenticated() -> NativeServerConfig {
    let lifecycle = Arc::new(crate::ServiceLifecycle::new());
    lifecycle.mark_ready();
    let config = crate::SingleTenantConfig {
        tenant: TENANT.into(),
        bearer_token: AUTH.into(),
        max_http_in_flight: 2,
        max_ingest_in_flight: 1,
        max_query_in_flight: 1,
        ingest_bytes_per_second: 0,
        ingest_burst_bytes: 0,
        max_tail_subscribers: 1,
        max_native_connections: 8,
        query_timeout: Duration::from_secs(30),
        native_auth_timeout: Duration::from_secs(5),
    };
    NativeServerConfig {
        production: Some(Arc::new(
            crate::ProductionRuntime::new(config, lifecycle).expect("production admission"),
        )),
        ..NativeServerConfig::default()
    }
}

pub(super) fn authorized(address: SocketAddr) -> ShardTelemetryClient {
    ShardTelemetryClient::new(NativeClientConfig::new(address).with_auth_token(AUTH))
        .expect("authenticated client")
}

const CLOCK: u64 = 1_715_000_000_000_000_000;

const fn slot(name: &'static str, kind: Kind, render: Render) -> Parameter {
    Parameter {
        name,
        kind,
        render,
        unit: None,
        missing: None,
    }
}

static WRITE: Template = Template {
    id: "write.v1",
    level: LogLevel::Info,
    audience: LogAudience::Internal,
    literals: &["device=", " written=", " bytes latency=", "ns"],
    parameters: &[
        slot("device", Kind::Text, Render::Display),
        slot("bytes", Kind::U64, Render::Display),
        slot("latency", Kind::F64, Render::Fixed(1)),
    ],
};

pub(super) fn pool_limits(count: usize) -> Limits {
    Limits {
        templates: 1,
        batches: 1,
        records: count,
        values: 12 * count + 16,
        bytes: 256 * count + 1024,
    }
}

pub(super) fn wide_record(bytes: &[u8]) -> Batch {
    let mut limits = pool_limits(1);
    limits.bytes += bytes.len();
    let (sink, _reader) = Sink::new(limits).expect("pool");
    let mut batch = sink.batch(Source::default()).expect("batch");
    let context = Context {
        timestamp_unix_nanos: CLOCK,
        observed_timestamp_unix_nanos: CLOCK + 1,
        attributes: &[("data", Value::Bytes(bytes))],
        ..Context::default()
    };
    assert_eq!(
        batch.push_raw(WRITE.level, WRITE.audience, context, "wide"),
        Ok(Outcome::Staged)
    );
    batch
}

pub(super) fn records(count: usize, context: &str, mixed: bool) -> Batch {
    records_from(
        count,
        Source {
            scope_name: context,
            resource: &[("service.name", Value::Text(context))],
            scope: &[("binary", Value::Bytes(&[0, 255]))],
            ..Source::default()
        },
        mixed,
    )
}

pub(super) fn records_from(count: usize, source: Source<'_>, mixed: bool) -> Batch {
    let (sink, _reader) = Sink::new(pool_limits(count)).expect("pool");
    let definition = sink.register(&WRITE).expect("register");
    let mut batch = sink.batch(source).expect("batch");
    for i in 0..count as u64 {
        let id = format!("task-{:032x}", i.wrapping_mul(0x9721_b694_7328_4cd3));
        let trace = format!("{:032X}", 1 + i % 8);
        let ctx = Context {
            timestamp_unix_nanos: CLOCK + i,
            observed_timestamp_unix_nanos: CLOCK + 5000 + i,
            trace_id: mixed.then_some(trace.as_str()),
            labels: &[("id", &id)],
            attributes: &[
                ("id", Value::Text(&id)),
                ("counter", Value::I64(i as i64)),
                ("delta", Value::I64(-(i as i64))),
            ],
            flags: 0x8000_0001,
            ..Context::default()
        };
        let outcome = if mixed && i.is_multiple_of(11) {
            batch.push_raw(WRITE.level, WRITE.audience, ctx, "ordinary\nπ")
        } else {
            batch.push(
                &definition,
                ctx,
                &[
                    Value::Text(if i.is_multiple_of(2) { "ssd-α" } else { "" }),
                    Value::U64(u64::MAX - i),
                    Value::F64Bits(i | (1 << 63)),
                ],
            )
        };
        assert_eq!(outcome, Ok(Outcome::Staged));
    }
    batch
}

pub(super) fn exact(
    reader: &DurableTelemetryStore,
    id: u128,
    input: &Batch,
    confirmed: &[NativePartitionAck],
) {
    let count = input.records().len();
    let rows = reader
        .query_eden_batch(TENANT, id, count as u32)
        .expect("read batch");
    assert_eq!(rows.len(), count);
    let mut locations = std::collections::BTreeSet::new();
    for ack in confirmed {
        for offset in ack.first_offset..=ack.last_offset {
            assert!(locations.insert((ack.topic_partition, offset)));
        }
    }
    for (i, (row, expected)) in rows.iter().zip(input.records()).enumerate() {
        let location = row.log.record_ref;
        assert!(locations.remove(&(location.topic_partition, location.offset.get())));
        assert_eq!(row.ordinal as usize, i);
        assert_eq!(row.log.timestamp_unix_nanos, expected.timestamp_unix_nanos);
        assert_eq!(
            row.log.observed_timestamp_unix_nanos,
            expected.observed_timestamp_unix_nanos
        );
        assert_eq!(row.log.message.as_ref(), expected.to_string());
        assert_eq!(row.log.flags, expected.flags);
        assert_eq!(row.trace_id(), expected.trace_id);
        assert_eq!(row.audience, expected.audience);
        assert!(row.labels().eq(expected.labels()));
        assert!(row.attributes().eq(expected.attributes()));
        assert!(row.scope().eq(input.scope()));
        assert!(row.resource().eq(input.resource()));
        assert_eq!(row.log.scope.name.as_ref(), input.scope_name());
        if expected.template().is_some() {
            assert_eq!(
                row.template.as_ref().expect("template").id.as_ref(),
                WRITE.id
            );
            assert_eq!(
                row.arguments,
                [
                    EdenLogValue::Text(if i.is_multiple_of(2) { "ssd-α" } else { "" }.into()),
                    EdenLogValue::U64(u64::MAX - i as u64),
                    EdenLogValue::F64Bits(i as u64 | (1 << 63)),
                ]
            );
        } else {
            assert!(row.template.is_none() && row.arguments.is_empty());
        }
    }
    assert!(locations.is_empty());
}

pub(super) struct Fixture(PathBuf);

impl Fixture {
    pub(super) fn new() -> Self {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_nanos();
        Self(std::env::temp_dir().join(format!("native-column-{}-{now}", std::process::id())))
    }

    pub(super) fn store(&self, reader: bool, partitions: u32) -> Arc<DurableTelemetryStore> {
        let path = self.0.join(if reader { "reader" } else { "writer" });
        let mut options =
            EmbeddedTelemetryConfig::bounded_local(path, Duration::from_secs(100 * 365 * 86400));
        options.store.object_store_directory = Some(self.0.join("objects"));
        options.store.tenant_partitions = partitions;
        options.store.append_linger = Duration::ZERO;
        let profile = if reader {
            EmbeddedMemoryProfile::Reader
        } else {
            EmbeddedMemoryProfile::Writer
        };
        let config = options.with_memory_profile(profile, 512 << 20);
        Arc::new(
            DurableTelemetryStore::open_with_object_tier_config_and_local_limits(
                config.store,
                config.object_tier,
                config.local_limits,
            )
            .expect("open local tier"),
        )
    }

    pub(super) fn storage(&self) -> u64 {
        fn total(path: &Path) -> u64 {
            fs::read_dir(path)
                .expect("objects")
                .map(|entry| {
                    let entry = entry.expect("object");
                    if entry.file_type().expect("type").is_dir() {
                        total(&entry.path())
                    } else {
                        entry.metadata().expect("size").len()
                    }
                })
                .sum()
        }
        total(&self.0.join("objects"))
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        fs::remove_dir_all(&self.0).expect("remove fixture");
    }
}

pub(super) struct Server {
    pub(super) address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Server {
    pub(super) async fn start(
        store: &Arc<DurableTelemetryStore>,
        config: NativeServerConfig,
    ) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("listen");
        let address = listener.local_addr().expect("port");
        let (stop, stopped) = oneshot::channel();
        let store = Arc::clone(store);
        let task = tokio::spawn(async move {
            serve_native(listener, store, config, async {
                let _ = stopped.await;
            })
            .await
            .expect("native server");
        });
        Self {
            address,
            stop,
            task,
        }
    }

    pub(super) async fn close(self, store: &Arc<DurableTelemetryStore>) {
        self.stop.send(()).expect("shutdown");
        self.task.await.expect("join");
        tokio::time::timeout(Duration::from_secs(5), async {
            while Arc::strong_count(store) > 1 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("native connections closed");
    }
}

#[derive(Default)]
pub(super) struct Traffic {
    pub(super) sent: usize,
    pub(super) received: usize,
    pub(super) setup: usize,
    pub(super) receiver_peak: usize,
    pub(super) slice_us: Vec<u128>,
    pub(super) appends: Vec<(u128, blake3::Hash, usize, u128)>,
    pub(super) dictionaries: Vec<blake3::Hash>,
}

pub(super) struct Relay {
    pub(super) address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Traffic>,
}

async fn read(stream: &mut TcpStream) -> Option<NativeFrame> {
    let mut bytes = [0; NATIVE_FRAME_HEADER_BYTES];
    stream.read_exact(&mut bytes).await.ok()?;
    let header = NativeFrameHeader::decode(&bytes).expect("header");
    let mut payload = vec![0; header.payload_len as usize];
    stream
        .read_exact(&mut payload)
        .await
        .expect("complete frame");
    header.verify_payload(&payload).expect("checksum");
    Some(NativeFrame { header, payload })
}

impl Relay {
    /// Forward to the real listener. A v1-only peer sees the ordinary empty
    /// Describe and supplies its actual STC1 response. Optionally disconnect
    /// after a durable acknowledgement but before the producer can receive it.
    pub(super) async fn start(destination: SocketAddr, legacy: bool, lose_first: bool) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("relay");
        let address = listener.local_addr().expect("relay port");
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            let mut traffic = Traffic::default();
            let mut lose = lose_first;
            let mut previous = Instant::now();
            let relay = async {
                loop {
                    let (mut sender, _) = listener.accept().await.expect("sender");
                    let mut receiver = TcpStream::connect(destination).await.expect("receiver");
                    receiver.set_nodelay(true).expect("TCP_NODELAY");
                    sender.set_nodelay(true).expect("TCP_NODELAY");
                    while let Some(mut frame) = read(&mut sender).await {
                        let started = Instant::now();
                        let wire = frame.payload.len() + NATIVE_FRAME_HEADER_BYTES;
                        traffic.sent += wire;
                        let append = frame.header.opcode == NativeOpcode::Append;
                        if !append {
                            assert!(matches!(
                                frame.header.opcode,
                                NativeOpcode::Describe | NativeOpcode::Authenticate
                            ));
                            traffic.setup += 1;
                            if legacy && frame.header.opcode == NativeOpcode::Describe {
                                frame = NativeFrame::request(
                                    NativeOpcode::Describe,
                                    frame.header.request_id,
                                    Vec::new(),
                                )
                                .expect("old Describe");
                            }
                        } else if legacy {
                            assert!(frame.payload.starts_with(b"STB1"));
                        } else {
                            let page =
                                compact::ColumnBatch::parse(&frame.payload).expect("columns");
                            let allowance = Allowance {
                                frame: MAX_NATIVE_FRAME_BYTES + NATIVE_FRAME_HEADER_BYTES,
                                inbound: MAX_NATIVE_FRAME_BYTES,
                                append: MAX_NATIVE_FRAME_BYTES,
                            };
                            let work = page.charge(allowance).expect("bounded request");
                            traffic.receiver_peak =
                                traffic.receiver_peak.max(work + frame.payload.len());
                            if !page.dictionary.is_empty() {
                                traffic.dictionaries.push(blake3::hash(page.dictionary));
                            }
                        }
                        receiver
                            .write_all(&frame.encode())
                            .await
                            .expect("relay request");
                        let response = read(&mut receiver).await.expect("server response");
                        traffic.received += NATIVE_FRAME_HEADER_BYTES + response.payload.len();
                        if append {
                            traffic.appends.push((
                                frame.header.request_id,
                                blake3::hash(&frame.payload),
                                wire,
                                started.elapsed().as_micros(),
                            ));
                            if lose {
                                assert_eq!(response.header.status, NativeStatus::Ok);
                                lose = false;
                                break;
                            }
                            traffic.slice_us.push(previous.elapsed().as_micros());
                            previous = Instant::now();
                        }
                        sender
                            .write_all(&response.encode())
                            .await
                            .expect("relay response");
                    }
                }
            };
            tokio::select! { _ = relay => unreachable!(), _ = stopped => () }
            traffic
        });
        Self {
            address,
            stop,
            task,
        }
    }

    pub(super) async fn finish(self) -> Traffic {
        self.stop.send(()).expect("stop relay");
        self.task.await.expect("join relay")
    }
}
