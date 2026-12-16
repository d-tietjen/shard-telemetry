//! A source index belongs to the producer's original row, not the sorted partition slice.
use super::*;
use crate::{EdenLogOrigin, EdenLogSeverity};
use ::eden_logger::declared::{Source, Value};

const SOURCES: [Source<'static>; 4] = [
    Source {
        resource: &[("service.name", Value::Text("gateway"))],
        resource_schema_url: "r/1",
        scope: &[("dup", Value::I64(-2)), ("dup", Value::Text("π"))],
        scope_name: "http",
        scope_version: "1",
        scope_schema_url: "s/1",
    },
    Source {
        resource: &[("service.name", Value::Text("scheduler"))],
        scope_name: "task",
        ..SOURCES_BASE
    },
    Source {
        resource: &[("service.name", Value::Text("processor"))],
        scope_name: "batch",
        ..SOURCES_BASE
    },
    SOURCES_BASE,
];
const SOURCES_BASE: Source<'static> = Source {
    resource: &[("service.name", Value::Text("worker"))],
    resource_schema_url: "r/2",
    scope: &[("value", Value::Bytes(&[0, 255]))],
    scope_name: "jobs",
    scope_version: "2",
    scope_schema_url: "s/2",
};

fn origins(count: usize) -> Vec<EdenLogOrigin<'static>> {
    (0..count)
        .map(|i| {
            let (number, text) = [(0, ""), (9, "info"), (9, "notice"), (21, "fatal")][i % 4];
            EdenLogOrigin {
                source: (i % SOURCES.len()) as u32,
                severity: (i % 5 != 4).then_some(EdenLogSeverity { number, text }),
            }
        })
        .collect()
}

fn verify(
    reader: &DurableTelemetryStore,
    id: u128,
    batch: &Batch,
    sources: &[Source<'_>],
    origins: &[EdenLogOrigin<'_>],
    partitions: u16,
) {
    let router = TelemetryRouter::new(NonZeroU16::new(partitions).expect("partitions"));
    let rows = reader
        .query_eden_batch(TENANT, id, origins.len() as u32)
        .expect("recover");
    assert_eq!(rows.len(), origins.len());
    for (i, (row, expected)) in rows.iter().zip(batch.records()).enumerate() {
        let origin = origins[i];
        let source = sources[origin.source as usize];
        let severity = origin.severity.unwrap_or(EdenLogSeverity {
            number: 9,
            text: "INFO",
        });
        let log = &row.log;
        assert_eq!(row.ordinal as usize, i);
        assert_eq!(log.severity_number, severity.number);
        assert_eq!(log.severity_text.as_ref(), severity.text);
        assert_eq!(log.message.as_ref(), expected.to_string());
        assert_eq!(row.template.is_some(), expected.template().is_some());
        assert_eq!(log.timestamp_unix_nanos, expected.timestamp_unix_nanos);
        assert_eq!(
            log.observed_timestamp_unix_nanos,
            expected.observed_timestamp_unix_nanos
        );
        assert_eq!(log.flags, expected.flags);
        assert_eq!(row.trace_id(), expected.trace_id);
        assert!(row.labels().eq(expected.labels()));
        assert!(row.attributes().eq(expected.attributes()));
        assert!(row.resource().eq(source.resource.iter().copied()));
        assert!(row.scope().eq(source.scope.iter().copied()));
        assert_eq!(log.resource.schema_url.as_ref(), source.resource_schema_url);
        assert_eq!(log.scope.name.as_ref(), source.scope_name);
        assert_eq!(log.scope.version.as_ref(), source.scope_version);
        assert_eq!(log.scope.schema_url.as_ref(), source.scope_schema_url);
        let key = log.resource.id().get().to_le_bytes();
        assert_eq!(
            log.record_ref.topic_partition,
            router.log(TENANT, log.trace_id, &key)
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn resource_routes_and_original_ordinals_survive_split_reconnect_and_restart() {
    let fixture = Fixture::new();
    let writer = fixture.store(false, 4);
    let options = NativeLogTransferConfig::new(TENANT);
    let server_limits = || NativeServerConfig {
        max_frame_bytes: 2048,
        max_inbound_bytes_total: 8 << 20,
        ..authenticated()
    };
    let input = records_from(192, Source::default(), false);
    let origins = origins(192);
    let group = EdenLogGroup::new(&input, &SOURCES, &origins).expect("mixed group");
    let server = Server::start(&writer, server_limits()).await;
    let relay = Relay::start(server.address, false, true).await;
    let client = authorized(relay.address);
    let report = client
        .append_eden_group(BATCH, group, &options)
        .await
        .expect("lost reply");
    drop(client);
    let traffic = relay.finish().await;
    assert_eq!(report.retries, 1);
    assert_eq!(traffic.appends.len(), report.confirmed.len() + 1);
    assert_eq!(traffic.appends[0].0, traffic.appends[1].0);
    assert_eq!(traffic.appends[0].1, traffic.appends[1].1);
    assert!(
        traffic
            .appends
            .iter()
            .all(|entry| entry.2 <= 2048 + NATIVE_FRAME_HEADER_BYTES)
    );
    assert!(traffic.receiver_peak > 0 && traffic.receiver_peak <= 8 << 20);
    assert!(
        report
            .confirmed
            .windows(2)
            .any(|w| w[0].topic_partition != w[1].topic_partition)
    );
    assert!(
        report
            .confirmed
            .windows(2)
            .any(|w| w[0].topic_partition == w[1].topic_partition)
    );
    server.close(&writer).await;
    drop(writer);

    let writer = fixture.store(false, 4);
    let server = Server::start(&writer, server_limits()).await;
    let replay = authorized(server.address)
        .append_eden_group(BATCH, group, &options)
        .await
        .expect("replay");
    assert_eq!(report.confirmed, replay.confirmed);
    server.close(&writer).await;
    writer.flush(Duration::from_secs(30)).expect("flush");
    drop(writer);
    verify(
        &fixture.store(true, 4),
        BATCH,
        &input,
        &SOURCES,
        &origins,
        4,
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn rotated_source_slots_round_trip_in_columns_and_legacy_envelopes() {
    let input = records_from(512, Source::default(), true);
    let origins = origins(512);
    let mut rotated = SOURCES;
    rotated.rotate_left(1);
    let options = NativeLogTransferConfig::new(TENANT);
    for legacy in [false, true] {
        let fixture = Fixture::new();
        let writer = fixture.store(false, 1);
        let server = Server::start(&writer, authenticated()).await;
        let relay = Relay::start(server.address, legacy, false).await;
        let client = authorized(relay.address);
        for (id, table) in [(BATCH, &SOURCES), (BATCH + 1, &rotated)] {
            let group = EdenLogGroup::new(&input, table, &origins).expect("group");
            let report = client
                .append_eden_group(id, group, &options)
                .await
                .expect("write");
            assert_eq!(
                report.format,
                if legacy {
                    NativeLogTransferFormat::Envelopes
                } else {
                    NativeLogTransferFormat::Columns
                }
            );
            assert_eq!(report.typed_pages > 0, !legacy);
        }
        drop(client);
        let traffic = relay.finish().await;
        if !legacy {
            assert!(traffic.dictionaries.windows(2).any(|w| w[0] != w[1]));
        }
        server.close(&writer).await;
        writer.flush(Duration::from_secs(30)).expect("flush");
        drop(writer);
        let reader = fixture.store(true, 1);
        verify(&reader, BATCH, &input, &SOURCES, &origins, 1);
        verify(&reader, BATCH + 1, &input, &rotated, &origins, 1);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_dictionary_and_severity_stop_before_the_affected_send() {
    let fixture = Fixture::new();
    let writer = fixture.store(false, 1);
    let server = Server::start(&writer, authenticated()).await;
    let mut options = NativeLogTransferConfig::new(TENANT);
    options.max_sender_bytes = 1 << 20;
    let input = records_from(2, Source::default(), false);
    let mut origins = origins(2);
    let large = "x".repeat(options.max_sender_bytes);
    let mut table = SOURCES;
    table[3].scope_name = &large;
    let group = EdenLogGroup::new(&input, &table, &origins).expect("input");
    let relay = Relay::start(server.address, false, false).await;
    let result = authorized(relay.address)
        .append_eden_group(BATCH, group, &options)
        .await;
    assert!(matches!(result, Err(NativeLogTransferError::Setup(_))));
    assert!(relay.finish().await.appends.is_empty());

    origins[1].severity = Some(EdenLogSeverity {
        number: 9,
        text: &large,
    });
    let group = EdenLogGroup::new(&input, &SOURCES, &origins).expect("input");
    let relay = Relay::start(server.address, false, false).await;
    let result = authorized(relay.address)
        .append_eden_group(BATCH, group, &options)
        .await;
    let Err(NativeLogTransferError::RowTooLarge {
        ordinal: 1,
        confirmed,
    }) = result
    else {
        panic!("expected an unsent second row");
    };
    assert_eq!(confirmed.len(), 1);
    assert_eq!(confirmed[0].first_offset, confirmed[0].last_offset);
    assert_eq!(relay.finish().await.appends.len(), 1);
    server.close(&writer).await;
    verify(&writer, BATCH, &input, &SOURCES, &origins[..1], 1);
}
