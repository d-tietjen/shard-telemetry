//! Tiny literal inputs only. No external data, store, listener or score.
use super::*;
use eden_logger::declared::{Limits, Sink, Value};
use eden_logger_export::{ExportLogsPartialSuccess, ExportLogsServiceResponse};
use input::{Pin, Reference, Row, Stream};
use prost::Message;
use shard_telemetry::{OtlpLogDecoder, TelemetryValue};

const ROW: &str = r#"[1234567891,1234,"0123456789abcdef0123456789abcdef","0102030405060708",0,9,"INFO","hello α","api","resource/1","scope/2","app","v1",[["service.name","api"],["zone","west"]],[["tag","scope"]],[["eden.audience","INTERNAL"],["key","value"]]]"#;

fn row() -> Row {
    serde_json::from_str(ROW).expect("literal input")
}

fn source(raw: &str) -> (Pin, Vec<u8>) {
    let body = format!("{{\"kind\":\"batch\",\"rows\":1,\"arrow_bytes\":128}}\n{raw}\n");
    let mut checksum = blake3::Hasher::new();
    checksum.update(b"shard-telemetry/input-order/v1\0");
    checksum.update(body.as_bytes());
    let pin = Pin {
        version: 1,
        source_id: "source".into(),
        ordered_digest: checksum.finalize().to_string(),
        batch_rows: 1,
        arrow_bytes: 16 << 20,
        reference: Reference {
            rows: 1,
            multiset_digest: "0".repeat(128),
            min_timestamp_ns: 1,
            max_timestamp_ns: 1,
        },
    };
    let end = r#"{"kind":"end","rows":1,"source_id":"source","producer":{"setup_ns":6,"decode_ns":1,"encode_ns":2,"pipe_ns":3,"cpu_ns":4,"peak_rss_bytes":5}}"#;
    (pin, format!("{body}{end}\n").into_bytes())
}

#[test]
fn pin_requires_exact_order_identity_and_a_complete_terminal_frame() -> Result<()> {
    let (pin, bytes) = source(ROW);
    let mut input = Stream::new(bytes.as_slice());
    let batch = input.next(&pin)?.expect("batch");
    assert_eq!(batch[0].observed()?, 1_234_000_000);
    assert!(input.next(&pin)?.is_none());
    assert_eq!(
        input.producer.as_ref().expect("terminal counters").setup_ns,
        6
    );
    assert_eq!(input.rows, 1);
    for altered in [
        bytes[..bytes.len() - 1].to_vec(),
        [bytes.as_slice(), b"x"].concat(),
        source(&ROW.replace("west", "east")).1,
        String::from_utf8(bytes.clone())?
            .replace("\"source\"", "\"other\"")
            .into_bytes(),
    ] {
        let mut bad = Stream::new(altered.as_slice());
        assert!(bad.next(&pin)?.is_some());
        assert!(bad.next(&pin).is_err());
    }
    Ok(())
}

#[test]
fn rejects_unsupported_types_ids_service_and_clock_overflow() {
    for text in [
        ROW.replace("\"value\"", "null"),
        ROW.replace("\"value\"", "42"),
        ROW.replace("0102030405060708", "0000000000000000"),
        ROW.replace("0102030405060708", "abc"),
        ROW.replace("\"service.name\",\"api\"", "\"service.name\",\"different\""),
        ROW.replace(",1234,", ",18446744073709551615,"),
    ] {
        let (pin, bytes) = source(&text);
        assert!(Stream::new(bytes.as_slice()).next(&pin).is_err());
    }
    let (mut pin, bytes) = source(ROW);
    pin.arrow_bytes = 127;
    assert!(Stream::new(bytes.as_slice()).next(&pin).is_err());
    let over = vec![b'x'; input::MIB + 1];
    assert!(Stream::new(over.as_slice()).next(&pin).is_err());
}

#[test]
fn exact_mapper_output_matches_every_field_of_the_typed_control() -> Result<()> {
    let rows = [row()];
    mapping::Mapping::default().inspect(&rows, true, false)?;
    let payload = mapping::otlp(&rows, 4096)?;
    let decoded = OtlpLogDecoder.decode(&payload)?;
    assert_eq!(decoded, [mapping::direct(&rows[0])?]);
    assert_eq!(
        decoded[0].body,
        Some(TelemetryValue::String("hello α".into()))
    );
    assert_eq!(
        decoded[0].trace_id.expect("trace").to_string(),
        rows[0].trace
    );
    assert_eq!(decoded[0].span_id.expect("span").to_string(), rows[0].span);
    assert!(mapping::otlp(&rows, payload.len() - 1).is_err());
    Ok(())
}

#[test]
fn interleaved_contexts_are_never_globally_regrouped() -> Result<()> {
    let mut rows = [row(), row(), row()];
    rows[1].scope_version = "v2".into();
    rows[1].body = "middle".into();
    rows[2].body = "last".into();
    assert_eq!(rows.chunk_by(Row::same_context).count(), 3);
    let decoded = OtlpLogDecoder.decode(&mapping::otlp(&rows, 8192)?)?;
    assert_eq!(
        decoded,
        rows.iter()
            .map(mapping::direct)
            .collect::<Result<Vec<_>>>()?
    );
    assert_ne!(decoded[0].scope.id(), decoded[1].scope.id());
    assert_eq!(decoded[0].scope.id(), decoded[2].scope.id());
    Ok(())
}

#[test]
fn mapping_discloses_loss_without_changing_the_source() -> Result<()> {
    let mut sample = row();
    sample.attributes = vec![("key".into(), "a".into()), ("key".into(), "b".into())];
    sample.flags = 1;
    sample.severity = "Info".into();
    sample.number = 10;
    let rows = [sample];
    let mut report = mapping::Mapping::default();
    assert!(report.inspect(&rows, true, false).is_err());
    assert_eq!(report.changed_rows, 1);
    for name in [
        "severity_number",
        "severity_text",
        "flags_cleared",
        "eden.audience_added_or_overwritten",
        "duplicate_log_keys_collapsed",
    ] {
        assert_eq!(report.transformed_fields.get(name), Some(&1));
    }
    let original = mapping::direct(&rows[0])?;
    let mapped = OtlpLogDecoder
        .decode(&mapping::otlp(&rows, 4096)?)?
        .remove(0);
    assert_eq!(original.flags, 1);
    assert_eq!(mapped.flags, 0);
    assert_ne!(original.attributes, mapped.attributes);
    assert_eq!(original.severity_number, 10);
    assert_eq!(mapped.severity_number, 9);
    Ok(())
}

#[test]
fn shared_declared_staging_keeps_both_clocks_flags_and_duplicate_values() -> Result<()> {
    let mut sample = row();
    sample.flags = 3;
    sample.attributes = vec![("key".into(), "a".into()), ("key".into(), "b".into())];
    let rows = [sample];
    mapping::Mapping::default().inspect(&rows, false, false)?;
    let (sink, _reader) = Sink::new(Limits {
        templates: 0,
        batches: 1,
        records: 1,
        values: 16,
        bytes: 4096,
    })?;
    let mut batch = mapping::with_source(&rows[0], |s| Ok(sink.batch(s)?))?;
    mapping::stage(&rows, |l, a, c, s| batch.push_raw(l, a, c, s))?;
    let record = batch.records().next().expect("one row");
    assert_eq!(record.raw(), Some("hello α"));
    assert_eq!(record.timestamp_unix_nanos, 1_234_567_891);
    assert_eq!(record.observed_timestamp_unix_nanos, 1_234_000_000);
    assert_eq!(record.trace_id, Some(rows[0].trace.as_str()));
    assert_eq!(record.span_id, Some(rows[0].span.as_str()));
    assert_eq!(record.flags, 3);
    assert_eq!(batch.scope_schema_url(), "scope/2");
    assert_eq!(batch.resource_schema_url(), "resource/1");
    assert_eq!(
        record.attributes().collect::<Vec<_>>(),
        [("key", Value::Text("a")), ("key", Value::Text("b"))]
    );
    assert!(mapping::stage(&rows, |l, a, c, s| batch.push_raw(l, a, c, s)).is_err());
    assert_eq!(batch.records().len(), 1);
    Ok(())
}

#[test]
fn partition_receipts_use_checked_inclusive_offsets() -> Result<()> {
    assert_eq!(load::receipt_rows([(52, 52), (2, 7)].into_iter())?, 7);
    assert_eq!(load::receipt_rows(std::iter::empty())?, 0);
    assert!(load::receipt_rows([(1, 0)].into_iter()).is_err());
    assert!(load::receipt_rows([(0, u64::MAX)].into_iter()).is_err());
    assert!(load::receipt_rows([(1, u64::MAX), (0, 0)].into_iter()).is_err());
    Ok(())
}

#[test]
fn partial_and_malformed_otlp_responses_never_count_as_success() {
    assert!(wire::check_receipt(&[]).is_ok());
    assert!(wire::check_receipt(&[0xff]).is_err());
    for (rejected, text) in [(1, ""), (0, "warning")] {
        let response = ExportLogsServiceResponse {
            partial_success: Some(ExportLogsPartialSuccess {
                rejected_log_records: rejected,
                error_message: text.into(),
            }),
        };
        assert!(wire::check_receipt(&response.encode_to_vec()).is_err());
    }
}

#[test]
fn synthetic_counter_math_keeps_zero_denominators_unavailable() {
    let mut stage = counters::Stage::default();
    assert!(stage.report()["p99_upper_ns"].is_null());
    for _ in 0..98 {
        stage.record(7);
    }
    stage.record(11);
    stage.record(35);
    let report = stage.report();
    assert!(stage.latency().get("process_cpu_ns").is_none());
    assert_eq!(report["p50_upper_ns"], 8);
    assert_eq!(report["p99_upper_ns"], 16);
    assert_eq!(report["maximum_ns"], 35);
    assert_eq!(counters::rate(20, 2_000_000_000, 2), Some(5.0));
    assert_eq!(counters::rate(1, 0, 1), None);
    assert_eq!(counters::rate(1, 1, 0), None);
}
