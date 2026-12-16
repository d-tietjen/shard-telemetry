//! Run the loader on A/B/A sources, then reopen the store in this process.
use std::process::{Command, Stdio};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use serde_json::{Value, json};
use shard_telemetry::{EmbeddedMemoryProfile, EmbeddedTelemetryConfig, EmbeddedTelemetryRuntime};

struct Directory(std::path::PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[test]
fn mixed_sources_keep_original_severity_and_one_receipt() -> Result<(), Box<dyn std::error::Error>>
{
    let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
    let root = std::env::temp_dir().join(format!("groups-{}-{nonce}", std::process::id()));
    std::fs::create_dir(&root)?;
    let temp = Directory(root);
    let examples = [
        ("api", "left", 10, "Info", "count=42"),
        ("db", "right", 24, "FATAL", "no arguments"),
        ("api", "left", 0, "", "count=17"),
    ];
    let mut input = String::from("{\"kind\":\"batch\",\"rows\":3,\"arrow_bytes\":512}\n");
    for (service, scope, number, label, body) in examples {
        let row = json!([
            1_234_567_891,
            1234,
            "0123456789abcdef0123456789abcdef",
            "0102030405060708",
            3,
            number,
            label,
            body,
            service,
            "resource/1",
            "scope/2",
            scope,
            "v1",
            [["service.name", service]],
            [["key", scope]],
            [["value", "a"], ["value", "b"]]
        ]);
        input.push_str(&row.to_string());
        input.push('\n');
    }
    let mut digest = blake3::Hasher::new();
    digest.update(b"shard-telemetry/input-order/v1\0");
    digest.update(input.as_bytes());
    let ordered = digest.finalize().to_string();
    let manifest = temp.0.join("pin.json");
    let source = "a".repeat(64);
    std::fs::write(
        &manifest,
        json!({
            "version":1, "source_id":source, "ordered_digest":ordered, "batch_rows":3,
            "arrow_bytes":16 << 20, "max_request_bytes":16 << 20,
            "reference":{"rows":3,"multiset_digest":"0".repeat(128),
                "min_timestamp_ns":1_234_567_891, "max_timestamp_ns":1_234_567_891}
        })
        .to_string(),
    )?;
    input.push_str(&json!({
        "kind":"end", "rows":3, "source_id":source,
        "producer":{"setup_ns":6,"decode_ns":1,"encode_ns":2,"pipe_ns":3,"cpu_ns":4,"peak_rss_bytes":5}
    }).to_string());
    input.push('\n');
    let stream = temp.0.join("rows.jsonl");
    std::fs::write(&stream, input)?;
    let mut id = blake3::Hasher::new();
    id.update(b"shard-telemetry/submission/v1\0");
    id.update(ordered.as_bytes());
    id.update(&0u64.to_le_bytes());
    let mut bytes = [0; 16];
    id.finalize_xof().fill(&mut bytes);
    for declared in [false, true] {
        let path = temp.0.join(if declared { "typed" } else { "raw" });
        std::fs::create_dir(&path)?;
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_shard-telemetry-loader"));
        cmd.env_clear()
            .env("TMPDIR", &path)
            .env("ST_ENGINE_DATA_DIR", &path)
            .env("ST_TENANT", "mixed")
            .env("ST_SHARDS", "1")
            .env("ST_TENANT_PARTITIONS", "1")
            .env("ST_MAX_RAM_BYTES", (1_u64 << 30).to_string())
            .env("ST_CPU_SET", "fixture")
            .env("ST_REVISION", "0".repeat(40))
            .env("ST_RUN_ID", "groups")
            .stdin(Stdio::from(std::fs::File::open(&stream)?))
            .args([
                "--cores",
                "1",
                "--profile",
                "writer",
                "load",
                "--arm",
                "declared",
                "--manifest",
            ])
            .arg(&manifest);
        if declared {
            cmd.arg("--declared-templates");
        }
        let output = cmd.output()?;
        let report: Value = serde_json::from_slice(&output.stdout)?;
        assert!(
            output.status.success(),
            "loader error {}, mapping {}, {}",
            report["submission_error"],
            report["mapping"],
            String::from_utf8_lossy(&output.stderr)
        );
        assert_eq!(report["eligible_for_cold_verification"], true);
        assert_eq!(report["mapping"]["changed_rows"], 0);
        assert_eq!(report["acknowledged_rows"], 3);
        assert_eq!(report["submitted_batches"], 1);
        assert_eq!(report["transfers"]["source_entries"], 2);
        assert_eq!(report["ack"]["samples"], 1);
        assert_eq!(
            report["template_input"]["declared_rows"],
            if declared { 2 } else { 0 }
        );
        let mut config =
            EmbeddedTelemetryConfig::bounded_local(path.join("data"), Duration::from_secs(86400));
        config.store.retention = None;
        let reader = EmbeddedTelemetryRuntime::open(
            config.with_memory_profile(EmbeddedMemoryProfile::Reader, 256 << 20),
        )?;
        reader.mark_ready()?;
        let records = reader.query_eden_batch("mixed", u128::from_le_bytes(bytes), 3)?;
        assert_eq!(records.len(), examples.len());
        for (i, (record, (service, scope, number, label, body))) in
            records.iter().zip(examples).enumerate()
        {
            let log = &record.log;
            assert_eq!(record.ordinal as usize, i);
            assert_eq!(log.severity_number, number);
            assert_eq!(log.severity_text.as_ref(), label);
            assert_eq!(log.flags, 3);
            assert_eq!(log.message.as_ref(), body);
            assert_eq!(log.scope.name.as_ref(), scope);
            assert_eq!(log.scope.schema_url.as_ref(), "scope/2");
            assert_eq!(log.resource.schema_url.as_ref(), "resource/1");
            assert_eq!(record.template.is_some(), declared && i != 1);
            use eden_logger::declared::Value as Field;
            assert!(
                record
                    .resource()
                    .eq([("service.name", Field::Text(service))])
            );
            assert!(record.scope().eq([("key", Field::Text(scope))]));
            assert!(
                record
                    .attributes()
                    .eq([("value", Field::Text("a")), ("value", Field::Text("b"))])
            );
        }
        reader.drain()?;
    }
    Ok(())
}
