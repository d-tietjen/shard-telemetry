//! Generate a reproducible stream. Compare each result to an unfiltered full
//! scan, then compare that scan with every original event, outside all timers.
use super::{
    Case, Duration, ENGINE, LokiStore, Path, Result, SLOT, Server, Store, TENANT, TIMEOUT,
    checkout::Event,
};
use shard_telemetry::{
    AnalyticsColumn as Col, AnalyticsScanRequest, EmbeddedEvictionPolicy, EmbeddedMemoryProfile,
    EmbeddedTelemetryConfig, LOGS_TOPIC_ID, OtlpLogEvent, S3ObjectStorePublicationLimits,
};
use std::sync::Arc;

pub(super) const ADDITIONAL: usize = 128;
const BATCH: usize = 128;
const STRIDE: usize = 1024;

pub(super) fn open(server: &Server, directory: &str, reader: bool) -> Result<Arc<Store>> {
    if Path::new(directory).exists() {
        return Err("local directory reused".into());
    }
    let profile = if reader {
        EmbeddedMemoryProfile::Reader
    } else {
        EmbeddedMemoryProfile::Writer
    };
    let config = EmbeddedTelemetryConfig::bounded(
        directory,
        Duration::from_secs(3650 * 86400),
        EmbeddedEvictionPolicy::OffloadToS3(server.config.clone()),
    )
    .with_memory_profile(profile, ENGINE);
    let plan = config.memory_plan()?.ok_or("unbounded store")?;
    if plan.charged_bytes() > ENGINE || plan.query_work > u64::from(SLOT) {
        return Err("read allowance cannot cover the store plan".into());
    }
    // Use the same store as the embedded runtime. The router takes the store
    // directly so its read admission also covers the response lifetime.
    let max_upload_bytes = usize::try_from(plan.publication)?;
    let limits = S3ObjectStorePublicationLimits {
        max_upload_bytes,
        max_concurrent_uploads: max_upload_bytes / S3ObjectStorePublicationLimits::MIN_UPLOAD_BYTES,
    };
    let store = Store::open_with_catalog_recovery_limit(
        config.store,
        config.object_tier,
        config.local_limits,
        Some(limits),
        usize::try_from(plan.catalog)?,
    )?;
    if store.is_read_only() != reader {
        return Err("unexpected archive ownership".into());
    }
    Ok(Arc::new(store))
}

pub(super) fn log(i: usize) -> OtlpLogEvent {
    let event = Event::new(i);
    let (level, text) = if event.status >= 500 {
        (17, "ERROR")
    } else {
        (9, "INFO")
    };
    let mut line = event.render();
    if i.is_multiple_of(STRIDE) {
        line.push_str(" needle");
    }
    OtlpLogEvent {
        timestamp_unix_nanos: event.time,
        message: line.into(),
        severity_number: level,
        severity_text: text.into(),
        ..Default::default()
    }
}

pub(super) fn append(store: &Store, start: usize, events: Vec<OtlpLogEvent>) -> Result<()> {
    let count = events.len();
    let receipt = store.append_log_events(TENANT, events, true)?;
    let [ack] = receipt.partitions.as_slice() else {
        return Err("unexpected partitions".into());
    };
    if ack.topic_partition.topic_id != LOGS_TOPIC_ID
        || ack.topic_partition.partition_id.get() != 0
        || ack.first_offset != start as u64
        || ack.last_offset + 1 != (start + count) as u64
    {
        return Err("unexpected indexed offsets".into());
    }
    Ok(())
}

pub(super) fn seed(server: &Server, n: usize, case: Case) -> Result<Arc<Store>> {
    let store = open(server, "writer", false)?;
    if case == Case::View {
        store.execute_materialized_view_sql(TENANT,
            "CREATE MATERIALIZED VIEW Alerts ENGINE = MergeTree ORDER BY tuple() AS \
             SELECT message AS label, severity_number AS level FROM logs WHERE severity_number >= 13")?;
    }
    for first in (0..n).step_by(BATCH) {
        let end = (first + BATCH).min(n);
        append(&store, first, (first..end).map(log).collect())?;
        if end.is_multiple_of(STRIDE) || end == n {
            store.flush(TIMEOUT)?
        }
    }
    Ok(store)
}

pub(super) fn verify(store: &Store, n: usize) -> Result<(String, u64)> {
    let mut query = AnalyticsScanRequest::new(TENANT);
    query.columns = vec![
        Col::Timestamp,
        Col::Message,
        Col::SeverityNumber,
        Col::SeverityText,
    ];
    let mut all = Vec::with_capacity(n + 1);
    store.scan_analytics(&query, &mut |rows| {
        all.extend(
            rows.iter()
                .map(|r| {
                    (
                        r.timestamp_unix_nanos,
                        r.message.clone(),
                        r.severity_number,
                        r.severity_text.clone(),
                    )
                })
                .take(n + 1 - all.len()),
        );
        Ok(())
    })?;
    if all.len() != n {
        return Err(format!("full scan has {} of {n} rows", all.len()).into());
    }
    all.sort_unstable_by_key(|r| r.0);
    let mut digest = blake3::Hasher::new();
    for (i, (ts, body, level, severity)) in all.iter().enumerate() {
        let expected = log(i);
        if *ts != expected.timestamp_unix_nanos as i64
            || body.as_ref() != Some(&expected.message)
            || *level != Some(expected.severity_number)
            || severity.as_ref() != Some(&expected.severity_text)
        {
            return Err(format!("changed log in full scan at row {i}").into());
        }
        serde_json::to_writer(&mut digest, &(ts, body, level, severity))?;
        digest.update(b"\n");
    }
    Ok((digest.finalize().to_hex().to_string(), digest.count()))
}
