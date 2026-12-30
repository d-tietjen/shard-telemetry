//! Direct calls complement whole request timing. Keep the bytes and queries
//! identical between the first and repeat calls.
use super::{Result, Server, Store, TENANT, Trial, fixture};
use serde_json::json;
use shard_telemetry::{
    ProjectionValue, S3ObjectStore, SsdCacheConfig, SsdObjectCache, TelemetryObjectStore,
};

pub(super) fn cache(trial: &mut Trial, server: &Server) -> Result<()> {
    let (key, payload, _) = server.backend.bodies()?;
    let store = S3ObjectStore::open(server.config.clone())?;
    let metadata = store.head(&key)?.ok_or("missing payload")?;
    // Random object names can otherwise select a short final pack. Keep the
    // caller range fixed, and count the full cache fill separately.
    let len = 1024;
    let expected_bytes = payload.get(..len).ok_or("short cache fixture")?;
    let range = 0..len as u64;
    let direct = trial.measure(server, "range-get", len, || {
        Ok(store.get_range(&key, range.clone())?)
    })?;
    if direct.as_slice() != expected_bytes {
        return Err("range mismatch".into());
    }
    let cfg = SsdCacheConfig {
        max_bytes: 16 << 20,
        chunk_bytes: 64 << 10,
        max_read_bytes: 8 << 20,
        memory_bytes: 8 << 20,
        parsed_memory_bytes: 0,
    };
    let mut cache = SsdObjectCache::open("cache", cfg)?;
    for stage in ["cache-fill", "cache-ram", "cache-reopen"] {
        if stage == "cache-reopen" {
            drop(cache);
            cache = SsdObjectCache::open("cache", cfg)?;
        }
        let before = cache.stats();
        let got = trial.measure(server, stage, len, || {
            Ok(cache.read_range_with_metadata(&store, &key, &metadata, range.clone())?)
        })?;
        let stats = cache.stats();
        let hits = stats.hits - before.hits;
        let ram = stats.memory_hits - before.memory_hits;
        let misses = stats.misses - before.misses;
        let bytes = stats.source_bytes - before.source_bytes;
        let expected = match stage {
            "cache-fill" => misses == 1 && bytes == len as u64,
            "cache-ram" => ram > 0 && misses == 0 && bytes == 0,
            _ => hits > 0 && ram == 0 && misses == 0 && bytes == 0,
        };
        if got.as_slice() != expected_bytes
            || !expected
            || stats.used_bytes > cfg.max_bytes
            || stats.memory_used_bytes > cfg.memory_bytes
        {
            return Err(format!("unexpected {stage} result {stats:?}").into());
        }
        trial.details.insert(
            stage,
            json!({"hits":hits,"memory_hits":ram,"misses":misses,
            "source_bytes":bytes,"ssd_bytes":stats.used_bytes,"ram_bytes":stats.memory_used_bytes}),
        );
    }
    Ok(())
}

pub(super) fn view(trial: &mut Trial, server: &Server, store: &Store, n: usize) -> Result<()> {
    let sql = format!("SELECT label, level FROM Alerts LIMIT {}", n + 1);
    let mut expected = (0..n)
        .map(fixture::log)
        .filter(|e| e.severity_number >= 13)
        .map(|e| (e.message.to_string(), e.severity_number))
        .collect::<Vec<_>>();
    expected.sort_unstable();
    let snapshot = trial.measure(server, "view-open", 1, || {
        Ok(store.open_projection(TENANT, "Alerts")?)
    })?;
    for stage in ["view-first", "view-repeat"] {
        let result = trial.measure(server, stage, expected.len(), || {
            Ok(snapshot.select_sql(&sql)?)
        })?;
        let mut rows = Vec::new();
        for row in result.rows {
            let [ProjectionValue::String(body), ProjectionValue::Int32(level)] = row.as_slice()
            else {
                return Err("materialized view returned the wrong schema".into());
            };
            rows.push((body.clone(), *level));
        }
        rows.sort_unstable();
        if rows != expected {
            return Err("materialized view disagrees with source".into());
        }
        trial.details.insert(stage, json!({"rows":rows.len()}));
    }
    Ok(())
}
