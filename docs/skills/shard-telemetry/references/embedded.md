# Embedded Rust with ShardTelemetry 0.2.0

Use `shard-telemetry = { version = "=0.2.0", default-features = false }` with
Rust 1.93 or later. The crate is imported as `shard_telemetry`. Version 0.2.0
uses Rust 2024 and pins ShardStream core, engine, and protocol to 0.2.0.
[Registry package](https://crates.io/crates/shard-telemetry/0.2.0) ·
[Published manifest](https://docs.rs/crate/shard-telemetry/0.2.0/source/Cargo.toml)

## Bounded local store

- Give `EmbeddedTelemetryConfig::bounded_local(path, retention)` a private,
  writable data directory. It configures one shard and one logical partition
  per signal, with local immutable objects under `path/objects` and delete
  eviction. Add `.with_storage_budgets(ram_bytes, ssd_bytes)` to set both
  nonzero byte budgets. They apply to engine-controlled resident state and
  steady-state local data. Allow headroom for request and query allocations,
  filesystem metadata, and an in-flight WAL or spool group.
- `EmbeddedTelemetryRuntime::open(config)` recovers synchronously and holds
  exclusive ownership of the directory until the runtime drops. Attach any
  exporters through `runtime.attach(...)`, then call `runtime.mark_ready()`
  before starting producers. Perform normalized appends from bounded exporter
  workers. Stop the producers, call `runtime.drain()` to flush, then drop the
  runtime.
- `append_log_events(tenant, events, true)`,
  `append_metric_point(point, true)` or `append_metric_points(points, true)`,
  and `append_trace_events(events, true)` return durable partition
  acknowledgements and wait for indexed visibility. Pass a nonempty tenant
  explicitly for logs and through metric identity or the span decoder for the
  other signals. `OtlpTelemetryDecoder.decode_traces(tenant, protobuf_bytes)`
  creates the validated `OtlpSpanEvent` values.
- Read logs with `query_native(&NativeQuery)` for exact tokens and stream
  labels, gauges with `query_metrics(&MetricQuery)` using the exact series
  fingerprint, and spans with `query_traces(&TraceQuery)` using the exact trace
  ID. Set tenant, time bounds in Unix nanoseconds, and a result limit. Log
  results are `LokiEntry` values with the original line and timestamp. Metric
  and span results expose typed payloads and durable offsets.
- Queries enforce the recent window using the current clock. Schedule
  `runtime.compact_retention()` on the host, such as once a minute for a
  fifteen-minute window, to reclaim complete old or over-budget groups.
  `EmbeddedTelemetryConfig::bounded(path, retention, EmbeddedEvictionPolicy::OffloadToS3(config))`
  stores authoritative immutable objects in the specified S3 prefix. Use a
  dedicated prefix per archival owner. The local recipe below uses delete mode
  and needs no listener or object-storage credentials.

[Versioned embedded API](https://docs.rs/shard-telemetry/0.2.0/shard_telemetry/struct.EmbeddedTelemetryRuntime.html) ·
[Released retention and deployment guide](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/README.md#bounded-embedded-recent-history)

The optional `fast-telemetry` Cargo feature adds a direct metric snapshot
bridge with `FastTelemetryConfig` and `FastTelemetryExporter`. In 0.2.0 the
host drives `export_once()` at `interval()` and can set
`with_max_points_per_export`. Use the versioned API when reading the current
source guide, which also describes newer APIs such as built-in maintenance and
storage-health reporting. The direct log, metric and span APIs work with the
default empty feature set.
[0.2.0 bridge source](https://docs.rs/crate/shard-telemetry/0.2.0/source/src/fast_telemetry.rs) ·
[0.3.6 source guide](https://github.com/d-tietjen/shard-telemetry/blob/c57a6288eda0cac500bad266be02b702a2f633f1/docs/guides/embedded-runtime.md)

## Run the example

From the directory containing this reference, copy the
[example manifest](embedded-Cargo.toml.example) and the
[Rust source](embedded-example.rs) to a fresh temporary directory. The data
directory must already exist and be empty. Run this with Rust 1.93.0 installed.

```sh
scratch=$(mktemp -d)
mkdir -p "$scratch/example/src" "$scratch/data"
cp embedded-Cargo.toml.example "$scratch/example/Cargo.toml"
cp embedded-example.rs "$scratch/example/src/main.rs"
cargo +1.93.0 run --quiet --manifest-path "$scratch/example/Cargo.toml" -- "$scratch/data"
```

Successful output is `verified one log, one integer gauge and one span`. The
example asserts exact log text and time, metric identity and integer value,
span identifiers and typed attribute, and matching metric and trace offsets
from the append acknowledgements. The two scratch subdirectories contain the
demo data and build output and can be discarded after the process exits.
