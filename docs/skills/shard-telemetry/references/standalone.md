# Standalone ShardTelemetry 0.2.0

This example uses the public 0.2.0 server, a disposable local data directory, and loopback listeners. It requires Bash, curl, jq, Python 3, and a Cargo build of the published binary. The tag pins Rust 1.93.0. [Published crate](https://crates.io/crates/shard-telemetry/0.2.0) · [Tagged source](https://github.com/d-tietjen/shard-telemetry/tree/v0.2.0)

From this reference directory, install the server under a temporary Cargo install root and run the [smoke script](smoke-standalone.sh).

```bash
install_root=$(mktemp -d)
cargo +1.93.0 install shard-telemetry --version '=0.2.0' --locked \
  --bin shard-telemetry-server --root "$install_root"
bash smoke-standalone.sh "$install_root/bin/shard-telemetry-server"
```

Reuse an already installed 0.2.0 server by passing its executable path directly. The script uses ports 23100–23103 by default. Set `SHARD_TELEMETRY_SMOKE_PORT_BASE` to an unused four-port block when needed. The script prints the reported version and exact matching records, then stops its server and removes its temporary data. Remove the temporary Cargo install root after the last run.

## Start and probe the server

The example passes `--insecure-development-mode` only with all four listeners on `127.0.0.1`. `--data-directory` points to the temporary store. Use `--shards 1 --tenant-partitions 16` for the small 0.2.0 fixture. The receiver retains a default of 16 physical stripes in its signal routing, so a lower tenant partition count fails validation. The CLI's default TCP addresses use ports 3100 for HTTP queries, 3101 for native ingest and query, 4317 for OTLP/gRPC, and 4318 for OTLP/HTTP. [Server CLI](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/src/bin/shard-telemetry-server.rs) · [Signal validation](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/src/telemetry.rs#L472-L563)

Check `GET /ready` on the query listener, then read `.version` from `GET /loki/api/v1/status/buildinfo`. This endpoint reports the running server version for the recipe. [Readiness and build information](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/src/loki_api.rs)

## Ingest and query

Send `Content-Type: application/json` exports to the dedicated OTLP/HTTP listener. Send queries to the separate query listener. Each fixture run creates a unique marker, metric name, trace ID, and span ID. [OTLP and query compatibility](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/TELEMETRY_COMPATIBILITY.md)

| Signal | OTLP/HTTP request | Query HTTP request | Assertion |
| --- | --- | --- | --- |
| Logs | `POST /v1/logs` with `resourceLogs` | `GET /loki/api/v1/query_range` with `query={} \|= "<marker>"`, `start` and `end` in Unix nanoseconds | One line with the exact generated body and timestamp |
| Metrics | `POST /v1/metrics` with `resourceMetrics` and a gauge | `GET /api/v1/query` with `query=<metric-name>` and `time` in Unix seconds | One series with the generated name and value `42` |
| Traces | `POST /v1/traces` with `resourceSpans` | `GET /api/v2/traces/<trace-id>` with `Accept: application/json` | One span with the exact trace ID, span ID, and name in `.batches[].scopeSpans[].spans[]` |

The direct OTLP log check uses a tight time window and a line filter. Use Loki JSON push at `POST /loki/api/v1/push` when you need explicit stream labels on ingestion. The Loki query listener's `/otlp/v1/logs` alias takes binary protobuf. [OTLP router](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/src/otlp_server.rs#L331-L451) · [Loki routes](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/LOKI_COMPATIBILITY.md) · [Tempo response](https://github.com/d-tietjen/shard-telemetry/blob/v0.2.0/src/tempo_api.rs#L213-L264)
