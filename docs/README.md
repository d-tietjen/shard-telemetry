# ShardTelemetry documentation

Use the [repository README](../README.md) to build and run ShardTelemetry.

## Guides

- [Rust quick start](skills/shard-telemetry/references/embedded.md) writes and
  reopens all three signals, with optional Fast Telemetry counter export.
- [Embedded runtime](guides/embedded-runtime.md) covers deployment, retention,
  memory limits, object storage, and the Fast Telemetry bridge.
- [Eden Logger](guides/eden-logger.md) covers typed batches, delivery outcomes
  and recovery through the embedded log store.
- [Named projection targets](guides/named-projections.md) covers typed batch publication,
  schema discovery and bounded Rust and SQL reads from a fresh object-tier reader.
- [Incremental materialized views](guides/materialized-views.md) covers new
  source blocks, named destinations, ownership, failure handling and retries.
- [Refreshable materialized views](guides/refreshable-views.md) covers scheduled
  replacement, dependencies, append history, retry timing and safe controls.
- [Materialized view compatibility](compatibility/materialized-views.md) compares
  the native view families with ClickHouse and lists recovery limits.
- [Embedded usage ledger](guides/embedded-usage.md) covers offline product usage
  under a hard file quota.
- [Host engine integration](guides/host-integration.md) covers attachment,
  bounded recovery, worker ownership, and log replay.

## Protocols and compatibility

- [Telemetry interfaces](compatibility/telemetry.md) lists supported OTLP,
  Prometheus, Tempo, Loki, and ClickHouse behavior.
- [Native STEL protocol](protocols/native.md) defines framing, operations, and
  acknowledgements.
- [Loki compatibility](compatibility/loki.md) describes the HTTP API and LogQL
  subset.
- [ClickHouse compatibility](compatibility/clickhouse.md) describes comparison
  fixtures and integration boundaries.

## Architecture

- [Compression](architecture/compression.md)
- [Query planning and indexes](architecture/query.md)
- [Tiered storage and recovery](architecture/tiered-storage.md)
- [Immutable evidence datasets](architecture/evidence-dataset.md)

## Project maintenance

- [Benchmarks](benchmarks.md)
- [Releasing](releasing.md)
- [Contributing](../CONTRIBUTING.md)
- [Security policy](../SECURITY.md)

## Coding agent skill

The [ShardTelemetry skill](skills/shard-telemetry/SKILL.md) contains public
recipes for embedded Rust and standalone ingestion and queries. From a
repository checkout, install the whole skill folder so its references travel
with it.

~~~sh
mkdir -p ~/.codex/skills
cp -R docs/skills/shard-telemetry ~/.codex/skills/
~~~

Use $shard-telemetry in Codex to select the recipe for your version.
