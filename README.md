# ShardTelemetry

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

ShardTelemetry is a Rust observability database for logs, traces, and metrics.
Use it as an embedded store or run the standalone server. It assigns each durable
shard to a single writer and uses signal-specific storage and indexes with an
immutable object tier and a bounded local cache.

## Quick start

Try the embedded database from a source checkout using Rust 1.93.0. The
example writes a log, a gauge and a span, closes the writer and verifies
all three from a reopened store. Each run needs an empty directory.

~~~sh
cargo run --locked --example embedded -- "$(mktemp -d)"
~~~

The [Rust quick start](docs/skills/shard-telemetry/references/embedded.md)
includes a separate Cargo application and optional Fast Telemetry export.
See the [runtime guide](docs/guides/embedded-runtime.md) for S3 publication,
memory budgets and retention. The [host integration guide](docs/guides/host-integration.md)
covers attaching an application-owned stream engine.

For standalone use, clone the repository and inspect the server options with its
[pinned Rust toolchain](https://github.com/d-tietjen/shard-telemetry/blob/main/rust-toolchain.toml).

~~~sh
git clone https://github.com/d-tietjen/shard-telemetry.git
cd shard-telemetry
cargo run --release --locked --bin shard-telemetry-server -- --help
~~~

See the [deployment model](docs/guides/embedded-runtime.md#deployment-model)
and [repository deployment examples](https://github.com/d-tietjen/shard-telemetry/tree/main/deploy)
for storage and listener configuration.

## Project status

ShardTelemetry is pre-release. Storage formats, protocols, and operating
defaults may change before a stable release. Check the compatibility guide and
evaluate representative workloads before relying on it for production data.
Published versions are listed on [crates.io](https://crates.io/crates/shard-telemetry).
Use documentation from the [tag](https://github.com/d-tietjen/shard-telemetry/tags)
matching your installed version.

## What it provides

- Native STEL ingestion and query over TCP with checksummed frames and durable
  acknowledgements, plus OTLP/gRPC and OTLP/HTTP ingestion.
- Embedded storage with a local write-ahead log and direct S3 publication
  to a dedicated prefix, or forwarding to a standalone ShardTelemetry service.
- Bounded local status reporting for WAL and applied-index progress.
- [Immutable evidence publication](docs/architecture/evidence-dataset.md) for
  admitted STEL batches. Host export and central snapshot queries have their
  own integration requirements.
- Documented compatibility for Loki, Prometheus/PromQL, Tempo/TraceQL, and
  ClickHouse integrations.

## Documentation

Start at the [documentation index](docs/README.md).

| Topic | Guide |
| --- | --- |
| Embedding in Rust | [Embedded runtime](docs/guides/embedded-runtime.md) |
| Ingestion and query interfaces | [Telemetry compatibility](docs/compatibility/telemetry.md) |
| Storage and query design | [Architecture guides](docs/README.md#architecture) |
| Benchmark methodology | [Benchmarks](docs/benchmarks.md) |
| Release process | [Releasing](docs/releasing.md) |

### Bounded embedded recent history

The [embedded runtime guide](docs/guides/embedded-runtime.md#bounded-embedded-recent-history)
covers retention, object offload, and the Fast Telemetry snapshot bridge.
For a dedicated writer, [select core-local owners](docs/guides/embedded-runtime.md#core-local-writers)
and inspect their shared memory budget before startup. Devices without a local
data directory can use the [experimental S3-only writer](docs/guides/embedded-runtime.md#writing-directly-to-s3-without-local-storage)
and [resume it](docs/guides/embedded-runtime.md#resuming-a-writer) from the selected catalogs.

### Hard-quota offline product usage

Use the [embedded usage ledger](docs/guides/embedded-usage.md) for fixed-schema
feature counts and active time under a hard file quota.

## Related projects

- [Eden Logger](https://github.com/eden-dev-inc/eden-logger) can send
  [declared and ordinary logs](docs/guides/eden-logger.md) directly to
  the embedded store through the optional `eden-logger` feature.
- [Fast Telemetry](https://crates.io/crates/fast-telemetry) provides Rust
  instrumentation. The optional ShardTelemetry feature bridges metric snapshots
  into the embedded runtime.
- [Shard-KV](https://github.com/d-tietjen/shard-kv) provides local key-value
  caching for applications that also need durable telemetry storage.

## Build and verify

~~~sh
cargo build --release --locked --bin shard-telemetry-server
cargo test --workspace --all-targets --all-features --locked
~~~

For the full local check, run
[`scripts/release-gate.sh`](https://github.com/d-tietjen/shard-telemetry/blob/main/scripts/release-gate.sh)
from the checkout.

## Contributing

Read the [contribution guide](CONTRIBUTING.md) and [code of conduct](CODE_OF_CONDUCT.md).
Use the [security policy](SECURITY.md) to report a vulnerability.

## License

ShardTelemetry is licensed under the [Apache License 2.0](LICENSE).
See [NOTICE](NOTICE) and [THIRD_PARTY_NOTICES](THIRD_PARTY_NOTICES) for attributions.
