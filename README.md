# ShardTelemetry

[![License](https://img.shields.io/badge/license-Apache--2.0-blue.svg)](LICENSE)

ShardTelemetry is a Rust observability database for logs, traces, and metrics.
Use it as an embedded store or run the standalone server. It assigns each durable
shard to a single writer and uses signal-specific storage and indexes with an
immutable object tier and a bounded local cache.

## Quick start

For embedded use, follow the [Rust runtime guide](docs/guides/embedded-runtime.md)
to configure a bounded local store, attach a Fast Telemetry exporter, and
schedule retention. The [host integration guide](docs/guides/host-integration.md)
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
Documentation for the published 0.2.0 release is preserved at its
[source tag](https://github.com/d-tietjen/shard-telemetry/tree/v0.2.0).

## What it provides

- Native STEL ingestion and query over TCP with checksummed frames and durable
  acknowledgements, plus OTLP/gRPC and OTLP/HTTP ingestion.
- Durable embedded storage and store-and-forward shipping to a standalone
  ShardTelemetry service.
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

### Hard-quota offline product usage

Use the [embedded usage ledger](docs/guides/embedded-usage.md) for fixed-schema
feature counts and active time under a hard file quota.

## Related projects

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
