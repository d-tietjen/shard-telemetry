# Embedded Rust with ShardTelemetry 0.33.0

The [example](embedded-example.rs) writes a log, an integer gauge and a span
to a new local directory. It closes the writer, reopens the same directory
with a read-oriented memory budget and checks the values, timestamps, span
IDs, typed attribute and acknowledged metric and span offsets. With the
optional `fast-telemetry` feature it also exports and verifies a counter.
Use fast-telemetry 0.11.0 on both sides of the snapshot bridge so the
application and the exporter share the same Rust `Runtime` type.
The program runs in one process without a server or cloud account.

## Run from source

From the root of this checkout, use the pinned Rust 1.93.0 toolchain. Give
each run its own empty directory. The example refuses a nonempty one.

```sh
scratch=$(mktemp -d)
mkdir "$scratch/plain" "$scratch/metrics"
cargo +1.93.0 run --locked --example embedded -- "$scratch/plain"
cargo +1.93.0 run --locked --example embedded --features fast-telemetry -- "$scratch/metrics"
```

Both runs print `verified one log, one integer gauge and one span after reopen`.
The second also prints `verified one Fast Telemetry counter after reopen`.
The two directories contain disposable example data.

## Embed in a separate application

The [standalone Cargo manifest](embedded-Cargo.toml.example) targets the
registry package. First check that crates.io has both
[shard-telemetry 0.33.0](https://crates.io/crates/shard-telemetry) and
[shard-stream-core 0.4.5](https://crates.io/crates/shard-stream-core).
Until both are available, use the source commands above.

Cargo replaces Git dependencies with registry versions when packaging the
crate. The example disables default features and uses the matching registry
build of `shard-stream-core` for placement types. Mixing Git and registry
sources for these types can cause type errors even at the same version.

Run these commands from the directory containing this guide with Rust
1.93.0 or later.

```sh
scratch=$(mktemp -d)
mkdir -p "$scratch/app/src" "$scratch/plain" "$scratch/metrics"
cp embedded-Cargo.toml.example "$scratch/app/Cargo.toml"
cp embedded-example.rs "$scratch/app/src/main.rs"
cd "$scratch/app"
cargo +1.93.0 generate-lockfile
cargo +1.93.0 run --locked -- "$scratch/plain"
cargo +1.93.0 run --locked --features fast-telemetry -- "$scratch/metrics"
```

## Adapt the example

- Give one runtime exclusive ownership of its directory. Inspect
  `memory_plan()?` before opening it. The example budgets 256 MiB for the
  engine and 1 GiB for local storage. Allow separate headroom for the
  application, allocation overhead and files in progress.
- Check `is_read_only()` before attaching producers. Register exporters
  through `attach`, then call `mark_ready`. Record counters on request
  threads and export snapshots on a bounded worker at `exporter.interval()`.
  The example takes one snapshot synchronously to show each step.
- The append calls wait for indexed visibility in this process. The durable
  receipt refers to the local write-ahead log. A separate S3 reader can see
  only published groups. Stop producers and maintenance, release exporter
  handles, check `drain()`, then drop the runtime. Preserve the original
  directory if a drain fails.
- Local history expires after fifteen minutes in the example. Schedule
  maintenance in a long-running application. To retain an S3 archive,
  follow the [embedded runtime guide](../../../guides/embedded-runtime.md#deployment-model)
  and [writer recovery instructions](../../../guides/embedded-runtime.md#resuming-an-archived-writer).
