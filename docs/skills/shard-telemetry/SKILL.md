---
name: shard-telemetry
description: Embed ShardTelemetry in a Rust application or run its standalone server. Use for bounded telemetry storage, OTLP ingestion, and exact log, metric, and trace readback.
---

# ShardTelemetry

Start with the exact version the application uses. Check its Cargo dependency or
server build before selecting APIs, features, or endpoints. Use the embedded
recipe for ShardTelemetry 0.26.1. The standalone walkthrough uses the older
0.2.0 server. Match source builds to the documentation in the same checkout.

## Choose the recipe

- **Embedded Rust** — read [references/embedded.md](references/embedded.md) to
  open a bounded writer, append all three signals and verify exact values
  after reopening with the Reader profile. Enable the optional Fast Telemetry
  example to check a cumulative counter.
- **Standalone server** — read [references/standalone.md](references/standalone.md)
  to start a loopback service, send an OTLP fixture, and query each signal back.

Use a fresh local data directory for the recipes. Verify visibility through the
selected query interface by checking the returned log, metric, and span values.

## Adapt the setup

- Set retention and storage budgets for the application’s workload. Read the
  bounds and recovery contract for the chosen version before promising a
  particular durability or disk limit.
- Follow the documented feature and lifecycle instructions when the matching
  public version supports Fast Telemetry or eden_logger integration.
- For an object-backed deployment, follow the matching storage and deployment
  guides. Use a dedicated test prefix for publication and recovery checks.

[Published versions](https://crates.io/crates/shard-telemetry) ·
[API documentation](https://docs.rs/shard-telemetry) ·
[Current public documentation](https://github.com/d-tietjen/shard-telemetry/tree/main/docs)
