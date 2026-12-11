---
name: shard-telemetry
description: Embed ShardTelemetry in a Rust application or run its standalone server. Use for bounded telemetry storage, OTLP ingestion, and exact log, metric, and trace readback.
---

# ShardTelemetry

Start with the exact version the application uses. Check its Cargo dependency or
server build before selecting APIs, features, or endpoints. Use the published
0.2.0 recipes below for registry installs. Use documentation from the matching
source revision when working with a source build.

## Choose the recipe

- **Embedded Rust** — read [references/embedded.md](references/embedded.md) to
  open a bounded local store, append the three telemetry signals, and verify
  their values.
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

[Published 0.2.0 API](https://docs.rs/shard-telemetry/0.2.0/shard_telemetry/) ·
[Published 0.2.0 source](https://github.com/d-tietjen/shard-telemetry/tree/v0.2.0) ·
[Current public documentation](https://github.com/d-tietjen/shard-telemetry/tree/main/docs)
