# Independent verification and physical observations

Start with the [pinned input and delivery procedure](rust/README.md).
Keep every receipt tied to one `ST_RUN_ID`. Capture the unchanged OTLP hook's
standard output as `receipt.txt` and each Rust loader's JSON as `receipt.json`
in separate directories. Retain stderr and process exit codes, including
refusals and partial writes. Preserve the actual data directory and isolated
prefix until verification and size accounting finish.

## Check the cold reader

After a successful flush or drain, stop the writer. Start a standalone reader
from the same engine revision, tenant, topology, region and S3 prefix in an
empty local directory. Follow the [adapter readback procedure](README.md#check-a-settled-corpus).
Do not run warm-up queries. Record the startup command, the empty directory
check and the independent process identity with the run. Preserve the actual
S3 request evidence during startup and readback.

~~~bash
"$ST_PYTHON" verify_readback.py "$corpus" --expected-rows "$rows" \
  --window-ns "$window_ns" --arrow-read-mib 32 > readback.json
~~~

This verifier reads Parquet separately, derives resource and scope identities,
checks typed body, attributes, clocks, severity, flags, trace and span, and
compares the row count, timestamp range and sum of domain-separated BLAKE3-512
row hashes modulo 2^512. The source pin also binds part hashes and original
row order. A match on messages alone cannot qualify an ingestion path.

## Attribute storage and transfer

Keep the redacted physical observations from the request and billing
observers as JSON lines in `observations.jsonl`. The public embedded API
exposes publication queue counters. Provider retries, multipart requests,
billed network traffic and complete native frames require observations
outside those counters. If they are unavailable, mark the corresponding
comparison incomplete. Do not substitute logical application operations
or set missing observations to zero. The reducer makes no provider calls.

Each physical S3 attempt, including a retry or failed attempt, gets a row
with the following fields. The numbers here illustrate the file schema.

~~~json
{"kind":"s3","phase":"cold_verify","component":"payload","operation":"GET","sent_bytes":0,"received_bytes":100,"useful_bytes":73,"billable_transfer_bytes":0,"billable_request":true,"retry":false,"failed":false}
~~~

Count bytes at one observation boundary. `sent_bytes` and `received_bytes`
are the actual transfer sizes from the client's perspective. A ranged GET
uses its actual response length. Its useful bytes are the consumed intervals
of the response counted once. Overfetch is the remaining response size.
Record the full request and response for native and OTLP traffic using
`kind=wire`, `operation=NATIVE` or `OTLP` and `billable_request=false`.
Include negotiation, authentication, schema setup and retries, with sizes only.
Never record authorization headers, tokens, payloads, bucket names or keys.

Use `GET`, `HEAD`, `PUT`, `POST`, `COPY`, `LIST`, `DELETE`,
`MULTIPART_START`, `MULTIPART_PART`, `MULTIPART_COMPLETE` and
`MULTIPART_ABORT` for physical S3 operations. The allowed phases are
`startup`, `schema`, `ingest`, `index`, `flush`, `recovery`, `maintenance`,
`cold_verify`, `active_reads`, `query_cold`, `query_warm` and `inventory`.
Keep verification traffic outside ingestion totals. Select stable component
names for catalogs, schema, dictionaries, payloads, indexes, journals and
other retained artifacts. Include superseded or overlapping versions that
are still billed. Use one inventory entry per retained object at settlement.

~~~json
{"kind":"object","component":"dictionary","bytes":160}
{"kind":"end","run":"run-id","source_id":"value from pin.json","complete":true,"records":2}
~~~

The trailer count excludes the trailer itself. Mark it complete only after
reconciling the physical requests with the inventory. Add the actual region,
storage class, rate date and source to the pricing evidence. Provide decimal
dollar strings in `rates.json`. The following values are deliberately
synthetic. Supply explicit per-1,000 rates for every observed operation.
Use the applicable minimum billable object size, including zero when
appropriate. Split observations by class when prices or object floors differ.

~~~json
{"minimum_object_bytes":131072,"bytes_per_unit":1000000000,"per_1000":{"GET":"0.001","HEAD":"0.001","PUT":"0.002"},"per_transfer_unit":"0.2","per_storage_unit_month":"0.3"}
~~~

~~~bash
"$ST_PYTHON" accounting.py pin.json observations.jsonl rates.json \
  --local-data "$writer_data_path" > costs.json
~~~

The output keeps physical and billable storage separate, summarizes local
file blocks by top-level component, and reports attempt, retry, failure and
power-of-two transfer histograms. The per-million denominator is the pinned
row count. Request and transfer costs are one-time costs across the supplied
observations. Storage is a monthly charge for the captured inventory.
Document retention overlap and prorate separately for other durations.
Do not combine different pricing units or count a shared transfer twice.

## Admit query results

Bind the cold-reader evidence to the delivery artifacts. In a private
`witness.json`, record `run`, `revision`, `tenant`, `region`, `shards`,
`partitions`, and the booleans `fresh_reader` and `writer_stopped` from
the independent launch evidence. Add `manifest_sha256`, `receipt_sha256`,
`readback_sha256` and `costs_sha256` from the exact files below. Preserve
the supporting commands and process evidence alongside this witness.

~~~bash
sha256sum pin.json receipt.json readback.json costs.json
"$ST_PYTHON" verify_loader.py "$corpus" pin.json receipt.json \
  readback.json costs.json witness.json > admission.json
~~~

For the original adapter pass `receipt.txt` and `--legacy`. A failed gate
or a missing cold S3 GET means the comparison remains unverified.
After admission, reopen on another fresh directory for the first timed cold
query. Keep cache state, server starts, timeouts and result semantics with
the [unchanged query definitions](README.md#compare-results).
Only run the ShardTelemetry arms.

To check completeness after query evaluation, repeat the verification
command with `--pairs pairs.jsonl`. Supply one line per query ID 1 through
92. Each `cold` and `warm` outcome is either `ok` with a positive
`elapsed_ns` and independently verified answers or `unsupported`, `timeout`,
`failed` or `different` with a reason. Keep all outcomes, including ties or
ranking differences. The check records exceptions without scoring them.

~~~json
{"id":1,"cold":{"status":"ok","answers_verified":true,"elapsed_ns":1},"warm":{"status":"different","reason":"membership differed"}}
~~~
