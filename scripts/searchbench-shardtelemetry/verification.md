# Independent verification and physical observations

Start with the [pinned input and delivery procedure](rust/README.md).
Keep every receipt tied to one `ST_RUN_ID`. Capture the original OTLP hook's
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

Keep the host memory cap unchanged. Start each reader with the same
`ST_MAX_RAM_BYTES="$engine_bytes"` override used by the
[standalone writer](rust/README.md#reserve-loader-memory). The collector
checks this limit against the admission before sending any query.

~~~bash
"$ST_PYTHON" verify_readback.py "$corpus" --manifest pin.json --expected-rows "$rows" \
  --window-ns "$window_ns" --arrow-read-mib 32 > readback.json
~~~

Use the original loader pin on every arm. The verifier requests at most
the smaller of 4,096 rows and the pinned batch size from Parquet. Before
converting source or result columns into Python objects, each worker
splits wide batches to fit the pinned Arrow byte allowance. The source
also limits each conversion to 262,144 map entries. A single row that
exceeds an allowance fails verification.

The report records these row and byte bounds as `conversion_limits`.
The admission check requires those bounds to fit the pin and compares
only reports with matching limits. Repeat older cold checks if they lack
this evidence. The `--arrow-read-mib` option independently bounds a
single IPC read. Budget for native decoding buffers, Python object
expansion and all workers under the external memory cap.

This verifier reads Parquet separately, derives resource and scope identities,
checks typed body, attributes, clocks, severity, flags, trace and span, and
compares the row count, timestamp range and sum of domain-separated BLAKE3-512
row hashes modulo 2^512. The source pin also binds part hashes and original
row order. A match on messages alone cannot qualify an ingestion path.

### Check declared templates

For a declared or native loader run using `--declared-templates`, pass the
same flag to `verify_readback.py` and set `"declared_templates": true` in
`witness.json`. Keep the original Parquet pin. The ordinary
reader continues to expect literal bodies for the raw controls.

~~~bash
"$ST_PYTHON" verify_readback.py "$corpus" --manifest pin.json --expected-rows "$rows" \
  --declared-templates --window-ns "$window_ns" --arrow-read-mib 32 > readback.json
~~~

The reader also requests `event_name` and `dropped_attributes_count`. Each
registered ID fixes the logger filtering level, literals, argument positions,
names, types and rendering. The reader checks the level against the original
number. Zero maps to Info for filtering and 21–24 map to Error. The row
digest still includes the exact number and original label. The reader
restores unsigned integer bits and compares the rendered message byte
for byte. An empty ID requires an ordinary string
body. Both forms require zero dropped attributes. The reader removes only
the argument prefix, preserving source keys even if repeated or named like
an argument. A second multiset digest checks source log attribute order
independently of the canonical digest. This projection cannot verify the
logger's internal audience field.

Keep `template_input` from both reports. The gate checks all 25 ID counts,
argument totals, original UTF-8 body bytes and the declared and raw row
counts. It also requires producer pool and registry handle sizes from the
writer. A run with zero declared rows records its fallback coverage and
cannot qualify as a template comparison. Report differences in coverage
alongside the results. Use separate runs for raw and templated inputs.
Older receipts without registry observations qualify only as raw controls.
These counts measure input coverage. Use the settled object inventory to
measure physical storage and compression.

## Record S3 client attempts

The benchmark loader and the server build in the [comparison guide](rust/README.md)
enable `s3-client-observations`. Ordinary engine builds omit the feature.
It adds one optional direct binding to the already locked `http-body` crate.
Set `ST_S3_CLIENT_OBSERVATIONS` only for an observed launch. Use an absent
file outside the data directory and allow the process to close its store.
Record a fresh path, process role and digest with that launch. Keep writer,
reader and restart captures separate. Check each file against the SHA-256
saved at collection time.

On an observed launch, the loader and server release the runtime, then
wait up to five seconds for the last S3 owner to flush the terminal count.
This wait is outside the loader's delivery timing. A timeout, empty capture
or write failure fails the process and prevents a completed load report.
Keep the capture outside retained data and account for its overhead separately.

~~~bash
python3 -B s3_client.py writer.jsonl --sha256 "$WRITER_CAPTURE_SHA256"
~~~

For a separate startup regression, configure the S3 contract test with
`SHARD_TELEMETRY_S3_TEST_BUCKET`, `SHARD_TELEMETRY_S3_TEST_REGION` and
a disposable `SHARD_TELEMETRY_S3_TEST_PREFIX`. Set
`SHARD_TELEMETRY_S3_TEST_ENDPOINT` for a local S3-compatible endpoint.
Run only this test with a new observation path on a filesystem supporting
hard links. It writes 256 synthetic logs over 8 shards and 16 partitions,
drains the writer and checks all rows on three independent readers.

~~~bash
ST_S3_CLIENT_OBSERVATIONS="$PWD/open" cargo test --manifest-path ../../Cargo.toml \
  --locked --all-features --test s3_object_store -- --ignored --nocapture \
  embedded::fresh_reader_skips_empty_catalog_namespaces
for trace in open.source.jsonl open.a.jsonl open.b.jsonl open.c.jsonl; do
  python3 -B s3_client.py "$trace" --sha256 "$(sha256sum "$trace" | cut -d' ' -f1)"
done
~~~

The source capture contains writer startup and publication. Each reader
capture starts with catalog controls and roots. The first catalog page
GET starts verification. Report these phases separately. The printed
open time ends when the reader is ready, before the query.

Each `s3_client` row represents one call from `object_store` to its
reqwest HTTP service. The client keeps the normal transport settings and
uses its regular credential provider on an unobserved connector. Express
sessions are unsupported while recording. Only explicit object operations
are scoped. Each multipart start, part, completion, abort and conditional
fallback is a distinct operation. A resumed GET counts as a retry.
Fresh readers can also issue `LIST` for catalog discovery. Each page and
verification pass counts separately, including retries and reply bytes.
Charge these calls to reader recovery at the supplied LIST rate. They do
not count as payload GETs. A fresh reader still needs a successful GET.
`status` is the HTTP response code or null before a response. The outcome
is `retried`, `ok`, `error` or `cancelled` at the scoped call boundary.
An HTTP 200 can still lead to a retry. Metadata-only GETs may leave the
body unread.

* `submitted_body_bytes` is the body size handed to the client.
  `DELETE` identifies the storage operation. A single-object HTTP DELETE
  can have an empty body. The S3 client can also send a DeleteObjects
  POST with an XML body for a single key. Both forms count their actual
  submitted and polled bytes.
* `polled_body_bytes` counts only data frames polled from that reply.
  `body` distinguishes `none`, `complete`, `incomplete` and `error`.
* `index` orders emitted attempts across concurrent operations. The
  reducer checks sequence, retry balances by operation and the terminal
  record count. It streams records of at most 512 bytes and groups sizes
  by the same power-of-two upper bounds as physical accounting.
* `component` is a fixed label inferred from the final object name.
  Catalog listings use `catalog_control` and leave `selected_bytes` null.
  Unrecognized shapes receive `unknown`. Reconcile labels against
  the complete [version inventory](#measure-retained-files-and-object-versions).
  `service_ack` records whether a request ID header was present. Its
  value stays out of the file. `response_length` is the declared body
  length, zero for HEAD and 204 responses, or null when unknown.
* For a planned range miss, `selected_bytes` is the union of the requested
  intervals inside this fetch. A dense scan retains the original frame
  bounds across split requests. For a 100-byte response covering ranges
  `0..40`, `30..50` and `80..100`, the reader selected 70 bytes and fetched
  30 extra. A cache hit adds no request. A later cache hit can use bytes
  counted as gaps on the initial miss. An ordinary GET with no interval
  selection consumes the entire successfully read object or range.

The optional `selection` summary counts bytes only for complete, successful
GETs with a matching body length and no retry. Keep unresolved attempts
and bytes separate, including interrupted reads and resumes. All records
within a capture must use one format. Earlier captures produce no selection
summary. The summary measures bytes selected at the time of a cache miss.
It cannot tell how many rows survive decoding or filtering.

Keep the build features fixed. With recording disabled, observation-enabled
builds check whether a recorder is present and skip native byte accounting
and S3 request scopes. The default product build omits both features.

Capture time, memory and disk are part of the experiment. A failed recorder
omits the trailer and leaves the storage result unchanged. This boundary
cannot establish lower-level retries, partial writes, unread response bytes,
network overhead, later cache reuse, execution phase or charges. The report
always sets `physical_comparison_complete` to false. Keep the independent
physical observations and pricing described below.

## Measure the original OTLP sender

For the original Python sender on a dedicated S3 run, use a new private
directory. Set the [adapter variables](README.md) and a unique `ST_RUN_ID`.
Install the same `blake3` package used to pin the corpus.
The following option records only this sender's own requests to the loopback
server. Leave it unset for the ordinary load.

~~~bash
set -euo pipefail
umask 077
ST_LOAD_WORKERS=1 ST_OTLP_OBSERVATIONS="$PWD/http.jsonl" \
  "$ST_ADAPTER_DIR/load" > receipt.txt
~~~

The sender hashes the input parts before the load timer starts. Include
that pass when reporting setup time and cache conditions. HTTP counts add
work inside the existing timers. Compare runs with the same settings.
The exclusive file contains one ordinary `wire` row per POST, in order.
It records actual serialized bytes written and HTTP bytes read into the
reply buffer, including headers and chunk framing. It preserves these counts
even if a later read times out or the connection resets. A successful
exchange includes both body lengths. Accepted OTLP request bodies count
as useful sender bytes. Loopback transfers
incur no S3 requests or billable transfer. A short exchange retains partial
counts and prevents completion. Keep incomplete files for diagnosis.
Only a successful load and flush can produce the final `wire_end` record.
It binds the ordered rows, source, run, destination and exact stdout receipt.

Prepare independent [S3 observations and rates](#attribute-storage-and-transfer),
[version pages](#measure-retained-files-and-object-versions) and the stopped
writer's data directory. In `physical.jsonl` supply just the redacted `s3`
attempts and their `end` record. Preserve each failure, retry, billing
decision and actual inventory LIST. Include `useful_ranges` on each GET as
ordered, disjoint half-open byte offsets into that response. For example,
`[[0,13],[40,100]]` accounts for 73 useful bytes in a 100-byte reply.
An empty list means no bytes were used. Add `versions_sha256` and
`rates_sha256` to the trailer for the two exact files. Its `records`
counts only the preceding S3 attempts. Mark it complete only after
independently reconciling the observed requests, billing and inventory.

~~~bash
"$ST_PYTHON" -B "$ST_ADAPTER_DIR/join_otlp.py" pin.json receipt.txt http.jsonl \
  physical.jsonl rates.json --s3-versions versions.jsonl \
  --local-data "$writer_data_path" --output observations.jsonl
"$ST_PYTHON" -B "$ST_ADAPTER_DIR/accounting.py" pin.json observations.jsonl rates.json \
  --s3-versions versions.jsonl --local-data "$writer_data_path" > costs.json
~~~

The offline join creates a new file only after checking identities, counts,
useful intervals, prices, current payload, upload, cold GET and both wire
series. Keep all original inputs. Agreement cannot prove provider coverage.
Missing observations leave the comparison incomplete. Continue with
[independent readback and admission](#admit-query-results) using `--legacy`.
Reserve `--wire-fragment` for the Rust senders.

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
Use `component=payload` for data objects, their GETs, PUTs and multipart
operations, and each actual `wire/ingest` data exchange. The latter includes
the complete request and response even for an empty OTLP response body.
Record control messages separately. Preserve send order for the single
ingestion sender. Separate probes, setup and flush traffic still contribute
to their own phases. They cannot satisfy an ingestion payload receipt.

Every remote sender, including the original OTLP hook, must show one
successful empty POST as `wire/flush/control/HTTP`. Native senders also
require one `wire/startup/authentication/NATIVE`, one
`wire/startup/describe/NATIVE` and one `wire/ingest/negotiation/NATIVE`
per submission. Each native retry adds one `wire/ingest/authentication/NATIVE`
and one more negotiation. Supply these controls even without a sender
fragment. Each control must have positive sent and received bytes, zero
failures and zero retries.

Measure each successful OTLP data exchange at the HTTP boundary, including
headers in both directions. Record the two protobuf lengths separately as
`request_body_bytes` and `response_body_bytes`, including an explicit zero
for an empty response. The following example uses synthetic lengths.

~~~json
{"kind":"wire","phase":"ingest","component":"payload","operation":"OTLP","sent_bytes":238,"received_bytes":76,"request_body_bytes":54,"response_body_bytes":0,"useful_bytes":54,"billable_transfer_bytes":0,"billable_request":false,"retry":false,"failed":false}
~~~

Both OTLP senders require one successful payload exchange per accepted
batch. Preserve any additional attempts as diagnostics. These runs cannot
establish an exact comparison. The Rust mapper also reports both body
totals and, on current receipts, the request body peak. All must agree
with the independent measurements. The original hook's stdout reports only
the accepted count and configured limits for this check. Its optional
[HTTP counts](#measure-the-original-otlp-sender) go to a separate file.

Measure native payloads at the [STNP frame boundary](../../docs/protocols/native.md#negotiated-log-columns).
One submitted batch can split into several slices. Each successful slice
returns one partition receipt. A lost exchange records `failed=true` and
the bytes actually transferred, including any partial write. The sender
can reconnect and retry that slice once. Record the new authentication
and negotiation separately, then mark the retransmission `retry=true`.
The gate requires the exact confirmed range count in successful exchanges
and one failed attempt per reported retry. The total includes both attempts.
Keep failed runs and partial receipts for diagnosis. Their completed
slice counters alone cannot establish the cost of an interrupted submission.

Use `GET`, `HEAD`, `PUT`, `POST`, `COPY`, `LIST`, `DELETE`,
`MULTIPART_START`, `MULTIPART_PART`, `MULTIPART_COMPLETE` and
`MULTIPART_ABORT` for physical S3 operations. The allowed phases are
`startup`, `schema`, `ingest`, `index`, `flush`, `recovery`, `maintenance`,
`cold_verify`, `active_reads`, `query_cold`, `query_warm` and `inventory`.
Use `startup` for writer startup and `recovery` for reader startup.
Keep verification traffic outside ingestion totals. Select stable component
names for catalogs, schema, dictionaries, payloads, indexes, journals and
other retained artifacts. Include superseded or overlapping versions that
are still billed. Use one inventory entry per retained version at settlement,
or supply the [offline version pages](#measure-retained-files-and-object-versions).

~~~json
{"kind":"object","component":"dictionary","bytes":160}
{"kind":"end","run":"run-id","arm":"declared","source_id":"value from pin.json","scope_sha256":"destination digest","receipt_sha256":"receipt digest","complete":true,"records":2}
~~~

Use the same destination digest in the witness and the observation trailer.
Compute `scope_sha256` privately over the exact UTF-8 bucket name, a zero
byte and the exact UTF-8 prefix. Check it against the independent reader
launch before signing off. Use lowercase hexadecimal for all digests.
The trailer count excludes the trailer itself. Mark it complete only after
reconciling the physical requests with the inventory. Add the actual region,
storage class, rate date and source to the pricing evidence. Provide decimal
dollar strings in `rates.json`. The following values are deliberately
synthetic. Supply explicit per-1,000 rates for every observed operation.
Use the applicable minimum billable object size, including zero when
appropriate. Split observations by class when prices or object floors differ.

~~~json
{"minimum_object_bytes":131072,"bytes_per_unit":1000000000,"per_1000":{"GET":"0.001","HEAD":"0.001","LIST":"0.005","PUT":"0.002"},"per_transfer_unit":"0.2","per_storage_unit_month":"0.3"}
~~~

~~~bash
"$ST_PYTHON" accounting.py pin.json observations.jsonl rates.json \
  --local-data "$writer_data_path" > costs.json
~~~

The output keeps physical and billable storage separate, summarizes local
file blocks by component, and reports attempt, retry, failure and
power-of-two transfer histograms. The per-million denominator is the pinned
row count. Each `by_phase` entry includes physical counts and one-time
request and transfer costs per million rows. `ingestion` sums writer
`startup`, `schema`, `ingest`, `index` and `flush`. It is null if the log
contains none of those phases. `all_phases` also includes recovery, probes,
maintenance, verification, queries and inventory. The top-level
`usd_per_million_rows` repeats the all-phase charges for existing consumers
and adds the monthly charge for the captured inventory.
Document retention overlap and prorate separately for other durations.
Do not combine different pricing units or count a shared transfer twice.
The cost report counts physical attempts even on a failed load. Only
admission reconciles them with a successful receipt. For remote senders,
`delivery.payload_wire` in the admission contains the reconciled payload
counts and sizes. Rebuild older admissions from the original observations
before comparison. Missing observations leave the comparison incomplete.

### Measure retained files and object versions

Stop the settled writer and preserve its dedicated data directory and prefix.
The existing `data-size` hook reports current S3 bytes only. For the retained
inventory, supply a private JSONL file with one complete, compact
`ListObjectVersions` response per line. Keep the listing stable across
pages. Use the exact bucket and run prefix with one trailing slash. Keep
raw inputs private. The reducer reads files offline and exports fixed
component labels, counters and digests.

~~~bash
"$ST_PYTHON" accounting.py pin.json observations.jsonl rates.json \
  --local-data "$ST_ENGINE_DATA_DIR/data" --s3-versions versions.jsonl > costs.json
~~~

Keep all request observations, including actual inventory requests. Remove
inline `kind=object` rows when using `--s3-versions`. The trailer counts
only rows in `observations.jsonl` before the trailer. The page file supplies
no request counts. The optional `--wire-fragment` can accompany either
inventory format.

* Each page must include `Name`, `Prefix`, `IsTruncated` and one or both
  of `Versions` and `DeleteMarkers`. Preserve key order and the exact
  `Key`, `VersionId` and `IsLatest` fields, including the literal string
  `"null"` for an unversioned object. Keep `Size` and `StorageClass` on
  versions. The scope hash must match the trailer. Use decoded keys
  and no delimiter, grouped prefixes or current-only listing.
* Start with empty or absent markers. Each truncated page's
  `NextKeyMarker` and opaque `NextVersionIdMarker` must advance and
  match the following page's `KeyMarker` and `VersionIdMarker` exactly.
  The key must identify the page tail, optionally with MinIO's bounded
  listing-cache suffix. Preserve the suffix across pages. Finish with
  one terminal page and a newline. The reducer rejects duplicates, missing
  or repeated current versions, ordering gaps in this chain, and trailing
  data. Keep each page within 4 MiB and 1,000 entries. The reducer tracks
  at most 65,536 version identities for the active key. Exceeding a limit
  fails the inventory. An internally consistent listing still requires
  independent evidence that the source supplied every page.
* Use a single explicit `storage_class` in `rates.json` that matches every
  version, with the applicable per-object floor and monthly rate. The
  reducer applies the floor to each version separately. Mixed or missing
  classes and delete markers leave `billed_bytes` and the monthly storage
  estimate null and prevent admission. Marker counts remain visible.
  Version bytes exclude markers and incomplete multipart uploads. Account
  for any other retained charges independently before declaring completeness.

`inventory_coverage` binds the exact file SHA-256 and reports page, key,
version and marker counts, observed bytes and pricing and classification
coverage. `inventory` separates current and noncurrent objects and bytes
by [catalog role](../../docs/architecture/tiered-storage.md#namespace-and-artifacts).
Shared payload packs count once as payload. A definition or dictionary
inside a pack has no separately observed physical size. Unrecognized
objects count under `unknown`. Admission requires positive current payload
bytes even when historical versions remain.

`settled_local` groups regular files in the writer's data directory by
stream, spool, journal, caches, receipts, known metadata and local object
role. The root format marker and directory lock count as
`store_metadata`. `local_coverage` reports file counts, apparent bytes and allocated
bytes from 512-byte block counts. Unrecognized files remain under
`unknown`. The walk excludes directory metadata and rejects linked files,
special entries, filesystem crossings and depths beyond 64 directories.
It cannot measure shared physical extents on a deduplicating filesystem.

### Join a sender fragment

The optional [Rust capture](rust/README.md#run-one-isolated-arm) writes
one redacted JSON line per attempted exchange to a new file, with mode
`0600` on Unix. The file contains a one-based `sender_index`, `kind=wire`,
operation, phase, component, actual sent and received bytes, failure and
retry flags. Successful HTTP messages also include the two body lengths.
The file contains no billing fields or completion trailer.

For `native+hyper-http1`, the native client's first authentication and
describe belong to `startup`. Each submission negotiates once. A retry
adds a replacement authentication and negotiation during `ingest`.
Native frame success still depends on subsequent receipt validation.
For `hyper-http1`, the Rust mapper sends OTLP over HTTP/1 with keep-alive.
Both observed arms use `wire/flush/control/HTTP` for the final empty POST.
Counts include application framing and HTTP headers, exclude TCP overhead,
and keep any bytes transferred before an error. The independent native
probe shares the file and index sequence on both arms. Recovery and the
original Python sender need separate evidence.

Keep the fragment byte for byte. In `observations.jsonl`, include one
`sender` row per attempt in the same order, in place of each corresponding
wire row. Supply the measured useful and billable subsets independently.
The following row illustrates the format with synthetic sizes.

~~~json
{"kind":"sender","sender_index":1,"useful_bytes":54,"billable_transfer_bytes":0,"billable_request":false}
~~~

Count each sender row once in the observation trailer. Keep all provider
requests, prices and inventory evidence. Omit the completion trailer until
the evidence is complete. The reducer joins one pair at a time and rejects
missing, extra or reordered indexes and duplicate sender or probe traffic.

~~~bash
"$ST_PYTHON" accounting.py pin.json observations.jsonl rates.json \
  --wire-fragment sender.jsonl --local-data "$writer_data_path" > costs.json
~~~

Admission binds the exact SHA-256 and attempt count to `wire_capture` in
the receipt, checks all controls and records `policy.sender_client`. A
change in observed client precludes a protocol-only comparison. A fragment
alone cannot establish billing, stored bytes or successful cold reads.

## Concurrent reads

With `--read-interval-ms`, the loader measures the wall time of each
one-page query against the sender's monotonic call boundaries. These are
`append_log_events`, the embedded or native `append_eden_group` call
through its final receipt, and the mapped OTLP send. Input, conversion, the
gaps between batches and final flush are outside those boundaries.
This measures concurrent calls as seen by the loader. It cannot establish
simultaneous execution inside the engine.

The sequential sender retains only its active and last completed call.
The reader timestamps its return before sampling that state. A delayed
reader can miss an older call. Each successful page counts at most once
in `reads_overlapping_ingest`, even if it spans several submissions.
`nonempty_overlapping_ingest` counts the subset returning data.
`nonempty_overlap_ns` retains the largest observed positive intersection
of one such page with one retained call. Admission requires that evidence,
checks it against both measured duration maxima and rejects any read
failure. Repeat older probe runs that lack these counters.

`reads_spanning_an_ack` counts successful reads across which the confirmed
row count grew. `reads_after_last_ack` counts successful reads that started
after the last ACK. `nonempty_during_load` counts nonempty reads started
before the last ACK and completed after at least one ACK. This includes
gaps. None of these three diagnostics establishes concurrent pressure.

Both remote Rust arms use a separate native client. Record one
`wire/active_reads/authentication/NATIVE` per client and one
`wire/active_reads/payload/NATIVE` per successful page, including empty
pages. With capture enabled these rows contribute to the fragment count
and SHA-256. `wire_capture.active_reads` reports their count and sent and
received bytes separately from ingestion. Do not add a second wire log.
Without capture, supply independent observations for both clients.
Embedded reads use the local engine without wire exchanges. The original
legacy hook has no probe. Compare it only with probing disabled.

## Admit query results

Bind each receipt to the independent launch evidence in a private
`witness.json`. Use the following fields for every arm, including
`legacy-otlp`, whose unchanged stdout omits topology and affinity.

| Fields | Source |
| --- | --- |
| `run`, `arm`, `revision`, `tenant`, `region`, `scope_sha256` | Run ID, arm name, full commit, tenant, region and destination checked across launches |
| `hardware`, `cpu_set`, `cores`, `ram` | Stable anonymized host identifier, affinity string, physical core count and total byte cap |
| `engine_bytes` | Effective engine cap after reserving loader memory. Record the same cap for the standalone control |
| `shards`, `partitions`, `linger_micros`, `max_request_bytes`, `load_workers` | Actual launch settings as integers. Use one sender |
| `fresh_reader`, `writer_stopped`, `recovery_journal` | Verified booleans for the independent reader and writer. The last records the writer policy |
| `declared_templates` | Set to true only when the loader and reader both use `--declared-templates`. Omit or set to false for raw controls |
| `manifest_sha256`, `receipt_sha256`, `readback_sha256`, `costs_sha256` | SHA-256 of each exact file below |

Keep the underlying commands, process evidence, resource limits and observer
records alongside this witness. The check verifies agreement with those
attestations. It cannot observe the remote processes or bucket itself.

Check that `memory.engine_bytes` and `memory.loader_bytes` in the Rust
receipt add up to `ram`. The loader reservation includes `input_bytes`,
`headroom_bytes`, `observation_bytes` (512 KiB for capture-capable loaders)
and the larger of `logger_bytes` and `projection_bytes`.
The producer pool and template handles must fit within `logger_bytes`.
Verify the actual engine cap independently for
each launch. Runs without a recorded engine cap can only be compared with
other historical controls that lack this field.

The Rust OTLP receipt gives the configured body limit and the largest
serialized body. The native sender sets a frame ceiling of the smaller
of 1 MiB and `max_request_bytes` before negotiation. A peer may impose a
lower limit. The native receipt records that configured ceiling. Measure
actual frame sizes and network traffic with the independent observer.

~~~bash
sha256sum pin.json receipt.json readback.json costs.json
"$ST_PYTHON" verify_loader.py "$corpus" pin.json receipt.json \
  readback.json costs.json witness.json --queries "$ST_QUERY_FILE" > admission.json
~~~

For the original adapter pass `receipt.txt` and `--legacy`. A failed gate,
missing local inventory or missing useful cold payload GET leaves the
comparison unverified. Catalog GETs and error bodies cannot qualify a run.
After admission, reopen on another fresh directory for the first timed cold
query. Keep cache state, server starts, timeouts and result semantics with
the [unchanged query definitions](README.md#compare-results).
Only run the ShardTelemetry arms.

## Preserve each query result

For [the pair collector](pairs.md) supply both `--pairs answers/pairs.jsonl`
and `--references "$reference_manifest"` when repeating admission. Keep
the original reference files and all raw captures. The verifier checks the
saved plan, the reference set and each raw digest. It recomputes canonical
answers for every `ok` and `different` result.

For a manual run use the procedure below. Compare manual ledgers only
with other manual ledgers.

Create a new ledger for the admitted run. Its header binds the query
file, writer, reader, source and scale. Generate the header once, before
collecting any pairs, in the adapter directory.

~~~bash
"$ST_PYTHON" -B - <<'PY' > pairs.jsonl
import json
from verify_loader import PAIR_KEYS
with open("admission.json") as source:
    admission = json.load(source)
print(json.dumps({"kind": "pairs", **{key: admission[key] for key in PAIR_KEYS}}))
PY
~~~

Append one JSON record per ID 1 through 92. Preserve the independent
reference answer and actual answers in the run directory. Canonicalize
them with identical projection, types, sort keys and tie semantics before
hashing. A successful result requires a matching SHA-256, independent
answer verification and positive elapsed time. A `different` result
requires the differing digest and elapsed time. Give a reason for every
`unsupported`, `timeout`, `failed` or `different` outcome. Include elapsed
time whenever available. The placeholders below stand for full SHA-256
digests.

~~~json
{"id":1,"reference_sha256":"reference","cold":{"status":"ok","answers_verified":true,"answer_sha256":"reference","elapsed_ns":1},"warm":{"status":"different","answer_sha256":"other","elapsed_ns":2,"reason":"membership differed"}}
~~~

Record the ledger's SHA-256 as `pairs_sha256` in the witness. Repeat the
verification command with `--pairs pairs.jsonl` and save the report
separately. The output retains both measurements and diagnostics for
each ID. Only pairs with two verified answers enter `verified_pairs`.
For [isolated reader pairs](pairs.md#run-after-admission) retain all
`QNN.s3.jsonl` captures next to the ledger. Admission rechecks the
complete client records and their digests. Keep startup, query and
shutdown timings distinct. A full-process capture cannot attribute a
GET to a specific phase.

## Compare admitted runs

Repeat the check for each arm with `--compare-to baseline.json` and the
baseline report's SHA-256 in `compare_to_sha256` in the witness. Use
distinct run IDs and destinations. Both reports must use the exact same
pin, query file, revision, hardware, limits, tenant, topology and probe
interval. Compare the smoke and 100M arms within their own scale. Keep
the 1B qualification separate. When both reports include query results,
the check returns only common verified IDs with matching reference digests.
It rechecks all 92 cold and warm results on both sides and rejects stale
status counts or verified ID lists. Query plans, reference manifests and
reader modes must match. Automatic collections must also match on both
query deadlines, worker count, reader grace and flush timeout. The verifier
rejects old collections that lack these settings. Isolated pairs require the same server
binary. Rebuild older admissions from their
evidence if they lack the reconciled remote control counts or read counters.

Both reports must include the same `pinned_ordered_digest` and each arm's
`policy.row_order`. Rebuild saved admissions missing these fields from
their original evidence. Rust checks the framed input digest and iterates
in source order. The original OTLP hook has only the source pin. Within
each request it groups records by resource and then scope, so contexts
A, B, A can produce source indices 0, 2, 1 even with one worker.

Typed readback checks an unordered multiset. The comparison reports
`stored_row_order` as `unverified` even when sender policies match.
Independent partitions can have different arrival orders. The
[query checks](pairs.md) still compare each answer in order, including ties.

The default comparison shows policy differences. Use `--protocol-only`
only with matching recovery journal, acknowledgement boundary, memory
policy, sender order, submission count and timing boundaries. The check refuses mismatches. A separate
standalone launch can disable its default journal with
`--no-recovery-journal`. Retain its exact launch command. Matching the
journal alone does not align the remaining policies. Keep the unchanged
control and its defaults in the deployment comparison. These reports do
not calculate speedups.
