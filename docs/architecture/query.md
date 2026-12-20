# Query architecture

ShardTelemetry has two exact query tiers that share one `LogQuery` contract:

- the mutable stripe-local hot index for records still resident on the ingest
  shard; and
- an immutable persistent index that selects records from independently
  compressed sealed blocks.

The lookup contract includes:

| Area | Exact behavior |
| --- | --- |
| Boolean | Nested `AND`, `OR`, and `NOT`, plus match-all and match-none |
| Message | Scanner token, literal exact/contains/prefix/suffix, and validated Unicode regex |
| Metadata | Key existence, literal exact/contains/prefix/suffix, exact set membership, regex, and signed 128-bit integer `=`, `!=`, `<`, `<=`, `>`, `>=` |
| Bounds | Half-open durable-offset and event-timestamp ranges |
| Ordering | Offset or `(timestamp, offset)`, oldest or newest first |
| Pagination | Exclusive stable cursor plus limit |
| Fan-out | One physical stripe, selected stripes, or every physical stripe for one logical partition |

Positive metadata predicates use existential semantics when a record contains
the same key more than once. `NOT` negates the complete child predicate, so
negated field equality also matches a record where the field is absent.
Regular expressions compile when the query is constructed and invalid
expressions return `TelemetryError::InvalidQuery`.

For a numeric comparison on `otel.severity_number`, explicit fields take
precedence. When that key is absent, the matcher compares the typed severity
stored by raw and declared logger batches. Typed zero means unspecified.
An explicit field containing `"0"` still matches an equality test for zero.
Analytics scans also accept the Loki field `attr.loki.metadata.severity_number`.
Each matching record appears once, even when it contains both representations.

Queries are scoped to one `TopicPartition`. Cross-partition query language,
aggregations, grouping, and faceting are coordinator/analytics features rather
than record-lookup semantics and are outside this API.

## Continuous analytical log scans

A streaming scan captures each selected partition's upper offset and published
catalog generation before it emits its first batch. The cut is per partition.
It does not impose a transaction across shards. An append made during delivery
appears on a subsequent scan. Deletes and the retention cutoff are selected
once for the request.

The reader owns the immutable catalog references and decodes a published
frame once across output pages. A stripe supplies bounded windows of resident
records or shared compressed frame handles. If publication overtakes the
resident cursor, the reader resumes on the new generation at the next
unconsumed offset, up to the original watermark. Delivery never waits for a
client on an ingest worker. Each scan reuses structural scratch, ordinal and
row vectors. Cancellation drops these buffers and the generation references.
The response keeps its read reservation while encoded bytes are in flight.

Output pages contain at most 8,192 rows and can be smaller under a read
budget. Multiple compression cohorts in one append may require a bounded
sort by source offset. If a single row or the reorder buffer exceeds the
configured allowance, the scan returns an error.

### Disconnected readers

A memory-bounded HTTP analytics scan shares its read permit with stripe
workers, S3 requests and output frames. When the HTTP body is dropped before
completion or its deadline expires, workers stop at the next cancellation
check. Pending S3 reads wake immediately and drop their local request futures.
The object store may still finish a request it already received.

A worker finishing a decode and a frame still held by the socket keep their
share of the permit. Once the last owner lets go, the next request can use
that capacity. A concurrent request can still receive HTTP 429 while a slot
or its memory remains in use. Cancellation leaves the writer and other
queries running. The server does not silently retry a timed-out query.

### Limited analytical log pages

A limited unordered or newest-first request opens each partition once. Each
cursor continues from the same snapshot across batches, including after a
partial batch. Logical deletes and typed resource, scope and record filters
are checked before a row counts toward the limit. Distinct offsets containing
identical messages remain distinct rows.

An unordered request accepts any qualifying rows and stops at the requested
count. Newest-first requests retain the best rows in descending order of
event timestamp, durable offset and, for equal offsets, partition ID. Once
the page is full, the reader skips a partition, catalog page, group or frame
only if its upper bound cannot beat the current last row. A frame uses its
append's last offset because compression cohorts can interleave. A later
append may have an older timestamp, so encountering an old group alone
cannot end the search.

Both modes fetch candidate payloads individually. A short page exhausts all
eligible input. Cancellation releases the snapshot cursors without starting
additional payload reads. A newest-first result that cannot fit the configured
winner count or byte allowance returns an error.

### One-row queries on an embedded writer

For a one-row page the stripe starts at the requested end of the resident
append log. When only the tenant, ranges and cursor constrain the page,
it compares timestamp and offset columns before reconstructing at most
one record per competitive frame. The append header supplies the tenant.
Text and field filters still examine candidates before accepting a winner.
Counts, trace membership and ranked searches retain their own selection rules.

A newest-first timestamp query can pass the winning position to the object
reader. The reader checks conservative time and offset bounds before fetching
another payload. A sealed append stays visible until publication installs
its replacement. Decoder and result budgets still apply to selected frames,
and cancellation interrupts a long position scan.

### Ranked logs with projected fields

Ranking uses one result heap for the entire request. A worker scores each
matching message once. When positions and messages determine the exact
match, it keeps at most K positions per decoder window of up to 128 rows.
Any other row already has K better matches in its own window. The decoder
reads the selected positions in source order and reuses their scores. This
saves row expansion without a second pass over the object. A surviving
window may still require the frame's shared attribute and metadata tables.

A field predicate, residual condition or logical delete can invalidate a
candidate. In that case only an already accepted result can establish a
cutoff. Higher scores win, then later timestamps and larger absolute
offsets. A complete tie favors the earlier partition in discovery order.

Fully published partitions share the same read slots and cancellation
scope as a parallel projection. The caller handles one share. A single
slot, an existing cancellation scope or a resident tail uses a serial
scan. Both paths apply the same global record and byte limits before
emitting any results.

## Hot stripe

Each stripe owns ordered postings per partition. A hot lookup:

1. resolves borrowed term and metadata keys against partition-local interners
   without allocating when the query term is already lowercase;
2. narrows each posting to the requested offset range with binary partition
   points;
3. starts from the shortest posting, independently of constraint order;
4. uses a linear two-pointer intersection for similarly sized postings and an
   adaptive galloping search for highly skewed postings; and
5. evaluates exact residual predicates when needed;
6. applies deterministic ordering and limits before cloning complete records.

`LogStripe::query_refs` returns only durable `TelemetryRecordRef`s. `LogStripe::query`
uses those references to clone complete visible records. Empty-filter queries
use the partition's ordered record vector and materialize only the requested
limit rather than allocating a full-range ordinal vector.
`ShardTelemetry::query_all` and `query_stripes` merge per-stripe top results and
apply the global limit in the same deterministic order.

All hot query state remains stripe-local. A lookup takes no cross-stripe lock,
channel, or global mutable counter.

The ingest representation is ordinal-based. Each partition keeps append-only
records and dense vectors of posting slots; postings contain `u32` record
ordinals instead of full `TelemetryRecordRef` values. Hash tables are touched only when
a term or field pair is first interned and when a query resolves its borrowed
constraint. Repeated messages reuse a bounded direct-mapped term-ID vector.
Repeated immutable metadata vectors use a second bounded exact cache. The
per-record path consequently appends directly to known vectors without one
hash lookup per term or metadata field.

## Persistent index

Every independently compressed block produces a `BlockQueryIndex` containing:

- exact term to record-ordinal postings;
- exact metadata key/value to record-ordinal postings; and
- an 8 KiB message-trigram rejection filter; and
- block offset, timestamp, partition, and record-count bounds.

`PersistentQueryIndex` first intersects block directories, prunes blocks by
offset and timestamp bounds, and only then intersects record ordinals inside
the surviving blocks. Missing terms and fields terminate without reading a
payload.

The planner extracts only mandatory positive constraints. Legacy terms and
fields, plus token and exact case-sensitive field leaves under top-level
conjunctions, use postings. Literal message exact, contains, prefix, and suffix
leaves under those same conjunctions use the trigram rejection filters. A
message literal under OR or NOT is not required and therefore cannot prune a
block. A regex with only conservative mandatory ASCII literal fragments uses
the same trigram filters; alternation, groups, character classes, and unsafe
quantifiers remain residual-only. Field existence, set, text, regex, and
numeric predicates normally use the persistent field-value dictionary to
select blocks and exact record postings before decode. A numeric severity
predicate can also match rows absent from those postings. The planner keeps
other required constraints and verifies severity on the resulting candidates.
Decoded candidates still pass through `LogQuery::select`, which applies every
range, cursor, legacy constraint, and Boolean residual before sorting and limiting.
The persistent planner applies an early limit only for a posting-only offset
query with no residual or boundary check. This rule is what prevents false
negatives for expressions such as `(error OR status >= 500) AND NOT env=dev`.

Residual serving is block-streamed. `candidate_blocks` returns only block
ordinals in deterministic offset order, and `candidate_hits_in_block` produces
an unbounded candidate set for one block. The serving loop decodes and filters
that block immediately. Offset-ordered lookups stop as soon as the requested
page is complete, so a positive substring or regex lookup does not allocate a
corpus-wide candidate vector. Full misses may scan blocks concurrently; exact
ordering and the global limit are applied after the worker results are merged.

Postings use one of two resident representations:

- sorted `u32` ordinals for sparse matches; or
- `(start, length)` runs for dense matches.

The same delta/run distinction is retained in the deterministic `SLOGQIX2`
wire format, wrapped in a `SLOGQIZ2` zstd frame. The compressed decoder keeps
delta/run posting slices in one shared backing allocation and records sparse
delta checkpoints, so startup does not expand every posting into a resident
ordinal array. Query planning decodes only the selected posting prefix,
suffix, or intersection; `posting_cardinality` and `posting_storage_bytes`
expose the logical and resident posting sizes for operational diagnostics.

Each message filter hashes every UTF-8 byte trigram after applying the same
Unicode lowercase transformation as case-insensitive literal matching. ASCII
messages use an allocation-free lowercase path. The persistent directory
stores all block filters in one contiguous allocation and derives two 8 KiB
aggregate masks:

- if a required bit is absent from the union, no block can match;
- if every required bit is in the intersection, every block survives without
  touching the 80 MiB block-filter directory; and
- otherwise, only candidate blocks whose filter contains every required bit
  proceed to payload materialization.

The aggregate masks are derived when the index loads and are not persisted.
Literal strings shorter than three normalized UTF-8 bytes simply receive no
trigram pruning.

Index construction has two bounded direct-mapped accelerators per block:

- 1,024 whole-message entries reuse term IDs for byte-identical messages; and
- 4,096 term entries bypass repeated case normalization and hash-table lookup.

Whole-message term-ID vectors are recycled on cache replacement. Duplicate
terms and duplicate metadata fields remain exact because the posting append
checks the last record ordinal. Trigrams are inserted only on a whole-message
cache miss because reinserting an identical message cannot change the filter.

## Selective materialization

The outer zstd frame and the Pco timestamp page are block units. The body and
metadata lanes, however, contain a seek footer every 256 records. For each
lane the original record payload remains first and byte-identical; the footer
contains delta-coded byte positions and a fixed-width directory pointer.
Keeping the directory after the payload avoids perturbing zstd's parsing of
the highly repetitive record stream.

`decode_structural_records` groups selected ordinals by checkpoint and scans
only those neighborhoods. It validates selected UTF-8 values, framing,
template IDs, attribute IDs, and every directory bound it touches. The full
`decode_structural_block` path remains the strict integrity verifier: it walks
every record and proves that every checkpoint points to an actual boundary.
Pack queries additionally verify the stored payload checksum before selective
decoding.

Resident compressed frames have a separate bounded query cache. The first
lookup for a frame decompresses its structural lane once and retains the
structural bytes plus offset and timestamp positions. The cache is capped at
768 MiB per stripe and uses insertion-order eviction; cache hits perform a
single map lookup and do not maintain an exact LRU queue on the query path.
This keeps the common hit path constant-time while bounding derived memory.
Repeated result pages also retain selected metadata field vectors per frame,
bounded to 1,024 rows and 512 KiB. These vectors share the decoded field
allocations with the result records, so repeated native pages avoid rescanning
the field lane and do not add another durable representation.

Tiered frames retain their immutable frame IDs across resident and object-tier
storage. A frame that is already resident can therefore answer another query
without a payload range read or decompression. A second bounded cache keeps
exact message and field postings keyed by frame ID, allowing candidate scans to
skip frames whose postings are known to be empty even after the structural
frame cache evicts them.

Log partition discovery first checks the tenant's hot postings and visible
compressed frames. For published data it uses the same time window as the
scan. The catalog uses inclusive extrema, so a group starting at the
exclusive end of a log query stays closed. Discovery verifies each candidate
index until it finds an overlapping frame for the tenant. The scan still
checks individual rows, including late arrivals and repeated timestamps.
Exact counts visit all matching data.

Readers with native work limits admit each selected control object and
keep no tenant directory. Other readers cache only whole-tenant partition
lists and invalidate them when ingestion changes the visible partition set.

For a query with no legacy terms, offset bounds, or cursor, whose Boolean
predicate is an AND of safe ASCII exact message tokens, the frame cache also
builds lazy exact postings. Sensitive and insensitive token predicates use
separate keys, and exact metadata fields are intersected with the same
ordinal set. A frame builds at most 32 message-term and 8 field postings;
missing entries are derived by scanning only that frame's structural message
or metadata lane. Materialized queries use these ordinals before normal
decoding, while cardinality-only analytics queries use the same postings
without constructing result rows. The regular `LogQuery` matcher still runs
after candidate selection, so the postings remain an optimization rather than
a second query implementation.

Queries with legacy terms, non-ASCII token semantics, offset bounds, cursors,
OR/NOT, regexes, substring predicates, numeric predicates, or other residual
operators retain the embedded-index candidate superset and exact post-decode
filter. Indexed compressed frames additionally build a bounded per-key field
value posting cache on demand; high-cardinality keys fall back to decoding only
the selected field lane. Tiered cold payloads retain their checksum and
structural validation path. This gives every query shape the same result
contract while allowing resident and recovered frames to avoid full typed-record
decoding for field predicates.

Analytical log scans also use projection pushdown. In the ordered scan path,
when deletes and typed OTLP filters are absent, requests containing only
timestamp, message, labels, metadata, partition, offset, ordinal, tenant, or
signal decode the structural offsets, timestamps, messages, and normalized
fields while leaving the typed OTLP metadata lane unparsed. A numeric severity
filter loads the packed metadata from the same frame, even when the caller
selects only timestamps and messages. The reader reuses the packed rows across
the frame and reads severity directly without expanding each candidate's
attributes or fetching another object per match. Requests for body, severity
number, trace, resource, scope, or typed attribute columns use the full
decoder. Both paths validate the enclosing frame checksum and structural
framing. Selecting fewer columns reduces work and allocation without changing
which records qualify. For JSONL responses, the requested scalar and map
values are written directly to the output stream instead of being assembled
into a temporary JSON object for every row. JSON escaping, null handling,
and requested column order remain unchanged while narrow scans avoid another
per-row allocation pass.

## Exactness and filtering

Term and field postings are exact, not Bloom filters, so they do not introduce
false positives. The trigram directory is a necessary-condition filter: a
missing bit proves absence, while a hash collision only allows an extra block
read. It never returns records and cannot suppress an exact match. Structural
records still pass through byte-exact literal matching after decode. Residual
planning may therefore produce false-positive candidates but cannot produce a
false-negative result. Hash collisions in either the filter or Rust maps
affect performance only. Offset and timestamp bounds initially prune whole
blocks; records in a boundary block are checked after materialization before
the caller returns the final result. Query hits are stable
`(block_ordinal, record_ordinal)` locations and do not affect reconstruction.

Offset ordering assumes durable offsets are unique inside a logical partition,
as required by shard-stream. Timestamp ordering always uses the durable offset
as a deterministic tie-breaker. A cursor is valid only with the same
partition, sort, direction, bounds, and predicate that produced it.

Compatibility tests run the operator matrix against the mutable hot stripe,
the persistent candidate planner, and records actually round-tripped through
the structural block codec. They also check non-monotonic timestamps, stable
two-page cursors, duplicate metadata indexing, invalid regex rejection, and
the rule that a residual query cannot consume its limit before exact
filtering.

On a local arm64 release build with 100,000 hot records, posting-only queries
returning 100 records took 4.88-22.52 microseconds. A missing token took 69
nanoseconds. Predicates without a posting path scanned the 100,000-record
stripe in 3.32-9.51 milliseconds before or while materializing results.
Existence and broad Boolean queries cost more when they return and clone tens
of thousands of complete records. These are compatibility fallbacks, not a
claim that every operator has the same acceleration.

## Sealed cold-payload behavior

The 2026-07-30 reference-host comparison kept both engines' search indexes resident and
evicted immutable record payload pages with `POSIX_FADV_DONTNEED` before every
cold sample. This models a long-lived query process reading sealed data from
local SSD; it does not include remote object-store request latency.

With the trigram directory, indexed ShardTelemetry lookups returning 100 records
measured 1.34-2.18 ms warm and 1.78-2.62 ms cold at p50. Positive substring
and regex lookups filtered one 59,299-record block in 79-86 ms. The
cache-temperature penalty is small because checksum, decompression, and
reconstruction dominate a roughly 60 KiB pack read.

The former adversarial missing-substring query scanned all 10,240 blocks and
607,363,459 records in 35.92 seconds. It now finds an absent required trigram
in the global union and returns with zero candidate blocks in 0.91 microseconds
at cold p50. ClickHouse took 1.794 seconds in the same sequential harness.
The persistent planner also extracts conservative mandatory regex fragments;
remaining residual-query optimizations are body-lane-only decode and
allocation-free vectorized evaluation inside surviving blocks.

The monolithic benchmark index remains a useful cold-start baseline. Loading it
takes about 23.1 seconds and expands 114,420,962 compressed bytes into 15.90
GiB of posting arrays plus 80 MiB of trigram filters. The production path now
uses independent object-tier query-index segments and loads only catalog groups
selected by coarse bounds, avoiding that mandatory whole-corpus expansion.

The persistent index is derived data. Its durable offset watermark must not
advance until the corresponding block and index segment are durable. Recovery
may rebuild it from exact structural records without changing record identity.

## Current measured behavior

The pre-checkpoint reference-host profile of a 100-hit query against a 1 GiB real
ClickHouse pack attributed 27.24% of cycles to UTF-8 validation of skipped
values, 39.86% to walking body and field streams, and 13.35% to varint reads.
Only 2.27% was zstd and 1.14% was the pack read.

On the deterministic 60,000-record development block, the checkpoint footer
changed zstd-1 size from 148,554 to 148,562 bytes while reducing a newest
contiguous 100-record decode from 2,683.55 to roughly 175 microseconds. One
hundred hits spaced every 100 records took roughly 460 microseconds.

The 2026-07-30 reference-host head-to-head loaded the full indexed 80 GiB corpus:
607,363,459 accepted records in 10,240 blocks. A warm 100-hit sealed-pack
query, including planning, pack read, checksum, decompression, and selective
decode, measured 1.06-1.15 ms p50 across latest, exact-field, one-term, and
five-term queries. An exact missing term returned in 0.15 microseconds p50
without reading a payload. Canonical results matched ClickHouse byte-for-byte.

The same run identified a more important scaling cost than selective decode.
The former decoder expanded the 114,420,962-byte compressed index to
17,071,691,984 bytes of resident postings, 83,886,080 bytes of block filters,
and two derived 8 KiB aggregate masks, and took about 23 seconds to load. Full
indexed ingest peaked at 97.65 GiB RSS. Compressed index loads now retain
delta/run slices and expand only postings selected by a query; reducing
materialization during multi-posting intersections remains the next scaling
target.

See [Benchmarks](../benchmarks.md) for the hot-index and real-pack harnesses,
provenance requirements, and methodological caveats.

## Counts and grouped log searches

The bounded reader can answer a count or a group directly from
[template summaries](compression.md#exact-log-aggregates). It reads the
catalog, manifest and query index. A fully resolved request reads zero
payload bytes, including on a cold cache. Records awaiting publication
are checked individually until their immutable group becomes visible.

The reader can combine proven layout counts with exact matches from the
remaining layouts. An uncertain cell sends its entire layout through the
ordinary candidate decoder. The reader never adds a count for that layout
as well. A payload checksum covers one complete frame. When any candidates
remain, the reader can skip reconstructing proven rows but still needs
the frame's compressed bytes. Nearby ranges may share one request.

For a single case-insensitive whole word, a mixed frame without a
dimension table can also hold its exact row count. For example, a row
containing both `retry` and `RETRY` contributes one match. The reader
can use this count for an entire frame or for a minute group that
contains the entire frame. Additional field filters, phrases and
case-sensitive comparisons still require independent evaluation.

Positive counts require full offset and timestamp coverage. With a cursor
or partial window, only proofs of absence can skip rows. A minute group
also needs the timestamps in the frame to fall within one minute.
The public analytics API applies the retention cutoff
to message counts and minute groups. Logical deletes and filters that
need typed row values keep their existing row checks. An arbitrary
resource attribute can differ from a normalized search field.

### Planning S3 counts

For an unlimited count or group on S3, each stripe can queue a cold range
while verifying and decoding its predecessor. This uses the same S3 client,
query permit and immutable pack version as the rest of the scan. A stripe
has at most two payload reads outstanding. Cached intervals still split
misses. A disconnect, deadline or decode error stops the lookahead. Limited
queries keep their existing order and stopping rules.

On a repeat query the planner may group frames differently. If any part of
a gapped span is already cached, the reader asks the cache for the selected
frames in order. It can join adjacent misses, but it never needs a GET just
to fill a hole between two hits.

A window stays inside one visible part of one pack. It spans at most 8 MiB
and 128 runs of consecutive frames. The reader charges descriptors and the
intervening bytes before combining any ranges. It can bridge up to 2 MiB
per gap and 4 MiB in total. The default planner requires at least 64 KiB
of selected frames for a gapped request and at least one third of its
bytes to be useful. It compares alternative cuts using the stripe's recent
time to headers, body transfer rate and request overlap. Each new GET
pays a startup cost, even if two requests can overlap. Large transfers
also update the extra time to headers per MiB above 256 KiB. A small budget
reduces the window or keeps reads serial. When splitting the budget for
lookahead would divide a contiguous range, the reader drains the previous
GET and uses both slots for one larger read.

Each selected frame retains its own checksum. The decoder visits exact
message candidates in order, checks their timestamps, durable offsets
and predicates, and counts repeated rows separately. A count with no
field predicates can borrow raw bodies and constant templates directly.
It reuses one buffer for messages with parameters. Field predicates and
grouping still use the record decoder.

### Distinct trace joins

For a log cardinality request with `trace_join_service`, the projected
reader scans the outer filters once per partition and keeps one set of
distinct trace IDs across owners. It then checks the Loki `service_name`
label and the normalized OTLP `service.name` resource together. Both passes
use the same tenant, retained time range, catalog snapshots and partition
watermarks. A match removes its ID from the set, so duplicates count once
and rows without a trace ID contribute nothing.

The bounded reader applies its winner count and byte limits to the whole
set. It returns a capacity error if the exact set cannot fit. The reader
checks typed filters and logical deletes before adding or removing an ID
in that same set. Service probes verify the label or typed OTLP attribute
before accepting a candidate from a normalized search field.

## Remaining optimization work

The production worker constructs and publishes one immutable query-index
artifact per bounded append-aligned group. Catalog pages and groups are pruned
before that artifact is loaded, and candidate frames are range-read through the
SSD cache. A further optimization can intersect compressed run/delta postings
without materializing each selected segment's ordinal arrays. The monolithic
benchmark file remains useful only for reproducible single-host comparisons.

See [Tiered storage](tiered-storage.md) for the
object hierarchy, publication order, SSD range cache, recovery, and
petabyte-scale capacity model.
