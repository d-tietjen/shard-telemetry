# Tiered storage architecture

ShardTelemetry's durable tier is designed so data volume can grow to at least one
pebibyte without requiring a process to load a corpus-wide block catalog,
enumerate an object-store bucket, or validate every payload at startup.

The implementation follows shard-stream's proven lifecycle:

- data objects are immutable;
- publication is ordered and idempotent;
- a small `CURRENT` object selects an immutable metadata generation;
- the final publication is conditional, fencing stale writers;
- local data is released only after object durability is visible; and
- retention publishes new metadata before deterministically relinquishing exact
  object keys.

ShardTelemetry changes the manifest shape. shard-stream's per-shard pack list is
small enough to keep in one manifest. A petabyte-scale log database needs a
partition-scoped hierarchy of roots, catalog pages, block groups, query-index
segments, dictionaries, and payload ranges.

## Storage units

| Unit | Recommended production target | Purpose |
| --- | ---: | --- |
| Structural block | Existing 8 MiB source target | Independent compression, checksum, and selective decode boundary |
| Block group | 1 GiB compressed target, 2 GiB hard limit | Amortizes object PUT/GET cost across ordered blocks |
| Blocks per group | 4,096 hard limit | Bounds group manifests even when blocks compress extremely well |
| Catalog page | 1,024 groups | Bounds metadata fetched for one range lookup |
| Catalog root | References pages only | Keeps startup independent of block count |
| SSD cache chunk | 4 MiB | Avoids downloading an entire group for one matching block |
| Control-object read | 64 MiB hard limit | Prevents corrupt metadata from causing unbounded allocation |

The defaults are represented by `ObjectTierConfig` and `SsdCacheConfig`.
Deployments may close a group before its byte target for age, durability, or
partition-idleness reasons, but may not cross the configured hard limits.

Embedded deployments additionally use `DurableTelemetryLimits` and
`EmbeddedTelemetryConfig::with_storage_budgets` to divide a node-local budget
between signal heads, control cache, payload cache, and local immutable
payloads. The payload budget is enforced per signal partition; complete groups
are retired in event-time order and the newest group remains the recovery
anchor. Embedded group sizing is reduced to keep that anchor within its
partition budget. Byte accounting covers engine-controlled payload/cache state;
filesystem metadata and one in-flight WAL/spool group remain bounded bursts
that operators must reserve headroom for.

For a configured RAM allowance, native trace/metric publication additionally
has a finite resident policy. One quarter of that allowance is divided across
the sum of their logical partitions; a logical partition has one engine owner,
so adding physical stripes does not duplicate its sealed-payload allowance.
Publication closes at no more than one quarter of each partition allowance.
The current append's encoded input is capped at that threshold and its decoded
rows/sidecars and serialized deep record/header charge are bounded per physical
owner before WAL mutation. Decoded validation-cache entries are charged by
their materialized records instead of their compressed input size.

Bounded appends seal the current partition before deciding whether to publish.
Actual trace/metric encoding checks the resident ceiling before removing heads,
including forced maintenance. A publication failure retains one indexed retry
descriptor and its existing sealed payload for that partition; its checkpoint
advances only after publication succeeds. An identical retry resumes publication
without re-indexing, and different content at that boundary fails closed. These
encoded/materialization limits do not establish allocator/RSS or startup-metadata
quotas. Configurations without the optional resident policy retain the default
group and sealing behavior.

At the worst case of one PiB of already-compressed payload and 1 GiB groups,
there are 1,048,576 groups and 1,024 catalog pages. A root therefore has about
one thousand references, not one million block entries. With highly
compressible 8 MiB source blocks, the 4,096-block cap closes groups first and
keeps every group manifest bounded. Physical shards and logical partitions
split those totals further.

These are metadata-scale guarantees, not an assumption that arbitrary logs
will match the 136.68x ratio measured on the repetitive ClickHouse corpus.
Capacity planning must use measured stored bytes for each production source.

## Namespace and artifacts

Every catalog is scoped to one physical shard and one logical partition:

```text
catalog/
  shard-<physical-shard>/
    topic-<32-hex-digit-topic-id>/
      partition-<logical-partition>/
        CURRENT
        PENDING
        transactions/<transaction-id>/
          roots/root-<generation>-<checksum>.json
          pages/page-<sequence>-<checksum>.json
          groups/<group-sequence>/
            manifest-<checksum>.bin    (or .json for an older group)
            payload-<name>-<checksum>
            query-index-<name>-<checksum>
            dictionary-<name>-<checksum>
            dictionary-catalog-<name>-<checksum>
```

`CURRENT` and `PENDING` are the only mutable control keys. Every data key is
immutable, belongs to one transaction-specific prefix, and includes a BLAKE3
content checksum. Readers load selected roots by exact key and follow checked
references. [Cold reader discovery](#cold-reader-discovery) can skip empty
partition directories.

A block-group manifest records:

- physical shard and logical partition identity;
- source cohort, final compression placement, and dictionary ID per block;
- offset, timestamp, record-count, source, structural, and stored byte
  accounting;
- compression temperature and variance diagnostics;
- exact payload offset and length per block;
- a BLAKE3 checksum for each compressed block; and
- object key, size, and BLAKE3 checksum for every group artifact.

The query index is an independent artifact per group. This is the persistent
query architecture's segmentation boundary: a cold lookup loads postings only
for candidate groups instead of expanding the measured 15.90 GiB global index.

### Compact group manifests

Starting in 0.7.0 the default writer publishes one binary manifest per
group. The existing JSON catalog page binds the full object key, byte
length and BLAKE3 digest. A page can point to both formats. The version
of the public `TierGroupManifest` data model stays at 1. The binary envelope
has its own version.

The eight-byte header starts with `STGM`, version byte 2 and three reserved
zero bytes. Integers use little-endian order. The fixed header records the
block and artifact counts, block section length, profile count, group and
checkpoint, shard, partition, topic and digest of the transaction group path.

- Artifact bindings store the role, name, size and 32-byte digest once. The
  reader reconstructs each exact key from the verified path. Log templates
  stay in the referenced query index.
- At most 64 profiles hold repeated cohort, placement, dictionary, codec,
  level and temperature fields. The writer stores additional shapes inline.
  Noncanonical decimal dictionary names retain the JSON representation to
  preserve their spelling.
- An ordered block records its profile, identifier step, logical bounds,
  record count, lengths, payload gap, time bounds and 32-byte digest.
  Unsigned variable-length integers encode changes and lengths. Trace and
  metric blocks also store the identity bounds and correlation filter.

Readers verify section lengths and counts before reserving storage. Bounded
queries and metric recovery validate the descriptors with one reusable record.
They check the temporal, offset, payload and identity summaries against the
catalog. An ordinary cold query uses the same cache request for the complete
manifest. A manifest larger than the reader's allowance uses verified ranges.
When the same manifest is already in the RAM cache, a repeat scan can
retain validated scalar rows and shared profiles. It does so only if the
projection fits both the parsed cache budget and the remaining query
allowance. Smaller readers continue to stream. Hits recheck the catalog
entry, owner and current limits. If an earlier full read populated the
cache, a bounded scan borrows that immutable vector directly. Otherwise
a visitor borrows scratch strings for one scan and returns them on exit. Nested scans can run without
waiting for the first visitor. No cache is required for correctness.

The public full-manifest API still returns the complete block vector, whose
allocated capacity counts against the parsed cache budget.

Upgrade readers and recovery hosts first. During a staged rollout, direct
`TelemetryObjectTier` writers can call
`set_legacy_group_manifest_writes(true)` on every open to retain JSON for
future publications. This switch only controls the manifest. It does not
change the [version of the log index](compression.md#pack-local-log-templates)
or convert already published objects. A reader that predates 0.7.0 cannot
open a binary manifest.

## Publication protocol

The owning shard worker is the only normal publisher for a
`(physical shard, topic, partition)` namespace. Publication is:

1. Seal a bounded set of compressed blocks and its independent query index.
2. Compute the complete, bounded set of transaction-owned object keys and
   conditionally claim `PENDING` with those exact keys, the target root, and a
   writer-lease deadline.
3. Write and synchronize a local payload pack. `write_staged_payload_pack`
   records every block's exact range and checksum without buffering the whole
   pack a second time.
4. Put payload, query index, required dictionaries, and assignment metadata
   with immutable put-if-absent semantics.
5. Put the immutable group manifest.
6. Append the group entry to an immutable catalog page.
7. Put a new immutable catalog root that references the new page generation.
8. Compare-and-swap `CURRENT` from the writer's observed object version token to the new root
   pointer.
9. Keep the committed `PENDING` record for logs, traces and metrics.
   The next publisher replaces it using its exact version.
10. Call `mark_group_offloaded` only after step 8 succeeds. This records object
   ranges and releases staged block payloads.

Retries with identical logical content are accepted. Reusing a sequence with
different content is corruption. The fixed `PENDING` key serializes conforming
publishers for one catalog, and conditional `CURRENT` replacement fences stale
catalog generations.

For an uncontended signal append or timestamp retention, the publisher
checks `PENDING` once and carries that version into the conditional write.
It checks `CURRENT` before preparing the update and again while holding
the marker. If another publisher advanced the marker, the conditional
claim fails before uploading any immutable objects. Recovery and stale
writers may need additional requests.

A crash before `CURRENT` moves leaves an exact ownership record. Once the
selection lease expires, signal recovery first replaces `CURRENT` conditionally,
keeping its pointer and checkpoint and adding a fresh fence value. Changing
the body changes the precondition even on stores with content-derived
version tokens. Recovery of an interrupted first publication writes a
standard generation-zero root with no pages or checkpoint at the fixed
`EMPTY` key. This immutable control belongs to the namespace, so a crash
before the conditional create or repeated takeovers still use one object.
Readers that only understand the original catalog pointer can follow it.
Regular publications never create this extra control. A publisher whose
lease expires during upload must resolve its staging keys before attempting
a new selection.
A delayed selection then loses its original
compare, including a create-if-absent. If selection wins the race, recovery
cannot install the fence and preserves the staged keys.

After fencing, recovery deletes only the abandoned transaction's exact keys
and conditionally replaces its marker with a released record. A delayed
cleanup cannot remove a newer publisher's marker. A live lease prevents
takeover. Selected roots remain readable throughout staging. No recovery
path needs bucket listing or a reachability scan.

For the [experimental object-only writer](../guides/embedded-runtime.md#interrupted-publications),
a pinned `PENDING` owns the five transaction keys while uploads are in
progress. Staging advances that marker by version before dispatching
`CURRENT`. Outstanding immutable creates require a durable exact key list
in `transactions/<id>/UNSETTLED` before relinquishing the marker or selecting
a retried upload. A selection fence cannot cancel a delayed immutable PUT.
An interrupted stage may require retaining the entire prefix. This mode
has no local replay source and always restarts on a fresh prefix.

Upgrade readers and recovery hosts before deploying 0.33 writers. Stop
older writers on the affected prefixes before switching over. Existing
trace and metric catalogs without a committed marker can reopen and acquire
one on their next append. Older clients can reject released markers or
fenced selections. The legacy manifest setting does not change this protocol.

`LocalObjectStore` implements these rules with synchronized temporary writes,
atomic rename, parent-directory synchronization, BLAKE3 verification, and a
filesystem update lock. The shipped Rust-native `S3ObjectStore` implements
immutable create, bounded GET, range GET, HEAD, exact-key delete, streaming
multipart upload, and conditional replacement using object version tokens. If
an object service cannot conditionally replace `CURRENT`, it is unsafe for this
catalog. A hard host failure can strand provider-internal, incomplete multipart
parts before an object key exists; configure the bucket's bounded
abort-incomplete-multipart lifecycle rule for those hidden parts. That rule is
not catalog garbage collection and must never expire completed catalog objects.

## Log repacking

An [explicitly enabled detached reader](../guides/embedded-runtime.md#optional-log-repacking-on-a-detached-reader)
can replace one immutable log group within its existing page. A bounded
sampler records partition, generation, sequence, observed payload bytes
and scan count. Contended or full samples may be dropped. Summary-only
hits contribute no payload observations. Cached scans count as scan work,
so these observations describe the bytes processed by the reader.

The worker projects up to 64 comparable future scans. Each pays for a
whole replacement payload even when the original scan selected only part
of its group. A trial must shrink the combined payload, index and manifest.
Projected scan savings must exceed the input group, page and marker reads, all
replacement bytes including page, root and both mutable controls, a
24-operation allowance including eventual deletes, and the extra storage
through staging and grace as a fraction of the remaining useful lifetime.
Set `minimum_billable_object_bytes` for a storage class with a size minimum.
The cost model applies the minimum separately to the payload, index,
manifest, catalog page, root and each mutable record. It charges the
difference above physical write bytes and applies the minimum to retained
copies during overlap. For example, three objects smaller than a 128 KiB
minimum incur 384 KiB of storage charges even when their total physical
size is only a few KiB. Scan work and reported bytes saved use physical
lengths. The default minimum is zero.
The worker reserves a full transaction lease before the grace deadline so
readers can acquire the old generation during upload. Groups
outside the reader's memory, page, retirement or recovery limits stay as
they are. A rejected trial can spend local work and reads but writes no
objects.

When a competing transaction still owns a marker, maintenance skips it.
The writer handles recovery of abandoned attempts separately.
The worker verifies frame checksums, restores packed templates, and uses
the ordinary log encoder. It checks summary coverage, row count, logical
and time bounds, and keeps the group sequence, checkpoint and block ID
frontier. The transaction rechecks the observed generation before claiming
`PENDING` and again under that claim. The usual `CURRENT` compare-and-swap
selects the replacement and records its predecessor's five retirement keys.
The optional `repacked` field on `CURRENT` allows an edge writer to adopt
the newer root after verifying ancestry, page coverage and the unchanged
frontier. A writer that lost its append acknowledgement can confirm the
exact retired root and unchanged coverage through a subsequent repack.
Byte-based retention recomputes its cutoff against the selected layout.
A changed logical checkpoint still fences the writer. All
coordination uses the object store. Recovery follows the same exact-key
transaction rules as append publication.

## Cold query path

A lookup over sealed data performs:

1. Read `CURRENT` and the selected root from the metadata SSD cache, refreshing
   only when its generation changes.
2. Prune root page references by offset and event-time bounds.
3. Read only candidate catalog pages.
4. Prune their group entries by the same coarse bounds.
5. Load each surviving group's `SLOGQIX2`/`SLOGQIZ2` query-index segment.
6. Intersect exact term and metadata postings and apply trigram rejection.
7. Range-read only selected compressed block extents through the payload SSD
   cache.
8. Verify the per-block checksum, decompress, selectively reconstruct
   candidate records, and run every exact residual predicate.

This preserves the existing hot/cold query compatibility contract. Catalog
and trigram collisions can only create extra reads; reconstruction and exact
filtering remain authoritative.

The low-level writer entry point `TelemetryObjectTier::open` recovers pending
work and expired references eagerly. Standalone and embedded stores first
inspect the catalog without modifying the archive. They defer cleanup until
the local source can write. Detached readers issue no requests per retired key.
A page is verified when its bounds are touched, a group manifest when
selected, and a full artifact when read. Verifying every referenced payload on
startup would turn process recovery into a petabyte scan. A separate
background auditor should continuously sample or sweep immutable objects
without blocking availability.

## SSD tier

Object storage remains the durable authority after publication. Local NVMe has
two roles:

- an unpublished write spool for newly sealed groups; and
- a recoverable range cache for already published objects.

After catalog selection a publisher can write the exact manifest and page
buffers to the control cache. It can also admit a verified staging file if
the file fits unused worker scratch and is at most 4 MiB. A fill stops at
a chunk boundary when an export is waiting. Optional fills skip objects
larger than 16 chunks or the read budget, never evict a demand entry and
never require a GET or HEAD. Writer mode disables these fills.

The cache keys an interval by the BLAKE3 digest of the key and immutable
version token, plus its absolute start and end offsets. A local integrity
header binds the payload to this identity. Invalid files are discarded and
fetched on demand. Older cache keys count against the SSD budget until
eviction but cannot satisfy reads. The durable catalog format is unchanged.

On a demand miss the reader writes a temporary file and atomically renames
it into the cache. It skips the file and directory syncs because the range
already exists in an immutable object. After a crash, a missing or incomplete
chunk costs another range read. Intact neighbors remain reusable. Explicit
imports and publisher warming still sync their files. This change leaves
WAL, object and catalog durability unchanged.

To bound bookkeeping for small ranges, the directory retains one entry per
2 KiB of configured raw RAM capacity, with a minimum of 64 slots and a
maximum of 262,144. The separate SSD byte limit includes framing. RAM
entries cost at least the smaller of 256 bytes and 1/64 of the raw budget.

Batched read methods accept ranges in ascending start order, including
overlaps. The total requested lengths, counting duplicates, must fit
`max_read_bytes` and the current read admission if smaller. Divide that
effective byte limit by 64 and clamp to 16 through 65,536 for the maximum
number of ranges. Native log readers split larger selections automatically.

Use `read_range_batch_with_metadata` to scan several results together. It
returns a `CachedRangeBatch` whose `get` and `iter` methods borrow byte slices.
The batch and the native frame cursor can share a response when the union
of fully covered ranges uses at least half of its bytes. Duplicates count
only once. Use `read_shared_ranges_with_metadata` to keep a range after
dropping its siblings. That method copies short slices when retaining them
would keep more than twice their length alive.

A sparse read can reuse part of a resident interval. Cold requests may join
across adjacent chunks up to the read limit, 64 chunks and 8 MiB (or one
chunk when larger). Within a chunk the cache can include small gaps, capped
at one eighth of the unique selected bytes and 64 KiB per GET. A full scan
can reuse aligned chunks across successive blocks. Each block still passes
its own checksum check before decoding.

Bounded log scans select frames by offset, tenant and time before reading
payloads. Counts can also discard frames with no matching index entries.
The smallest of the encoded block limit, control object limit, cache read
limit and active read reservation determines the working space. Up to a
quarter covers descriptors. Up to half covers retained index entries,
candidate row numbers and four times the encoded bytes for transfer,
assembly and cache copies.

With at least 16 MiB of working space, unlimited projections and indexed
count and ranking scans consider up to 4,096 frames in file order and
cap the second allowance at 40 MiB. Other windows use up to 512 frames
and 8 MiB. A contiguous selection can become one request up to 8 MiB,
including inside a timestamp interval. Each frame still passes its own
checksum before decoding. Once every slice has expired, the S3 reader can
reuse the allocation. Cache entries retain just their own bytes. Cached
islands split the request into the missing extents.

An isolated match reads only its frame. A frame that fits the individual
limits but exceeds the window budget follows the same single-frame path.
Unlimited S3 counts can use the [adaptive range planner](query.md#planning-s3-counts).
On the serial path a ranked selection with at least three gaps can join
them when at least a third of the bytes are selected. Serial counts require
the larger window, at least 64 KiB of selected bytes and at least half
the span selected. Each gap is at most 64 KiB and the mean gap is at most
16 KiB. Skipped bytes consume the same allowance as selected bytes. Tenant
and time exclusions close a dense window. Other selections use the sparse
range reader.

Unordered projections without a row limit or residual filters first
freeze every partition's published generation and high watermark.
Independent workers can read and decode those snapshots concurrently.
The consumer drains partitions in their original order. Each worker
hands off a single bounded batch and waits for its storage to return.
Closing the consumer interrupts outstanding S3 reads. The store releases
the worker slots after all workers have stopped.

Production should create at least two cache instances:

| Cache | Suggested policy |
| --- | --- |
| Metadata/index | Smaller chunks, protected capacity, long residency |
| Payload | 4 MiB chunks, large capacity, scan-resistant admission |

`read_range_with_metadata` accepts object size, version token, and BLAKE3
content digest already authenticated
by a group manifest, avoiding one remote HEAD request per block lookup.
`read_range` remains available when the caller has only an object key.

The current cache uses exact LRU for its bounded local directory. A later
high-concurrency implementation may replace only the admission/eviction data
structure with stripe-local TinyLFU; it must retain the same immutable cache
identity and integrity framing.

## Recovery and durability

There are three explicit durability states:

| State | Meaning |
| --- | --- |
| Stream durable | shard-stream has synchronized the source append |
| SSD staged | ShardTelemetry block, query index, and group files can be retried locally |
| Object durable | `CURRENT` selects a root that reaches every required immutable artifact |

An object-durable acknowledgement, when requested, must wait through the
`CURRENT` compare-and-swap. A local-durable acknowledgement may return after
the write spool is synchronized, with offload continuing in the owning worker.
The indexed watermark must never advance beyond the selected durability mode's
data and query index.

### Cold reader discovery

On a fresh local directory the bounded S3 reader first opens catalogs by
exact key. A selected nonzero checkpoint with no local stream establishes
that this source is detached. The reader can then skip empty namespaces in
subsequent topics. Writer profiles, existing local streams and empty archives
use exact probes. Discovery writes no directory and changes no acknowledgement
or recovery boundary.

Discovery is automatic on the default Amazon S3 endpoint. Custom endpoints,
including provider environment overrides, use exact probes by default. If
a custom endpoint guarantees strongly consistent listing, an embedded
application may opt in for that particular runtime with
`EmbeddedTelemetryRuntime::open_with_consistent_s3_listing(config)`.
A stale listing can hide a committed partition, even on a successful response.

For each physical shard and signal the reader makes a fresh, delimiter-scoped
`ListObjectsV2` request under its catalog topic prefix. This relies on strongly
consistent listing. A complete response establishes absence at the time of
the request. A later publication becomes visible on the next open. There is
no bucket-wide snapshot. Every occupied namespace still gets exact `CURRENT`
and `PENDING` checks, even on a historical shard. If `CURRENT` was initially
absent, the reader rechecks it after the pending probe to catch publication
between the two requests.

Discovery handles 8 to 128 logical partitions per signal, using a fixed
128-bit set and one XML page at a time. Each page allows 16 common prefixes
and at most 32 KiB of body data. The reader checks 256 KiB of available
catalog scratch first. It verifies multi-page results with a second pass
from the beginning, allowing up to eight pages per pass. A changed set,
invalid page, denied listing or unsupported provider triggers exact probes.
Smaller budgets and unsupported topologies also use exact probes. A failed
exact read still fails startup. Cancellation stops the outstanding request.

### Restart

On embedded or standalone restart:

1. Discover and open known catalogs without mutating the bucket.
   A selected signal root can serve reads immediately. The writer validates
   the latest `PENDING` record before mutating the archive.
2. Check the local source against the selected checkpoints. Keep detached
   sources read-only. Replay a matching local tail through the writer.
3. On writer flush, publication or retention, recheck any pending work.
   Preserve a selected transaction. Fence an expired, uncommitted signal
   selection before removing its exact keys. Preserve outstanding upload
   ownership and respect retirement grace and live readers.
4. Reconcile synchronized local spool groups against the selected root.
5. Retry unpublished groups idempotently.
6. Remove a local spool group and advance shard-stream's batch-aligned log start
   only after its catalog generation is selected.

Historical physical-shard ownership is part of the query coordinator's routing
metadata. A logical partition that moved between physical shards may have
catalogs in more than one shard namespace; the coordinator merges them by the
same durable offset and timestamp order used by hot queries.

The standalone memory plan reserves distinct recovery allowances for immutable
catalogs and the local sink journal. A catalog publication accounts for every
selected root and for either outcome of each unconfirmed `CURRENT` update.
The writer leaves the previous selection in place when the proposed publication
would exceed the restart allowance.

Each physical stripe limits the journal bytes still needed for replay. A full
stripe first tries to publish an already-indexed boundary and credits frames
only when the selected catalog covers their partition, placement sequence, and
offset. Work waiting on an unavailable object store remains pending in the
source stream. Recovery verifies covered legacy frames with fixed scratch.

An applied trace or metric batch can contain only duplicate records. When such
an advance needs no new payload, the verified physical owner of an affine
partition can record its durable checkpoint in `CURRENT` on the existing
immutable root. New payload groups absorb the checkpoint when they advance the
root. Writers must support the selected checkpoint when they
resume a catalog whose source WAL was reclaimed.

## Retention and deterministic reclamation

Retention is metadata first:

1. Build new immutable pages excluding groups wholly below the retention
   boundary.
2. Publish a new root and conditionally advance `CURRENT`.
3. Record every superseded exact key in the selected root with a reclamation
   deadline.
4. Wait for all in-process `CatalogLease` references and the configured
   cross-process reader grace period.
5. Delete the recorded group artifacts, manifests, superseded pages, and roots
   by exact key during bounded maintenance passes.
6. Evict matching SSD cache chunks opportunistically; correctness does not
   depend on immediate eviction.

An object-only append can spend longer than the reader grace in flight.
The immutable candidate records `owned_retirement_grace_millis` and leaves
each newly retired deadline at `u64::MAX`. The owner starts that interval
when it confirms selection. A cold opener starts it on observing the
selected root, even if its own cleanup policy has a shorter interval.
A subsequent publication carries forward the absolute deadlines for those
keys. Reopening before that publication can extend their protection.
Older readers that ignore the optional field leave those keys protected.

For embedded local-delete mode, the same catalog transaction also runs when a
partition exceeds its configured payload capacity, selecting the oldest
complete groups first. For embedded S3-archive mode, time retention is logical
on the device: old raw objects remain in S3, while the byte-bounded local cache
expels chunks as newer publications arrive.

Before either source WAL reclamation path advances, the embedded store folds
all metric points through the durable WAL into a local lifetime-rollup catalog
and atomically synchronizes it. Cumulative sums and histograms derive deltas
across snapshots and detect resets; gauges retain latest/min/max outcomes. A
decode, cardinality-limit, or persistence failure aborts reclamation without
advancing the rollup checkpoint, preventing both data loss and double counting
on retry.

Boundary groups remain intact until every block in them expires. Optional
compaction may rewrite a partially expired group under a new sequence, but it
must publish the replacement before removing the original. Legal hold is a
root-selection policy: held groups remain reachable regardless of the normal
time cutoff.

The newest group remains as a bounded checkpoint anchor even when every record
in it is older than the cutoff. Reclamation state is capped by
`max_retired_objects`; a writer fails closed rather than create an unbounded
delete backlog. `TelemetryObjectStore::delete` accepts only validated exact
keys, is idempotent, and is used by the ownership protocol itself. It never
lists a namespace and never infers liveness from object reachability.

## Worker integration

The worker-level integration mirrors shard-stream's pack offloader:

- one mutable group builder belongs to each shard worker;
- block compression, query-index construction, and local spool writes remain
  worker local;
- a group closes on target bytes, block count, explicit flush, or shutdown;
- publication runs in sequence order for each shard/partition namespace;
- backpressure is based on unpublished SSD spool bytes, never total retained
  object bytes; and
- local spool retention advances only from authoritative catalog generations.

`LogStripe::offload_indexed_groups` constructs append-aligned payload and query
artifacts, publishes them through `TelemetryObjectTier`, and releases resident frames
only after the new `CURRENT` generation is selected. On restart, catalog
checkpoints skip already-published recovery transactions. Queries load a group
index before payload and verify each selected frame checksum after range read.

After a complete append boundary is indexed, a stripe retains its exact durable
descriptors until required offload and checkpoint advancement succeed. A matching
retry republishes the existing resident blocks without re-indexing the append;
a changed descriptor at that boundary fails closed. This prevents a publication
outage from repeatedly sealing trace spans after their bounded recent retry state
has been evicted. The retained descriptors share the engine's pending payload
buffers and are cleared after success. They are process-local retry state; restart
continues to use the authoritative WAL and recovered catalog/journal checkpoints.
The sink checkpoint does not advance early to acknowledge failed publication.

The standalone binary ships both `LocalObjectStore` and the Rust-native
`S3ObjectStore`. The public `TelemetryObjectStore` trait remains the integration
point for other backends; adapters must preserve immutable create, bounded
reads, exact idempotent deletion, and conditional `CURRENT` replacement.

## Required operational metrics

At minimum, report these per shard and partition:

- staged and object-durable group sequence;
- unpublished SSD spool bytes and oldest spool age;
- group payload bytes, block count, and close reason;
- `CURRENT` generation and conditional-publication failures;
- catalog root/page/group cache hit rates;
- payload-cache hit bytes, miss bytes, evictions, and integrity failures;
- object PUT, GET, range-GET, HEAD, compare-and-swap, exact-delete, transferred
  bytes, and failure counts;
- startup LIST calls and, when S3 client recording is enabled, their retries
  and response body bytes;
- query pages and groups pruned before index fetch;
- index bytes fetched and blocks range-read per query;
- checksum, decompression, and reconstruction failures; and
- retention runs, retired groups/bytes/exact keys, and source offsets reclaimed.

Alerts should fire on a non-advancing object-durable sequence, spool growth
approaching its budget, repeated stale-writer failures, or any immutable object
checksum mismatch.
