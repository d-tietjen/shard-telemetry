//! Opt in only with an exclusive, disposable Amazon S3 bucket and a new run prefix.
//! The positive path uses one group per signal. CURRENT, EMPTY, and the
//! selected catalog account for the entire inventory. Never clean up on unwind.
use super::*;
use futures_util::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsAuthorizer};
use object_store::client::{
    HttpClient, HttpConnector, HttpRequest, HttpRequestBody, ReqwestConnector,
};
use object_store::path::Path;
use object_store::{ClientOptions, GetOptions, ObjectStore};
use serde::{Deserialize, Serialize};
use shard_telemetry::{
    AnalyticsColumn, AnalyticsScanOrder, AnalyticsScanRequest, CatalogPage, CatalogPointer,
    CatalogRoot, TierCheckpoint,
};
use std::collections::{BTreeMap, BTreeSet};
use std::env;

#[cfg(target_os = "linux")]
#[path = "live_s3/recovery.rs"]
mod recovery;

const SIGNALS: [(TelemetrySignal, u64); 3] = [
    (TelemetrySignal::Logs, 8),
    (TelemetrySignal::Traces, 1),
    (TelemetrySignal::Metrics, 1),
];
// Payload, index, manifest, page, root, CURRENT and EMPTY for each signal.
const INVENTORY_SIZE: usize = 7 * SIGNALS.len();
const MAX_KEYS: usize = INVENTORY_SIZE + 1;

fn destination() -> Result<S3ObjectStoreConfig> {
    if env::var("SHARD_TELEMETRY_S3_TEST_DISPOSABLE").as_deref() != Ok("1") {
        return Err("set SHARD_TELEMETRY_S3_TEST_DISPOSABLE=1 for a disposable bucket".into());
    }
    let bucket = env::var("SHARD_TELEMETRY_S3_TEST_BUCKET").map_err(|_| "missing test bucket")?;
    let region = env::var("SHARD_TELEMETRY_S3_TEST_REGION").map_err(|_| "missing test region")?;
    let prefix = env::var("SHARD_TELEMETRY_S3_TEST_PREFIX").map_err(|_| "missing run prefix")?;
    let label = |s: &str| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    if !label(&bucket) || !label(&region) {
        return Err("expected a dot-free bucket name and AWS region".into());
    }
    let (_, run) = prefix
        .rsplit_once('/')
        .ok_or("expected a dedicated parent prefix and run ID")?;
    if !prefix.split('/').all(|s| {
        !s.is_empty()
            && s.bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
    }) || run.len() != 32
        || !run.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(
            "use a fresh run prefix ending in / followed by 32 lowercase hex digits".into(),
        );
    }

    // The production builder reads AWS_* independently in each process.
    // Reject overrides before any credentials are resolved or requests sent.
    for (key, _) in env::vars_os() {
        let key = key.to_string_lossy().to_ascii_lowercase();
        if matches!(
            key.as_str(),
            "http_proxy"
                | "https_proxy"
                | "all_proxy"
                | "shard_telemetry_s3_test_endpoint"
                | "st_s3_client_observations"
                | "st_s3_read_observations"
        ) || key.starts_with("aws_container_")
            || (key.starts_with("aws_")
                && key.parse::<AmazonS3ConfigKey>().is_ok_and(|setting| {
                    use AmazonS3ConfigKey::*;
                    !matches!(
                        setting,
                        AccessKeyId
                            | SecretAccessKey
                            | Token
                            | Region
                            | DefaultRegion
                            | WebIdentityTokenFile
                            | RoleArn
                            | RoleSessionName
                    )
                }))
        {
            return Err(
                "remove AWS client and container overrides, proxies and local observation outputs"
                    .into(),
            );
        }
    }
    Ok(S3ObjectStoreConfig {
        bucket,
        region: Some(region),
        prefix,
        endpoint: None,
        allow_http: false,
        virtual_hosted_style: true,
    })
}

fn publication(writer: &ObjectWriter, now: u64) -> Result<shard_telemetry::ObjectWriterBatch<'_>> {
    let mut batch = writer.batch("demo")?;
    for i in 0..8 {
        batch.push_log(&line(now, i))?;
    }
    batch.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    batch.push_metric(&gauge(now, "queued", 42))?;
    Ok(batch)
}

fn selected(receipt: ObjectReceipt) {
    assert_eq!(receipt.rows(), 10);
    let reports = receipt.wait();
    assert_eq!(reports.len(), SIGNALS.len());
    for (signal, rows) in SIGNALS {
        let partition = TopicPartition::new(signal.topic_id(), LogicalPartitionId::new(0));
        assert!(reports.iter().any(|r| r.partition == partition
            && r.rows == rows
            && r.outcome
                == ObjectDisposition::Selected {
                    group_sequence: 0,
                    first_offset: 0,
                    next_offset: rows
                }));
    }
}

fn publish(s3: S3ObjectStoreConfig, now: u64) -> Result<()> {
    let writer = config(s3)
        .open()
        .map_err(|_| "could not open the signed S3 writer")?;
    assert!(writer.plan().charged_bytes() <= 64 << 20);
    let receipt = publication(&writer, now)?.submit()?;
    let status = writer.shutdown().wait()?;
    assert_eq!((status.confirmed, status.packs), (10, 3));
    assert_eq!((status.pending, status.refused, status.unknown), (0, 0, 0));
    selected(receipt);
    Ok(())
}

fn read_back(s3: S3ObjectStoreConfig, now: u64) -> Result<()> {
    let (reader, path) = object_reader(s3, now, "signed")?;
    let mut expected = typed_span(now);
    expected.stream_shard_id = ShardId::new(0);
    expected.record_ref = reference(TelemetrySignal::Traces, 0, 0);
    let trace = expected.trace_id.to_string();
    let span = expected.span_id.to_string();
    let mut request = AnalyticsScanRequest::new("demo");
    request.columns = vec![
        AnalyticsColumn::Partition,
        AnalyticsColumn::Offset,
        AnalyticsColumn::Timestamp,
        AnalyticsColumn::Message,
        AnalyticsColumn::TraceId,
        AnalyticsColumn::SpanId,
    ];
    request.order = Some(AnalyticsScanOrder::TimestampAscending);
    request.limit = Some(9);
    let mut count = 0;
    reader.scan_analytics(&request, &mut |rows| {
        for row in rows {
            assert_eq!((row.partition, row.offset), (0, count));
            assert_eq!(row.timestamp_unix_nanos, (now + count) as i64);
            assert_eq!(
                row.message.as_deref(),
                Some(format!("line {count}").as_str())
            );
            assert_eq!(row.trace_id.as_deref(), Some(trace.as_str()));
            assert_eq!(row.span_id.as_deref(), Some(span.as_str()));
            count += 1;
        }
        Ok(())
    })?;
    assert_eq!(count, 8);
    let spans = reader.query_traces(&TraceQuery {
        tenant: Arc::from("demo"),
        limit: 2,
        ..Default::default()
    })?;
    assert_eq!(spans, vec![expected]);
    let points = reader.query_metrics(&MetricQuery {
        tenant: Arc::from("demo"),
        limit: 2,
        ..Default::default()
    })?;
    assert_eq!(points, vec![gauge(now, "queued", 42)]);
    drop(reader);
    std::fs::remove_dir_all(path)?;
    Ok(())
}

struct Fixture {
    s3: S3ObjectStoreConfig,
    store: AmazonS3,
    http: HttpClient,
}

// Match the envelope too, so an unexpected XML document cannot prove absence.
#[derive(Deserialize)]
#[serde(rename_all_fields = "PascalCase")]
enum BucketReply {
    VersioningConfiguration { status: Option<String> },
    ListMultipartUploadsResult(EmptyUploads),
}

// Only an empty, ungrouped first page can prove absence. Reject Upload,
// CommonPrefixes and Delimiter elements even if their contents are empty.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct EmptyUploads {
    #[serde(rename = "@xmlns")]
    _namespace: Option<String>,
    bucket: String,
    prefix: String,
    max_uploads: usize,
    is_truncated: bool,
    key_marker: String,
    upload_id_marker: String,
    #[serde(default)]
    next_key_marker: String,
    #[serde(default)]
    next_upload_id_marker: String,
}

fn require_no_uploads(xml: &[u8], bucket: &str, prefix: &str) -> Result<()> {
    let BucketReply::ListMultipartUploadsResult(page) = decode(xml)? else {
        return Err("expected multipart upload listing".into());
    };
    if page.bucket != bucket
        || page.prefix != prefix
        || page.max_uploads != 1
        || page.is_truncated
        || !page.key_marker.is_empty()
        || !page.upload_id_marker.is_empty()
        || !page.next_key_marker.is_empty()
        || !page.next_upload_id_marker.is_empty()
    {
        return Err("incomplete or unexpected multipart upload listing".into());
    }
    Ok(())
}

// A successful SDK list can discard pagination and scope information. Accept
// one complete, unshifted ListObjectsV2 response for the exact run instead.
#[derive(Deserialize)]
enum Listing {
    ListBucketResult(Envelope),
}

// No delimiter, StartAfter or continuation token was requested. Reject those
// fields, CommonPrefixes and NextContinuationToken even on an empty page.
#[derive(Deserialize)]
#[serde(rename_all = "PascalCase", deny_unknown_fields)]
struct Envelope {
    #[serde(rename = "@xmlns")]
    _namespace: Option<String>,
    name: String,
    prefix: String,
    key_count: usize,
    max_keys: usize,
    is_truncated: bool,
    #[serde(default)]
    contents: Vec<Listed>,
}

#[derive(Deserialize)]
struct Listed {
    #[serde(rename = "Key")]
    key: String,
    #[serde(rename = "ETag")]
    tag: String,
}

fn decode<T: serde::de::DeserializeOwned>(xml: &[u8]) -> Result<T> {
    let mut decoder = quick_xml::de::Deserializer::from_reader(xml.trim_ascii());
    let reply = T::deserialize(&mut decoder).map_err(|_| "invalid S3 fixture response")?;
    if !decoder.is_empty() {
        return Err("trailing content in S3 fixture response".into());
    }
    Ok(reply)
}

type Inventory = BTreeMap<String, String>;

fn listing(xml: &[u8], bucket: &str, prefix: &str) -> Result<Inventory> {
    let Listing::ListBucketResult(page) = decode(xml)?;
    if page.name != bucket
        || page.prefix != prefix
        || page.max_keys != MAX_KEYS
        || page.key_count != page.contents.len()
        || page.key_count > INVENTORY_SIZE
        || page.is_truncated
    {
        return Err("incomplete or unexpected Amazon S3 listing".into());
    }
    let mut files = Inventory::new();
    for Listed { key, tag } in page.contents {
        let opaque = tag.strip_prefix('"').and_then(|s| s.strip_suffix('"'));
        if !key.starts_with(prefix)
            || !opaque.is_some_and(|s| {
                !s.is_empty() && s.bytes().all(|c| c.is_ascii_graphic() && c != b'"')
            })
            || files.insert(key, tag).is_some()
        {
            return Err("invalid run key, ETag or duplicate listing entry".into());
        }
    }
    Ok(files)
}

#[test]
fn multipart_listing_requires_an_empty_first_page() -> Result<()> {
    let empty = r#"<ListMultipartUploadsResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Bucket>fixture</Bucket><Prefix>run/</Prefix><MaxUploads>1</MaxUploads>
        <KeyMarker/><UploadIdMarker/><NextKeyMarker/><NextUploadIdMarker/>
        <IsTruncated>false</IsTruncated></ListMultipartUploadsResult>"#;
    let check = |xml: &str| require_no_uploads(xml.as_bytes(), "fixture", "run/");
    check(empty)?;
    check(&empty.replace("<NextKeyMarker/><NextUploadIdMarker/>", ""))?;
    for invalid in [
        empty.replace("<Bucket>fixture</Bucket>", ""),
        empty.replace("fixture", "other"),
        empty.replace("run/", "other/"),
        empty.replace("<KeyMarker/>", ""),
        empty.replace("<UploadIdMarker/>", ""),
        empty.replace("<MaxUploads>1</MaxUploads>", ""),
        empty.replace(">1<", ">2<"),
        empty.replace("false", "true"),
        empty.replace("<Bucket>", "<Upload><Key>run/object</Key></Upload><Bucket>"),
        empty.replace(
            "<Bucket>",
            "<CommonPrefixes><Prefix>run/sub/</Prefix></CommonPrefixes><Bucket>",
        ),
    ] {
        assert!(check(&invalid).is_err());
    }
    for marker in [
        "KeyMarker",
        "UploadIdMarker",
        "NextKeyMarker",
        "NextUploadIdMarker",
    ] {
        let shifted = empty.replace(
            &format!("<{marker}/>"),
            &format!("<{marker}>skip</{marker}>"),
        );
        assert!(check(&shifted).is_err());
    }
    Ok(())
}

#[test]
fn listing_requires_a_complete_run_inventory() -> Result<()> {
    let empty = r#"<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
        <Name>fixture</Name><Prefix>run/</Prefix><MaxKeys>22</MaxKeys>
        <KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>"#;
    let parse = |xml: &str| listing(xml.as_bytes(), "fixture", "run/");
    assert!(parse(empty)?.is_empty());
    let item = "<Contents><Key>run/object</Key><ETag>&quot;abc&quot;</ETag></Contents>";
    let full = empty.replace("<KeyCount>0", &format!("{item}<KeyCount>1"));
    assert_eq!(parse(&full)?["run/object"], r#""abc""#);
    for invalid in [
        empty.replace("ListBucketResult", "Error"),
        format!("{empty}<Error/>"),
        empty.replace("run/", "other/"),
        empty.replace("22", "21"),
        empty.replace("false", "true"),
        empty.replace("<KeyCount>0</KeyCount>", ""),
        empty.replace("<KeyCount>0", "<KeyCount>1"),
        empty.replace(
            "<Name>",
            "<NextContinuationToken>more</NextContinuationToken><Name>",
        ),
        empty.replace("<Name>", "<StartAfter>skip</StartAfter><Name>"),
        full.replace("run/object", "other/object"),
        full.replace("&quot;abc&quot;", "*"),
        full.replace("<KeyCount>1", &format!("{item}<KeyCount>2")),
    ] {
        assert!(parse(&invalid).is_err());
    }
    Ok(())
}

// JSON object order matters for the cursor proof. Preserve the wire order of
// the nested key and range fields. Only a non-null selected range is accepted.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayKey {
    id: [u8; 16],
    digest: [u8; 32],
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayRange {
    sequence: u64,
    first: u64,
    next: u64,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplayEntry {
    key: ReplayKey,
    selected: ReplayRange,
}

// Mirror the private diskless cursor's serialized proof fields. The proof is
// over this ordered tuple, not over CURRENT's JSON object or its S3 ETag.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WriterCursor {
    version: u8,
    archive: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    fence: Option<String>,
    owners: u16,
    generation: u64,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    initializing: bool,
    position: Option<TierCheckpoint>,
    entries: [Option<ReplayEntry>; 3],
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    staged: Vec<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    unsettled: Vec<String>,
    proof: [u8; 32],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CurrentWire {
    format_version: u8,
    generation: u64,
    root_key: String,
    root_bytes: u64,
    root_checksum: String,
    object_writer: WriterCursor,
}

fn cursor_proof(pointer: &CatalogPointer, cursor: &WriterCursor) -> Result<[u8; 32]> {
    let mut digest = blake3::Hasher::new();
    let fields = (
        pointer,
        cursor.version,
        &cursor.archive,
        cursor.owners,
        cursor.generation,
        &cursor.fence,
        cursor.position,
        &cursor.entries,
        &cursor.staged,
    );
    if !cursor.unsettled.is_empty() {
        serde_json::to_writer(&mut digest, &(fields, &cursor.unsettled))?;
    } else if cursor.initializing {
        serde_json::to_writer(&mut digest, &(fields, true))?;
    } else {
        serde_json::to_writer(&mut digest, &fields)?;
    }
    Ok(*digest.finalize().as_bytes())
}

#[derive(Clone, Copy)]
enum Submission {
    Unkeyed,
    Keyed { id: u128, generation: u64 },
}

impl Submission {
    fn matches(self, cursor: &WriterCursor, rows: u64) -> bool {
        match self {
            Self::Unkeyed => {
                cursor.generation == 1
                    && cursor.fence.is_none()
                    && cursor.entries.iter().all(Option::is_none)
            }
            Self::Keyed { id, generation } => {
                let [Some(entry), None, None] = &cursor.entries else {
                    return false;
                };
                let range = &entry.selected;
                let fenced = if generation == 1 {
                    cursor.fence.is_none()
                } else {
                    cursor.fence.as_ref().is_some_and(|fence| {
                        fence.len() == 32 && fence.bytes().all(|b| b.is_ascii_hexdigit())
                    })
                };
                fenced
                    && cursor.generation == generation
                    && entry.key.id == id.to_be_bytes()
                    && (range.sequence, range.first, range.next) == (0, 0, rows)
            }
        }
    }
}

fn current(
    bytes: &[u8],
    submission: Submission,
    rows: u64,
) -> Result<(CatalogPointer, WriterCursor)> {
    let wire: CurrentWire = serde_json::from_slice(bytes)?;
    let pointer = CatalogPointer {
        format_version: wire.format_version,
        generation: wire.generation,
        root_key: wire.root_key,
        root_bytes: wire.root_bytes,
        root_checksum: wire.root_checksum,
    };
    let cursor = wire.object_writer;
    // Resuming rotates the writer generation. The selected root must remain
    // generation one, with the original group and no outstanding claims.
    if pointer.format_version != 1
        || pointer.generation != 1
        || pointer.root_bytes == 0
        || cursor.version != 2
        || cursor.archive.len() != 32
        || !cursor.archive.bytes().all(|b| b.is_ascii_hexdigit())
        || cursor.owners != 1
        || cursor.initializing
        || !submission.matches(&cursor, rows)
        || !cursor.staged.is_empty()
        || !cursor.unsettled.is_empty()
        || cursor.proof != cursor_proof(&pointer, &cursor)?
    {
        return Err("CURRENT does not prove one settled selected group".into());
    }
    Ok((pointer, cursor))
}

fn checked_key(key: &str, namespace: &str, transaction: &str) -> Result<()> {
    let prefix = format!("{namespace}/transactions/{transaction}/");
    if !key.starts_with(&prefix)
        || !key.split('/').all(|part| {
            !matches!(part, "" | "." | "..")
                && part
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        })
    {
        return Err("selected object has an invalid transaction key".into());
    }
    Ok(())
}

fn checked_object(bytes: &[u8], length: u64, checksum: &str) -> Result<()> {
    if length == 0
        || bytes.len() as u64 != length
        || blake3::hash(bytes).to_hex().as_str() != checksum
    {
        return Err("selected catalog object has incorrect length or checksum".into());
    }
    Ok(())
}

fn take<const N: usize>(bytes: &[u8], offset: &mut usize) -> Result<[u8; N]> {
    let end = offset
        .checked_add(N)
        .ok_or("invalid compact manifest offset")?;
    let slice = bytes.get(*offset..end).ok_or("short compact manifest")?;
    *offset = end;
    Ok(slice.try_into()?)
}

// The writer emits the compact STGM v2 manifest. Its two artifact records
// carry the exact payload and index keys; the trailing block bytes are bound
// by the manifest checksum and their declared length.
fn artifact_keys(
    bytes: &[u8],
    group: &shard_telemetry::CatalogGroupEntry,
    topic: u128,
) -> Result<[String; 2]> {
    let (path, name) = group
        .manifest_key
        .rsplit_once('/')
        .ok_or("invalid manifest key")?;
    if name != format!("manifest-{}.bin", group.manifest_checksum) {
        return Err("unexpected manifest encoding".into());
    }
    let mut at = 0;
    if take::<8>(bytes, &mut at)? != *b"STGM\x02\0\0\0" {
        return Err("unexpected compact manifest magic".into());
    }
    let blocks = u32::from_le_bytes(take(bytes, &mut at)?);
    let artifacts = u32::from_le_bytes(take(bytes, &mut at)?);
    let block_bytes = u32::from_le_bytes(take(bytes, &mut at)?) as usize;
    let profiles = take::<1>(bytes, &mut at)?[0];
    let sequence = u64::from_le_bytes(take(bytes, &mut at)?);
    let placement = u64::from_le_bytes(take(bytes, &mut at)?);
    let offset = u64::from_le_bytes(take(bytes, &mut at)?);
    let shard = u32::from_le_bytes(take(bytes, &mut at)?);
    let partition = u32::from_le_bytes(take(bytes, &mut at)?);
    let bound_topic = u128::from_le_bytes(take(bytes, &mut at)?);
    let path_digest = take::<32>(bytes, &mut at)?;
    if blocks != group.block_count
        || artifacts != 2
        || profiles == 0
        || profiles as u32 > blocks
        || block_bytes == 0
        || sequence != group.group_sequence
        || (placement, offset)
            != (
                group.checkpoint.next_placement_sequence,
                group.checkpoint.next_offset,
            )
        || (shard, partition, bound_topic) != (0, 0, topic)
        || path_digest != *blake3::hash(path.as_bytes()).as_bytes()
    {
        return Err("compact manifest does not bind the selected group".into());
    }
    let mut keys = [String::new(), String::new()];
    let mut seen = [false; 2];
    for _ in 0..2 {
        let kind = take::<1>(bytes, &mut at)?[0];
        let name_len = take::<1>(bytes, &mut at)?[0] as usize;
        let length = u64::from_le_bytes(take(bytes, &mut at)?);
        let digest = blake3::Hash::from_bytes(take(bytes, &mut at)?).to_hex();
        let end = at
            .checked_add(name_len)
            .ok_or("invalid artifact name offset")?;
        let name_bytes = bytes.get(at..end).ok_or("short artifact name")?;
        at = end;
        let artifact_name = std::str::from_utf8(name_bytes)?;
        if kind > 1
            || seen[kind as usize]
            || length == 0
            || artifact_name.is_empty()
            || artifact_name.len() > 128
            || !artifact_name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'))
        {
            return Err("invalid compact manifest artifact".into());
        }
        seen[kind as usize] = true;
        let role = if kind == 0 { "payload" } else { "query-index" };
        keys[kind as usize] = format!("{path}/{role}-{artifact_name}-{digest}");
    }
    for _ in 0..profiles {
        let profile = take::<35>(bytes, &mut at)?;
        match profile[34] {
            0 => {}
            1 => {
                take::<16>(bytes, &mut at)?;
            }
            _ => return Err("invalid compact manifest profile".into()),
        }
    }
    if at
        .checked_add(block_bytes)
        .is_none_or(|end| end != bytes.len())
    {
        return Err("compact manifest length is invalid".into());
    }
    Ok(keys)
}

struct PartitionObjects {
    current: Vec<u8>,
    empty: Vec<u8>,
    root: Vec<u8>,
    page: Vec<u8>,
    manifest: Vec<u8>,
}

fn verify_partition(
    files: &Inventory,
    run: &str,
    signal: TelemetrySignal,
    rows: u64,
    objects: &PartitionObjects,
    submission: Submission,
) -> Result<(BTreeSet<String>, String)> {
    let topic = signal.topic_id().get();
    let namespace = format!("catalog/shard-0/topic-{topic:032x}/partition-0");
    let base = format!("{run}/{namespace}");
    let current_key = format!("{base}/CURRENT");
    let empty_key = format!("{base}/EMPTY");
    let (pointer, cursor) = current(&objects.current, submission, rows)?;
    let transaction = pointer
        .root_key
        .strip_prefix(&format!("{namespace}/transactions/"))
        .and_then(|rest| rest.split_once('/'))
        .map(|(id, _)| id)
        .ok_or("CURRENT root has no transaction")?;
    if transaction.len() != 32 || !transaction.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err("invalid selected transaction ID".into());
    }
    checked_key(&pointer.root_key, &namespace, transaction)?;
    checked_object(&objects.root, pointer.root_bytes, &pointer.root_checksum)?;
    let empty: CatalogRoot = serde_json::from_slice(&objects.empty)?;
    if empty.format_version != 1
        || empty.generation != 0
        || (empty.shard_id, empty.partition_id) != (0, 0)
        || empty.topic_id != topic.to_string()
        || empty.latest_checkpoint.is_some()
        || empty.next_block_id != 0
        || !empty.pages.is_empty()
        || !empty.retired_objects.is_empty()
        || objects.empty != serde_json::to_vec(&empty)?
    {
        return Err("noncanonical EMPTY root".into());
    }
    let root: CatalogRoot = serde_json::from_slice(&objects.root)?;
    if root.format_version != 1
        || root.generation != pointer.generation
        || (root.shard_id, root.partition_id) != (0, 0)
        || root.topic_id != topic.to_string()
        || root.pages.len() != 1
        || !root.retired_objects.is_empty()
        || root.latest_checkpoint != cursor.position
        || root.next_block_id == 0
        || root.next_block_id > rows
    {
        return Err("selected root has unexpected ownership or position".into());
    }
    let page_ref = &root.pages[0];
    checked_key(&page_ref.page_key, &namespace, transaction)?;
    checked_object(&objects.page, page_ref.page_bytes, &page_ref.page_checksum)?;
    if page_ref.page_sequence != 0
        || page_ref.group_count != 1
        || (page_ref.first_group_sequence, page_ref.last_group_sequence) != (0, 0)
        || (page_ref.first_offset, page_ref.last_offset) != (0, rows - 1)
        || page_ref.last_checkpoint
            != (TierCheckpoint {
                next_placement_sequence: 1,
                next_offset: rows,
            })
        || root.latest_checkpoint != Some(page_ref.last_checkpoint)
    {
        return Err("selected page reference does not cover the group".into());
    }
    let page: CatalogPage = serde_json::from_slice(&objects.page)?;
    if page.format_version != 1
        || page.page_sequence != 0
        || (page.shard_id, page.partition_id) != (0, 0)
        || page.topic_id != topic.to_string()
        || page.groups.len() != 1
    {
        return Err("selected page has unexpected groups".into());
    }
    let group = &page.groups[0];
    if group.group_sequence != 0
        || group.checkpoint != page_ref.last_checkpoint
        || (group.first_offset, group.last_offset) != (0, rows - 1)
        || group.block_count == 0
        || group.payload_bytes == 0
        || (
            group.min_timestamp_unix_nanos,
            group.max_timestamp_unix_nanos,
        ) != (
            page_ref.min_timestamp_unix_nanos,
            page_ref.max_timestamp_unix_nanos,
        )
        || (group.min_signal_identity, group.max_signal_identity)
            != (page_ref.min_signal_identity, page_ref.max_signal_identity)
        || group.correlation_filter != page_ref.correlation_filter
    {
        return Err("selected group does not cover the expected rows".into());
    }
    checked_key(&group.manifest_key, &namespace, transaction)?;
    checked_object(
        &objects.manifest,
        group.manifest_bytes,
        &group.manifest_checksum,
    )?;
    let artifacts = artifact_keys(&objects.manifest, group, topic)?;
    let mut owned = BTreeSet::new();
    for key in [
        &pointer.root_key,
        &page_ref.page_key,
        &group.manifest_key,
        &artifacts[0],
        &artifacts[1],
    ] {
        checked_key(key, &namespace, transaction)?;
        owned.insert(format!("{run}/{key}"));
    }
    owned.insert(current_key.clone());
    owned.insert(empty_key);
    if owned.len() != 7 || !owned.iter().all(|key| files.contains_key(key)) {
        return Err("selected objects are absent from inventory".into());
    }
    Ok((owned, cursor.archive))
}

type Snapshot = BTreeMap<String, (String, Vec<u8>)>;

fn verify_snapshot(snapshot: &Snapshot, run: &str) -> Result<()> {
    let files: Inventory = snapshot
        .iter()
        .map(|(key, (tag, _))| (key.clone(), tag.clone()))
        .collect();
    if files.len() != INVENTORY_SIZE {
        return Err("unexpected run inventory size".into());
    }
    let body = |key: &str| -> Result<Vec<u8>> {
        Ok(snapshot
            .get(key)
            .ok_or("catalog object absent from inventory")?
            .1
            .clone())
    };
    let mut owned = BTreeSet::new();
    let mut archive = None;
    for (signal, rows) in SIGNALS {
        let topic = signal.topic_id().get();
        let namespace = format!("catalog/shard-0/topic-{topic:032x}/partition-0");
        let base = format!("{run}/{namespace}");
        let current_body = body(&format!("{base}/CURRENT"))?;
        let (pointer, _) = current(&current_body, Submission::Unkeyed, rows)?;
        let empty = body(&format!("{base}/EMPTY"))?;
        let root = body(&format!("{run}/{}", pointer.root_key))?;
        let root_view: CatalogRoot = serde_json::from_slice(&root)?;
        let page_key = &root_view
            .pages
            .first()
            .ok_or("selected root has no page")?
            .page_key;
        let page = body(&format!("{run}/{page_key}"))?;
        let page_view: CatalogPage = serde_json::from_slice(&page)?;
        let manifest_key = &page_view
            .groups
            .first()
            .ok_or("selected page has no group")?
            .manifest_key;
        let manifest = body(&format!("{run}/{manifest_key}"))?;
        let objects = PartitionObjects {
            current: current_body,
            empty,
            root,
            page,
            manifest,
        };
        let (keys, identity) =
            verify_partition(&files, run, signal, rows, &objects, Submission::Unkeyed)?;
        if archive.as_ref().is_some_and(|prior| prior != &identity) {
            return Err("signal partitions belong to different writer archives".into());
        }
        archive = Some(identity);
        if !keys.iter().all(|key| owned.insert(key.clone())) {
            return Err("duplicate selected ownership".into());
        }
    }
    if !owned.iter().eq(files.keys()) {
        return Err("unexpected run inventory".into());
    }
    Ok(())
}

#[test]
fn settled_loopback_inventory_requires_exact_ownership() -> Result<()> {
    let server = endpoint::Server::start(endpoint::Behavior::default())?;
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let output = Command::new(env::current_exe()?)
        .env_clear()
        .env("AWS_SKIP_SIGNATURE", "true")
        .env(
            "ST_LOOPBACK_ENDPOINT",
            server
                .config
                .endpoint
                .as_deref()
                .ok_or("loopback endpoint")?,
        )
        .env("ST_LOOPBACK_NOW", now.to_string())
        .args([
            "--ignored",
            "--exact",
            "live_s3::loopback_publish_child",
            "--nocapture",
        ])
        .output()?;
    assert!(
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("loopback publication completed"),
        "loopback writer publication failed"
    );
    let snapshot = server.backend.inventory_bodies()?;
    let run = &server.config.prefix;
    verify_snapshot(&snapshot, run)?;

    let mut foreign = snapshot.clone();
    let selected = foreign
        .keys()
        .find(|key| key.ends_with("/EMPTY"))
        .ok_or("missing EMPTY")?
        .clone();
    let object = foreign.remove(&selected).ok_or("missing EMPTY")?;
    foreign.insert(format!("{run}/foreign/EMPTY"), object);
    assert!(verify_snapshot(&foreign, run).is_err(), "foreign ownership");

    let mut extra = snapshot.clone();
    extra.insert(
        format!("{run}/foreign/object"),
        ("\"other\"".into(), vec![1]),
    );
    assert!(verify_snapshot(&extra, run).is_err(), "extra ownership");

    let current_key = snapshot
        .keys()
        .find(|key| key.ends_with("/CURRENT"))
        .ok_or("missing CURRENT")?
        .clone();
    for (field, value) in [
        ("staged", serde_json::json!([{"owned_objects": []}])),
        (
            "unsettled",
            serde_json::json!(["0123456789abcdef0123456789abcdef"]),
        ),
        ("initializing", serde_json::json!(true)),
    ] {
        let mut interrupted = snapshot.clone();
        let body = &mut interrupted
            .get_mut(&current_key)
            .ok_or("missing CURRENT")?
            .1;
        let mut pointer: serde_json::Value = serde_json::from_slice(body)?;
        pointer["object_writer"][field] = value;
        *body = serde_json::to_vec(&pointer)?;
        assert!(
            verify_snapshot(&interrupted, run).is_err(),
            "unfinished ownership"
        );
    }
    let mut bad_proof = snapshot.clone();
    let body = &mut bad_proof.get_mut(&current_key).ok_or("missing CURRENT")?.1;
    let mut pointer: serde_json::Value = serde_json::from_slice(body)?;
    let first = pointer["object_writer"]["proof"][0]
        .as_u64()
        .ok_or("proof byte")?;
    pointer["object_writer"]["proof"][0] = serde_json::json!(first ^ 1);
    *body = serde_json::to_vec(&pointer)?;
    assert!(verify_snapshot(&bad_proof, run).is_err(), "unbound CURRENT");
    Ok(())
}

#[test]
#[ignore = "child process of live_s3::settled_loopback_inventory_requires_exact_ownership"]
fn loopback_publish_child() -> Result<()> {
    let endpoint = env::var("ST_LOOPBACK_ENDPOINT")?;
    let now = env::var("ST_LOOPBACK_NOW")?.parse()?;
    publish(
        S3ObjectStoreConfig {
            bucket: "benchmark".into(),
            region: Some("us-east-1".into()),
            prefix: "fixture".into(),
            endpoint: Some(endpoint),
            allow_http: true,
            virtual_hosted_style: false,
        },
        now,
    )?;
    println!("loopback publication completed");
    Ok(())
}

#[derive(PartialEq, Eq)]
struct Verified {
    files: Inventory,
    archive: String,
    digest: Option<[u8; 32]>,
    fences: Vec<Option<String>>,
}

impl Fixture {
    fn open(s3: S3ObjectStoreConfig) -> Result<Self> {
        let store = AmazonS3Builder::from_env()
            .with_region(s3.region.as_deref().expect("explicit region"))
            .with_bucket_name(&s3.bucket)
            .with_virtual_hosted_style_request(true)
            .with_allow_http(false)
            .with_skip_signature(false)
            .build()
            .map_err(|_| "check AWS workload credentials and S3 configuration")?;
        let http = ReqwestConnector::default().connect(&ClientOptions::new())?;
        Ok(Self { s3, store, http })
    }

    // Use the same credential provider for bucket checks and conditional
    // deletes, which are outside the generic object store interface.
    async fn request(&self, suffix: &str, etag: Option<&str>) -> Result<Vec<u8>> {
        let region = self.s3.region.as_deref().expect("explicit region");
        let mut req = HttpRequest::new(HttpRequestBody::empty());
        *req.uri_mut() = format!(
            "https://{}.s3.{region}.amazonaws.com/{suffix}",
            self.s3.bucket
        )
        .parse()?;
        if let Some(tag) = etag {
            *req.method_mut() = axum::http::Method::DELETE;
            req.headers_mut().insert("if-match", tag.parse()?);
        }
        let credentials = self
            .store
            .credentials()
            .get_credential()
            .await
            .map_err(|_| "no AWS workload credentials available for signed S3 access")?;
        AwsAuthorizer::new(&credentials, "s3", region)
            .try_authorize(&mut req, None)
            .map_err(|_| "could not sign S3 request")?;
        let response = self
            .http
            .execute(req)
            .await
            .map_err(|_| "S3 HTTPS request failed")?;
        if response.status().as_u16() != if etag.is_some() { 204 } else { 200 } {
            return Err(format!(
                "S3 returned {}. Check credentials, region, permissions and object ownership",
                response.status()
            )
            .into());
        }
        let mut stream = response.into_body().bytes_stream();
        let mut body = Vec::new();
        while let Some(chunk) = stream
            .try_next()
            .await
            .map_err(|_| "could not read S3 response")?
        {
            if chunk.len() > (128 << 10) - body.len() {
                return Err("oversized S3 fixture response".into());
            }
            body.extend_from_slice(&chunk);
        }
        Ok(body)
    }

    async fn inventory(&self) -> Result<Inventory> {
        let versioning = self.request("?versioning", None).await?;
        let BucketReply::VersioningConfiguration { status: None } = decode(&versioning)? else {
            return Err("test bucket must never have had versioning enabled".into());
        };
        let prefix = format!("{}/", self.s3.prefix);
        let uploads = self
            .request(&format!("?uploads&max-uploads=1&prefix={prefix}"), None)
            .await?;
        require_no_uploads(&uploads, &self.s3.bucket, &prefix)?;
        let query = format!("?list-type=2&max-keys={MAX_KEYS}&prefix={prefix}");
        listing(&self.request(&query, None).await?, &self.s3.bucket, &prefix)
    }

    async fn read_bytes(&self, files: &Inventory, key: &str) -> Result<Vec<u8>> {
        let tag = files
            .get(key)
            .ok_or("catalog object absent from inventory")?;
        let options = GetOptions {
            if_match: Some(tag.clone()),
            ..Default::default()
        };
        let object = self
            .store
            .get_opts(&Path::from(key), options)
            .await
            .map_err(|_| "catalog GET failed")?;
        if object.meta.version.is_some() || object.meta.e_tag.as_ref() != Some(tag) {
            return Err("catalog version changed during inspection".into());
        }
        if object.meta.size > 128 << 10 {
            return Err("oversized S3 catalog object".into());
        }
        let body = object.bytes().await.map_err(|_| "catalog read failed")?;
        Ok(body.to_vec())
    }

    async fn inspect(&self, submission: Submission) -> Result<Verified> {
        // All checks precede the first delete. An unresolved retry or staged
        // claim stays under CURRENT and is never safe to infer from listing.
        let files = self.inventory().await?;
        assert_eq!(files.len(), INVENTORY_SIZE, "unexpected run inventory");
        let mut owned = BTreeSet::new();
        let mut archive = None;
        let mut fences = Vec::new();
        let mut digest = None;
        for (signal, rows) in SIGNALS {
            let topic = signal.topic_id().get();
            let ns = format!("catalog/shard-0/topic-{topic:032x}/partition-0");
            let base = format!("{}/{ns}", self.s3.prefix);
            let current_body = self.read_bytes(&files, &format!("{base}/CURRENT")).await?;
            let (pointer, cursor) = current(&current_body, submission, rows)?;
            fences.push(cursor.fence);
            if let Some(entry) = &cursor.entries[0]
                && *digest.get_or_insert(entry.key.digest) != entry.key.digest
            {
                return Err("different replay digests across partitions".into());
            }
            let empty = self.read_bytes(&files, &format!("{base}/EMPTY")).await?;
            let root = self
                .read_bytes(&files, &format!("{}/{}", self.s3.prefix, pointer.root_key))
                .await?;
            checked_object(&root, pointer.root_bytes, &pointer.root_checksum)?;
            let root_view: CatalogRoot = serde_json::from_slice(&root)?;
            let page_ref = root_view.pages.first().ok_or("selected root has no page")?;
            let page = self
                .read_bytes(&files, &format!("{}/{}", self.s3.prefix, page_ref.page_key))
                .await?;
            checked_object(&page, page_ref.page_bytes, &page_ref.page_checksum)?;
            let page_view: CatalogPage = serde_json::from_slice(&page)?;
            let group = page_view
                .groups
                .first()
                .ok_or("selected page has no group")?;
            let manifest = self
                .read_bytes(
                    &files,
                    &format!("{}/{}", self.s3.prefix, group.manifest_key),
                )
                .await?;
            let objects = PartitionObjects {
                current: current_body,
                empty,
                root,
                page,
                manifest,
            };
            let (keys, identity) =
                verify_partition(&files, &self.s3.prefix, signal, rows, &objects, submission)?;
            if archive.as_ref().is_some_and(|prior| prior != &identity) {
                return Err("signal partitions belong to different writer archives".into());
            }
            archive = Some(identity);
            if !keys.iter().all(|key| owned.insert(key.clone())) {
                return Err("duplicate selected ownership".into());
            }
        }
        assert!(owned.iter().eq(files.keys()), "unexpected run inventory");
        assert!(
            self.inventory().await? == files,
            "run changed during verification"
        );
        Ok(Verified {
            files,
            archive: archive.ok_or("missing archive")?,
            digest,
            fences,
        })
    }

    async fn cleanup(&self, verified: Verified) -> Result<()> {
        let files = verified.files;
        assert!(
            self.inventory().await? == files,
            "run changed before cleanup"
        );
        // Stop on the first failed conditional delete. CURRENT is the final
        // ownership record removed from each namespace.
        for current in [false, true] {
            for (key, tag) in &files {
                if key.ends_with("/CURRENT") == current {
                    self.request(key, Some(tag)).await?;
                }
            }
        }
        assert!(self.inventory().await?.is_empty(), "S3 cleanup incomplete");
        Ok(())
    }
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "child process of live_s3::signed_roundtrip"]
fn signed_child() -> Result<()> {
    let s3 = destination()?;
    match (
        env::var("ST_S3_PUBLISH_TIME"),
        env::var("ST_S3_VERIFY_TIME"),
    ) {
        (Ok(t), Err(env::VarError::NotPresent)) => {
            assert_eq!(env::current_dir()?, std::fs::canonicalize("/proc/self")?);
            let fixture = Fixture::open(s3.clone())?;
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            assert!(runtime.block_on(fixture.inventory())?.is_empty());
            publish(s3, t.parse()?)?;
        }
        (Err(env::VarError::NotPresent), Ok(t)) => read_back(s3, t.parse()?)?,
        _ => return Err("run live_s3::signed_roundtrip directly".into()),
    }
    println!("signed S3 child completed");
    Ok(())
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "requires explicit disposable Amazon S3 bucket, region, run prefix and workload identity"]
fn signed_roundtrip() -> Result<()> {
    signed_run(false)
}

#[test]
#[cfg(target_os = "linux")]
#[ignore = "requires explicit disposable Amazon S3 bucket, region, run prefix and workload identity"]
fn signed_recovery() -> Result<()> {
    signed_run(true)
}

#[cfg(target_os = "linux")]
fn signed_run(recover: bool) -> Result<()> {
    if env::var_os("ST_S3_PUBLISH_TIME").is_some() || env::var_os("ST_S3_VERIFY_TIME").is_some() {
        return Err(
            "unset ST_S3_PUBLISH_TIME and ST_S3_VERIFY_TIME before starting the test".into(),
        );
    }
    let fixture = Fixture::open(destination()?)?;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    assert!(
        runtime.block_on(fixture.inventory())?.is_empty(),
        "run prefix must be empty"
    );
    // Keep provider errors, request details and environment values out of logs.
    let now = u64::try_from(SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos())?;
    let child = || -> Result<Command> {
        let mut c = Command::new(env::current_exe()?);
        c.args([
            "--ignored",
            "--exact",
            "live_s3::signed_child",
            "--nocapture",
        ]);
        Ok(c)
    };
    let completed = |output: &std::process::Output| {
        output.status.success()
            && String::from_utf8_lossy(&output.stdout).contains("signed S3 child completed")
    };
    let (submission, prior) = if recover {
        let verified = recovery::exercise(&fixture, &runtime, now)?;
        (recovery::FINAL, Some(verified))
    } else {
        let writer = child()?
            .current_dir("/proc/self")
            .env("HOME", "/proc/self")
            .env("TMPDIR", "/proc/self")
            .env("ST_S3_PUBLISH_TIME", now.to_string())
            .output()?;
        assert!(
            completed(&writer),
            "signed publication failed. Preserve the run prefix for reconciliation"
        );
        (Submission::Unkeyed, None)
    };
    let tmp = env::temp_dir().join(format!("s3-reader-{}-{now}", std::process::id()));
    std::fs::create_dir(&tmp)?;
    let reader = child()?
        .env("TMPDIR", &tmp)
        .env("ST_S3_VERIFY_TIME", now.to_string())
        .output();
    std::fs::remove_dir_all(&tmp)?;
    assert!(
        completed(&reader?),
        "fresh reader failed. Preserve the run prefix"
    );
    let verified = runtime.block_on(fixture.inspect(submission))?;
    assert!(
        prior.is_none_or(|before| before == verified),
        "inventory changed during readback. Preserve the run prefix"
    );
    runtime.block_on(fixture.cleanup(verified))?;
    eprintln!(
        "Amazon S3 verified 8 logs, 1 span and 1 gauge in 3 selected groups. Run prefix empty."
    );
    Ok(())
}
