//! Opt in only with an exclusive, disposable Amazon S3 bucket and a new run prefix.
//! The positive path uses one group per signal so the three committed transaction
//! markers account for the entire inventory. Never clean up on unwind.
use super::*;
use futures_util::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder, AmazonS3ConfigKey, AwsAuthorizer};
use object_store::client::{
    HttpClient, HttpConnector, HttpRequest, HttpRequestBody, ReqwestConnector,
};
use object_store::path::Path;
use object_store::{ClientOptions, GetOptions, ObjectStore};
use serde::Deserialize;
use shard_telemetry::{
    AnalyticsColumn, AnalyticsScanOrder, AnalyticsScanRequest, CatalogPointer, CatalogRoot,
};
use std::collections::{BTreeMap, BTreeSet};
use std::env;

const SIGNALS: [(TelemetrySignal, u64); 3] = [
    (TelemetrySignal::Logs, 8),
    (TelemetrySignal::Traces, 1),
    (TelemetrySignal::Metrics, 1),
];
// Payload, index, manifest, page, root, CURRENT and PENDING for each signal.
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

fn publish(s3: S3ObjectStoreConfig, now: u64) -> Result<()> {
    let writer = config(s3)
        .open()
        .map_err(|_| "could not open the signed S3 writer")?;
    assert!(writer.plan().charged_bytes() <= 64 << 20);
    let mut batch = writer.batch("demo")?;
    for i in 0..8 {
        batch.push_log(&line(now, i))?;
    }
    batch.push_span(OtlpSpanEvent::from_durable(&typed_span(now))?)?;
    batch.push_metric(&gauge(now, "queued", 42))?;
    let receipt = batch.submit()?;
    assert_eq!(receipt.rows(), 10);
    let status = writer.shutdown().wait()?;
    assert_eq!((status.confirmed, status.packs), (10, 3));
    assert_eq!((status.pending, status.refused, status.unknown), (0, 0, 0));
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

    async fn read<T: serde::de::DeserializeOwned>(
        &self,
        files: &Inventory,
        key: &str,
    ) -> Result<T> {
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
        let body = object.bytes().await.map_err(|_| "catalog read failed")?;
        serde_json::from_slice(&body).map_err(|_| "invalid catalog object".into())
    }

    async fn cleanup(&self) -> Result<()> {
        #[derive(Deserialize)]
        struct Marker {
            target_generation: u64,
            target_root_key: String,
            transaction_id: String,
            owned_settled: bool,
            #[serde(default)]
            owned_uploads: bool,
            #[serde(default)]
            released: bool,
            owned_objects: [String; 5],
        }

        // All checks precede the first delete. A successful publication can
        // still have an unresolved retry, recorded under UNSETTLED.
        let files = self.inventory().await?;
        assert_eq!(files.len(), INVENTORY_SIZE, "unexpected run inventory");
        let mut owned = BTreeSet::new();
        for (signal, rows) in SIGNALS {
            let topic = signal.topic_id().get();
            let ns = format!("catalog/shard-0/topic-{topic:032x}/partition-0");
            let base = format!("{}/{ns}", self.s3.prefix);
            let current = format!("{base}/CURRENT");
            let pending = format!("{base}/PENDING");
            let pointer: CatalogPointer = self.read(&files, &current).await?;
            let marker: Marker = self.read(&files, &pending).await?;
            assert!(marker.owned_settled && !marker.owned_uploads && !marker.released);
            assert!(
                marker.transaction_id.len() == 32
                    && marker.transaction_id.bytes().all(|b| b.is_ascii_hexdigit())
            );
            assert!(pointer.generation == 1 && pointer.generation == marker.target_generation);
            assert!(pointer.root_key == marker.target_root_key);
            assert!(marker.owned_objects.contains(&pointer.root_key));
            let txn = format!("{ns}/transactions/{}/", marker.transaction_id);
            for key in marker.owned_objects {
                assert!(key.starts_with(&txn) && !key.ends_with("/UNSETTLED"));
                assert!(key.split('/').all(|part| {
                    !matches!(part, "" | "." | "..")
                        && part
                            .bytes()
                            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'.' | b'-' | b'_'))
                }));
                assert!(owned.insert(format!("{}/{key}", self.s3.prefix)));
            }
            owned.extend([current, pending]);
            let root: CatalogRoot = self
                .read(&files, &format!("{}/{}", self.s3.prefix, pointer.root_key))
                .await?;
            assert_eq!(root.generation, pointer.generation);
            assert_eq!((root.shard_id, root.partition_id), (0, 0));
            assert_eq!(root.topic_id, topic.to_string());
            assert_eq!(root.pages.len(), 1);
            let page = &root.pages[0];
            assert_eq!(page.group_count, 1);
            assert_eq!((page.first_offset, page.last_offset), (0, rows - 1));
            assert_eq!(page.last_checkpoint.next_offset, rows);
            assert_eq!(
                (page.first_group_sequence, page.last_group_sequence),
                (0, 0)
            );
        }
        assert!(owned.iter().eq(files.keys()), "unexpected run inventory");
        assert!(
            self.inventory().await? == files,
            "run changed during verification"
        );
        // Stop on the first failed delete. Keep every PENDING record until all
        // its immutable objects are gone so a partial cleanup retains ownership.
        for markers in [false, true] {
            for (key, tag) in &files {
                if key.ends_with("/PENDING") == markers {
                    self.request(key, Some(tag)).await?;
                }
            }
        }
        assert!(self.inventory().await?.is_empty(), "S3 cleanup incomplete");
        Ok(())
    }
}

#[test]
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
#[ignore = "requires explicit disposable Amazon S3 bucket, region, run prefix and workload identity"]
fn signed_roundtrip() -> Result<()> {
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
    let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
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
    runtime.block_on(fixture.cleanup())?;
    eprintln!(
        "Amazon S3 verified 8 logs, 1 span and 1 gauge in 3 selected groups. Run prefix empty."
    );
    Ok(())
}
