//! Exercise real S3 request construction, XML handling and startup against
//! deterministic catalog publication interleavings on loopback.

use super::*;
use crate::tier::{
    CatalogStartup, ObjectTierConfig, SharedTelemetryObjectStore, catalog_namespace,
};
use serde_json::json;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Fixture {
    Publish,
    Paged,
    InsertBehindCursor,
    NoList,
    BrokenFallback,
    MissingToken,
    ShiftedRange,
    DuplicatePrefix,
    WrongCount,
    NoncanonicalPartition,
    OutsideMask,
    UnexpectedObject,
    TooManyPages,
    WrongScope,
    Oversized,
    BrokenHead,
    ActiveLease,
    Empty,
}

fn partition(id: u32) -> TopicPartition {
    TopicPartition::new(
        TelemetrySignal::Logs.topic_id(),
        LogicalPartitionId::new(id),
    )
}

fn listing(request: &Request) -> bool {
    request.path.contains("list-type=2")
}

impl Fixture {
    fn page(self, stream: &mut TcpStream, request: &Request, number: usize) -> Result<(), String> {
        assert_eq!(request.method, "GET");
        let (_, query) = request.path.split_once('?').expect("ListObjectsV2 query");
        let fields = form_urlencoded::parse(query.as_bytes()).collect::<BTreeMap<_, _>>();
        let mut prefix = format!(
            "writer/{}",
            catalog_namespace(ShardId::new(7), partition(0))
        );
        prefix.truncate(prefix.rfind('/').expect("topic boundary") + 1);
        assert_eq!(fields["prefix"], prefix);
        assert_eq!(fields["delimiter"], "/");
        assert_eq!(fields["max-keys"], "16");
        match self {
            Self::NoList | Self::BrokenFallback => {
                return respond(stream, "403 Forbidden", &[], b"<Error/>");
            }
            Self::Oversized => return respond(stream, "200 OK", &[], &vec![b' '; 32769]),
            Self::WrongScope => prefix.push_str("other/"),
            _ => {}
        }
        if self == Self::ShiftedRange {
            let xml = format!(
                "<ListBucketResult><Prefix>{prefix}</Prefix><Delimiter>/</Delimiter>\
                 <MaxKeys>16</MaxKeys><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated>\
                 <StartAfter>{prefix}partition-6/</StartAfter></ListBucketResult>"
            );
            return respond(stream, "200 OK", &[], xml.as_bytes());
        }
        let previous = fields.get("continuation-token");
        if self == Self::TooManyPages {
            let prior = if number == 1 {
                assert!(previous.is_none());
                String::new()
            } else {
                let token = format!("page-{}", number - 1);
                assert_eq!(previous.expect("next page"), &token);
                format!("<ContinuationToken>{token}</ContinuationToken>")
            };
            let xml = format!(
                "<ListBucketResult><Prefix>{prefix}</Prefix><Delimiter>/</Delimiter>\
                 <MaxKeys>16</MaxKeys><KeyCount>1</KeyCount><IsTruncated>true</IsTruncated>\
                 {prior}<NextContinuationToken>page-{number}</NextContinuationToken>\
                 <CommonPrefixes><Prefix>{prefix}partition-{number}/</Prefix></CommonPrefixes>\
                 </ListBucketResult>"
            );
            return respond(stream, "200 OK", &[], xml.as_bytes());
        }
        let paged = matches!(self, Self::Paged | Self::InsertBehindCursor);
        let more = (paged && number % 2 == 1) || self == Self::MissingToken;
        assert_eq!(previous.is_some(), paged && !more);
        let ids: &[u32] = if self == Self::DuplicatePrefix {
            &[4, 4]
        } else if self == Self::InsertBehindCursor && number == 1 {
            &[4]
        } else if more {
            &[1, 4]
        } else if previous.is_some() {
            &[6]
        } else {
            &[1, 4, 6]
        };
        let mut xml = format!(
            "<ListBucketResult><Prefix>{prefix}</Prefix><Delimiter>/</Delimiter>\
             <MaxKeys>16</MaxKeys><KeyCount>{}</KeyCount><IsTruncated>{more}</IsTruncated>",
            ids.len(),
        );
        if let Some(token) = previous {
            assert_eq!(token, "cursor+/=");
            xml.push_str("<ContinuationToken>cursor+/=</ContinuationToken>");
        }
        if more && self != Self::MissingToken {
            xml.push_str("<NextContinuationToken>cursor+/=</NextContinuationToken>");
        }
        for id in ids {
            xml.push_str(&format!(
                "<CommonPrefixes><Prefix>{prefix}partition-{id}/</Prefix></CommonPrefixes>"
            ));
        }
        match self {
            Self::WrongCount => xml = xml.replace("<KeyCount>3", "<KeyCount>2"),
            Self::NoncanonicalPartition => xml = xml.replace("partition-1/", "partition-01/"),
            Self::OutsideMask => xml = xml.replace("partition-1/", "partition-128/"),
            Self::UnexpectedObject => xml.push_str("<Contents><Key>unrelated</Key></Contents>"),
            _ => {}
        }
        xml.push_str("</ListBucketResult>");
        respond(stream, "200 OK", &[], xml.as_bytes())
    }

    pub(super) fn reply(
        self,
        stream: &mut TcpStream,
        request: &Request,
        requests: &[Request],
    ) -> Result<(), String> {
        if listing(request) {
            return self.page(
                stream,
                request,
                requests.iter().filter(|r| listing(r)).count(),
            );
        }
        assert!(matches!(request.method.as_str(), "HEAD" | "GET"));
        let missing = |stream: &mut TcpStream| respond(stream, "404 Not Found", &[], b"");
        let shard = if request.path.contains("shard-0/") {
            0
        } else {
            7
        };
        let (directory, object) = request.path.rsplit_once('/').expect("object");
        let id = directory
            .rsplit_once('-')
            .expect("partition")
            .1
            .parse::<u32>()
            .expect("id");
        let name = catalog_namespace(ShardId::new(shard), partition(id));
        assert!(directory.ends_with(&name));
        // Partition 6 has a selected root on both an old and a new owner.
        if self == Self::Empty || !matches!((shard, id), (0, 0 | 6) | (7, 1 | 4 | 6)) {
            return missing(stream);
        }
        let bytes = if id == 4 {
            if object != "PENDING" {
                return missing(stream);
            }
            let tx = "a".repeat(32);
            let key = format!("{name}/transactions/{tx}/root");
            let expires = if self == Self::ActiveLease {
                u64::MAX
            } else {
                1
            };
            serde_json::to_vec(&json!({
                "format_version":1, "transaction_id":tx, "target_generation":1,
                "target_root_key":key, "reclaim_after_unix_millis":expires, "owned_objects":[key]
            }))
            .expect("pending")
        } else {
            if object == "PENDING" {
                return missing(stream);
            }
            if id == 1 && request.method == "HEAD" {
                if matches!(self, Self::BrokenHead | Self::BrokenFallback) {
                    return respond(stream, "503 Service Unavailable", &[], b"");
                }
                // PENDING was the only key at LIST. The publisher commits
                // and removes it after the reader's first CURRENT probe.
                if self == Self::Publish
                    && requests.iter().filter(|r| r.path == request.path).count() == 1
                {
                    return missing(stream);
                }
            }
            // Legacy V1 selection without a transaction marker or fence.
            let checkpoint = json!({"next_placement_sequence":1, "next_offset":1});
            let root = serde_json::to_vec(&json!({
                "format_version":1, "generation":1, "shard_id":shard, "partition_id":id,
                "topic_id":partition(id).topic_id.get().to_string(), "next_block_id":1,
                "latest_checkpoint":checkpoint,
                "pages":[{
                    "page_sequence":0, "page_key":format!("{name}/page"), "page_bytes":42,
                    "page_checksum":"a".repeat(64), "first_group_sequence":0, "last_group_sequence":0,
                    "last_checkpoint":checkpoint, "group_count":1, "first_offset":0,"last_offset":0,
                    "min_timestamp_unix_nanos":1, "max_timestamp_unix_nanos":1
                }]
            })).expect("legacy root");
            match object {
                "CURRENT" => serde_json::to_vec(&json!({
                    "format_version":1, "generation":1, "root_key":format!("{name}/root"),
                    "root_bytes":root.len(), "root_checksum":blake3::hash(&root).to_hex().to_string()
                })).expect("current"),
                "root" => root,
                _ => panic!("unexpected catalog object"),
            }
        };
        let headers = "ETag: \"selected\"\r\nLast-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n";
        write!(
            stream,
            "HTTP/1.1 200 OK\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            bytes.len()
        )
        .map_err(|e| e.to_string())?;
        if request.method == "GET" {
            stream.write_all(&bytes).map_err(|e| e.to_string())?;
        }
        Ok(())
    }
}

fn recover(fixture: Fixture, budget: usize) -> (TelemetryResult<Vec<u32>>, Vec<Request>) {
    let endpoint = Endpoint::new(Behavior::Catalog(fixture));
    let store = SharedTelemetryObjectStore::for_s3(endpoint.store(limits()));
    let startup = CatalogStartup::new(store, 8)
        .expect("pool")
        .with_recovery_limit(budget, 16)
        .expect("recovery cap");
    let partitions = (0..8).map(partition).collect::<Vec<_>>();
    let read = |shard| {
        let mut selected = Vec::new();
        for item in startup.open(
            ShardId::new(shard),
            &partitions,
            ObjectTierConfig::default(),
        )? {
            let (partition, tier) = item?;
            if tier.durable_checkpoint().is_some() {
                selected.push(partition.partition_id.get());
            }
        }
        Ok::<_, TelemetryError>(selected)
    };
    let first = read(0).expect("first stripe");
    assert_eq!(
        first,
        if fixture == Fixture::Empty {
            vec![]
        } else {
            vec![0, 6]
        }
    );
    assert!(endpoint.snapshot().iter().all(|r| !listing(r)));
    (read(7), endpoint.snapshot())
}

#[test]
fn custom_endpoints_need_an_explicit_listing_consistency_guarantee() {
    let auto = CatalogDiscovery::DefaultEndpoint;
    assert!(auto.enabled(&AmazonS3Builder::new()));
    for key in [AmazonS3ConfigKey::Endpoint, AmazonS3ConfigKey::S3Endpoint] {
        let custom = AmazonS3Builder::new().with_config(key, "https://storage.example");
        assert!(!auto.enabled(&custom));
        assert!(!CatalogDiscovery::Exact.enabled(&custom));
        assert!(CatalogDiscovery::ConsistentListing.enabled(&custom));
    }
}

#[test]
fn cold_reader_probes_only_occupied_partitions_and_rechecks_pending_publication() {
    for (fixture, pages) in [(Fixture::Publish, 1), (Fixture::Paged, 4)] {
        let (result, requests) = recover(fixture, 1 << 20);
        assert_eq!(result.expect("committed legacy selections"), [1, 6]);
        assert_eq!(requests.iter().filter(|r| listing(r)).count(), pages);
        assert!(
            requests
                .iter()
                .any(|r| r.method == "GET" && r.path.ends_with("partition-4/PENDING"))
        );
        assert!(
            !requests
                .iter()
                .any(|r| r.path.contains("shard-7/") && r.path.contains("partition-2/"))
        );
    }
}

#[test]
fn incomplete_or_unstable_discovery_falls_back_to_exact_legacy_keys() {
    for (fixture, pages) in [
        (Fixture::InsertBehindCursor, 4),
        (Fixture::NoList, 1),
        (Fixture::MissingToken, 1),
        (Fixture::ShiftedRange, 1),
        (Fixture::DuplicatePrefix, 1),
        (Fixture::WrongCount, 1),
        (Fixture::NoncanonicalPartition, 1),
        (Fixture::OutsideMask, 1),
        (Fixture::UnexpectedObject, 1),
        (Fixture::TooManyPages, 8),
        (Fixture::WrongScope, 1),
        (Fixture::Oversized, 1),
    ] {
        let (result, requests) = recover(fixture, 1 << 20);
        assert_eq!(result.expect("exact fallback"), [1, 6], "{fixture:?}");
        assert_eq!(
            requests.iter().filter(|r| listing(r)).count(),
            pages,
            "{fixture:?}"
        );
        assert!(
            requests
                .iter()
                .any(|r| r.path.contains("shard-7/") && r.path.ends_with("partition-2/CURRENT"))
        );
    }
}

#[test]
fn insufficient_discovery_scratch_and_empty_sources_use_only_exact_keys() {
    let (result, requests) = recover(Fixture::Paged, 128 << 10);
    assert!(requests.iter().all(|r| !listing(r)));
    assert_eq!(result.expect("exact probes under a tight cap"), [1, 6]);
    let (result, requests) = recover(Fixture::Empty, 1 << 20);
    assert!(result.expect("empty").is_empty());
    assert_eq!(requests.len(), 32);
    assert!(requests.iter().all(|r| r.method == "HEAD"));
}

#[test]
fn selected_storage_errors_and_active_pending_leases_block_readiness() {
    for fixture in [
        Fixture::BrokenHead,
        Fixture::BrokenFallback,
        Fixture::ActiveLease,
    ] {
        let (result, requests) = recover(fixture, 1 << 20);
        let error = result.expect_err("an unusable archive cannot be ready");
        if fixture == Fixture::ActiveLease {
            assert!(
                matches!(&error, TelemetryError::ObjectStoreUnavailable(message)
                if message.contains("active writer lease")),
                "{error:?}"
            );
        } else {
            let reason = error.to_string();
            assert!(
                reason.contains("partition-1/CURRENT") && reason.contains("503"),
                "{error:?}"
            );
        }
        assert!(requests.iter().any(listing));
    }
}
