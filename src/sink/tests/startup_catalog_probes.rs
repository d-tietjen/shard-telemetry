use std::collections::HashMap;
use std::ops::Range;
use std::path::Path;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use shard_stream_core::{LogicalPartitionId, ShardId, TopicId, TopicPartition};

use super::super::{OtlpSinkConfig, SinkObjectTierConfig, TelemetrySinkFactory};
use super::TempDir;
use crate::{
    LOGS_TOPIC_ID, METRICS_TOPIC_ID, ObjectMetadata, ObjectTierConfig, SharedTelemetryObjectStore,
    SsdCacheConfig, TRACES_TOPIC_ID, TelemetryError, TelemetryObjectStore, TelemetryResult,
};

const TOPICS: [TopicId; 3] = [LOGS_TOPIC_ID, TRACES_TOPIC_ID, METRICS_TOPIC_ID];
const MAX_IN_FLIGHT: usize = 16;
const INJECTED_ERROR: &str = "injected catalog HEAD failure";

#[test]
fn empty_catalog_startup_overlaps_and_bounds_probes() {
    let directory = TempDir::new("catalog-startup-overlap");
    let store = Arc::new(ProbeStore {
        require_overlap: true,
        ..ProbeStore::default()
    });
    let partitions_per_signal = 24;
    let shards = [ShardId::new(0), ShardId::new(1)];
    let config = sink_config(&directory.0, &store, partitions_per_signal);
    let _factory = TelemetrySinkFactory::new(shards, config).expect("empty catalogs open");

    let state = store.state.lock().expect("probe state");
    assert!(state.distinct_overlap, "different namespaces must overlap");
    assert_eq!(state.in_flight, 0);
    assert!(
        (2..=MAX_IN_FLIGHT).contains(&state.peak_in_flight),
        "observed {} simultaneous HEAD operations",
        state.peak_in_flight
    );
    assert_eq!(
        state.events.len(),
        shards.len() * TOPICS.len() * partitions_per_signal as usize
    );
    for (namespace, events) in &state.events {
        assert_eq!(
            events,
            &[
                HeadEvent::CurrentStart,
                HeadEvent::CurrentEnd,
                HeadEvent::PendingStart,
                HeadEvent::PendingEnd,
            ],
            "expected two ordered HEAD requests for {namespace}"
        );
    }
}

#[test]
fn empty_catalog_startup_propagates_head_errors() {
    for pointer in ["CURRENT", "PENDING"] {
        let directory = TempDir::new("catalog-startup-head-error");
        let store = Arc::new(ProbeStore {
            fail_pointer: Some(pointer),
            ..ProbeStore::default()
        });
        let config = sink_config(&directory.0, &store, 1);
        let error = TelemetrySinkFactory::new([ShardId::new(0)], config)
            .expect_err("a transport failure must fail catalog startup");
        assert!(
            matches!(error, TelemetryError::ObjectStore(message) if message == INJECTED_ERROR),
            "{pointer} failure must be returned as an object-store error"
        );
        assert_eq!(store.state.lock().expect("probe state").in_flight, 0);
    }
}

fn sink_config(directory: &Path, store: &Arc<ProbeStore>, partition_count: u32) -> OtlpSinkConfig {
    let mut partitions = TOPICS
        .into_iter()
        .flat_map(|topic| {
            (0..partition_count)
                .map(move |id| TopicPartition::new(topic, LogicalPartitionId::new(id)))
        })
        .collect::<Vec<_>>();
    partitions.sort_unstable();
    OtlpSinkConfig {
        object_tier: Some(SinkObjectTierConfig {
            store: SharedTelemetryObjectStore::new(store.clone()),
            spool_directory: directory.join("spool"),
            control_cache_directory: directory.join("control"),
            payload_cache_directory: directory.join("payload"),
            partitions,
            tier: ObjectTierConfig::default(),
            control_cache: SsdCacheConfig::default(),
            payload_cache: SsdCacheConfig::default(),
            warm_local_cache_on_publish: false,
        }),
        ..OtlpSinkConfig::default()
    }
}

#[derive(Debug, PartialEq, Eq)]
enum HeadEvent {
    CurrentStart,
    CurrentEnd,
    PendingStart,
    PendingEnd,
}

#[derive(Default)]
struct ProbeState {
    events: HashMap<String, Vec<HeadEvent>>,
    in_flight: usize,
    peak_in_flight: usize,
    first_current_namespace: Option<String>,
    distinct_overlap: bool,
}

#[derive(Default)]
struct ProbeStore {
    state: Mutex<ProbeState>,
    ready: Condvar,
    require_overlap: bool,
    fail_pointer: Option<&'static str>,
}

impl TelemetryObjectStore for ProbeStore {
    fn head(&self, key: &str) -> TelemetryResult<Option<ObjectMetadata>> {
        let (namespace, pointer) = key.rsplit_once('/').expect("catalog pointer key");
        let (start, end) = match pointer {
            "CURRENT" => (HeadEvent::CurrentStart, HeadEvent::CurrentEnd),
            "PENDING" => (HeadEvent::PendingStart, HeadEvent::PendingEnd),
            _ => panic!("unexpected HEAD key {key}"),
        };
        let mut state = self.state.lock().expect("probe state");
        state
            .events
            .entry(namespace.to_owned())
            .or_default()
            .push(start);
        state.in_flight += 1;
        state.peak_in_flight = state.peak_in_flight.max(state.in_flight);

        if self.require_overlap && pointer == "CURRENT" && !state.distinct_overlap {
            if state
                .first_current_namespace
                .as_deref()
                .is_some_and(|first| first != namespace)
            {
                state.distinct_overlap = true;
                self.ready.notify_all();
            } else {
                state.first_current_namespace = Some(namespace.to_owned());
                (state, _) = self
                    .ready
                    .wait_timeout_while(state, Duration::from_secs(5), |state| {
                        !state.distinct_overlap
                    })
                    .expect("probe rendezvous");
            }
        }
        let timed_out = self.require_overlap && !state.distinct_overlap;
        drop(state);
        if self.require_overlap && !timed_out {
            // Keep the probe queue busy so the high-water mark exercises the cap.
            std::thread::sleep(Duration::from_millis(5));
        }

        let mut state = self.state.lock().expect("probe state");
        state
            .events
            .get_mut(namespace)
            .expect("started HEAD")
            .push(end);
        state.in_flight -= 1;
        if timed_out {
            Err(TelemetryError::ObjectStore(
                "timed out waiting for another catalog namespace to probe".into(),
            ))
        } else if self.fail_pointer == Some(pointer) {
            Err(TelemetryError::ObjectStore(INJECTED_ERROR.into()))
        } else {
            Ok(None)
        }
    }

    fn put_bytes_if_absent(&self, key: &str, _: &[u8]) -> TelemetryResult<ObjectMetadata> {
        panic!("unexpected immutable put during empty catalog startup: {key}");
    }

    fn put_file_if_absent(&self, key: &str, _: &Path) -> TelemetryResult<ObjectMetadata> {
        panic!("unexpected file put during empty catalog startup: {key}");
    }

    fn get(&self, key: &str, _: u64) -> TelemetryResult<Vec<u8>> {
        panic!("unexpected GET during empty catalog startup: {key}");
    }

    fn get_range(&self, key: &str, _: Range<u64>) -> TelemetryResult<Vec<u8>> {
        panic!("unexpected range GET during empty catalog startup: {key}");
    }

    fn delete(&self, key: &str) -> TelemetryResult<()> {
        panic!("unexpected delete during empty catalog startup: {key}");
    }

    fn compare_and_swap(
        &self,
        key: &str,
        _: Option<&str>,
        _: &[u8],
    ) -> TelemetryResult<ObjectMetadata> {
        panic!("unexpected catalog update during empty catalog startup: {key}");
    }
}
