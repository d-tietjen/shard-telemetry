//! Exercise actual immutable object lifetimes, independently of the SSD cache.

use super::*;
use crate::TelemetryObjectStore;
use std::collections::BTreeSet;

mod delayed;

const TOTAL: &str = "SELECT tenant,sum(n) AS n FROM daily GROUP BY tenant";

fn create(storage: &Storage, n: u64, empty: bool) {
    let measure = if empty {
        ViewColumn::count_non_null("trace_id", "n")
    } else {
        ViewColumn::count("n")
    };
    storage
        .create_view("demo", &summing(measure), false, || Ok(vec![0]))
        .expect("view");
    for first in 0..n {
        publish(storage, first, &["x"], 3).expect("insert");
    }
}

fn open(fixture: &Fixture, name: &str) -> Storage {
    let store = fixture.open(name);
    store.load_views(1).expect("discover");
    store
}

fn pin(store: &Storage) -> ProjectionSnapshot<'_> {
    store.open("demo", "daily").expect("pin")
}

fn parts(store: &Storage) -> BTreeSet<String> {
    let snapshot = pin(store);
    let mut keys = BTreeSet::new();
    for page in &snapshot.tier.root().pages {
        assert!(keys.insert(page.page_key.clone()));
        let page = snapshot
            .tier
            .load_page_cached(page, &store.control)
            .expect("page");
        for entry in &page.groups {
            assert!(keys.insert(entry.manifest_key.clone()));
            let manifest = snapshot.tier.load_group(entry).expect("manifest");
            for artifact in manifest.artifacts {
                assert!(keys.insert(artifact.object_key));
            }
        }
    }
    keys
}

fn recorded(snapshot: &ProjectionSnapshot<'_>) -> BTreeSet<String> {
    snapshot
        .tier
        .root()
        .retired_objects
        .iter()
        .filter(|item| !item.object_key.contains("/roots/"))
        .map(|item| item.object_key.clone())
        .collect()
}

fn check(fixture: &Fixture, keys: &BTreeSet<String>, present: bool) {
    for key in keys {
        assert_eq!(
            fixture.backend.head(key).expect("probe").is_some(),
            present,
            "{key}"
        );
    }
}

fn total(snapshot: &ProjectionSnapshot<'_>, n: u64) {
    let rows = snapshot.select_sql(TOTAL).expect("total").rows;
    assert_eq!(rows, [vec![V::String("demo".into()), V::UInt64(n)]]);
}

#[test]
fn separate_readers_protect_only_their_pages_and_groups_across_rewrites_and_restart() {
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    create(&writer, 4, false);
    let first = parts(&writer);
    assert_eq!(first.len(), 14);
    let reader = open(&fixture, "early");
    let before = reader.stats();
    let early = pin(&reader);
    // Directory binding warmed only the tail. Opening the public snapshot
    // confirms CURRENT but does not read full pages, manifests or payloads.
    assert_eq!(reader.stats().range_requests, before.range_requests);
    for first in 4..6 {
        publish(&writer, first, &["x"], 3).expect("append");
    }
    let all = parts(&writer);
    assert_eq!(all.len(), 21);
    assert!(first.is_subset(&all));
    let later_reader = open(&fixture, "late");
    let late = pin(&later_reader);
    let selected = writer.optimize_view("demo", "daily").expect("first merge");
    assert_eq!((selected.generation, selected.rows), (7, 1));
    let replacement = parts(&writer);
    assert_eq!(replacement.len(), 4);
    assert!(replacement.is_disjoint(&all));
    drop(writer);

    let middle_reader = open(&fixture, "middle");
    let middle = pin(&middle_reader);
    assert_eq!(recorded(&middle), all);
    let next = open(&fixture, "recovered-owner");
    publish(&next, 6, &["y"], 3).expect("replace tail");
    // The new group is unpinned. Force a partial delete beside the older
    // readers' manifest keys, then retry the same retirement set after reopen.
    fixture
        .backend
        .fail_payload_delete
        .store(true, Ordering::Relaxed);
    next.optimize_view("demo", "daily").expect("second merge");
    assert!(!fixture.backend.fail_payload_delete.load(Ordering::Relaxed));
    drop(next);
    let next = open(&fixture, "second-owner");
    check(&fixture, &all, true);
    check(&fixture, &replacement, true);
    total(&early, 4);
    total(&late, 6);
    total(&middle, 6);
    total(&pin(&next), 7);

    drop(late);
    publish(&next, 7, &["z"], 3).expect("collect later groups");
    check(&fixture, &first, true);
    check(&fixture, &all.difference(&first).cloned().collect(), false);
    check(&fixture, &replacement, true);
    drop(early);
    drop(middle);
    publish(&next, 8, &["w"], 3).expect("collect remaining groups");
    check(&fixture, &all, false);
    check(&fixture, &replacement, false);
    let fresh = open(&fixture, "cold");
    check(&fixture, &parts(&fresh), true);
    total(&pin(&fresh), 9);
}

#[test]
fn identical_definitions_on_independent_stores_do_not_share_group_protection() {
    let left = Fixture::new();
    let right = Fixture::new();
    let a = left.open("left");
    let b = right.open("right");
    create(&a, 3, false);
    create(&b, 3, false);
    let left_keys = parts(&a);
    let right_keys = parts(&b);
    let held = pin(&a);
    assert!(held.tier.pin_summing(None).is_err(), "missing tail");
    let mut missing = held.tail.as_deref().expect("tail").clone();
    missing.groups.clear();
    assert!(
        held.tier.pin_summing(Some(&Arc::new(missing))).is_err(),
        "missing manifest"
    );

    b.optimize_view("demo", "daily").expect("right");
    a.optimize_view("demo", "daily").expect("left");
    check(&right, &right_keys, false);
    check(&left, &left_keys, true);
    total(&held, 3);
    total(&pin(&b), 3);
    drop(held);
    publish(&a, 3, &["next"], 3).expect("collect");
    check(&left, &left_keys, false);
}

#[test]
fn current_switch_during_tail_discovery_retries_before_exposing_a_snapshot() {
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    create(&writer, 0, false);
    let reader = open(&fixture, "reader");
    for first in 0..3 {
        publish(&writer, first, &["x"], 3).expect("insert");
    }
    let old = parts(&writer);
    let (signal, ready) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause_page.lock().expect("arm") = Some((signal, wait));
    std::thread::scope(|scope| {
        let opening = scope.spawn(|| pin(&reader));
        ready
            .recv_timeout(Duration::from_secs(10))
            .expect("read old tail");
        let selected = writer.optimize_view("demo", "daily").expect("switch");
        check(&fixture, &old, false);
        release.send(()).expect("resume");
        let result = opening.join().expect("reader");
        assert_eq!(result.version(), selected);
        total(&result, 3);
    });
}

#[test]
fn deletion_failure_preserves_the_selection_and_retries_exact_keys_after_reopen() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let writer = fixture.open("writer");
        create(&writer, 3, empty);
        let old = parts(&writer);
        fixture
            .backend
            .fail_payload_delete
            .store(true, Ordering::Relaxed);
        let selected = writer.optimize_view("demo", "daily").expect("committed");
        assert_eq!(selected.rows, u64::from(!empty));
        assert_eq!(
            writer.views.list("demo").expect("status")[0].target,
            selected
        );
        let remaining: Vec<_> = old
            .iter()
            .filter(|key| fixture.backend.head(key).expect("probe").is_some())
            .collect();
        assert_eq!(remaining.len(), 1);
        assert!(remaining[0].contains("/payload-columns-"));
        drop(writer);
        let next = open(&fixture, "new-owner");
        assert_eq!(recorded(&pin(&next)), old);
        let retried = next.optimize_view("demo", "daily").expect("retry cleanup");
        check(&fixture, &old, false);
        let reader = open(&fixture, "cold");
        if empty {
            assert_eq!(retried, selected);
            assert_eq!(next.stats().put_requests, 0);
            assert_eq!(next.stats().compare_and_swaps, 0);
            assert!(
                pin(&reader)
                    .select_sql(TOTAL)
                    .expect("empty")
                    .rows
                    .is_empty()
            );
        } else {
            total(&pin(&reader), 3);
        }
        publish(&next, 3, &["y"], 3).expect("append");
        total(&pin(&reader), if empty { 0 } else { 4 });
    }
}

#[test]
fn exact_limit_includes_root_and_older_pinned_parts_before_any_upload() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let mut writer = fixture.open("writer");
        writer.config.max_retired_objects = 4;
        create(&writer, 1, empty);
        let old = parts(&writer);
        let before = writer.stats();
        let error = writer
            .optimize_view("demo", "daily")
            .expect_err("four keys plus root");
        assert!(error.to_string().contains("retired-object"), "{error}");
        let after = writer.stats();
        assert_eq!(after.put_requests, before.put_requests);
        assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
        check(&fixture, &old, true);
        let reader = open(&fixture, "reader");
        let first = pin(&reader);
        total(&first, u64::from(!empty));
        writer.config.max_retired_objects = 5;
        let selected = writer.optimize_view("demo", "daily").expect("exact limit");
        check(&fixture, &old, true);
        if !empty {
            let before = writer.stats();
            writer
                .optimize_view("demo", "daily")
                .expect_err("previous keys still pinned");
            let after = writer.stats();
            assert_eq!(after.put_requests, before.put_requests);
            assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
            assert_eq!(pin(&reader).version(), selected);
            total(&pin(&reader), 1);
        }
        drop(first);
        writer
            .optimize_view("demo", "daily")
            .expect("capacity returned");
        check(&fixture, &old, false);
    }
}

#[test]
fn slow_deletes_after_selection_leave_the_writer_available() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let writer = fixture.open("writer");
        create(&writer, 3, empty);
        let (ready, started) = channel();
        let (resume, release) = channel();
        let (done, receipt) = channel();
        *fixture.backend.pause_delete.lock().expect("pause delete") = Some((ready, release));
        std::thread::scope(|scope| {
            let merge = scope.spawn(|| writer.optimize_view("demo", "daily"));
            started
                .recv_timeout(Duration::from_secs(10))
                .expect("replacement reached cleanup");
            let append = scope.spawn(|| {
                done.send(publish(&writer, 3, &["late"], 3))
                    .expect("receipt");
            });
            let result = receipt.recv_timeout(Duration::from_secs(8));
            resume.send(()).expect("resume delete");
            let selected = merge.join().expect("join merge").expect("consolidate");
            append.join().expect("join append");
            result
                .expect("insert must not wait for DELETE")
                .expect("insert");
            assert_eq!(selected.rows, u64::from(!empty));
        });
        let reader = open(&fixture, "receipt");
        total(&pin(&reader), if empty { 0 } else { 4 });
        assert_eq!(
            reader.views.list("demo").expect("state")[0].next_offsets,
            [4]
        );
    }
}

#[test]
fn retrying_an_empty_consolidation_only_deletes_unfinished_objects() {
    for fail_one in [false, true] {
        let fixture = Fixture::new();
        let writer = fixture.open("writer");
        create(&writer, 3, true);
        let old = parts(&writer);
        fixture
            .backend
            .fail_payload_delete
            .store(fail_one, Ordering::Relaxed);
        let empty = writer.optimize_view("demo", "daily").expect("empty result");
        let before = writer.stats();
        for _ in 0..3 {
            assert_eq!(
                writer.optimize_view("demo", "daily").expect("no new rows"),
                empty
            );
        }
        let after = writer.stats();
        eprintln!(
            "summing repeated empty optimizations failed_deletes={} extra_deletes={} old_objects={}",
            u64::from(fail_one),
            after.delete_requests - before.delete_requests,
            old.len()
        );
        assert_eq!(after.put_requests, before.put_requests);
        assert_eq!(after.compare_and_swaps, before.compare_and_swaps);
        // Three opens (SCHEMA and CURRENT), plus the PENDING check and
        // CURRENT confirmation only for an outstanding delete.
        assert_eq!(
            after.head_requests - before.head_requests,
            6 + 2 * u64::from(fail_one)
        );
        assert_eq!(
            after.delete_requests - before.delete_requests,
            u64::from(fail_one)
        );
        check(&fixture, &old, false);
        publish(&writer, 3, &["next"], 3).expect("append");
        let selected = pin(&writer);
        total(&selected, 0);
        assert!(old.is_disjoint(&recorded(&selected)));
    }
}

#[test]
fn retirement_grace_survives_a_full_upload_window() {
    use std::time::{SystemTime, UNIX_EPOCH};
    for empty in [false, true] {
        let fixture = Fixture::new();
        let mut writer = fixture.open("writer");
        create(&writer, 2, empty);
        let old = parts(&writer);
        writer.config.retirement_grace = Duration::from_secs(30);
        writer.config.transaction_lease = Duration::from_secs(60);
        let earliest = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("time")
            .as_millis()
            + 90_000;
        writer.optimize_view("demo", "daily").expect("replacement");
        let latest = pin(&writer);
        assert_eq!(old, recorded(&latest));
        for retired in &latest.tier.root().retired_objects {
            assert!(
                u128::from(retired.delete_after_unix_millis) >= earliest,
                "grace consumed before selection, empty={empty}"
            );
        }
    }
}

#[test]
fn expired_staging_cannot_select_a_rewrite() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let mut writer = fixture.open("writer");
        create(&writer, 2, empty);
        let previous = pin(&writer).version();
        let old = parts(&writer);
        writer.config.transaction_lease = Duration::from_nanos(1);
        let err = writer
            .optimize_view("demo", "daily")
            .expect_err("lease already expired");
        assert!(err.to_string().contains("lease expired"), "{err}");
        check(&fixture, &old, true);
        let restored = open(&fixture, "restore");
        assert_eq!(pin(&restored).version(), previous);
        assert_eq!(
            restored.views.list("demo").expect("state")[0].next_offsets,
            [2]
        );
        assert_eq!(
            restored.optimize_view("demo", "daily").expect("retry").rows,
            u64::from(!empty)
        );
    }
}

#[test]
fn a_selected_summing_target_must_retain_its_actual_cursor() {
    for empty in [false, true] {
        let fixture = Fixture::new();
        let writer = fixture.open("writer");
        create(&writer, 2, empty);
        let snapshot = pin(&writer);
        let namespace = snapshot.tier.root().pages[0]
            .page_key
            .split_once("/transactions/")
            .expect("namespace")
            .0;
        let key = format!("{namespace}/CURRENT");
        writer.optimize_view("demo", "daily").expect("merge");
        let backend = &fixture.backend;
        let data = backend.get(&key, 64 << 10).expect("selected");
        let mut pointer: serde_json::Value = serde_json::from_slice(&data).expect("pointer");
        let positions = pointer["view_positions"]
            .as_object_mut()
            .expect("positions");
        let (id, offsets) = positions.iter().next().expect("cursor");
        let renamed = if id.starts_with('0') { "1" } else { "0" }.repeat(64);
        let offsets = offsets.clone();
        positions.clear();
        positions.insert(renamed, offsets);
        let version = backend
            .head(&key)
            .expect("metadata")
            .expect("current")
            .version_token;
        backend
            .compare_and_swap(
                &key,
                Some(&version),
                &serde_json::to_vec(&pointer).expect("pointer"),
            )
            .expect("change cursor id");
        let before = writer.stats();
        assert!(
            fixture.open("recovered").load_views(1).is_err(),
            "unrecognized cursor, empty={empty}"
        );
        assert!(publish(&writer, 2, &["next"], 3).is_err());
        assert_eq!(writer.stats().put_requests, before.put_requests);
        total(&snapshot, if empty { 0 } else { 2 });
    }
}

#[test]
fn external_reader_grace_is_carried_forward_without_a_local_pin() {
    let fixture = Fixture::new();
    let mut writer = fixture.open("writer");
    create(&writer, 3, false);
    let old = parts(&writer);
    writer.config.retirement_grace = Duration::from_secs(600);
    writer.optimize_view("demo", "daily").expect("merge");
    let recovered = open(&fixture, "recovered");
    publish(&recovered, 3, &["next"], 3).expect("append");
    let latest = pin(&recovered);
    assert!(old.is_subset(&recorded(&latest)));
    check(&fixture, &old, true);
    total(&latest, 4);
}
