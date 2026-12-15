//! Fail a particular target after its parent has selected its packed group.

use super::materialized::publish;
use super::*;
use crate::TelemetryObjectStore;

fn trigger(name: &str, left: &str, field: &str) -> MaterializedView<ViewSource> {
    MaterializedView {
        name: name.into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: ViewSource::Tables {
            left: ViewTable::named(left),
            join: None,
        },
        columns: vec![ViewColumn::key(field)],
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    }
}

fn register(storage: &Storage, view: &MaterializedView<ViewSource>) {
    storage
        .create_view("demo", view, false, || Ok(vec![0]))
        .expect("trigger");
}

fn with_dimension(name: &str, left: &str, key: &str) -> MaterializedView<ViewSource> {
    let mut view = trigger(name, left, "note");
    let ViewSource::Tables { join, .. } = &mut view.source else {
        panic!("tables")
    };
    *join = Some(Box::new(ViewJoin {
        kind: ViewJoinKind::Inner,
        right: ViewTable::named("Events"),
        keys: vec![(key.into(), "n".into())],
    }));
    view
}

#[test]
fn busy_parent_probe_does_not_block_a_current_child_after_restart() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage.create("demo", &schema()).expect("parent");
    register(&storage, &trigger("child", "Events", "n"));
    storage
        .append("demo", "Events", 0, &rows(&[1, 2]))
        .expect("two rows");
    let before = storage.views.list("demo").expect("caught up");
    assert_eq!(before[0].next_offsets, [1]);
    assert_eq!(before[0].target.rows, 2);
    assert!(before[0].last_error.is_none());
    let stats = storage.stats();
    let busy = storage.reader().expect("hold reader");
    let error = storage.retry_chains(None, 1).expect_err("busy");
    assert!(
        error
            .to_string()
            .contains("projection read capacity in use"),
        "{error}"
    );
    drop(busy);
    assert_eq!(storage.retry_chains(None, 1).expect("no pending groups"), 0);
    assert_eq!(storage.stats().compare_and_swaps, stats.compare_and_swaps);
    drop(storage);
    let fresh = fixture.open("fresh");
    fresh.load_views(1).expect("directory");
    assert_eq!(fresh.views.list("demo").expect("status"), before);
    assert!(
        fresh
            .detach_view("demo", "child", true, false, |_| panic!("named input"))
            .expect("no new insert needed")
    );
}

#[test]
fn interrupted_child_replays_only_its_selected_parent_group_and_never_rejoins() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage.create("demo", &schema()).expect("dimension");
    let dimension = |label: &str| batch(vec![vec![V::Int64(1), V::String(label.into())]]);
    storage
        .append("demo", "Events", 0, &dimension("A"))
        .expect("first dimension");
    register(&storage, &with_dimension("parent", "logs", "timestamp"));
    register(&storage, &trigger("child", "parent", "note"));
    for first in 0..4 {
        publish(&storage, first, &["first"], 1).expect("completed groups");
    }
    fixture.backend.fail_nth_page.store(2, Ordering::Relaxed);
    assert!(publish(&storage, 4, &["x", "x"], 1).is_err());
    let views = storage.views.list("demo").expect("status");
    assert_eq!(views[0].next_offsets, [4]);
    assert!(views[0].last_error.is_some());
    assert_eq!(views[1].next_offsets, [6]);
    assert_eq!(views[1].target.rows, 6);
    assert!(views[1].last_error.is_none());
    storage
        .append("demo", "Events", 1, &dimension("B"))
        .expect("new dimension");
    drop(storage);
    let reader = fixture.open("recover");
    reader.load_views(1).expect("directory");
    assert_eq!(reader.views.list("demo").expect("failure persisted"), views);
    let busy = reader.reader().expect("hold reader");
    assert!(reader.retry_chains(None, 128).is_err());
    drop(busy);
    assert_eq!(reader.views.list("demo").expect("original failure"), views);
    fixture.backend.payloads.lock().expect("reads").clear();
    assert_eq!(
        reader.retry_chains(None, 128).expect("replay exact group"),
        1
    );
    assert_eq!(fixture.backend.payloads.lock().expect("reads").len(), 1);
    assert_eq!(reader.retry_chains(None, 128).expect("settled"), 0);
    publish(&reader, 4, &["x", "x"], 1).expect("same receipt");
    let result = reader
        .sql("demo", "SELECT note FROM child LIMIT 10")
        .expect("rows");
    assert_eq!(result.version.generation, 5);
    assert_eq!(result.rows, vec![vec![V::String("A".into())]; 6]);
    publish(&reader, 6, &["new"], 1).expect("next block");
    let rows = reader
        .sql("demo", "SELECT note FROM child LIMIT 10")
        .expect("new rows")
        .rows;
    assert_eq!(
        rows[6..],
        [vec![V::String("A".into())], vec![V::String("B".into())]]
    );
}

// Losing both the publication reply and its confirmation leaves a durable
// group with an older in-memory cursor. The dimension can change before retry.
fn retry_selected_join(as_child: bool) {
    let fixture = Fixture::new();
    let mut storage = fixture.open("owner");
    storage.create("demo", &schema()).expect("dimension");
    let dimension = |label: &str| batch(vec![vec![V::Int64(1), V::String(label.into())]]);
    storage
        .append("demo", "Events", 0, &dimension("old"))
        .expect("label");
    let left = if as_child {
        register(&storage, &trigger("input", "logs", "timestamp"));
        "input"
    } else {
        "logs"
    };
    register(&storage, &with_dimension("joined", left, "timestamp"));
    register(&storage, &trigger("output", "joined", "note"));
    let (ack, bytes) = super::materialized::log_block(0, &["x"], 1);
    let deliver = || {
        storage
            .dispatch(ack.topic_partition)
            .expect("dispatch")
            .encoded(ack, &bytes)
    };
    if as_child {
        fixture.backend.fail_nth_page.store(2, Ordering::Relaxed);
        deliver().expect_err("child pending");
    }
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    fixture.backend.fail_readback.store(true, Ordering::Relaxed);
    if as_child {
        storage
            .retry_chains(None, 8)
            .expect_err("unconfirmed child");
    } else {
        deliver().expect_err("unconfirmed parent");
    }
    assert_eq!(
        storage
            .open("demo", "joined")
            .expect("selected")
            .version()
            .rows,
        1
    );
    storage
        .append("demo", "Events", 1, &dimension("new"))
        .expect("second match");
    // One original match fits, but reevaluating the join would exceed this cap.
    storage.work.max_decoded_records = 1;
    storage
        .dispatch(ack.topic_partition)
        .expect("dispatch")
        .receipt(ack, &bytes)
        .expect("resume selected result");
    assert_eq!(storage.retry_chains(None, 1).expect("all current"), 0);
    assert!(
        storage
            .views
            .list("demo")
            .expect("status")
            .iter()
            .all(|status| status.next_offsets == [1]
                && status.target.rows == 1
                && status.last_error.is_none())
    );
    assert_eq!(
        storage
            .sql("demo", "SELECT note FROM output LIMIT 1")
            .expect("result")
            .rows,
        [vec![V::String("old".into())]]
    );
}

#[test]
fn lost_join_receipt_reuses_the_selected_group_before_rechecking_dimensions() {
    retry_selected_join(false);
}

#[test]
fn lost_joined_child_receipt_reuses_its_selected_group_downstream() {
    retry_selected_join(true);
}

#[test]
fn pending_chain_blocks_consolidation_and_rewrites_never_fire_children() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view(
            "demo",
            &super::summing::summing(ViewColumn::count("n")),
            false,
            || Ok(vec![0]),
        )
        .expect("summing");
    register(&storage, &trigger("child", "daily", "n"));
    publish(&storage, 0, &["a", "a"], 1).expect("first");
    fixture.backend.fail_nth_page.store(2, Ordering::Relaxed);
    assert!(publish(&storage, 2, &["b"], 1).is_err());
    assert!(storage.optimize_view("demo", "daily").is_err());
    assert_eq!(storage.retry_chains(None, 128).expect("recover child"), 1);
    let pin = storage.open("demo", "child").expect("old generation");
    let old = pin
        .select_sql("SELECT n FROM child LIMIT 10")
        .expect("before");
    assert_eq!(old.rows, [vec![V::UInt64(2)], vec![V::UInt64(1)]]);
    // The consolidation is selected before the child cursor can skip it.
    fixture.backend.fail_nth_current.store(2, Ordering::Relaxed);
    assert!(storage.optimize_view("demo", "daily").is_err());
    assert_eq!(
        storage
            .open("demo", "daily")
            .expect("merged")
            .version()
            .rows,
        1
    );
    let reader = fixture.open("restart");
    reader.load_views(1).expect("load");
    assert_eq!(
        reader
            .retry_chains(None, 128)
            .expect("skip selected rewrite"),
        1
    );
    assert_eq!(
        reader.retry_chains(None, 128).expect("no inserted groups"),
        0
    );
    assert_eq!(
        reader
            .sql("demo", "SELECT n FROM child LIMIT 10")
            .expect("unchanged"),
        old
    );
    publish(&reader, 3, &["new"], 1).expect("new insert");
    assert_eq!(
        reader
            .sql("demo", "SELECT n FROM child LIMIT 10")
            .expect("new")
            .rows,
        [vec![V::UInt64(2)], vec![V::UInt64(1)], vec![V::UInt64(1)]]
    );
    assert_eq!(
        pin.select_sql("SELECT n FROM child LIMIT 10")
            .expect("pinned"),
        old
    );
}

#[test]
fn pending_chain_replays_each_insert_across_page_rollover_and_an_interrupted_rewrite() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view(
            "demo",
            &super::summing::summing(ViewColumn::count("n")),
            false,
            || Ok(vec![0]),
        )
        .expect("summing");
    register(&storage, &trigger("child", "daily", "n"));
    register(&storage, &trigger("independent", "logs", "message"));
    publish(&storage, 0, &["a"; 2], 1).expect("first");
    fixture.backend.fail_nth_page.store(2, Ordering::Relaxed);
    assert!(publish(&storage, 2, &["b"; 3], 1).is_err());
    assert!(publish(&storage, 5, &["c"; 4], 1).is_err());
    let before = storage.views.list("demo").expect("status");
    assert_eq!(before[0].next_offsets, [1]);
    assert!(before[0].last_error.is_some());
    assert_eq!(before[1].next_offsets, [9]);
    assert_eq!(before[1].target.generation, 3);
    assert_eq!(before[2].target.rows, 9);
    let error = storage
        .optimize_view("demo", "daily")
        .expect_err("child behind");
    assert!(error.to_string().contains("catch up dependent"), "{error}");
    assert_eq!(storage.views.list("demo").expect("unchanged"), before);
    drop(storage);

    let recovery = fixture.open("first-restart");
    recovery.load_views(1).expect("reload");
    assert_eq!(recovery.views.list("demo").expect("durable"), before);
    fixture.backend.payloads.lock().expect("reads").clear();
    // One group is on the previous page and the other on the current tail.
    let error = recovery.retry_chains(None, 1).expect_err("one group left");
    assert!(error.to_string().contains("work limit"), "{error}");
    assert_eq!(
        recovery.views.list("demo").expect("partial")[0].next_offsets,
        [2]
    );
    assert_eq!(recovery.retry_chains(None, 1).expect("second"), 1);
    assert_eq!(fixture.backend.payloads.lock().expect("reads").len(), 2);
    let rows = |storage: &Storage| {
        storage
            .sql("demo", "SELECT n FROM child LIMIT 20")
            .expect("child")
            .rows
    };
    let expected = |end| (2..=end).map(|n| vec![V::UInt64(n)]).collect::<Vec<_>>();
    assert_eq!(rows(&recovery), expected(4));

    // The parent selects generation 4, then the child fails to acknowledge
    // the rewrite. Further real inserts must remain distinguishable from it.
    fixture.backend.fail_nth_current.store(2, Ordering::Relaxed);
    assert!(recovery.optimize_view("demo", "daily").is_err());
    assert!(publish(&recovery, 9, &["d"; 5], 1).is_err());
    assert!(publish(&recovery, 14, &["e"; 6], 1).is_err());
    drop(recovery);

    let restart = fixture.open("second-restart");
    restart.load_views(1).expect("reload");
    fixture.backend.payloads.lock().expect("reads").clear();
    assert_eq!(restart.retry_chains(None, 3).expect("skip and replay"), 3);
    assert_eq!(fixture.backend.payloads.lock().expect("reads").len(), 2);
    assert_eq!(restart.retry_chains(None, 3).expect("caught up"), 0);
    assert_eq!(rows(&restart), expected(6));
    assert_eq!(
        restart.optimize_view("demo", "daily").expect("merge").rows,
        1
    );
    let final_status = restart.views.list("demo").expect("complete");
    assert_eq!(final_status[0].next_offsets, [7]);
    assert_eq!(final_status[1].next_offsets, [20]);
    assert_eq!(final_status[2].target.rows, 20);
    assert!(final_status.iter().all(|view| view.last_error.is_none()));
    assert_eq!(rows(&restart), expected(6));
}

#[test]
fn chain_opens_each_target_schema_once_and_keeps_physical_defaults_tenant_local() {
    use std::sync::atomic::Ordering;
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    writer.create("demo", &schema()).expect("dimension");
    let mut parent = trigger("n_only", "logs", "timestamp");
    parent.target = ViewTarget::To("Events".into());
    parent.columns[0].name = "n".into();
    register(&writer, &parent);
    // The named target has a nullable note, but its writing alias exposes n only.
    let child = trigger("notes", "Events", "note");
    register(&writer, &child);
    assert!(
        writer
            .create_view(
                "demo",
                &trigger("via_alias", "n_only", "note"),
                false,
                || Ok(vec![0])
            )
            .is_err()
    );
    let mut different = schema();
    different.columns.truncate(1);
    writer.create("other", &different).expect("other table");
    assert!(
        writer
            .create_view("other", &child, false, || Ok(vec![0]))
            .is_err()
    );
    publish(&writer, 0, &["live"], 2).expect("forward default");
    drop(writer);

    let reader = fixture.open("restart");
    let requests = &fixture.backend.schema_requests;
    let before = requests.load(Ordering::Relaxed);
    reader.load_views(1).expect("reopen");
    let delta = requests.load(Ordering::Relaxed) - before;
    assert_eq!(delta, 4, "one HEAD and GET for each of the two targets");
    let value = reader
        .sql("demo", "SELECT note FROM notes LIMIT 1")
        .expect("read child");
    assert_eq!(value.rows, [vec![V::Null]]);
}

#[test]
fn joined_directory_preserves_identity_and_requires_the_entire_encoded_frame() {
    let mut view = with_dimension("parent", "logs", "timestamp");
    let ViewSource::Tables { left, .. } = &mut view.source else {
        panic!("tables")
    };
    left.filters.push(ProjectionFilter {
        column: "message".into(),
        op: ProjectionOp::Ne,
        value: V::String("quoted \"input\"\n".repeat(1024)),
    });
    // Match the identity of the original contiguous JSON encoding, including
    // escaping and the revision before the trigger was installed.
    let identity = serde_json::to_vec(&("demo", &view, 0u64, [0u64])).expect("identity");
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage.create("demo", &schema()).expect("dimension");
    register(&storage, &view);
    let bytes = fixture
        .backend
        .get(fixture::DIRECTORY, 1 << 20)
        .expect("catalog");
    let (digest, body) = bytes.split_at(blake3::OUT_LEN);
    eprintln!(
        "joined catalog frame={} previous separate JSON buffers={}",
        bytes.len(),
        identity.len() + body.len()
    );
    assert_eq!(digest, blake3::hash(body).as_bytes());
    let catalog: serde_json::Value = serde_json::from_slice(body).expect("directory");
    assert_eq!(
        catalog["definitions"][0]["id"],
        blake3::hash(&identity).to_hex().to_string()
    );

    let other = Fixture::new();
    let mut writer = other.open("writer");
    writer.create("demo", &schema()).expect("dimension");
    writer.work.max_control_object_bytes = bytes.len() - 1;
    let before = writer.stats();
    let error = writer
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect_err("short");
    assert!(
        error
            .to_string()
            .contains("catalog exceeds control capacity"),
        "{error}"
    );
    let after = writer.stats();
    assert_eq!(before.put_requests, after.put_requests);
    assert_eq!(before.compare_and_swaps, after.compare_and_swaps);
    writer.work.max_control_object_bytes = bytes.len();
    register(&writer, &view);
    assert_eq!(
        other
            .backend
            .get(fixture::DIRECTORY, bytes.len() as u64)
            .expect("exact"),
        bytes
    );
    let reader = other.open("reader");
    reader.load_views(1).expect("fresh directory");
    assert_eq!(reader.views.list("demo").expect("views").len(), 1);
}

#[test]
fn cyclic_directory_is_rejected_before_any_activation() {
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    writer.create("demo", &schema()).expect("input");
    register(&writer, &trigger("child", "Events", "n"));
    let key = "catalog/materialized-v1/CURRENT";
    let backend = &fixture.backend;
    let bytes = backend.get(key, 1 << 20).expect("directory");
    let mut catalog: serde_json::Value = serde_json::from_slice(&bytes[32..]).expect("json");
    catalog["definitions"][0]["view"]["source"]["left"]["name"] = serde_json::json!("child");
    let body = serde_json::to_vec(&catalog).expect("serialize");
    let mut bytes = blake3::hash(&body).as_bytes().to_vec();
    bytes.extend(body);
    let token = backend
        .head(key)
        .expect("metadata")
        .expect("current")
        .version_token;
    backend
        .compare_and_swap(key, Some(&token), &bytes)
        .expect("cycle");
    let reader = fixture.open("fresh");
    let error = reader.load_views(1).expect_err("reject self dependency");
    assert!(error.to_string().contains("cyclic"), "{error}");
    assert!(
        reader
            .views
            .list("demo")
            .expect("no partial installation")
            .is_empty()
    );
}

fn by_message(kind: ViewJoinKind, also_time: bool) -> MaterializedView<ViewSource> {
    let mut view = trigger("joined", "logs", "n");
    let ViewSource::Tables { join, .. } = &mut view.source else {
        panic!("tables")
    };
    let mut keys = vec![("message".into(), "note".into())];
    if also_time {
        keys.push(("timestamp".into(), "n".into()));
    }
    *join = Some(Box::new(ViewJoin {
        kind,
        right: ViewTable::named("Events"),
        keys,
    }));
    view
}

#[test]
fn a_wide_unmatched_key_needs_no_extra_probe_storage() {
    let oversized = "z".repeat(16 * 1024);
    for composite in [false, true] {
        let fixture = Fixture::new();
        let mut storage = fixture.open(if composite { "tuple" } else { "text" });
        storage.create("demo", &schema()).expect("dimension");
        storage
            .append(
                "demo",
                "Events",
                0,
                &batch(vec![
                    vec![V::Int64(1), V::String("a\0b".into())],
                    vec![V::Int64(1), V::Null],
                ]),
            )
            .expect("dimension rows");
        register(&storage, &by_message(ViewJoinKind::Left, composite));
        storage.work.max_winner_bytes = 1024;
        publish(&storage, 0, &[&oversized, "a\0b", "a\0b"], 1).expect("miss then two matches");
        let rows = storage
            .sql("demo", "SELECT n FROM joined LIMIT 3")
            .expect("selected");
        assert_eq!(
            rows.rows,
            [vec![V::Int64(0)], vec![V::Int64(1)], vec![V::Int64(1)]]
        );
    }
}

#[test]
fn a_composite_join_charges_one_reused_key_alongside_the_index_and_output() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("tuple");
    storage.create("demo", &schema()).expect("dimension");
    let text = "z".repeat(4096);
    storage
        .append(
            "demo",
            "Events",
            0,
            &batch(vec![vec![V::Int64(1), V::String(text.clone())]]),
        )
        .expect("dimension row");
    register(&storage, &by_message(ViewJoinKind::Inner, true));
    let key = 1 + size_of::<usize>() + text.len() + 9;
    let budget = 2 * key + 8 * size_of::<Vec<u8>>() + size_of::<V>() + one_winner(size_of::<V>());
    storage.work.max_winner_bytes = budget - 1;
    let error = publish(&storage, 0, &[&text], 1).expect_err("one byte short");
    assert!(error.to_string().contains("winner byte"), "{error}");
    assert_eq!(
        storage.views.list("demo").expect("pending")[0].next_offsets,
        [0]
    );
    storage.work.max_winner_bytes = budget;
    publish(&storage, 0, &[&text], 1).expect("exact capacity");
    publish(&storage, 0, &[&text], 1).expect("same receipt");
    let rows = storage
        .sql("demo", "SELECT n FROM joined LIMIT 1")
        .expect("selected");
    assert_eq!(rows.version.rows, 1);
    assert_eq!(rows.rows, [vec![V::Int64(1)]]);
}

#[test]
fn joined_dimension_and_match_expansion_are_charged_before_publication() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("limits");
    storage.create("demo", &schema()).expect("dimension");
    storage
        .append(
            "demo",
            "Events",
            0,
            &batch(vec![
                vec![V::Int64(1), V::String("A".into())],
                vec![V::Int64(1), V::String("B".into())],
            ]),
        )
        .expect("two matches");
    register(&storage, &with_dimension("joined", "logs", "timestamp"));
    let work = storage.work;
    // An Int64 key includes the NULL marker. Each output is a one-byte
    // string with a value header plus conservative per-entry map overhead.
    let charge = 2 * (9 + size_of::<V>() + 1 + 8 * size_of::<Vec<u8>>());
    storage.work.max_winner_bytes = charge - 1;
    let error = publish(&storage, 0, &["x", "x"], 1).expect_err("dimension rejected");
    assert!(error.to_string().contains("dimension exceeds"), "{error}");
    storage.work.max_winner_bytes = charge;
    let error = publish(&storage, 0, &["x", "x"], 1).expect_err("no space for output");
    assert!(error.to_string().contains("winner byte"), "{error}");
    storage.work = work;
    storage.work.max_decoded_records = 3;
    let error = publish(&storage, 0, &["x", "x"], 1).expect_err("four matched rows");
    assert!(error.to_string().contains("decoded block rows"), "{error}");
    assert_eq!(
        storage.views.list("demo").expect("position")[0].next_offsets,
        [0]
    );
    storage.work = work;
    publish(&storage, 0, &["x", "x"], 1).expect("retry with capacity");
    assert_eq!(
        storage
            .open("demo", "joined")
            .expect("selected")
            .version()
            .rows,
        4
    );
    eprintln!("join dimension_rows=2 charged_bytes={charge} expanded_rows=4 recovered_once=true");
}

// The unordered winner owns a row and retains order, offset and charge
// metadata. Two heap slots and the final row header are budgeted per winner.
fn one_winner(fields: usize) -> usize {
    2 * size_of::<(&[usize], Vec<V>, u64, usize)>() + size_of::<Vec<V>>() + fields
}

#[test]
fn repeated_join_keys_share_one_byte_allowance_with_a_full_distinct_page() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    const N: usize = pack::ROWS;
    storage.work.max_winner_records = N;
    storage.work.max_decoded_records = 2 * N;
    storage.create("demo", &schema()).expect("dimension");
    let data = batch(
        (0..N)
            .map(|n| vec![V::Int64(1), V::String(format!("{n:04}"))])
            .collect(),
    );
    storage
        .append("demo", "Events", 0, &data)
        .expect("same right key");
    let mut view = with_dimension("joined", "logs", "timestamp");
    view.distinct = true;
    register(&storage, &view);
    let dimension = 9 + size_of::<V>() + 4 + 8 * size_of::<Vec<u8>>();
    // One reusable encoding buffer stays live beside the retained keys.
    let scratch = 1 + size_of::<usize>() + 4;
    let distinct = scratch + 12 * size_of::<Vec<u8>>();
    let budget = scratch + N * (dimension + distinct + one_winner(size_of::<V>() + 4));
    storage.work.max_winner_bytes = budget - 1;
    let error = publish(&storage, 0, &["row", "repeat"], 1).expect_err("one byte short");
    assert!(error.to_string().contains("winner byte"), "{error}");
    let state = storage.views.list("demo").expect("failed");
    assert_eq!(state[0].next_offsets, [0]);
    assert_eq!(state[0].target, ProjectionVersion::default());
    storage.work.max_winner_bytes = budget;
    publish(&storage, 0, &["row", "repeat"], 1).expect("exact capacity");
    publish(&storage, 0, &["row", "repeat"], 1).expect("same receipt");
    let result = storage
        .sql("demo", &format!("SELECT note FROM joined LIMIT {N}"))
        .expect("page");
    assert_eq!(result.version.rows, N as u64);
    assert_eq!(
        result.rows,
        data.rows
            .into_iter()
            .map(|r| r[1..].to_vec())
            .collect::<Vec<_>>()
    );
    eprintln!(
        "repeated-key join matches={} distinct={N} charged_bytes={budget}",
        2 * N
    );
}

#[test]
fn live_join_reserves_the_full_retained_parent_batch_and_replays_the_compact_group() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    storage.create("demo", &schema()).expect("dimension");
    storage
        .append(
            "demo",
            "Events",
            0,
            &batch(vec![vec![V::Int64(1), V::String("A".into())]]),
        )
        .expect("match");
    let mut parent = schema();
    parent.name = "Parent".into();
    parent.columns[1].name = "message".into();
    storage.create("demo", &parent).expect("parent");
    register(&storage, &with_dimension("joined", "Parent", "n"));
    let mut text = String::with_capacity(4096);
    text.push('x');
    let text_capacity = text.capacity();
    let mut row = Vec::with_capacity(32);
    row.extend([V::Int64(1), V::String(text)]);
    let mut data = ProjectionBatch {
        columns: vec!["n".into(), "message".into()],
        rows: vec![row],
    };
    data.columns[1].reserve(512);
    let retained = data.columns.capacity() * size_of::<String>()
        + data.columns.iter().map(String::capacity).sum::<usize>()
        + data.rows.capacity() * size_of::<Vec<V>>()
        + data.rows[0].capacity() * size_of::<V>()
        + text_capacity;
    let dimension = 9 + size_of::<V>() + 1 + 8 * size_of::<Vec<u8>>();
    let budget = retained + dimension + one_winner(size_of::<V>() + 1);
    storage.work.max_winner_bytes = budget - 1;
    let error = storage
        .append("demo", "Parent", 0, &data)
        .expect_err("insufficient live capacity");
    assert!(error.to_string().contains("winner byte"), "{error}");
    assert_eq!(
        storage
            .open("demo", "Parent")
            .expect("committed")
            .version()
            .rows,
        1
    );
    assert_eq!(
        storage.views.list("demo").expect("pending")[0].next_offsets,
        [0]
    );
    assert_eq!(storage.retry_chains(None, 1).expect("compact replay"), 1);
    storage.work.max_winner_bytes = budget;
    storage
        .append("demo", "Parent", 1, &data)
        .expect("exact live capacity");
    assert_eq!(storage.retry_chains(None, 1).expect("no gaps"), 0);
    let result = storage
        .sql("demo", "SELECT note FROM joined LIMIT 2")
        .expect("both");
    assert_eq!(result.rows, vec![vec![V::String("A".into())]; 2]);
    eprintln!("live parent retained_bytes={retained} charged_bytes={budget}");
}

#[test]
fn chained_state_columns_follow_the_bound_order_and_charge_retained_buffers() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    let count = ProjectionType::AggregateFunction(
        ProjectionStateType::new(ProjectionFunction::Count, None).expect("count"),
    );
    let columns = ["empty", "seen"].map(|name| ProjectionColumn {
        name: name.into(),
        kind: count,
        nullable: false,
    });
    storage
        .create(
            "demo",
            &ProjectionSchema {
                name: "partials".into(),
                columns: columns.into(),
            },
        )
        .expect("state target");
    // The projected field precedes the default in memory, but follows it
    // on disk. Both the direct path and the replay must agree on their names.
    let mut parent = trigger("producer", "logs", "seen");
    parent.target = ViewTarget::To("partials".into());
    parent.columns = vec![ViewColumn::count_state("seen")];
    register(&storage, &parent);
    let mut child = trigger("child", "partials", "seen");
    child.columns.push(ViewColumn::key("empty"));
    register(&storage, &child);

    let V::State(state) = count.default_value() else {
        panic!("state")
    };
    assert_eq!(state.heap_bytes(), 0);
    let fields = 2 * size_of::<V>();
    let parent_bytes = size_of::<Vec<V>>() + fields;
    let budget = parent_bytes + one_winner(fields);
    storage.work.max_winner_bytes = budget - 1;
    let error = publish(&storage, 0, &["a", "b"], 1).expect_err("one byte short");
    assert!(error.to_string().contains("winner byte"), "{error}");
    let status = storage.views.list("demo").expect("failed child");
    assert_eq!(status[0].next_offsets, [0]);
    assert_eq!(status[1].next_offsets, [2]);
    assert_eq!(storage.retry_chains(None, 1).expect("compact replay"), 1);
    storage.work.max_winner_bytes = budget;
    publish(&storage, 2, &["c"], 1).expect("exact fit");
    drop(storage);
    let fresh = fixture.open("reader");
    fresh.load_views(1).expect("reopen");
    let rows = fresh
        .sql(
            "demo",
            "SELECT countMerge(seen) AS n, countMerge(empty) AS e FROM child",
        )
        .expect("merged");
    assert_eq!(rows.version.rows, 2);
    assert_eq!(rows.rows, [vec![V::UInt64(3), V::UInt64(0)]]);
    eprintln!("chained states parent_bytes={parent_bytes} charged_bytes={budget}");
}

#[test]
fn chained_text_partial_charges_both_live_buffers_and_replays_only_the_child() {
    let fixture = Fixture::new();
    let mut storage = fixture.open("writer");
    let mut producer = trigger("producer", "logs", "least");
    producer.columns = vec![ViewColumn::state(
        ProjectionFunction::Min,
        "message",
        "least",
    )];
    register(&storage, &producer);
    register(&storage, &trigger("child", "producer", "least"));

    // Each retained copy of this minimum owns the encoded header and text.
    let text = "a long text minimum that spills beyond the inline slot";
    let payload = 12 + text.len();
    let field = size_of::<V>() + payload;
    let parent = size_of::<Vec<V>>() + field;
    let budget = parent + one_winner(field);
    storage.work.max_winner_bytes = budget - 1;
    let error = publish(&storage, 0, &[text], 1).expect_err("one byte short");
    assert!(error.to_string().contains("winner byte"), "{error}");
    assert_eq!(storage.retry_chains(None, 1).expect("replay"), 1);
    storage.work.max_winner_bytes = budget;
    publish(&storage, 1, &[text], 1).expect("exact fit");
    drop(storage);

    let fresh = fixture.open("reader");
    fresh.load_views(1).expect("reopen");
    let rows = fresh
        .sql("demo", "SELECT least FROM child LIMIT 2")
        .expect("stored partials");
    assert_eq!(rows.version.rows, 2);
    assert_eq!(rows.rows.len(), 2);
    for row in &rows.rows {
        let [V::State(state)] = row.as_slice() else {
            panic!("expected a stored minimum")
        };
        assert_eq!(state.heap_bytes(), payload);
        assert!(state.as_bytes().ends_with(text.as_bytes()));
    }
    eprintln!("chained text parent_bytes={parent} charged_bytes={budget}");
}

#[test]
fn retrying_a_selected_rewrite_advances_children_without_forwarding_the_replacement() {
    for measure in [
        ViewColumn::count("n"),
        ViewColumn::count_non_null("trace_id", "n"),
    ] {
        let fixture = Fixture::new();
        let storage = fixture.open("owner");
        storage
            .create_view("demo", &super::summing::summing(measure), false, || {
                Ok(vec![0])
            })
            .expect("parent");
        register(&storage, &trigger("child", "daily", "n"));
        publish(&storage, 0, &["a"], 1).expect("first");
        publish(&storage, 1, &["b"], 1).expect("second");
        let sql = "SELECT n FROM child LIMIT 4";
        let before = storage.sql("demo", sql).expect("two insert groups");
        fixture.backend.lose_ack.store(true, Ordering::Relaxed);
        fixture.backend.fail_readback.store(true, Ordering::Relaxed);
        storage
            .optimize_view("demo", "daily")
            .expect_err("no confirmation");
        assert_eq!(
            storage
                .optimize_view("demo", "daily")
                .expect("confirm")
                .generation,
            3
        );
        assert_eq!(storage.sql("demo", sql).expect("no insert"), before);
        assert_eq!(
            storage.views.list("demo").expect("reconciled")[0].next_offsets,
            [3]
        );
        publish(&storage, 2, &["c"], 1).expect("next real insert");
        assert_eq!(
            storage.sql("demo", sql).expect("three groups").version.rows,
            3
        );
        assert_eq!(storage.retry_chains(None, 1).expect("caught up"), 0);
    }
}

#[test]
fn historical_chain_scan_holds_the_original_parts_until_its_last_row() {
    let fixture = Fixture::new();
    let writer = fixture.open("owner");
    writer
        .create_view(
            "demo",
            &super::summing::summing(ViewColumn::count("n")),
            false,
            || Ok(vec![0]),
        )
        .expect("summing parent");
    for first in 0..3 {
        publish(&writer, first, &["message"], 1).expect("insert");
    }
    let reader = fixture.open("history");
    reader.load_views(1).expect("discover");
    let view = trigger("history", "daily", "n");
    let (plan, _, relations) = read::Relations::bind(&view, reader.work, |name| {
        let (physical, owned, target) = reader.views.resolve("demo", name)?.expect("parent");
        Ok((
            read::Relation::Projection {
                physical,
                owned,
                summing: target.summing,
            },
            target.schema,
        ))
    })
    .expect("plan");
    let relations = relations.expect("named source");
    let (pause, ready) = channel();
    let (resume, wait) = channel();
    *fixture.backend.pause_payload.lock().expect("arm") = Some((pause, wait));
    std::thread::scope(|scope| {
        let scan = scope.spawn(|| {
            relations.execute(
                read::Evaluation {
                    storage: &reader,
                    store: None,
                    tenant: "demo",
                    work: reader.work,
                    check_refresh: None,
                    previous: None,
                },
                &view,
                &plan,
                read::InputBlock::History,
            )
        });
        ready
            .recv_timeout(Duration::from_secs(10))
            .expect("first part");
        let selected = writer.optimize_view("demo", "daily");
        resume.send(()).expect("continue");
        assert_eq!(selected.expect("consolidated").rows, 1);
        assert_eq!(
            scan.join().expect("scan").expect("old groups"),
            vec![vec![V::UInt64(1)]; 3]
        );
    });
}
