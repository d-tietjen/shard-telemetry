//! Regression cases at the immutable reader and target publication boundaries.

use super::materialized::publish;
use super::*;
use crate::AnalyticsRelation;
use ProjectionType as T;

mod retirement;

fn target(store: &Storage, schema: &[(&str, T, bool)], rows: Vec<Vec<V>>) {
    let columns = schema
        .iter()
        .map(|&(name, kind, nullable)| ProjectionColumn {
            name: name.into(),
            kind,
            nullable,
        })
        .collect();
    store
        .create(
            "demo",
            &ProjectionSchema {
                name: "test".into(),
                columns,
            },
        )
        .expect("target");
    let columns = schema.iter().map(|&(name, _, _)| name.into()).collect();
    store
        .append("demo", "test", 0, &ProjectionBatch { columns, rows })
        .expect("rows");
}

#[test]
fn exact_tuple_keys_separate_null_empty_and_adjacent_strings() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    let s = |v: &str| V::String(v.into());
    target(
        &store,
        &[
            ("a", T::String, true),
            ("b", T::String, false),
            ("i", T::Int32, true),
            ("u", T::UInt32, true),
        ],
        vec![
            vec![s("ab"), s("c"), V::Int32(i32::MAX), V::UInt32(u32::MAX)],
            vec![s("a"), s("bc"), V::Int32(-8), V::Null],
            vec![V::Null, s("abc"), V::Null, V::Null],
            vec![s(""), s("abc"), V::Int32(0), V::UInt32(0)],
            vec![s("ab"), s("c"), V::Int32(1), V::UInt32(1)],
            vec![V::Null, s("abc"), V::Null, V::Null],
        ],
    );
    let sql = "SELECT a,b,count() AS n,count(i) AS present,sum(i) AS signed,sum(u) AS unsigned FROM test GROUP BY b,a ORDER BY a NULLS FIRST,b";
    let result = store.sql("demo", sql).expect("groups");
    assert_eq!(
        result.rows,
        [
            vec![
                V::Null,
                s("abc"),
                V::UInt64(2),
                V::UInt64(0),
                V::Null,
                V::Null
            ],
            vec![
                s(""),
                s("abc"),
                V::UInt64(1),
                V::UInt64(1),
                V::Int64(0),
                V::UInt64(0)
            ],
            vec![
                s("a"),
                s("bc"),
                V::UInt64(1),
                V::UInt64(1),
                V::Int64(-8),
                V::Null
            ],
            vec![
                s("ab"),
                s("c"),
                V::UInt64(2),
                V::UInt64(2),
                V::Int64(2_147_483_648),
                V::UInt64(4_294_967_296)
            ],
        ]
    );
    assert_eq!(store.sql("demo","SELECT b, count(*) AS n FROM test WHERE i IS NOT NULL GROUP BY b ORDER BY n DESC LIMIT 1").expect("filtered").rows,
        [vec![s("c"),V::UInt64(2)]]);
    let mut small = fixture.open("bounded");
    small.work.max_winner_records = 2;
    assert!(
        small.sql("demo", &format!("{sql} LIMIT 1")).is_err(),
        "LIMIT cannot discard an unseen group"
    );
    let snapshot = small.open("demo", "test").expect("pinned");
    assert!(
        snapshot
            .select_sql(&format!("{sql} LIMIT 0"))
            .expect("schema only")
            .rows
            .is_empty()
    );
    drop(snapshot);
    small.work.max_winner_bytes = 128;
    let error = small
        .sql("demo", "SELECT b,count() AS n FROM test GROUP BY b")
        .expect_err("too little state memory");
    assert!(error.to_string().contains("byte capacity"), "{error}");
}

#[test]
fn integer_aggregates_widen_then_reject_out_of_range_results() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    target(
        &store,
        &[
            ("k", T::Int32, false),
            ("i", T::Int64, false),
            ("u", T::UInt64, false),
        ],
        vec![
            vec![V::Int32(0), V::Int64(i64::MAX), V::UInt64(u64::MAX)],
            vec![V::Int32(0), V::Int64(1), V::UInt64(0)],
            vec![V::Int32(0), V::Int64(-1), V::UInt64(0)],
            vec![V::Int32(1), V::Int64(i64::MAX), V::UInt64(u64::MAX)],
            vec![V::Int32(1), V::Int64(1), V::UInt64(1)],
            vec![V::Int32(2), V::Int64(i64::MIN), V::UInt64(0)],
            vec![V::Int32(2), V::Int64(-1), V::UInt64(0)],
        ],
    );
    let result = store
        .sql(
            "demo",
            "SELECT k, sum(i) AS i, sum(u) AS u FROM test WHERE k=0 GROUP BY k",
        )
        .expect("wide");
    assert_eq!(
        result.rows,
        [vec![V::Int32(0), V::Int64(i64::MAX), V::UInt64(u64::MAX)]]
    );
    for (field, key) in [("i", 1), ("u", 1), ("i", 2)] {
        let error = store
            .sql(
                "demo",
                &format!("SELECT k,sum({field}) AS n FROM test WHERE k={key} GROUP BY k"),
            )
            .expect_err("overflow");
        assert!(error.to_string().contains("64-bit"), "{error}");
    }
}

#[test]
fn nanosecond_bucket_boundaries_floor_before_the_epoch() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    store.create("demo", &schema()).expect("create");
    store
        .append(
            "demo",
            "Events",
            0,
            &rows(&[
                -1,
                0,
                59_999_999_999,
                60_000_000_000,
                3_600_000_000_000,
                86_400_000_000_000,
            ]),
        )
        .expect("timestamps");
    for (function, width, counts) in [
        ("toStartOfMinute", 60_000_000_000, vec![1, 2, 1, 1, 1]),
        ("toStartOfHour", 3_600_000_000_000, vec![1, 3, 1, 1]),
        ("toStartOfDay", 86_400_000_000_000, vec![1, 4, 1]),
    ] {
        let result = store.sql("demo",&format!("SELECT {function}(n) AS bucket,count() AS nrows FROM Events GROUP BY bucket ORDER BY bucket")).expect("buckets");
        assert_eq!(result.rows[0][0], V::Int64(-width));
        assert_eq!(
            result.rows.iter().map(|r| r[1].clone()).collect::<Vec<_>>(),
            counts.into_iter().map(V::UInt64).collect::<Vec<_>>()
        );
    }
    store
        .append("demo", "Events", 1, &rows(&[i64::MIN]))
        .expect("min");
    assert!(
        store
            .sql(
                "demo",
                "SELECT toStartOfHour(n) AS h,count() AS c FROM Events GROUP BY h"
            )
            .is_err()
    );
}

pub(super) fn summing(column: ViewColumn) -> MaterializedView {
    MaterializedView {
        name: "daily".into(),
        target: ViewTarget::SummingMergeTree {
            order_by: vec!["tenant".into()],
        },
        source: AnalyticsRelation::Logs,
        columns: vec![ViewColumn::key("tenant"), column],
        filters: Vec::new(),
        distinct: false,
        order_by: Vec::new(),
        limit: None,
    }
}

#[test]
fn summing_failed_or_lost_selection_preserves_the_exact_input_prefix_and_old_pages() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view(
            "demo",
            &summing(ViewColumn::count("records")),
            false,
            || Ok(vec![0]),
        )
        .expect("create");
    for first in 0..5 {
        publish(&storage, first, &["x"], 3).expect("insert");
    }
    let old = fixture.open("unwarmed");
    old.load_views(1).expect("old catalog");
    let pin = old.open("demo", "daily").expect("pin three pages");
    let before = old.views.list("demo").expect("old");
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    assert!(storage.optimize_view("demo", "daily").is_err());
    let check = fixture.open("after-failure");
    check.load_views(1).expect("recover");
    assert_eq!(check.views.list("demo").expect("same"), before);
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    let selected = storage
        .optimize_view("demo", "daily")
        .expect("lost response recovered");
    assert_eq!((selected.generation, selected.rows), (6, 1));
    publish(&storage, 4, &["x"], 3).expect("replay");
    publish(&storage, 5, &["x"], 3).expect("next");
    let sql = "SELECT tenant,sum(records) AS records FROM daily GROUP BY tenant";
    assert_eq!(
        pin.select_sql(sql).expect("old pages").rows[0][1],
        V::UInt64(5)
    );
    assert_eq!(
        old.sql("demo", sql).expect("latest").rows[0][1],
        V::UInt64(6)
    );
    assert_eq!(
        storage.views.list("demo").expect("next")[0].next_offsets,
        [6]
    );
}

#[test]
fn summing_retry_adopts_the_selected_rewrite_after_both_replies_are_lost() {
    for (measure, rows) in [
        (ViewColumn::count("n"), 1),
        (ViewColumn::count_non_null("trace_id", "n"), 0),
    ] {
        let fixture = Fixture::new();
        let storage = fixture.open("owner");
        storage
            .create_view("demo", &summing(measure), false, || Ok(vec![0]))
            .expect("register");
        publish(&storage, 0, &["a"], 3).expect("first");
        publish(&storage, 1, &["b"], 3).expect("second");
        let pin = storage.open("demo", "daily").expect("pin");
        let sql = "SELECT tenant,sum(n) AS n FROM daily GROUP BY tenant";
        let before = pin.select_sql(sql).expect("original");
        assert_eq!(before.rows[0][1], V::UInt64(2 * rows));

        fixture.backend.lose_ack.store(true, Ordering::Relaxed);
        fixture.backend.fail_readback.store(true, Ordering::Relaxed);
        storage
            .optimize_view("demo", "daily")
            .expect_err("uncertain");
        let reader = fixture.open("fresh");
        reader.load_views(1).expect("discover selection");
        let durable = reader.views.list("demo").expect("durable");
        let selected = ProjectionVersion {
            generation: 3,
            rows,
        };
        assert_eq!(durable[0].target, selected);
        assert_eq!(durable[0].next_offsets, [2]);
        let writes = storage.stats();
        assert_eq!(
            storage.optimize_view("demo", "daily").expect("retry"),
            selected
        );
        assert_eq!(storage.views.list("demo").expect("reconciled"), durable);
        publish(&storage, 1, &["b"], 3).expect("replay");
        assert_eq!(storage.stats().put_requests, writes.put_requests);
        assert_eq!(storage.stats().compare_and_swaps, writes.compare_and_swaps);
        let latest = storage.sql("demo", sql).expect("selected rows");
        assert_eq!(latest.rows.len() as u64, rows);
        if rows != 0 {
            assert_eq!(latest.rows, before.rows);
        }
        publish(&storage, 2, &["c"], 3).expect("continue");
        assert_eq!(
            storage.sql("demo", sql).expect("new").rows[0][1],
            V::UInt64(3 * rows)
        );
        assert_eq!(pin.select_sql(sql).expect("retained"), before);
    }
}

#[test]
fn summing_rejects_competing_scans_while_a_batch_is_awaiting_selection() {
    let fixture = Fixture::new();
    let storage = fixture.open("owner");
    let mut view = summing(ViewColumn::count("n"));
    view.columns[0] = ViewColumn::key("offset");
    view.target = ViewTarget::SummingMergeTree {
        order_by: vec!["offset".into()],
    };
    storage
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("register");
    publish(&storage, 0, &["a"; 128], 3).expect("distinct keys");
    let (signal, ready) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause.lock().expect("arm") = Some((signal, wait));
    std::thread::scope(|scope| {
        let merge = scope.spawn(|| storage.optimize_view("demo", "daily"));
        ready.recv_timeout(Duration::from_secs(10)).expect("staged");
        let before = storage.stats();
        for _ in 0..3 {
            let error = storage
                .optimize_view("demo", "daily")
                .expect_err("merge capacity");
            assert!(error.to_string().contains("retry OPTIMIZE"), "{error}");
        }
        assert_eq!(
            storage.stats(),
            before,
            "rejected before opening another snapshot"
        );
        let pin = storage.open("demo", "daily").expect("read while staging");
        assert_eq!(pin.version().generation, 1);
        release.send(()).expect("select");
        assert_eq!(merge.join().expect("join").expect("merge").rows, 128);
        assert_eq!(
            pin.select_sql("SELECT * FROM daily LIMIT 128")
                .expect("old")
                .rows
                .len(),
            128
        );
    });
    assert_eq!(
        storage
            .optimize_view("demo", "daily")
            .expect("slot returned")
            .generation,
        3
    );
}

#[test]
fn summing_does_not_wait_with_a_grouped_batch_behind_source_dispatch() {
    let fixture = Fixture::new();
    let storage = fixture.open("owner");
    storage
        .create_view("demo", &summing(ViewColumn::count("n")), false, || {
            Ok(vec![0])
        })
        .expect("register");
    publish(&storage, 0, &["a"], 3).expect("first");
    let (signal, ready) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause.lock().expect("arm") = Some((signal, wait));
    std::thread::scope(|scope| {
        let insert = scope.spawn(|| publish(&storage, 1, &["b"], 3));
        ready.recv_timeout(Duration::from_secs(10)).expect("staged");
        let error = storage
            .optimize_view("demo", "daily")
            .expect_err("dispatch busy");
        assert!(error.to_string().contains("retry OPTIMIZE"), "{error}");
        release.send(()).expect("select");
        insert.join().expect("join").expect("insert");
    });
    assert_eq!(
        storage.optimize_view("demo", "daily").expect("retry").rows,
        1
    );
    let current = storage
        .sql("demo", "SELECT * FROM daily LIMIT 1")
        .expect("total");
    assert_eq!(current.rows[0][1], V::UInt64(2));
}

#[test]
fn summing_all_default_measure_selects_an_empty_generation_and_can_append() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view(
            "demo",
            &summing(ViewColumn::count_non_null("trace_id", "traced")),
            false,
            || Ok(vec![0]),
        )
        .expect("create");
    publish(&storage, 0, &["x"], 3).expect("no trace");
    let old = storage.open("demo", "daily").expect("old");
    let next = storage.optimize_view("demo", "daily").expect("empty merge");
    assert_eq!(
        next,
        ProjectionVersion {
            generation: 2,
            rows: 0
        }
    );
    let loaded = fixture.open("new-owner");
    loaded.load_views(1).expect("reopen");
    assert_eq!(
        loaded.views.list("demo").expect("views")[0].next_offsets,
        [1]
    );
    assert_eq!(loaded.open("demo", "daily").expect("empty").version(), next);
    publish(&loaded, 1, &["y"], 3).expect("append after empty");
    let sql = "SELECT * FROM daily LIMIT 2";
    assert_eq!(old.select_sql(sql).expect("old").rows[0][1], V::UInt64(0));
    let result = loaded.sql("demo", sql).expect("new");
    assert_eq!(
        result.version,
        ProjectionVersion {
            generation: 3,
            rows: 1
        }
    );
    assert_eq!(result.rows[0][1], V::UInt64(0));
}

#[test]
fn summing_racing_insert_advances_without_losing_or_reapplying_a_part() {
    let fixture = Fixture::new();
    let storage = fixture.open("writer");
    storage
        .create_view("demo", &summing(ViewColumn::count("n")), false, || {
            Ok(vec![0])
        })
        .expect("register");
    publish(&storage, 0, &["a", "b"], 3).expect("initial");
    let (ready, started) = channel();
    let (resume, release) = channel();
    *fixture.backend.pause_payload.lock().expect("fault") = Some((ready, release));
    std::thread::scope(|scope| {
        let merge = scope.spawn(|| storage.optimize_view("demo", "daily"));
        started
            .recv_timeout(Duration::from_secs(10))
            .expect("reading an old generation");
        publish(&storage, 2, &["c"], 3).expect("concurrent insert");
        resume.send(()).expect("continue");
        let error = merge.join().expect("join").expect_err("stale merge");
        assert!(error.to_string().contains("retry OPTIMIZE"), "{error}");
    });
    let sql = "SELECT tenant,sum(n) AS n FROM daily GROUP BY tenant";
    let before = storage.sql("demo", sql).expect("total");
    assert_eq!(before.rows[0][1], V::UInt64(3));
    assert_eq!(before.version.rows, 2);
    let merged = storage.optimize_view("demo", "daily").expect("retry");
    assert_eq!(merged.rows, 1);
    assert_eq!(storage.sql("demo", sql).expect("post").rows, before.rows);
    assert_eq!(
        storage.views.list("demo").expect("position")[0].next_offsets,
        [3]
    );
}

#[test]
fn summing_rejects_a_missing_or_mismatched_consolidation_boundary() {
    use crate::TelemetryObjectStore;
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    writer
        .create_view("demo", &summing(ViewColumn::count("n")), false, || {
            Ok(vec![0])
        })
        .expect("view");
    publish(&writer, 0, &["a"], 2).expect("first");
    publish(&writer, 1, &["b"], 2).expect("second");
    writer.optimize_view("demo", "daily").expect("merged");
    let snapshot = writer.open("demo", "daily").expect("selected");
    let namespace = snapshot.tier.root().pages[0]
        .page_key
        .split_once("/transactions/")
        .expect("namespace")
        .0;
    let key = format!("{namespace}/CURRENT");
    let backend = &fixture.backend;
    let bytes = backend.get(&key, 64 << 10).expect("pointer");
    for base in [None, Some(0), Some(1), Some(3)] {
        let mut pointer: serde_json::Value = serde_json::from_slice(&bytes).expect("json");
        pointer["view_base_generation"] = serde_json::json!(base);
        let token = backend
            .head(&key)
            .expect("metadata")
            .expect("CURRENT")
            .version_token;
        backend
            .compare_and_swap(
                &key,
                Some(&token),
                &serde_json::to_vec(&pointer).expect("encode"),
            )
            .expect("substitute");
        assert!(fixture.open("malformed").load_views(1).is_err(), "{base:?}");
    }
    assert_eq!(
        snapshot
            .select_sql("SELECT * FROM daily LIMIT 1")
            .expect("old pin")
            .rows[0][1],
        V::UInt64(2)
    );
}
