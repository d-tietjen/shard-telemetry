//! Typed samples, target transfers and publication failure boundaries.

use super::materialized::publish;
use super::*;
use crate::AnalyticsRelation;
use ProjectionFunction as F;
use ProjectionType as T;

fn field(name: &str, kind: T, nullable: bool) -> ProjectionColumn {
    ProjectionColumn {
        name: name.into(),
        kind,
        nullable,
    }
}

fn append(
    store: &Storage,
    name: &str,
    generation: u64,
    columns: &[ProjectionColumn],
    rows: Vec<Vec<V>>,
) -> Result<ProjectionVersion, LokiApiError> {
    store.append(
        "demo",
        name,
        generation,
        &ProjectionBatch {
            columns: columns.iter().map(|col| col.name.clone()).collect(),
            rows,
        },
    )
}

fn copy_states(store: &Storage, sql: &str) -> ProjectionResult {
    let result = store.sql("demo", sql).expect("states");
    store
        .create(
            "demo",
            &ProjectionSchema {
                name: "partials".into(),
                columns: result.columns.clone(),
            },
        )
        .expect("target");
    append(store, "partials", 0, &result.columns, result.rows.clone()).expect("states");
    result
}

#[test]
fn typed_states_preserve_nulls_exact_extrema_and_wide_totals() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    let input = ProjectionSchema {
        name: "samples".into(),
        columns: vec![
            field("g", T::Int32, false),
            field("i", T::Int64, true),
            field("u", T::UInt64, true),
            field("f", T::Float64, true),
            field("txt", T::String, true),
            field("b", T::Bool, true),
        ],
    };
    store.create("demo", &input).expect("samples");
    append(
        &store,
        "samples",
        0,
        &input.columns,
        vec![
            vec![V::Int32(0), V::Null, V::Null, V::Null, V::Null, V::Null],
            vec![
                V::Int32(1),
                V::Int64(i64::MAX),
                V::UInt64(u64::MAX),
                V::Float64(0.5),
                V::String("é".into()),
                V::Bool(false),
            ],
            vec![
                V::Int32(1),
                V::Int64(1),
                V::UInt64(u64::MAX),
                V::Float64(-2.0),
                V::String("".into()),
                V::Bool(true),
            ],
            vec![
                V::Int32(2),
                V::Int64(-1),
                V::UInt64(0),
                V::Null,
                V::Null,
                V::Null,
            ],
        ],
    )
    .expect("samples");
    let states = copy_states(
        &store,
        "SELECT g, countState() AS n, countState(i) AS k, sumState(i) AS s, sumState(u) AS u_sum, minState(i) AS lo, maxState(u) AS hi, avgState(i) AS a, avgState(u) AS ua, minState(txt) AS least, maxState(txt) AS greatest, maxState(b) AS any_true, minState(f) AS flo, sumState(f) AS fs, avgState(f) AS fa FROM samples GROUP BY g ORDER BY g",
    );
    assert!(states.columns[1..].iter().all(|c| !c.nullable));
    let signature = ProjectionStateType::new(F::Avg, Some(&input.columns[1])).expect("signature");
    assert_eq!(states.columns[7].kind, T::AggregateFunction(signature));
    let fresh = fixture.open("reader");
    let desc = fresh.sql("demo", "DESCRIBE TABLE partials").expect("types");
    assert_eq!(
        desc.rows[1][1],
        V::String("AggregateFunction(count)".into())
    );
    assert_eq!(
        desc.rows[7][1],
        V::String("AggregateFunction(avg, Nullable(Int64))".into())
    );

    let result = fresh.sql("demo","SELECT countMerge(n) AS n, countMerge(k) AS k, sumMerge(s) AS s, minMerge(lo) AS lo, maxMerge(hi) AS hi, avgMerge(a) AS a, avgMerge(ua) AS ua, minMerge(least) AS least, maxMerge(greatest) AS greatest, maxMerge(any_true) AS any_true, minMerge(flo) AS flo, sumMerge(fs) AS fs, avgMerge(fa) AS fa FROM partials").expect("combined");
    assert_eq!(
        result.rows,
        [vec![
            V::UInt64(4),
            V::UInt64(3),
            V::Int64(i64::MAX),
            V::Int64(-1),
            V::UInt64(u64::MAX),
            V::Float64(i64::MAX as f64 / 3.0),
            V::Float64((u128::from(u64::MAX) * 2) as f64 / 3.0),
            V::String("".into()),
            V::String("é".into()),
            V::Bool(true),
            V::Float64(-2.0),
            V::Float64(-1.5),
            V::Float64(-0.75)
        ]]
    );
    let empty = fresh.sql("demo","SELECT g, countMerge(n) AS n, countMerge(k) AS k, sumMerge(s) AS s, minMerge(lo) AS lo, maxMerge(hi) AS hi, avgMerge(a) AS a FROM partials WHERE g=0 GROUP BY g").expect("all NULL");
    assert_eq!(
        empty.rows,
        [vec![
            V::Int32(0),
            V::UInt64(1),
            V::UInt64(0),
            V::Null,
            V::Null,
            V::Null,
            V::Null
        ]]
    );
    for name in ["s", "u_sum"] {
        let sql = format!("SELECT sumMerge({name}) AS v FROM partials WHERE g=1");
        assert!(
            fresh
                .sql("demo", &sql)
                .expect_err("narrowing overflow")
                .to_string()
                .contains("range")
        );
    }
    let before = store.stats();
    for sql in [
        "SELECT avgMerge(s) AS wrong FROM partials",
        "SELECT sumMerge(a) AS wrong FROM partials",
        "SELECT countMerge(g) AS wrong FROM partials",
        "SELECT minState(hi) AS wrong FROM partials",
        "SELECT s, countMerge(n) AS total FROM partials GROUP BY s",
        "SELECT g FROM partials ORDER BY s LIMIT 1",
        "SELECT g FROM partials WHERE s IS NOT NULL LIMIT 1",
        "SELECT minState(g) AS v FROM partials ORDER BY v",
        "SELECT avgMerge(a) AS wrong FROM partials GROUP BY g",
        "SELECT count() AS n FROM samples",
        "SELECT sum(i) AS s FROM samples",
    ] {
        assert!(store.sql("demo", sql).is_err(), "{sql}");
    }
    let mut damaged = states.rows[1].clone();
    damaged.swap(3, 7);
    assert!(append(&store, "partials", 1, &states.columns, vec![damaged]).is_err());
    assert_eq!(store.stats().put_requests, before.put_requests);
    assert_eq!(store.stats().compare_and_swaps, before.compare_and_swaps);
}

#[test]
fn empty_averages_order_before_limit_across_stored_partials() {
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    let samples = ProjectionSchema {
        name: "samples".into(),
        columns: vec![
            field("g", T::Int32, false),
            field("i", T::Int64, false),
            field("v", T::Int64, true),
        ],
    };
    writer.create("demo", &samples).expect("samples");
    let rows =
        [(1, 2), (1, 3), (3, 1), (3, 2)].map(|(g, n)| vec![V::Int32(g), V::Int64(n), V::Int64(n)]);
    append(&writer, "samples", 0, &samples.columns, rows.into()).expect("inputs");

    // The middle key gets real empty states from a global reduction with
    // no matching rows. Its non-nullable and nullable averages differ.
    let mut partials = ProjectionSchema {
        name: "partials".into(),
        columns: vec![samples.columns[0].clone()],
    };
    for g in 1..=3 {
        let sql = format!("SELECT avgState(i) AS a, avgState(v) AS b FROM samples WHERE g={g}");
        let mut result = writer.sql("demo", &sql).expect("reduce");
        if g == 1 {
            partials.columns.extend(result.columns);
            writer.create("demo", &partials).expect("partials");
        }
        let mut row = result.rows.pop().expect("global state");
        row.insert(0, V::Int32(g));
        append(
            &writer,
            "partials",
            (g - 1) as u64,
            &partials.columns,
            vec![row],
        )
        .expect("store states");
    }
    let reader = fixture.open("reader");
    let mut actual = String::new();
    for sql in include_str!("../../../tests/data/aggregating/order.sql")
        .lines()
        .filter(|line| line.starts_with("SELECT "))
    {
        let result = reader.sql("demo", sql).expect("ordered averages");
        for row in result.rows {
            let [V::Int32(g), V::Float64(mean), opt] = row.as_slice() else {
                panic!("unexpected result {row:?}");
            };
            if *g == 2 {
                assert!(mean.is_nan());
                assert_eq!(opt, &V::Null);
            } else {
                assert_eq!(opt, &V::Float64(*mean));
            }
            // The stock JSON output maps both NaN and NULL to null.
            let nullable = (*opt != V::Null).then_some(*mean);
            actual.push_str(&serde_json::to_string(&(g, mean, nullable)).expect("order row"));
            actual.push('\n');
        }
    }
    assert_eq!(
        actual,
        include_str!("../../../tests/data/aggregating/order.jsonl")
    );
}

#[test]
fn empty_global_states_bind_without_rows_and_exhaustion_is_explicit() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    store.create("demo", &schema()).expect("events");
    let sql = "SELECT countState() AS records,sumState(n) AS s,minState(n) AS lo,maxState(n) AS hi,avgState(n) AS a FROM Events";
    let result = copy_states(&store, sql);
    assert_eq!(result.rows.len(), 1);
    let query = "SELECT countMerge(records) AS c,sumMerge(s) AS s,minMerge(lo) AS lo,maxMerge(hi) AS hi,avgMerge(a) AS a FROM partials";
    let result = store.sql("demo", query).expect("defaults");
    assert_eq!(
        result.rows[0][..4],
        [V::UInt64(0), V::Int64(0), V::Int64(0), V::Int64(0)]
    );
    assert!(matches!(result.rows[0][4], V::Float64(n) if n.is_nan()));
    let mut small = fixture.open("small");
    small.work.max_winner_bytes = 64;
    for sql in [sql, query] {
        assert!(
            small
                .sql("demo", sql)
                .expect_err("no group fits")
                .to_string()
                .contains("byte capacity")
        );
        assert!(
            small
                .sql("demo", &format!("{sql} LIMIT 0"))
                .expect("schema")
                .rows
                .is_empty()
        );
    }
}

fn definition() -> MaterializedView {
    MaterializedView {
        name: "stats".into(),
        target: ViewTarget::AggregatingMergeTree {
            order_by: vec!["tenant".into()],
        },
        source: AnalyticsRelation::Logs,
        columns: vec![
            ViewColumn::key("tenant"),
            ViewColumn::count_state("n"),
            ViewColumn::state(F::Avg, "severity_number", "a"),
            ViewColumn::state(F::Min, "message", "least"),
            ViewColumn::state(F::Max, "message", "greatest"),
        ],
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    }
}

#[test]
fn retained_all_null_group_and_count_only_input_survive_consolidation() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    let mut view = definition();
    view.columns = vec![
        ViewColumn::key("tenant"),
        ViewColumn::state(F::Count, "trace_id", "n"),
        ViewColumn::state(F::Min, "trace_id", "first"),
    ];
    store
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("view");
    publish(&store, 0, &["a"], 1).expect("first");
    publish(&store, 1, &["b"], 2).expect("second");
    let sql =
        "SELECT tenant, countMerge(n) AS n, minMerge(first) AS first FROM stats GROUP BY tenant";
    let before = store.sql("demo", sql).expect("no trace ids");
    assert_eq!(
        before.rows,
        [vec![V::String("demo".into()), V::UInt64(0), V::Null]]
    );
    assert_eq!(
        store.optimize_view("demo", "stats").expect("combine").rows,
        1
    );
    assert_eq!(store.sql("demo", sql).expect("retained").rows, before.rows);
}

#[test]
fn global_count_uses_the_visible_columns_of_an_independent_target() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    let count = T::AggregateFunction(ProjectionStateType::new(F::Count, None).expect("signature"));
    store
        .create(
            "demo",
            &ProjectionSchema {
                name: "physical".into(),
                columns: vec![
                    field("hidden", T::UInt32, false),
                    field("records", count, false),
                    field("extra", count, false),
                ],
            },
        )
        .expect("target");
    let mut view = definition();
    view.target = ViewTarget::To("physical".into());
    view.columns = vec![ViewColumn::count_state("records")];
    store
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("view");
    for (offset, values) in [(0, &["a", "b"][..]), (2, &["c"][..])] {
        publish(&store, offset, values, 1).expect("source");
    }
    let physical = store
        .sql(
            "demo",
            "SELECT countMerge(records) AS n,countMerge(extra) AS e FROM physical",
        )
        .expect("all fields");
    assert_eq!(physical.rows, [vec![V::UInt64(3), V::UInt64(0)]]);
    assert!(
        store
            .sql("demo", "SELECT countMerge(extra) AS n FROM stats")
            .is_err()
    );
    copy_states(&store, "SELECT countState() AS parts FROM stats");
    assert_eq!(
        store
            .sql("demo", "SELECT countMerge(parts) AS n FROM partials")
            .expect("two state rows")
            .rows,
        [vec![V::UInt64(2)]]
    );
}

#[test]
fn expanded_count_states_refuse_one_byte_short_without_advancing_the_target() {
    let fixture = Fixture::new();
    let mut store = fixture.open("writer");
    let count = T::AggregateFunction(ProjectionStateType::new(F::Count, None).expect("count"));
    let columns = (0..8)
        .map(|i| field(&format!("s{i}"), count, false))
        .collect::<Vec<_>>();
    let V::State(empty) = count.default_value() else {
        panic!("count state")
    };
    assert_eq!(empty.heap_bytes(), 0);
    let bytes = size_of::<Vec<V>>() + columns.len() * size_of::<V>();
    eprintln!(
        "expanded count_state_len={} state_heap_bytes={} target_fields={} batch_bytes={bytes}",
        empty.as_bytes().len(),
        empty.heap_bytes(),
        columns.len()
    );
    store
        .create(
            "demo",
            &ProjectionSchema {
                name: "wide".into(),
                columns,
            },
        )
        .expect("target");
    let mut view = definition();
    view.target = ViewTarget::To("wide".into());
    view.columns = vec![ViewColumn::count_state("s0")];
    store
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("view");
    publish(&store, 0, &["original"], 1).expect("initial");
    let sql = "SELECT countMerge(s0) AS seen, countMerge(s7) AS extra FROM wide";
    let before = store.sql("demo", sql).expect("before");
    assert_eq!(before.rows, [vec![V::UInt64(1), V::UInt64(0)]]);

    store.work.max_winner_bytes = bytes - 1;
    let error = publish(&store, 1, &["b", "c"], 1).expect_err("one byte short");
    assert!(error.to_string().contains("winner capacity"), "{error}");
    let reader = fixture.open("reader");
    reader.load_views(1).expect("reopen");
    let status = reader.views.list("demo").expect("unchanged");
    assert_eq!(status[0].next_offsets, [1]);
    assert_eq!(status[0].target, before.version);
    assert!(status[0].last_error.is_some());
    assert_eq!(reader.sql("demo", sql).expect("prior state"), before);

    store.work.max_winner_bytes = bytes;
    publish(&store, 1, &["b", "c"], 1).expect("exact capacity");
    publish(&store, 1, &["b", "c"], 1).expect("replay");
    let status = store.views.list("demo").expect("resumed");
    assert_eq!(status[0].next_offsets, [3]);
    assert!(status[0].last_error.is_none());
    assert_eq!(
        store.sql("demo", sql).expect("retry").rows,
        [vec![V::UInt64(3), V::UInt64(0)]]
    );
}

#[test]
fn exhausted_text_or_failed_selection_preserves_preceding_cursor_and_state() {
    let fixture = Fixture::new();
    let mut store = fixture.open("writer");
    store
        .create_view("demo", &definition(), false, || Ok(vec![0]))
        .expect("view");
    publish(&store, 0, &["a", "b", "c"], 2).expect("first");
    let query = "SELECT countMerge(n) AS n,avgMerge(a) AS a,minMerge(least) AS first,maxMerge(greatest) AS last FROM stats";
    let pin = fixture.open("reader");
    pin.load_views(1).expect("views");
    let old = pin.open("demo", "stats").expect("pin");
    let first = old.select_sql(query).expect("initial");
    assert_eq!(
        first.rows,
        [vec![
            V::UInt64(3),
            V::Float64(2.0),
            V::String("a".into()),
            V::String("c".into())
        ]]
    );
    let text = "z".repeat(4096);
    let original = store.work;
    store.work.max_winner_bytes = 2048;
    let error = publish(&store, 3, &[&text], 10).expect_err("text budget");
    assert!(error.to_string().contains("byte capacity"), "{error}");
    let status = store.views.list("demo").expect("behind");
    assert_eq!(status[0].next_offsets, [3]);
    assert_eq!(status[0].target, first.version);
    assert!(status[0].last_error.is_some());
    assert_eq!(store.sql("demo", query).expect("unchanged"), first);
    store.work = original;
    publish(&store, 3, &[&text], 10).expect("retry");
    let before = store.sql("demo", query).expect("two parts");
    assert_eq!(
        before.rows,
        [vec![
            V::UInt64(4),
            V::Float64(4.0),
            V::String("a".into()),
            V::String(text)
        ]]
    );
    let cursor = store.views.list("demo").expect("progress");
    store.work.max_winner_bytes = 2048;
    assert!(store.optimize_view("demo", "stats").is_err());
    assert!(store.sql("demo", query).is_err());
    store.work = original;
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    assert!(store.optimize_view("demo", "stats").is_err());
    let fresh = fixture.open("fresh");
    fresh.load_views(1).expect("catalog");
    assert_eq!(fresh.views.list("demo").expect("same"), cursor);
    assert_eq!(
        fresh
            .sql("demo", query)
            .expect("unchanged after two failures"),
        before
    );
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    let version = store.optimize_view("demo", "stats").expect("reconciled");
    assert_eq!(
        version,
        ProjectionVersion {
            generation: 3,
            rows: 1
        }
    );
    assert_eq!(
        store.sql("demo", query).expect("combined").rows,
        before.rows
    );
    assert_eq!(old.select_sql(query).expect("first pin"), first);
    assert_eq!(
        store.views.list("demo").expect("progress")[0].next_offsets,
        [4]
    );
}

#[test]
fn consolidation_rejects_stale_inputs_and_reads_an_independent_retry() {
    let fixture = Fixture::new();
    let store = fixture.open("writer");
    store
        .create_view("demo", &definition(), false, || Ok(vec![0]))
        .expect("view");
    publish(&store, 0, &["a", "b", "c"], 2).expect("first");
    let (ready, started) = channel();
    let (resume, release) = channel();
    *fixture.backend.pause_payload.lock().expect("fault") = Some((ready, release));
    std::thread::scope(|scope| {
        let merging = scope.spawn(|| store.optimize_view("demo", "stats"));
        started
            .recv_timeout(Duration::from_secs(10))
            .expect("in flight");
        publish(&store, 3, &["d"], 10).expect("advance");
        resume.send(()).expect("resume");
        assert!(
            merging
                .join()
                .expect("join")
                .expect_err("stale")
                .to_string()
                .contains("retry OPTIMIZE")
        );
    });
    let sql = "SELECT countMerge(n) AS n, avgMerge(a) AS a FROM stats";
    let old = store.sql("demo", sql).expect("both blocks");
    assert_eq!(old.rows, [vec![V::UInt64(4), V::Float64(4.0)]]);
    assert_eq!(old.version.rows, 2);
    assert_eq!(store.optimize_view("demo", "stats").expect("retry").rows, 1);
    assert_eq!(store.sql("demo", sql).expect("merged").rows, old.rows);
}

#[test]
fn raw_and_merged_snapshots_protect_their_parts_until_the_last_reader_leaves() {
    use crate::TelemetryObjectStore;

    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    writer
        .create_view("demo", &definition(), false, || Ok(vec![0]))
        .expect("view");
    publish(&writer, 0, &["a", "b", "c"], 2).expect("first");
    publish(&writer, 3, &["d"], 10).expect("second");
    let raw = "SELECT * FROM stats LIMIT 8";
    let totals = "SELECT countMerge(n) AS n, avgMerge(a) AS a FROM stats";
    let original = writer.sql("demo", raw).expect("original parts");
    assert_eq!(original.rows.len(), 2);
    assert!(
        original
            .rows
            .iter()
            .all(|row| matches!(row[1], V::State(_)))
    );

    // Use separate, cold readers. Zero grace makes the next publication
    // eligible to reclaim any unprotected keys.
    let reader = fixture.open("raw");
    reader.load_views(1).expect("raw catalog");
    let held = reader.open("demo", "stats").expect("raw snapshot");
    let other = fixture.open("merge");
    other.load_views(1).expect("merge catalog");
    let merged = other.open("demo", "stats").expect("merge snapshot");
    let mut keys = vec![held.tier.root().pages[0].page_key.clone()];
    for group in &held.tail.as_ref().expect("tail").groups {
        keys.push(group.manifest_key.clone());
        let manifest = held.tier.load_group(group).expect("manifest");
        keys.extend(manifest.artifacts.into_iter().map(|file| file.object_key));
    }
    assert_eq!(keys.len(), 7);
    let check = |present| {
        for key in &keys {
            assert_eq!(
                fixture.backend.head(key).expect("probe").is_some(),
                present,
                "{key}"
            );
        }
    };

    writer
        .optimize_view("demo", "stats")
        .expect("first rewrite");
    drop(writer);
    let next = fixture.open("reopened");
    next.load_views(1).expect("reopen");
    publish(&next, 4, &["e", "f"], 7).expect("advance");
    next.optimize_view("demo", "stats").expect("second rewrite");
    check(true);
    assert_eq!(held.select_sql(raw).expect("raw parts"), original);
    drop(held);
    publish(&next, 6, &["g"], 5).expect("one remaining reader");
    check(true);
    let previous = merged.select_sql(totals).expect("pinned merge");
    assert_eq!(previous.version, original.version);
    assert_eq!(previous.rows, [vec![V::UInt64(4), V::Float64(4.0)]]);
    drop(merged);
    publish(&next, 7, &["h"], 5).expect("retire unpinned parts");
    check(false);
    let latest = fixture.open("latest");
    latest.load_views(1).expect("latest catalog");
    assert_eq!(
        latest.sql("demo", totals).expect("current merge").rows,
        [vec![V::UInt64(8), V::Float64(5.0)]]
    );
}
