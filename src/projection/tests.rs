use super::*;
use ProjectionValue as V;

fn schema() -> ProjectionSchema {
    ProjectionSchema {
        name: "Events".into(),
        columns: vec![
            ProjectionColumn {
                name: "n".into(),
                kind: ProjectionType::Int64,
                nullable: false,
            },
            ProjectionColumn {
                name: "note".into(),
                kind: ProjectionType::String,
                nullable: true,
            },
        ],
    }
}

#[test]
fn validates_schema_identifiers_and_unambiguous_columns() {
    let mut target = schema();
    target.validate().expect("valid");
    target.columns[0].name = "note".into();
    assert!(target.validate().is_err());
    for name in ["", "3event", "my.event", "/t", "s p", "../a"] {
        assert!(validate_name(name).is_err());
    }
    let number = &schema().columns[0];
    assert!(!V::Null.valid_for(number));
    assert!(!V::UInt64(1).valid_for(number));
    assert!(V::Int64(i64::MIN).valid_for(number));
}

mod aggregating;
mod cursor;
mod fixture;
mod history;
mod joins;
mod materialized;
mod refresh;
mod summing;

use fixture::Fixture;
use std::sync::atomic::Ordering;
use std::sync::mpsc::channel;
use std::time::Duration;

const ALL: &str = "SELECT * FROM Events LIMIT 20";

fn batch(rows: Vec<Vec<V>>) -> ProjectionBatch {
    ProjectionBatch {
        columns: vec!["n".into(), "note".into()],
        rows,
    }
}

fn rows(values: &[i64]) -> ProjectionBatch {
    batch(values.iter().map(|&n| vec![V::Int64(n), V::Null]).collect())
}

#[test]
fn failed_publication_preserves_complete_generation_and_lost_ack_is_reconciled() {
    let f = Fixture::new();
    let writer = f.open("writer");
    writer.create("tenant", &schema()).expect("create");
    writer
        .append("tenant", "Events", 0, &rows(&[1, 2]))
        .expect("first");
    f.backend.fail_page.store(true, Ordering::Relaxed);
    assert!(
        writer
            .append("tenant", "Events", 1, &rows(&[3, 4]))
            .is_err()
    );
    assert_eq!(std::fs::read_dir(&writer.spool).expect("spool").count(), 0);
    let reader = f.open("reader");
    let pinned = reader.open("tenant", "Events").expect("old generation");
    assert_eq!(
        pinned.version(),
        ProjectionVersion {
            generation: 1,
            rows: 2
        }
    );
    assert_eq!(
        pinned.select_sql(ALL).expect("old").rows,
        rows(&[1, 2]).rows
    );
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    let state = writer
        .append("tenant", "Events", 1, &rows(&[3, 4]))
        .expect("recover acknowledgement");
    assert_eq!(
        state,
        ProjectionVersion {
            generation: 2,
            rows: 4
        }
    );
    assert!(
        writer
            .append("tenant", "Events", 1, &rows(&[3, 4]))
            .is_err()
    );
    assert_eq!(
        reader.sql("tenant", ALL).expect("current").rows,
        rows(&[1, 2, 3, 4]).rows
    );
    assert_eq!(
        pinned.select_sql(ALL).expect("still pinned").rows,
        rows(&[1, 2]).rows
    );
}

#[test]
fn an_empty_projection_needs_no_pending_probe_but_a_writer_still_does() {
    let f = Fixture::new();
    let writer = f.open("writer");
    writer.create("t", &schema()).expect("empty target");
    f.backend.fail_pending_head.store(true, Ordering::Relaxed);
    let reader = f.open("fresh");
    let empty = reader.open("t", "Events").expect("empty selection");
    assert_eq!(reader.stats().head_requests, 2, "schema and CURRENT");
    assert_eq!(empty.version(), ProjectionVersion::default());
    assert!(empty.select_sql(ALL).expect("empty query").rows.is_empty());
    let before = writer.stats();
    let error = writer
        .append("t", "Events", 0, &rows(&[1]))
        .expect_err("writer must check PENDING");
    assert!(
        error.to_string().contains("injected publication failure"),
        "{error}"
    );
    assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
    assert_eq!(writer.stats().put_requests, before.put_requests);
    f.backend.fail_pending_head.store(false, Ordering::Relaxed);
    writer.append("t", "Events", 0, &rows(&[1])).expect("retry");
    assert!(empty.select_sql(ALL).expect("still pinned").rows.is_empty());
    assert_eq!(
        reader.sql("t", ALL).expect("published").rows,
        rows(&[1]).rows
    );
}

#[test]
fn reader_observes_only_the_selected_generation_while_an_append_is_staged() {
    let f = Fixture::new();
    let store = f.open("both");
    store.create("t", &schema()).expect("create");
    store.append("t", "Events", 0, &rows(&[1])).expect("seed");
    let (signal, ready) = channel();
    let (release, wait) = channel();
    *f.backend.pause.lock().expect("arm") = Some((signal, wait));
    std::thread::scope(|scope| {
        let writer = scope.spawn(|| store.append("t", "Events", 1, &rows(&[2])));
        ready.recv_timeout(Duration::from_secs(10)).expect("staged");
        f.backend.fail_pending_head.store(true, Ordering::Relaxed);
        let reader = f.open("fresh");
        let pinned = reader.open("t", "Events").expect("concurrent snapshot");
        assert_eq!(reader.stats().head_requests, 2, "schema and CURRENT");
        assert_eq!(pinned.select_sql(ALL).expect("read").rows, rows(&[1]).rows);
        assert_eq!(
            store.sql("t", ALL).expect("same writer").rows,
            rows(&[1]).rows
        );
        assert!(store.append("t", "Events", 1, &rows(&[9])).is_err());
        f.backend.fail_pending_head.store(false, Ordering::Relaxed);
        release.send(()).expect("resume");
        writer.join().expect("join").expect("append");
        store
            .append("t", "Events", 2, &rows(&[3]))
            .expect("roll page");
        store
            .append("t", "Events", 3, &rows(&[4]))
            .expect("replace tail");
        assert_eq!(
            pinned.select_sql(ALL).expect("pinned").rows,
            rows(&[1]).rows
        );
        assert_eq!(
            store.sql("t", ALL).expect("latest").rows,
            rows(&[1, 2, 3, 4]).rows
        );
    });
}

#[test]
fn malformed_batches_queries_and_incompatible_schemas_never_publish() {
    let f = Fixture::new();
    let store = f.open("owner");
    store.create("t", &schema()).expect("schema");
    let before = store.stats();
    let mut other = schema();
    other.columns[0].nullable = true;
    assert!(store.create("t", &other).is_err());
    let mut duplicate = rows(&[4]);
    duplicate.columns[1] = "n".into();
    let mut missing = rows(&[4]);
    missing.columns.pop();
    let mut unknown = rows(&[4]);
    unknown.columns[0] = "N".into();
    for bad in [
        duplicate,
        missing,
        unknown,
        batch(vec![vec![V::Null, V::Null]]),
        batch(vec![vec![V::Int64(1)]]),
        batch(vec![vec![V::Int64(1), V::String("x".repeat(262_145))]]),
        batch(vec![
            vec![V::Int64(1), V::Null],
            vec![V::Int64(2), V::Bool(true)],
        ]),
    ] {
        assert!(
            store
                .append("t", "Events", 0, &bad)
                .expect_err("invalid batch")
                .is_bad_request()
        );
    }
    assert_eq!(
        store.append("t", "Events", 0, &rows(&[])).expect("empty"),
        ProjectionVersion::default()
    );
    let snapshot = store.open("t", "Events").expect("open");
    for sql in [
        "INSERT INTO Events VALUES (2,NULL)",
        "SELECT n FROM Events",
        "SELECT * FROM Events LIMIT -1",
        "SELECT * FROM Events LIMIT 1; DROP TABLE Events",
        "SELECT * FROM Events LIMIT 9999999999",
        "SELECT * FROM Events WHERE n = '42' LIMIT 1",
        "SELECT n FROM Events WHERE missing IS NULL LIMIT 2",
        "SELECT n FROM Events WHERE n = 9223372036854775808 LIMIT 1",
        "SELECT n FROM Events WHERE n = 1 OR n = 2 LIMIT 2",
        "SELECT n, n FROM Events LIMIT 2",
        "SELECT n AS a, note AS a FROM Events LIMIT 2",
        "SELECT n AS note FROM Events LIMIT 1",
        "SELECT n FROM Events GROUP BY n LIMIT 1",
        "SELECT n FROM Events ORDER BY missing LIMIT 2",
        "SELECT toString(n) FROM Events LIMIT 1",
        "SELECT * FROM Events LIMIT 1 OFFSET 2",
        "SELECT * FROM Events WHERE note = 'unfinished LIMIT 1",
        "SELECT * FROM Events WHERE note = 'a\\b' LIMIT 1",
        "DESCRIBE TABLE Events; SELECT * FROM Events LIMIT 1",
    ] {
        assert!(
            snapshot.select_sql(sql).expect_err(sql).is_bad_request(),
            "{sql}"
        );
    }
    assert!(snapshot.select_sql(&" ".repeat(16 * 1024 + 1)).is_err());
    assert_eq!(store.stats().put_requests, before.put_requests);
    assert_eq!(store.stats().compare_and_swaps, before.compare_and_swaps);
}

#[test]
fn winner_bytes_and_projected_column_reads_are_bounded() {
    let f = Fixture::new();
    let mut store = f.open("limits");
    store.create("t", &schema()).expect("create");
    let large = V::String("a".repeat(140_000));
    let source = batch(vec![
        vec![V::Int64(2), V::String("first".into())],
        vec![V::Int64(1), large.clone()],
        vec![V::Int64(3), large.clone()],
    ]);
    store.append("t", "Events", 0, &source).expect("append");
    store.work.max_winner_bytes = 512;
    store.work.max_winner_records = 2;
    let snapshot = store.open("t", "Events").expect("snapshot");
    assert!(snapshot.select_sql("SELECT n FROM Events LIMIT 3").is_err());
    assert!(
        snapshot
            .select_sql("SELECT n FROM Events LIMIT 0")
            .expect("zero")
            .rows
            .is_empty()
    );
    assert!(
        snapshot
            .select_sql("SELECT n FROM Events WHERE note IS NULL LIMIT 2")
            .expect("null pruned")
            .rows
            .is_empty()
    );
    assert!(f.backend.payloads.lock().expect("payloads").is_empty());
    let ordered = snapshot
        .select_sql("SELECT n FROM Events ORDER BY n DESC LIMIT 1")
        .expect("pruned column");
    assert_eq!(ordered.rows, vec![vec![V::Int64(3)]]);
    // The first group has two numeric values and one more follows in the
    // next frame. Reading only numbers should fit even if the text cannot.
    let reads = f.backend.payloads.lock().expect("payloads").clone();
    assert_eq!(reads.len(), 2);
    assert!(reads[0].end < reads[1].start);
    assert_eq!(
        snapshot
            .select_sql("SELECT note FROM Events LIMIT 1")
            .expect("early stop")
            .rows,
        vec![vec![V::String("first".into())]]
    );
    assert!(
        snapshot
            .select_sql("SELECT note FROM Events ORDER BY n DESC LIMIT 1")
            .is_err()
    );
    assert!(
        snapshot
            .select_sql("SELECT n FROM Events ORDER BY note LIMIT 1")
            .is_err()
    );
    let mut q = ProjectionQuery {
        limit: 1,
        ..Default::default()
    };
    q.filters.push(ProjectionFilter {
        column: "n".into(),
        op: ProjectionOp::Eq,
        value: V::UInt64(2),
    });
    assert!(snapshot.select(&q).is_err());
}

#[test]
fn damaged_payload_is_rejected_before_result_delivery() {
    let f = Fixture::new();
    let store = f.open("owner");
    store.create("t", &schema()).expect("create");
    store.append("t", "Events", 0, &rows(&[1])).expect("append");
    f.backend.damage.store(true, Ordering::Relaxed);
    assert!(store.sql("t", ALL).is_err());
    assert_eq!(
        f.open("fresh").sql("t", ALL).expect("fresh").rows,
        rows(&[1]).rows
    );
}

#[test]
fn scalar_widths_quoted_names_and_null_order_round_trip() {
    let f = Fixture::new();
    let store = f.open("owner");
    let target = ProjectionSchema {
        name: "Widths".into(),
        columns: [
            ("select", ProjectionType::Int32),
            ("Upper", ProjectionType::UInt32),
            ("ratio", ProjectionType::Float64),
            ("key", ProjectionType::String),
        ]
        .map(|(name, kind)| ProjectionColumn {
            name: name.into(),
            kind,
            nullable: name == "key",
        })
        .to_vec(),
    };
    store.create("t", &target).expect("create");
    let mut batch = ProjectionBatch {
        columns: target
            .columns
            .iter()
            .map(|column| column.name.clone())
            .collect(),
        rows: vec![
            vec![
                V::Int32(i32::MIN),
                V::UInt32(u32::MAX),
                V::Float64(-0.5),
                V::String("z".into()),
            ],
            vec![V::Int32(2), V::UInt32(0), V::Float64(7.0), V::Null],
            vec![
                V::Int32(3),
                V::UInt32(1),
                V::Float64(0.0),
                V::String("a".into()),
            ],
        ],
    };
    store.append("t", "Widths", 0, &batch).expect("append");
    assert_eq!(
        store
            .sql("t", "SELECT * FROM Widths LIMIT 3")
            .expect("all")
            .rows,
        batch.rows
    );
    let exact=store.sql("t",r#"select `select` from "Widths" where Upper = 4294967295 and ratio < -0.49 and `select` = -2147483648 limit 1;"#).expect("typed literal");
    assert_eq!(exact.rows, vec![vec![V::Int32(i32::MIN)]]);
    for (order, positions) in [
        ("DESC NULLS FIRST", [1, 0, 2]),
        ("DESC", [0, 2, 1]),
        ("ASC NULLS FIRST", [1, 2, 0]),
        ("ASC NULLS LAST", [2, 0, 1]),
    ] {
        let query = format!("SELECT Upper FROM Widths ORDER BY key {order} LIMIT 3");
        let expected = positions.map(|i: usize| vec![batch.rows[i][1].clone()]);
        assert_eq!(store.sql("t", &query).expect("sort").rows, expected);
    }
    batch.rows[0][2] = V::Float64(f64::NAN);
    assert!(store.append("t", "Widths", 1, &batch).is_err());
    assert!(
        store
            .sql("t", "SELECT * FROM Widths WHERE ratio < 1e999 LIMIT 1")
            .is_err()
    );
}

#[test]
fn ordered_prefix_agrees_with_stable_materialized_reference_across_many_frames() {
    let f = Fixture::new();
    let mut store = f.open("owner");
    store.work.max_decoded_records = 37;
    store.create("t", &schema()).expect("create");
    let mut reference = Vec::new();
    for generation in 0..5 {
        let rows = (0..229)
            .map(|i| {
                let n = (i + generation * 229) as i64;
                let text = if n % 3 == 0 {
                    None
                } else {
                    Some(format!("key{}", n % 11))
                };
                if n % 3 != 0 && n >= 57 {
                    reference.push((n, text.clone()));
                }
                vec![V::Int64(n), text.map_or(V::Null, V::String)]
            })
            .collect();
        store
            .append("t", "Events", generation, &batch(rows))
            .expect("append");
    }
    let snapshot = store.open("t", "Events").expect("open");
    reference.sort_by(|a, b| b.1.cmp(&a.1));
    for limit in [1, 7, 77, 334] {
        let sql = format!(
            "SELECT n FROM Events WHERE note IS NOT NULL AND n >= 57 ORDER BY note DESC LIMIT {limit}"
        );
        let expected = reference
            .iter()
            .take(limit)
            .map(|(n, _)| vec![V::Int64(*n)])
            .collect::<Vec<_>>();
        assert_eq!(snapshot.select_sql(&sql).expect("order").rows, expected);
    }
    let query =
        "SELECT note, n FROM Events WHERE n <> 1144 ORDER BY note ASC NULLS FIRST, n DESC LIMIT 2";
    assert_eq!(
        snapshot.select_sql(query).expect("multi-column order").rows,
        vec![vec![V::Null, V::Int64(1143)], vec![V::Null, V::Int64(1140)],]
    );
}

#[test]
fn cross_target_keys_are_refused_before_loading_or_retiring_an_object() {
    use crate::TelemetryObjectStore;

    let f = Fixture::new();
    let store = f.open("owner");
    store.create("a", &schema()).expect("create");
    store.create("b", &schema()).expect("create");
    store
        .append("a", "Events", 0, &rows(&[1]))
        .expect("publish");
    let a = store.open("a", "Events").expect("a");
    let b = store.open("b", "Events").expect("b");
    let key = &a.tier.root().pages[0].page_key;
    let before = store.stats();
    assert!(b.tier.object_store().get(key, 64 << 10).is_err());
    assert!(b.tier.object_store().delete(key).is_err());
    assert_eq!(before, store.stats());
    assert_eq!(
        store.sql("a", ALL).expect("unchanged").rows,
        rows(&[1]).rows
    );
    let mut pinned = Vec::new();
    while let Ok(snapshot) = store.open("a", "Events") {
        pinned.push(snapshot);
        assert!(pinned.len() < 512, "snapshot ownership must be bounded");
    }
    assert!(store.open("a", "Events").is_err());
    drop(pinned);
    assert!(store.open("a", "Events").is_ok());
}
