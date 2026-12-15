//! Fail publication after the replacement schema has been written, then
//! verify that CURRENT is the only schema/data visibility boundary.

use super::*;
use crate::projection::materialized::complete_rows;

mod selection;

fn added() -> ProjectionColumn {
    ProjectionColumn {
        name: "region".into(),
        kind: ProjectionType::String,
        nullable: false,
    }
}

#[test]
fn altered_target_and_pinned_snapshot_never_cross_schema_generations() {
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    let original = schema();
    writer.create("demo", &original).expect("create");
    for (generation, n) in [1, 2, 3].into_iter().enumerate() {
        writer
            .append("demo", "Events", generation as u64, &rows(&[n]))
            .expect("append");
    }
    let reader = fixture.open("reader");
    let pin = reader.open("demo", "Events").expect("pin");
    let old = pin.select_sql(ALL).expect("old");
    let value = V::String("local".into());
    let alter = || writer.add_column("demo", "Events", added(), Some(value.clone()));
    fixture.backend.fail_page.store(true, Ordering::Relaxed);
    alter().expect_err("injected page failure");
    assert_eq!(reader.sql("demo", ALL).expect("unchanged"), old);
    let (signal, ready) = channel();
    let (release, wait) = channel();
    *fixture.backend.pause.lock().expect("arm") = Some((signal, wait));
    fixture.backend.lose_ack.store(true, Ordering::Relaxed);
    std::thread::scope(|scope| {
        let publication = scope.spawn(alter);
        ready.recv_timeout(Duration::from_secs(10)).expect("staged");
        assert_eq!(reader.sql("demo", ALL).expect("before CAS"), old);
        release.send(()).expect("resume");
        assert_eq!(
            publication.join().expect("join").expect("reconcile"),
            ProjectionVersion {
                generation: 4,
                rows: 3
            }
        );
    });
    let fresh = fixture.open("cold");
    let after = fresh.sql("demo", ALL).expect("after CAS");
    assert_eq!(
        after.rows,
        [1, 2, 3].map(|n| vec![V::Int64(n), V::Null, value.clone()])
    );
    assert_eq!(after.columns[2], added());
    let mut updated = original.clone();
    updated.columns.push(added());
    writer
        .create("demo", &updated)
        .expect("accept active schema");
    assert!(writer.create("demo", &original).is_err());
    assert!(writer.append("demo", "Events", 3, &rows(&[4])).is_err());
    let mut batch = rows(&[4]);
    batch.columns.push("region".into());
    batch.rows[0].push(V::String("west".into()));
    writer
        .append("demo", "Events", 4, &batch)
        .expect("new layout");
    assert_eq!(pin.select_sql(ALL).expect("old across another append"), old);
    assert_eq!(
        fresh.sql("demo", ALL).expect("reopen").rows[3],
        batch.rows[0]
    );
}

#[test]
fn alter_empty_projection_can_append_and_reopen_without_any_view_cursors() {
    let f = Fixture::new();
    let writer = f.open("writer");
    writer.create("t", &schema()).expect("create");
    let before = writer.stats();
    assert!(
        writer
            .add_column("t", "Events", added(), Some(V::Null))
            .is_err()
    );
    assert!(
        writer
            .add_column("t", "Events", added(), Some(V::Int64(1)))
            .is_err()
    );
    assert_eq!(writer.stats(), before);
    let version = writer
        .add_column("t", "Events", added(), None)
        .expect("add to empty target");
    assert_eq!(
        version,
        ProjectionVersion {
            generation: 1,
            rows: 0
        }
    );
    assert!(writer.add_column("t", "Events", added(), None).is_err());
    let mut batch = rows(&[1]);
    batch.columns.push("region".into());
    batch.rows[0].push(V::String("east".into()));
    writer.append("t", "Events", 1, &batch).expect("append");
    assert_eq!(
        f.open("reader").sql("t", ALL).expect("read").rows,
        batch.rows
    );
}

#[test]
fn altered_layout_requires_an_exact_schema_digest_and_generation() {
    use crate::TelemetryObjectStore;
    let fixture = Fixture::new();
    let writer = fixture.open("writer");
    writer.create("t", &schema()).expect("create");
    writer.append("t", "Events", 0, &rows(&[1])).expect("seed");
    writer
        .add_column("t", "Events", added(), None)
        .expect("new column");
    let pin = writer.open("t", "Events").expect("selected");
    let namespace = pin.tier.root().pages[0]
        .page_key
        .split_once("/transactions/")
        .expect("namespace")
        .0;
    let key = format!("{namespace}/CURRENT");
    let backend = &fixture.backend;
    let bytes = backend.get(&key, 64 << 10).expect("CURRENT");
    for (field, replacement) in [
        ("projection_schema_revision", serde_json::Value::Null),
        ("projection_schema_revision", serde_json::json!([1, 2, 3])),
        (
            "projection_schema_revision",
            serde_json::json!(vec![0u8; 32]),
        ),
        ("view_base_generation", serde_json::Value::Null),
    ] {
        let mut pointer: serde_json::Value = serde_json::from_slice(&bytes).expect("pointer");
        pointer[field] = replacement;
        let token = backend
            .head(&key)
            .expect("metadata")
            .expect("exists")
            .version_token;
        backend
            .compare_and_swap(
                &key,
                Some(&token),
                &serde_json::to_vec(&pointer).expect("JSON"),
            )
            .expect("alter");
        assert!(writer.open("t", "Events").is_err(), "{field}");
        assert_eq!(
            pin.select_sql(ALL).expect("old pin").rows[0][2],
            V::String(String::new())
        );
    }
}

#[test]
fn large_default_is_charged_for_each_row_before_any_schema_or_data_write() {
    let f = Fixture::new();
    let mut writer = f.open("owner");
    writer.create("t", &schema()).expect("create");
    writer
        .append("t", "Events", 0, &rows(&[1, 2, 3]))
        .expect("seed");
    writer.work.max_winner_bytes = 1024;
    let before = writer.stats();
    let error = writer
        .add_column("t", "Events", added(), Some(V::String("x".repeat(480))))
        .expect_err("winner budget");
    assert!(
        error
            .to_string()
            .contains("defaults exceed winner capacity"),
        "{error}"
    );
    assert_eq!(writer.stats().put_requests, before.put_requests);
    assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
    assert_eq!(
        writer.sql("t", ALL).expect("untouched").rows,
        rows(&[1, 2, 3]).rows
    );
}

#[test]
fn alter_refuses_a_default_that_would_prevent_reopening_the_selected_snapshot() {
    let f = Fixture::new();
    let mut limits = crate::NativeQueryWorkLimits::for_ram_budget(8 << 20, 1);
    limits.max_control_object_bytes = 64 << 10;
    let writer = f.open_with_limits("writer", limits);
    writer.create("demo", &schema()).expect("create");
    let mut batch = rows(&[7]);
    let mut version = ProjectionVersion::default();
    // Empty defaults still retain a map entry each. Keep the schema well
    // within the encoded limit while approaching the decoded pin budget.
    let entry_bytes = 12 * size_of::<(String, V)>() + size_of::<ProjectionColumn>();
    let count = (40 * 1024 / entry_bytes).min(MAX_COLUMNS - 3);
    for i in 0..count {
        let name = format!("d{i}");
        let column = ProjectionColumn {
            name: name.clone(),
            ..added()
        };
        let default = V::String(String::new());
        version = writer
            .add_column("demo", "Events", column, Some(default.clone()))
            .expect("small default");
        batch.columns.push(name);
        batch.rows[0].push(default);
    }
    let reject = |version| {
        let before = writer.stats();
        let failure = writer
            .add_column(
                "demo",
                "Events",
                added(),
                Some(V::String("x".repeat(28_000))),
            )
            .expect_err("would exceed a single fresh snapshot");
        assert!(failure.to_string().contains("snapshot"), "{failure}");
        assert_eq!(writer.stats().put_requests, before.put_requests);
        assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
        let selected = writer.open("demo", "Events").expect("old schema");
        assert_eq!(selected.version(), version);
        assert_eq!(selected.schema().columns.len(), count + 2);
    };
    reject(version);
    let appended = writer
        .append("demo", "Events", version.generation, &batch)
        .expect("old layout remains writable");
    reject(appended);
    let local = V::String("local".into());
    let accepted = writer
        .add_column("demo", "Events", added(), Some(local.clone()))
        .expect("compatible default");
    assert_eq!(accepted.generation, appended.generation + 1);
    let fresh = f.open_with_limits("reopened", limits);
    let selected = fresh.open("demo", "Events").expect("new schema");
    assert_eq!(selected.version(), accepted);
    batch.rows[0].push(local);
    assert_eq!(
        selected.select_sql(ALL).expect("restored rows").rows,
        batch.rows
    );
}

#[test]
fn near_limit_default_allows_an_append_without_releasing_prior_reader_pins() {
    let f = Fixture::new();
    let mut limits = crate::NativeQueryWorkLimits::for_ram_budget(8 << 20, 1);
    limits.max_control_object_bytes = 64 << 10;
    let open = |name: &str| {
        let mut storage = f.open_with_limits(name, limits);
        storage.config.groups_per_page = 32;
        storage
    };
    let writer = open("writer");
    writer.create("demo", &schema()).expect("create");
    let original = writer.open("demo", "Events").expect("initial pin");
    let value = V::String("z".repeat(31_000));
    let version = writer
        .add_column("demo", "Events", added(), Some(value.clone()))
        .expect("admissible empty rewrite");
    let empty = writer.open("demo", "Events").expect("revised pin");
    assert_eq!(empty.version(), version);
    let mut batch = rows(&[8]);
    batch.columns.push("region".into());
    batch.rows[0].push(value);
    let selected = writer
        .append("demo", "Events", version.generation, &batch)
        .expect("first data page");
    let fresh = open("reader");
    let after = fresh.sql("demo", ALL).expect("fresh reader");
    assert_eq!(after.version, selected);
    assert_eq!(after.rows, batch.rows);

    // More small appends grow the decoded tail while the schema stays
    // unchanged. A refused candidate must leave the previous page readable.
    let mut last = selected;
    for _ in 1..writer.config.groups_per_page {
        match writer.append("demo", "Events", last.generation, &batch) {
            Ok(next) => last = next,
            Err(error) => {
                assert!(error.to_string().contains("snapshot"), "{error}");
                break;
            }
        }
    }
    assert!(last.rows < writer.config.groups_per_page as u64);
    let reopened = open("after");
    let rows = reopened
        .sql("demo", "SELECT n FROM Events LIMIT 32")
        .expect("last complete page");
    assert_eq!(rows.version, last);
    assert_eq!(rows.rows, vec![vec![V::Int64(8)]; last.rows as usize]);
    assert_eq!(original.schema(), &schema());
    assert!(
        original
            .select_sql(ALL)
            .expect("old schema")
            .rows
            .is_empty()
    );
    assert_eq!(empty.schema().columns.len(), 3);
    assert!(
        empty
            .select_sql(ALL)
            .expect("before append")
            .rows
            .is_empty()
    );
}

#[test]
fn destination_expansion_preflights_spare_capacity_and_all_defaults_before_mutation() {
    let state = ProjectionType::AggregateFunction(
        ProjectionStateType::new(ProjectionFunction::Count, None).expect("signature"),
    );
    let field = |name: &str, kind| ProjectionColumn {
        name: name.into(),
        kind,
        nullable: false,
    };
    let fields = [
        field("label", ProjectionType::String),
        field("n", state),
        field("region", ProjectionType::String),
        field("extra", state),
    ];
    let defaults = ColumnDefaults::from([
        ("label".into(), V::String("unset".into())),
        ("region".into(), V::String("north".into())),
    ]);
    let mut text = String::with_capacity(61);
    text.push('a');
    let mut first = Vec::with_capacity(2);
    first.extend([V::Null, state.default_value()]);
    let mut second = Vec::with_capacity(7);
    second.extend([V::String(text), state.default_value()]);
    let mut rows = Vec::with_capacity(5);
    rows.extend([first, second]);
    let before = rows.clone();
    // Only the outer vector can give back spare slots. The retained row
    // and its text allocation must still be charged at full capacity.
    let bytes =
        2 * size_of::<Vec<V>>() + (4 + 7) * size_of::<V>() + 61 + "unset".len() + 2 * "north".len();
    complete_rows(&mut rows, fields.iter(), 2, &defaults, bytes - 1).expect_err("one byte short");
    assert_eq!(rows, before);
    assert_eq!(rows[0].capacity(), 2);
    assert_eq!(rows.capacity(), 5);
    complete_rows(&mut rows, fields.iter(), 2, &defaults, bytes).expect("exact fit");
    assert_eq!(rows.capacity(), 2);
    assert_eq!(rows[0][0], V::String("unset".into()));
    assert_eq!(rows[1][0], V::String("a".into()));
    for row in &rows {
        assert_eq!(row[2], V::String("north".into()));
        assert_eq!(row[3], state.default_value());
    }
}

#[test]
fn destination_charges_only_spilled_state_bytes_before_expanding_defaults() {
    let input = ProjectionColumn {
        name: "message".into(),
        kind: ProjectionType::String,
        nullable: false,
    };
    let signature = ProjectionStateType::new(ProjectionFunction::Max, Some(&input)).expect("type");
    let kind = ProjectionType::AggregateFunction(signature);
    let fields = ["winner", "fallback", "unset"].map(|name| ProjectionColumn {
        name: name.into(),
        kind,
        nullable: false,
    });
    let partial = |text: &str| {
        let sample = signature
            .sample(Some(read::Cell::String(text)))
            .expect("partial");
        signature.encode(&sample)
    };
    let winner = "the current maximum";
    let fallback = "a different text default";
    let defaults = ColumnDefaults::from([("fallback".into(), partial(fallback))]);
    let mut rows = vec![vec![partial(winner)], vec![kind.default_value()]];
    let before = rows.clone();
    // Each long partial owns the 12-byte header and its payload. The empty
    // partial and missing "unset" fields use only their existing cell slots.
    let bytes = 2 * (size_of::<Vec<V>>() + 3 * size_of::<V>())
        + 12
        + winner.len()
        + 2 * (12 + fallback.len());
    complete_rows(&mut rows, fields.iter(), 1, &defaults, bytes - 1).expect_err("one byte short");
    assert_eq!(rows, before);
    assert!(rows.iter().all(|row| row.capacity() == 1));
    complete_rows(&mut rows, fields.iter(), 1, &defaults, bytes).expect("exact fit");
    for (row, original) in rows.iter().zip(before) {
        assert_eq!(row[0], original[0]);
        assert_eq!(row[1], defaults["fallback"]);
        assert_eq!(row[2], kind.default_value());
    }
}
