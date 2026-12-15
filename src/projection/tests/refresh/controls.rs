//! Exercise owner state transitions by driving the actual scheduler. Channels
//! fence the real upload boundary, so none of the assertions depend on sleeps.

use super::*;
use schedule::{JAN, at, due};

mod retry;

fn every(seconds: u64, dependencies: &[&str]) -> RefreshSchedule {
    let mut s = RefreshSchedule::new(RefreshEvery::Seconds(seconds));
    s.depends_on = dependencies.iter().map(|d| (*d).into()).collect();
    s
}

fn add(storage: &Storage, name: &str, source: &str, schedule: &RefreshSchedule) {
    let view = MaterializedView {
        name: name.into(),
        target: ViewTarget::MergeTree { order_by: vec![] },
        source: ViewSource::Tables {
            left: ViewTable::named(source),
            join: None,
        },
        columns: vec![ViewColumn::key("n")],
        filters: vec![],
        distinct: false,
        order_by: vec![],
        limit: None,
    };
    storage
        .create_scheduled("demo", &view, schedule, false, || Ok(()))
        .expect("dependent");
}

fn status(storage: &Storage, view: &str, fields: &str) -> Vec<V> {
    let result = storage
        .sql(
            "demo",
            &format!("SELECT {fields} FROM system.view_refreshes WHERE view = '{view}' LIMIT 1"),
        )
        .expect("inspect");
    assert_eq!(result.rows.len(), 1);
    result.rows.into_iter().next().expect("row")
}

fn text(value: &str) -> V {
    V::String(value.into())
}

fn values(storage: &Storage, view: &str) -> Vec<i64> {
    storage
        .sql("demo", &format!("SELECT n FROM {view} ORDER BY n LIMIT 12"))
        .expect("read")
        .rows
        .into_iter()
        .map(|row| match row.as_slice() {
            [V::Int64(n)] => *n,
            _ => panic!("unexpected row {row:?}"),
        })
        .collect()
}

#[test]
fn refresh_failure_blocks_children_through_restart_retries_and_exhaustion() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    let mut parent = every(60, &[]);
    parent.settings.refresh_retries = 1;
    configure(&store, &parent, &[1, 2]);
    // Sort the child before its parent. Iteration order cannot grant freshness.
    add(&store, "copy", "selected", &every(60, &["selected"]));
    step(&store, &source);
    assert!(values(&store, "copy").is_empty());
    step(&store, &source);
    let old = store.open("demo", "copy").expect("old copy");
    assert_eq!(old.version().rows, 2);
    store
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("late row");
    at(&store, 60_000);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&store, &source);
    assert_eq!(due(&store, &source), Some(JAN + 60_100));
    assert_eq!(
        status(&store, "copy", "status"),
        [text("WaitingForDependencies")]
    );
    assert_eq!(
        store
            .views
            .wait_refresh("demo", "copy")
            .expect("idle waiting")
            .rows,
        2
    );
    assert!(store.views.wait_refresh("demo", "selected").is_err());
    let state = status(
        &store,
        "selected",
        "status, retry, last_success_time, last_refresh_time, next_refresh_time, exception",
    );
    assert_eq!(
        state[..5],
        [
            text("Scheduled"),
            V::UInt64(1),
            V::UInt64(JAN / 1000),
            V::UInt64(JAN / 1000 + 60),
            V::UInt64(JAN / 1000 + 60)
        ]
    );
    assert!(matches!(&state[5],V::String(s) if s.contains("injected")));

    // A replacement retry policy takes effect against the previous failure.
    parent.settings.refresh_retry_initial_backoff_ms = 325;
    store
        .modify_refresh("demo", "selected", &parent, || Ok(()))
        .expect("alter retry");
    assert_eq!(due(&store, &source), Some(JAN + 60_325));
    let recovered = f.open("recovered");
    at(&recovered, 60_324);
    recovered.load_views(1).expect("recovery");
    assert_eq!(due(&recovered, &source), Some(JAN + 60_325));
    assert_eq!(
        status(&recovered, "copy", "status"),
        [text("WaitingForDependencies")]
    );
    at(&recovered, 60_325);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&recovered, &source);
    assert_eq!(
        status(&recovered, "selected", "retry, next_refresh_time"),
        [V::UInt64(2), V::UInt64(JAN / 1000 + 120)]
    );
    assert_eq!(due(&recovered, &source), Some(JAN + 120_000));
    assert_eq!(values(&recovered, "copy"), [1, 2]);
    at(&recovered, 120_000);
    step(&recovered, &source);
    step(&recovered, &source);
    assert_eq!(due(&recovered, &source), Some(JAN + 180_000));
    assert_eq!(values(&recovered, "copy"), [1, 2, 3]);
    assert_eq!(
        status(
            &recovered,
            "copy",
            "retry, exception, read_rows, read_bytes, written_rows, written_bytes"
        ),
        [
            V::UInt64(0),
            text(""),
            V::UInt64(3),
            V::UInt64(27),
            V::UInt64(3),
            V::UInt64(27)
        ]
    );
    assert_eq!(
        old.select_sql("SELECT n FROM copy LIMIT 10")
            .expect("pin")
            .rows
            .len(),
        2
    );
}

#[test]
fn refresh_offsets_different_intervals_and_a_slow_parent_use_nominal_slots() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(3600, &[]), &[1]);
    let mut delayed = every(3600, &["selected"]);
    delayed.offset = Some(RefreshInterval {
        months: 0,
        seconds: 600,
    });
    delayed.empty = true;
    add(&store, "delayed", "selected", &delayed);
    let mut alternate = every(7200, &["selected"]);
    alternate.empty = true;
    add(&store, "alternate", "selected", &alternate);
    step(&store, &source);
    at(&store, 600_000);
    step(&store, &source);
    assert_eq!(values(&store, "delayed"), [1]);
    assert!(values(&store, "alternate").is_empty());
    store
        .append("demo", "Events", 1, &rows(&[2]))
        .expect("future");
    at(&store, 3_600_000);
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *f.backend.pause_upload.lock().expect("block parent") = Some((sent, wait));
    std::thread::scope(|scope| {
        let active = scope.spawn(|| step(&store, &source));
        pause
            .recv_timeout(Duration::from_secs(10))
            .expect("blocked");
        at(&store, 4_201_000);
        assert_eq!(due(&store, &source), Some(JAN + 7_200_000));
        assert_eq!(
            status(&store, "delayed", "status"),
            [text("WaitingForDependencies")]
        );
        assert_eq!(
            status(
                &store,
                "selected",
                "status, read_rows, written_rows, total_rows, progress"
            ),
            [
                text("Running"),
                V::UInt64(2),
                V::UInt64(0),
                V::UInt64(2),
                V::Float64(1.0)
            ]
        );
        assert_eq!(values(&store, "delayed"), [1]);
        release.send(()).expect("release");
        active.join().expect("finished");
    });
    step(&store, &source);
    assert_eq!(
        status(&store, "selected", "last_success_duration_ms"),
        [V::UInt64(601_000)]
    );
    assert_eq!(values(&store, "delayed"), [1, 2]);
    assert!(values(&store, "alternate").is_empty());
    assert_eq!(due(&store, &source), Some(JAN + 7_200_000));
    store
        .append("demo", "Events", 2, &rows(&[3]))
        .expect("future");
    at(&store, 7_200_000);
    step(&store, &source);
    assert_eq!(
        status(&store, "alternate", "status"),
        [text("WaitingForDependencies")]
    );
    step(&store, &source);
    assert_eq!(values(&store, "alternate"), [1, 2, 3]);
    assert_eq!(values(&store, "delayed"), [1, 2]);
    assert_eq!(due(&store, &source), Some(JAN + 7_800_000));
}

#[test]
fn refresh_stop_cancels_disables_and_preserves_queued_manual_work_until_start() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(60, &[]), &[1, 2]);
    step(&store, &source);
    let enable = |enabled| {
        store
            .views
            .set_refresh_enabled("demo", "selected", enabled)
            .expect("control")
    };
    store
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("new row");
    for stop in [false, true] {
        let (sent, pause) = channel();
        let (release, wait) = channel();
        *f.backend.pause_upload.lock().expect("block") = Some((sent, wait));
        request(&store);
        std::thread::scope(|scope| {
            let active = scope.spawn(|| step(&store, &source));
            pause
                .recv_timeout(Duration::from_secs(10))
                .expect("running");
            if stop {
                assert!(enable(false));
                assert!(!enable(false));
            } else {
                assert!(
                    store
                        .views
                        .cancel_refresh("demo", "selected")
                        .expect("cancel")
                );
            }
            assert!(
                !store
                    .views
                    .cancel_refresh("demo", "selected")
                    .expect("idempotent")
            );
            release.send(()).expect("finish");
            active.join().expect("settled");
        });
        assert!(
            store
                .views
                .wait_refresh("demo", "selected")
                .expect_err("WAIT failure")
                .to_string()
                .contains("cancel")
        );
        check(&store, &[1, 2], 1);
        assert_eq!(
            status(&store, "selected", "status"),
            [text(if stop { "Disabled" } else { "Scheduled" })]
        );
        assert_eq!(
            due(&store, &source),
            if stop { None } else { Some(JAN + 60_000) }
        );
    }
    assert!(enable(true));
    assert!(!enable(true));
    assert_eq!(due(&store, &source), Some(JAN + 60_000));
    check(&store, &[1, 2], 1);
    assert!(enable(false));
    request(&store);
    assert_eq!(due(&store, &source), None);
    assert!(store.views.wait_refresh("demo", "selected").is_err());
    assert!(enable(true));
    step(&store, &source);
    assert_eq!(status(&store, "selected", "exception"), [text("")]);
    check(&store, &[1, 2, 3], 2);
    assert!(enable(false));
    drop(store);
    let restored = f.open("restored");
    at(&restored, 30_000);
    restored.load_views(1).expect("reopen");
    assert_eq!(status(&restored, "selected", "status"), [text("Scheduled")]);
    assert_eq!(due(&restored, &source), Some(JAN + 60_000));
}

#[test]
fn refresh_modify_is_atomic_replans_waiting_children_and_rejects_cycles_before_writes() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(60, &[]), &[1]);
    step(&store, &source);
    let mut before = every(60, &["selected"]);
    before.settings.refresh_retries = 5;
    // A pure scheduling dependency, absent from FROM.
    add(&store, "child", "Events", &before);
    step(&store, &source);
    let pin = store.open("demo", "child").expect("old");
    let mut incompatible = before.clone();
    incompatible.append = true;
    let previous = store.views.list("demo").expect("catalog");
    let writes = store.stats();
    for (name, policy) in [
        ("child", incompatible),
        ("child", every(60, &["absent"])),
        ("child", every(60, &["Events"])),
        ("child", every(60, &["child"])),
        ("selected", every(60, &["child"])),
        ("child", every(60, &["selected", "selected"])),
    ] {
        assert!(
            store
                .modify_refresh("demo", name, &policy, || Ok(()))
                .is_err()
        );
    }
    assert!(store.drop_view("demo", "selected", false).is_err());
    assert_eq!(store.stats(), writes);
    assert_eq!(store.views.list("demo").expect("unchanged"), previous);
    store
        .append("demo", "Events", 1, &rows(&[2]))
        .expect("late row");
    store
        .views
        .set_refresh_enabled("demo", "selected", false)
        .expect("disabled");
    at(&store, 60_000);
    assert_eq!(due(&store, &source), None);
    assert_eq!(
        status(&store, "child", "status"),
        [text("WaitingForDependencies")]
    );
    let new = every(30, &[]);
    f.backend.fail_directory.store(true, Ordering::Relaxed);
    assert!(
        store
            .modify_refresh("demo", "child", &new, || Ok(()))
            .is_err()
    );
    assert_eq!(store.views.list("demo").expect("old"), previous);
    assert_eq!(due(&store, &source), None);
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    store
        .modify_refresh("demo", "child", &new, || Ok(()))
        .expect("reconcile");
    assert!(!f.backend.lose_ack.load(Ordering::Relaxed));
    step(&store, &source);
    assert_eq!(values(&store, "child"), [1, 2]);
    assert_eq!(
        pin.select_sql("SELECT n FROM child LIMIT 10")
            .expect("pin")
            .rows,
        [vec![V::Int64(1)]]
    );
    assert_eq!(due(&store, &source), Some(JAN + 90_000));
    let recovered = f.open("other-disk");
    at(&recovered, 70_000);
    recovered.load_views(1).expect("reload");
    assert_eq!(
        recovered.views.list("demo").expect("list")[0]
            .refresh
            .as_ref(),
        Some(&new)
    );
    assert_eq!(values(&recovered, "child"), [1, 2]);
}

#[test]
fn refresh_modify_recovers_lost_directory_reply_with_disabled_manual_work_intact() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(60, &[]), &[1]);
    step(&store, &source);
    store
        .views
        .set_refresh_enabled("demo", "selected", false)
        .expect("stop");
    request(&store);
    let policy = every(120, &[]);
    let fault = &f.backend.directory;
    fault.lose_ack.store(true, Ordering::Relaxed);
    fault.fail_get.store(true, Ordering::Relaxed);
    assert!(
        store
            .modify_refresh("demo", "selected", &policy, || Ok(()))
            .is_err()
    );
    assert!(store.views.list("demo").is_err());
    fault.fail_get.store(false, Ordering::Relaxed);
    assert_eq!(
        store.views.list("demo").expect("confirm")[0]
            .refresh
            .as_ref(),
        Some(&policy)
    );
    assert_eq!(
        status(&store, "selected", "status, written_rows"),
        [text("Disabled"), V::UInt64(1)]
    );
    assert_eq!(due(&store, &source), None);
    store
        .views
        .set_refresh_enabled("demo", "selected", true)
        .expect("start");
    step(&store, &source);
    check(&store, &[1], 2);
    assert_eq!(due(&store, &source), Some(JAN + 120_000));
}

#[test]
fn refresh_inspection_counts_length_prefixed_aggregate_state_bytes() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    store.create("demo", &schema()).expect("input");
    let input = batch(vec![
        vec![V::Int64(1), text("a")],
        vec![V::Int64(2), text("abcdefgh")],
    ]);
    store.append("demo", "Events", 0, &input).expect("rows");
    for (function, argument, payload, expected) in [
        ("count", "", 12, V::UInt64(2)),
        ("min", "note", 13, text("a")),
        ("max", "note", 20, text("abcdefgh")),
        ("sum", "n", 28, V::Int64(3)),
    ] {
        let table = format!("{function}_states");
        let view = format!("{function}_snapshot");
        let mut states = store
            .sql(
                "demo",
                &format!("SELECT {function}State({argument}) AS measure FROM Events"),
            )
            .expect("state");
        states.columns[0].name = "n".into();
        store
            .create(
                "demo",
                &ProjectionSchema {
                    name: table.clone(),
                    columns: states.columns,
                },
            )
            .expect("state schema");
        store
            .append(
                "demo",
                &table,
                0,
                &ProjectionBatch {
                    columns: vec!["n".into()],
                    rows: states.rows,
                },
            )
            .expect("state");
        add(&store, &view, &table, &every(60, &[]));
        step(&store, &source);
        // A presence byte and u32 length precede the encoded state.
        let bytes = 5 + payload;
        assert_eq!(
            status(
                &store,
                &view,
                "read_rows, read_bytes, written_rows, written_bytes"
            ),
            [
                V::UInt64(1),
                V::UInt64(bytes),
                V::UInt64(1),
                V::UInt64(bytes),
            ],
            "{function}"
        );
        let result = store
            .sql(
                "demo",
                &format!("SELECT {function}Merge(n) AS value FROM {view}"),
            )
            .expect("merge");
        assert_eq!(result.rows, [vec![expected]]);
    }
}

#[test]
fn refresh_inspection_filters_orders_charges_limits_and_preserves_tenant_boundaries() {
    let f = Fixture::new();
    let source = f.source();
    let mut store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(600, &[]), &[3, 4, 5]);
    let mut s = every(300, &["selected"]);
    s.empty = true;
    add(&store, "book", "Events", &s);
    step(&store, &source);
    let initial = store.stats();
    let projection = ProjectionQuery {
        columns: vec!["view".into(), "written_rows".into()],
        filters: vec![ProjectionFilter {
            column: "last_success_time".into(),
            op: ProjectionOp::IsNotNull,
            value: V::Null,
        }],
        order_by: vec![ProjectionOrder {
            column: "read_rows".into(),
            descending: true,
            nulls_first: false,
        }],
        limit: 3,
    };
    let typed = store
        .view_refreshes("demo", &projection, None)
        .expect("inspect");
    assert_eq!(typed.rows, [vec![text("selected"), V::UInt64(3)]]);
    assert_eq!(typed,store.sql("demo","SELECT view,written_rows FROM system.view_refreshes WHERE last_success_time IS NOT NULL ORDER BY read_rows DESC NULLS LAST LIMIT 3").expect("SQL"));
    assert_eq!(typed.version.rows, 2);
    assert_eq!(
        store
            .sql("demo", "DESCRIBE TABLE system.view_refreshes")
            .expect("columns")
            .rows
            .len(),
        17
    );
    let info = store
        .sql("demo", "SELECT * FROM system.view_refreshes ORDER BY view")
        .expect("all");
    assert_eq!(info.columns.len(), 17);
    assert_eq!(info.rows.len(), 2);
    assert_eq!(info.rows[0][0], text("demo"));
    assert_eq!(info.rows[0][1], text("book"));
    assert_eq!(info.rows[0][4], V::Null);
    assert!(matches!(&info.rows[0][2],V::String(id) if id.len()==36));
    assert_ne!(info.rows[0][2], info.rows[1][2]);
    assert!(
        store
            .view_refreshes("other", &projection, None)
            .expect("tenant")
            .rows
            .is_empty()
    );
    assert!(
        store
            .views
            .set_refresh_enabled("other", "selected", false)
            .is_err()
    );
    assert!(
        store
            .modify_refresh("other", "selected", &s, || Ok(()))
            .is_err()
    );
    assert!(
        store
            .sql(
                "demo",
                "SELECT last_refresh_result FROM system.view_refreshes"
            )
            .is_err()
    );
    assert_eq!(store.stats(), initial);
    store.work.max_winner_records = 1;
    assert!(store.view_refreshes("demo", &projection, None).is_err());
    store.work.max_winner_bytes = 1;
    assert!(
        store
            .sql("demo", "SELECT status FROM system.view_refreshes LIMIT 1")
            .is_err()
    );
    assert_eq!(store.stats(), initial);
}

#[test]
fn refresh_cyclic_directory_never_exposes_a_partial_catalog_after_reopen() {
    use crate::TelemetryObjectStore;
    let f = Fixture::new();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(60, &[]), &[1]);
    add(&store, "copy", "Events", &every(60, &["selected"]));
    drop(store);
    let key = "catalog/materialized-v1/CURRENT";
    let meta = f.backend.head(key).expect("head").expect("directory");
    let bytes = f.backend.get(key, meta.bytes).expect("directory");
    let mut directory: serde_json::Value = serde_json::from_slice(&bytes[32..]).expect("decoded");
    let parent = directory["definitions"]
        .as_array_mut()
        .expect("list")
        .iter_mut()
        .find(|d| d["view"]["name"] == "selected")
        .expect("selected");
    parent["refresh"]["depends_on"] = serde_json::json!(["copy"]);
    let payload = serde_json::to_vec(&directory).expect("directory");
    let mut body = blake3::hash(&payload).as_bytes().to_vec();
    body.extend(payload);
    f.backend
        .compare_and_swap(key, Some(&meta.version_token), &body)
        .expect("inject");
    let read = f.open("fresh");
    assert!(
        read.load_views(1)
            .expect_err("rejected")
            .to_string()
            .contains("cyclic")
    );
    assert!(read.views.list("demo").expect("no partial").is_empty());
}

#[test]
fn refresh_alter_every_to_after_keeps_completion_through_restart() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(600, &[]), &[1]);
    let (sent, pause) = channel();
    let (release, wait) = channel();
    *f.backend.pause_upload.lock().expect("block publication") = Some((sent, wait));
    std::thread::scope(|scope| {
        let active = scope.spawn(|| step(&store, &source));
        pause.recv_timeout(Duration::from_secs(10)).expect("upload");
        at(&store, 1_234);
        release.send(()).expect("finish");
        active.join().expect("published");
    });
    at(&store, 15_000);
    let schedule = RefreshSchedule::after(RefreshInterval {
        months: 0,
        seconds: 60,
    });
    store
        .modify_refresh("demo", "selected", &schedule, || Ok(()))
        .expect("alter");
    assert_eq!(due(&store, &source), Some(JAN + 61_234));
    drop(store);
    let reopened = f.open("other-disk");
    at(&reopened, 25_000);
    reopened.load_views(1).expect("reopen");
    assert_eq!(
        status(&reopened, "selected", "last_refresh_time"),
        [V::UInt64(JAN / 1000 + 1)]
    );
    assert_eq!(due(&reopened, &source), Some(JAN + 61_234));
    at(&reopened, 61_234);
    step(&reopened, &source);
    check(&reopened, &[1], 2);
    drop(reopened);
    let latest = f.open("latest");
    at(&latest, 80_000);
    latest.load_views(1).expect("reopen newer result");
    assert_eq!(due(&latest, &source), Some(JAN + 121_234));
}

#[test]
fn refresh_failed_manual_child_preserves_initial_dependency_wait_after_restart() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    let mut parent = every(3600, &[]);
    parent.empty = true;
    configure(&store, &parent, &[1]);
    add(&store, "child", "Events", &every(3600, &["selected"]));
    assert_eq!(due(&store, &source), Some(JAN + 3_600_000));
    store.views.request_refresh("demo", "child").expect("force");
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&store, &source);
    assert!(store.views.wait_refresh("demo", "child").is_err());
    assert_eq!(due(&store, &source), Some(JAN + 3_600_000));
    assert_eq!(
        status(&store, "child", "status, retry"),
        [text("WaitingForDependencies"), V::UInt64(0)]
    );
    drop(store);
    let reopened = f.open("other-disk");
    at(&reopened, 10_000);
    reopened.load_views(1).expect("reopen");
    assert_eq!(due(&reopened, &source), Some(JAN + 3_600_000));
    assert_eq!(
        status(&reopened, "child", "status, retry"),
        [text("WaitingForDependencies"), V::UInt64(0)]
    );
    request(&reopened);
    step(&reopened, &source);
    step(&reopened, &source);
    assert_eq!(values(&reopened, "child"), [1]);
    assert_eq!(status(&reopened, "child", "exception"), [text("")]);
    assert_eq!(due(&reopened, &source), Some(JAN + 3_600_000));
}

#[test]
fn refresh_first_manual_append_prefix_keeps_the_child_waiting_without_an_outcome() {
    let f = Fixture::new();
    let source = f.source();
    let store = schedule::wide(&f, "owner");
    let mut parent = every(3600, &[]);
    parent.empty = true;
    configure(&store, &parent, &vec![7; 1025]);
    let mut child = every(3600, &["selected"]);
    child.append = true;
    add(&store, "child", "Events", &child);
    assert_eq!(due(&store, &source), Some(JAN + 3_600_000));
    store.views.request_refresh("demo", "child").expect("force");
    f.backend.fail_nth_page.store(2, Ordering::Relaxed);
    f.backend.fail_outcome.store(true, Ordering::Relaxed);
    step(&store, &source);
    assert!(store.views.wait_refresh("demo", "child").is_err());
    assert!(!f.backend.fail_outcome.load(Ordering::Relaxed));
    drop(store);
    let reopened = schedule::wide(&f, "other-disk");
    at(&reopened, 10_000);
    reopened.load_views(1).expect("prefix");
    assert_eq!(
        reopened
            .open("demo", "child")
            .expect("visible prefix")
            .version()
            .rows,
        1024
    );
    assert_eq!(due(&reopened, &source), Some(JAN + 3_600_000));
    assert_eq!(
        status(&reopened, "child", "status, retry"),
        [text("WaitingForDependencies"), V::UInt64(0)]
    );
    request(&reopened);
    step(&reopened, &source);
    step(&reopened, &source);
    let completed = reopened
        .views
        .wait_refresh("demo", "child")
        .expect("released");
    assert_eq!((completed.generation, completed.rows), (3, 2049));
}

#[test]
fn refresh_failed_manual_request_keeps_its_period_origin_through_alter_and_reopen() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    let mut schedule = RefreshSchedule::after(RefreshInterval {
        months: 0,
        seconds: 60,
    });
    schedule.settings.refresh_retries = 2;
    configure(&store, &schedule, &[1]);
    step(&store, &source);
    at(&store, 15_000);
    request(&store);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    step(&store, &source);
    assert!(store.views.wait_refresh("demo", "selected").is_err());
    assert_eq!(due(&store, &source), Some(JAN + 60_000));
    schedule.every = RefreshEvery::After(RefreshInterval {
        months: 0,
        seconds: 30,
    });
    store
        .modify_refresh("demo", "selected", &schedule, || Ok(()))
        .expect("shorter");
    assert_eq!(due(&store, &source), Some(JAN + 30_000));
    drop(store);
    let restored = f.open("new-owner");
    at(&restored, 25_000);
    restored.load_views(1).expect("reopen");
    assert_eq!(due(&restored, &source), Some(JAN + 30_000));
    at(&restored, 30_000);
    step(&restored, &source);
    assert_eq!(
        status(&restored, "selected", "retry, exception"),
        [V::UInt64(0), text("")]
    );
}

#[test]
fn refresh_multiple_predecessors_gate_automatic_work_but_manual_refresh_bypasses_them() {
    let f = Fixture::new();
    let source = f.source();
    let store = f.open("owner");
    at(&store, 0);
    configure(&store, &every(60, &[]), &[1]);
    let mut second = every(120, &[]);
    second.empty = true;
    add(&store, "other", "Events", &second);
    add(
        &store,
        "dependent",
        "Events",
        &every(60, &["selected", "other"]),
    );
    step(&store, &source);
    assert_eq!(due(&store, &source), Some(JAN + 60_000));
    assert_eq!(
        status(&store, "dependent", "status"),
        [text("WaitingForDependencies")]
    );
    store
        .views
        .request_refresh("demo", "dependent")
        .expect("manual");
    step(&store, &source);
    assert_eq!(values(&store, "dependent"), [1]);
    store
        .append("demo", "Events", 1, &rows(&[2]))
        .expect("late");
    at(&store, 60_000);
    step(&store, &source);
    assert_eq!(due(&store, &source), Some(JAN + 120_000));
    assert_eq!(values(&store, "dependent"), [1]);
    at(&store, 120_000);
    // Reaching the delayed second predecessor must not let the child run
    // before the first predecessor has covered its current time slot.
    step(&store, &source);
    step(&store, &source);
    assert_eq!(values(&store, "dependent"), [1]);
    step(&store, &source);
    assert_eq!(values(&store, "dependent"), [1, 2]);
    assert_eq!(due(&store, &source), Some(JAN + 180_000));
}
