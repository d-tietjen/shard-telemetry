//! Exercise the real worker during publication and directory recovery.

use super::*;

const CREATE: &str = "CREATE MATERIALIZED VIEW selected REFRESH EVERY 1 YEAR ENGINE = MergeTree ORDER BY tuple() AS SELECT n FROM Events";
const TIMEOUT: Duration = Duration::from_secs(10);

fn bounded_wait(
    owner: &crate::DurableTelemetryStore,
    storage: &Storage,
) -> Result<ProjectionVersion, LokiApiError> {
    std::thread::scope(|scope| {
        let (send, done) = channel();
        scope.spawn(move || {
            let _ = send.send(owner.wait_materialized_view("demo", "selected"));
        });
        done.recv_timeout(TIMEOUT).unwrap_or_else(|error| {
            // Ensure a regression cannot strand the scoped thread on join.
            storage.views.close_refreshes();
            panic!("WAIT did not settle: {error}")
        })
    })
}

#[test]
fn refresh_cancel_and_stop_release_publication_for_incremental_replay() {
    for (command, expected) in [
        (
            "SYSTEM CANCEL VIEW selected",
            ViewStatement::Cancelled(true),
        ),
        ("SYSTEM STOP VIEW selected", ViewStatement::Stopped(true)),
    ] {
        let fixture = Fixture::new();
        let mut owner = fixture.source();
        let storage = Arc::new(fixture.open("writer"));
        owner.set_refresh_fixture(Arc::clone(&storage));
        owner.create_projection("demo", &schema()).expect("source");
        owner
            .append_projection("demo", "Events", 0, &rows(&[1]))
            .expect("seed");
        let sql = |query: &str| owner.execute_materialized_view_sql("demo", query);
        sql("CREATE MATERIALIZED VIEW messages ENGINE = MergeTree ORDER BY tuple() AS SELECT message, offset FROM logs")
            .expect("incremental");
        let messages = || {
            owner
                .materialized_views("demo")
                .expect("status")
                .into_iter()
                .find(|view| view.definition.name == "messages")
                .expect("messages")
        };

        let (sent, pause) = channel();
        let (release, wait) = channel();
        *fixture.backend.pause_upload.lock().expect("hook") = Some((sent, wait));
        sql(CREATE).expect("scheduled");
        pause.recv_timeout(TIMEOUT).expect("root staged");

        let append = || owner.append_projection("demo", "Events", 1, &rows(&[2]));
        let before = owner.projection_object_stats().expect("stats");
        let busy = append().expect_err("publication slot occupied");
        assert!(
            busy.to_string()
                .contains("projection publication in progress")
        );
        assert_eq!(busy.committed_source(), None);
        assert_eq!(owner.projection_object_stats(), Some(before));

        // The signal commits before its trigger competes for the same slot.
        let error = sql("INSERT INTO logs (message) VALUES ('b'), ('a')")
            .expect_err("incremental publication refused");
        assert!(
            error
                .to_string()
                .contains("projection publication in progress"),
            "{error}"
        );
        let ack = error.committed_source().expect("durable log block");
        assert_eq!((ack.first_offset, ack.last_offset), (0, 1));
        let failed = messages();
        assert_eq!(failed.next_offsets, [0]);
        assert_eq!(failed.target, ProjectionVersion::default());
        assert!(failed.last_error.is_some());

        assert_eq!(sql(command).expect("control"), expected);
        release.send(()).expect("resume");
        let error = bounded_wait(&owner, &storage).expect_err("refresh cancelled");
        assert!(error.to_string().contains("cancelled"), "{error}");
        check(&storage, &[], 0);

        // Replay the committed block instead of resubmitting the INSERT.
        assert_eq!(owner.retry_materialized_views().expect("replay"), 1);
        assert_eq!(owner.retry_materialized_views().expect("caught up"), 0);
        let caught_up = messages();
        assert_eq!(caught_up.next_offsets, [2]);
        assert!(caught_up.last_error.is_none());
        let result = owner
            .query_projection_sql(
                "demo",
                "SELECT message, offset FROM messages ORDER BY offset LIMIT 3",
            )
            .expect("replayed rows");
        assert_eq!(result.version, caught_up.target);
        assert_eq!((result.version.generation, result.version.rows), (1, 2));
        assert_eq!(
            result.rows,
            [
                vec![V::String("b".into()), V::UInt64(0)],
                vec![V::String("a".into()), V::UInt64(1)],
            ]
        );
        let retried = append().expect("retry direct append");
        assert_eq!((retried.generation, retried.rows), (2, 2));
    }
}

enum Outage {
    Transient,
    Shutdown,
    Persistent,
}

fn lost_directory_reply(outage: Outage) {
    let fixture = Fixture::new();
    let mut owner = fixture.source();
    let storage = Arc::new(fixture.open("writer"));
    owner.set_refresh_fixture(Arc::clone(&storage));
    storage.create("demo", &schema()).expect("source");
    storage
        .append("demo", "Events", 0, &rows(&[1, 2]))
        .expect("initial rows");
    let faults = &fixture.backend.directory;
    let (send, failed) = std::sync::mpsc::sync_channel(8);
    *faults.failed_get.lock().expect("observer") = Some(send);
    faults.lose_ack.store(true, Ordering::Relaxed);
    faults.fail_get.store(true, Ordering::Relaxed);
    let error = owner
        .execute_materialized_view_sql("demo", CREATE)
        .expect_err("ambiguous CREATE");
    assert!(error.is_backend_unavailable(), "{error}");
    failed.recv_timeout(TIMEOUT).expect("CREATE readback");
    failed.recv_timeout(TIMEOUT).expect("worker readback");
    match outage {
        Outage::Transient => {}
        Outage::Shutdown => owner.stop_refreshes().expect("stop during outage"),
        Outage::Persistent => {
            // Keep GET unavailable through the documented retry window.
            for _ in 0..6 {
                failed.recv_timeout(TIMEOUT).expect("directory retry");
            }
        }
    }
    faults.fail_get.store(false, Ordering::Relaxed);
    // Foreground discovery may be the first to reconcile the committed edit.
    assert_eq!(owner.materialized_views("demo").expect("recover").len(), 1);
    if !matches!(outage, Outage::Transient) {
        let error = bounded_wait(&owner, &storage).expect_err("scheduler stopped");
        assert!(error.to_string().contains("scheduler stopped"), "{error}");
        assert!(storage.views.request_refresh("demo", "selected").is_err());
        check(&storage, &[], 0);
        return;
    }
    assert_eq!(
        bounded_wait(&owner, &storage).expect("initial").generation,
        1
    );
    check(&storage, &[1, 2], 1);
    storage
        .append("demo", "Events", 1, &rows(&[3]))
        .expect("new input");
    owner
        .refresh_materialized_view("demo", "selected")
        .expect("manual");
    assert_eq!(
        bounded_wait(&owner, &storage).expect("manual").generation,
        2
    );
    check(&storage, &[1, 2, 3], 2);
}

#[test]
fn refresh_scheduler_resumes_after_lost_create_reply_and_failed_directory_reads() {
    lost_directory_reply(Outage::Transient);
}

#[test]
fn refresh_scheduler_shutdown_closes_unconfirmed_creation() {
    lost_directory_reply(Outage::Shutdown);
}

#[test]
fn refresh_scheduler_exhausts_directory_retries_and_releases_waiters() {
    lost_directory_reply(Outage::Persistent);
}

#[test]
fn refresh_scheduler_wakes_a_waiting_child_after_an_unconfirmed_alter() {
    let fixture = Fixture::new();
    let mut owner = fixture.source();
    let storage = Arc::new(fixture.open("writer"));
    owner.set_refresh_fixture(Arc::clone(&storage));
    storage.create("demo", &schema()).expect("source");
    storage
        .append("demo", "Events", 0, &rows(&[1, 2]))
        .expect("initial rows");

    // Install the stopped parent before starting the worker. Only the child
    // starts it, leaving no wake permit or other deadline to mask a lost wake.
    let mut parent = scheduled_view(false);
    parent.name = "upstream".into();
    let mut schedule = RefreshSchedule::new(RefreshEvery::Months(12));
    schedule.empty = true;
    storage
        .create_scheduled("demo", &parent, &schedule, false, || Ok(()))
        .expect("parent");
    owner
        .stop_materialized_view("demo", "upstream")
        .expect("stop");
    let child = CREATE.replace(" ENGINE", " DEPENDS ON upstream ENGINE");
    owner
        .execute_materialized_view_sql("demo", &child)
        .expect("child");
    assert_eq!(
        bounded_wait(&owner, &storage).expect("waiting"),
        ProjectionVersion::default()
    );

    let faults = &fixture.backend.directory;
    let (send, failed) = std::sync::mpsc::sync_channel(1);
    *faults.failed_get.lock().expect("observer") = Some(send);
    faults.lose_ack.store(true, Ordering::Relaxed);
    faults.fail_get.store(true, Ordering::Relaxed);
    let error = owner
        .execute_materialized_view_sql("demo", "ALTER TABLE selected MODIFY REFRESH EVERY 1 YEAR")
        .expect_err("ambiguous ALTER");
    assert!(error.is_backend_unavailable(), "{error}");
    failed.try_recv().expect("ALTER readback failed");
    assert!(!faults.lose_ack.load(Ordering::Relaxed));
    faults.fail_get.store(false, Ordering::Relaxed);

    let views = owner.materialized_views("demo").expect("confirm");
    assert!(
        views[0]
            .refresh
            .as_ref()
            .expect("child")
            .depends_on
            .is_empty()
    );
    let selected = bounded_wait(&owner, &storage).expect("released without START");
    assert_eq!((selected.generation, selected.rows), (1, 2));
    check(&storage, &[1, 2], 1);
}
