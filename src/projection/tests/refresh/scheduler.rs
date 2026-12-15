//! A directory CREATE can succeed while both the caller and the scheduler
//! fail to read its result. Exercise the real worker with that edit pending.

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
