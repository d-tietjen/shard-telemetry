//! A relative schedule can run out of representable deadlines while the
//! SELECT is running. It must not close the shared scheduler or hide its rows.

use super::*;

// At JAN this delay leaves 807 ms before the signed millisecond limit.
const DELAY: u64 = (i64::MAX as u64 - JAN) / 1_000;

#[test]
fn refresh_after_checks_milliseconds_before_creating_the_target() {
    let f = Fixture::new();
    let writer = f.open("writer");
    writer.create("demo", &schema()).expect("source");
    at(&writer, 900);
    let before = writer.stats();
    let result =
        writer.create_scheduled("demo", &scheduled_view(false), &after(DELAY), false, || {
            Ok(())
        });
    assert!(result.is_err(), "accepted an unrepresentable deadline");
    assert!(writer.views.list("demo").expect("directory").is_empty());
    assert_eq!(writer.stats().put_requests, before.put_requests);
    assert_eq!(writer.stats().compare_and_swaps, before.compare_and_swaps);
}

#[test]
fn refresh_after_late_completion_isolates_deadline_failure_across_restart() {
    let f = Fixture::new();
    let store = f.source();
    let writer = f.open("writer");
    at(&writer, 0);
    let mut schedule = after(DELAY - 1);
    schedule.append = true;
    configure(&writer, &schedule, &[7]);
    let mut healthy = scheduled_view(false);
    healthy.name = "sibling".into();
    writer
        .create_scheduled("demo", &healthy, &after(60), false, || Ok(()))
        .expect("healthy view");
    // The first deadline fit at CREATE. A delayed first poll pushes the next
    // one out of range, after the APPEND has already committed.
    at(&writer, 2_000);
    step(&writer, &store);
    assert!(failed(&writer).contains("deadline"));
    check(&writer, &[7], 1);
    step(&writer, &store);
    assert_eq!(due(&writer, &store), Some(JAN + 62_000));
    drop(writer);

    let restored = f.open("reopened");
    at(&restored, 61_999);
    restored.load_views(1).expect("reopen both views");
    assert!(failed(&restored).contains("deadline"));
    let error = restored
        .views
        .request_refresh("demo", "selected")
        .expect_err("out-of-range schedule remains stopped");
    assert!(error.to_string().contains("deadline"));
    let status = restored.views.list("demo").expect("directory");
    assert_eq!(status[0].target.rows, 1);
    assert!(
        status[0]
            .last_error
            .as_deref()
            .is_some_and(|e| e.contains("deadline"))
    );
    assert_eq!(due(&restored, &store), Some(JAN + 62_000));
    at(&restored, 62_000);
    step(&restored, &store);
    let sibling = restored
        .views
        .wait_refresh("demo", "sibling")
        .expect("healthy");
    assert_eq!((sibling.generation, sibling.rows), (2, 1));
    check(&restored, &[7], 1);
}
