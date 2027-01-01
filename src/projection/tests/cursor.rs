use super::*;
use crate::production::ReadAdmission;

#[test]
fn cursor_matches_select_across_pages_and_preserves_the_open_generation() {
    let f = Fixture::new();
    let store = f.open("owner");
    store.create("t", &schema()).expect("schema");
    {
        let empty = store.open("t", "Events").expect("empty");
        assert!(
            empty
                .cursor(0)
                .expect("cursor")
                .next_page(1)
                .expect("end")
                .is_none()
        );
        assert!(empty.cursor(1).is_err());
    }
    for i in 0..5 {
        store
            .append("t", "Events", i, &rows(&[i as i64, i as i64, 17]))
            .expect("append");
    }
    let reader = f.open("reader");
    let snapshot = reader.open("t", "Events").expect("open");
    let mut tail = snapshot.cursor(13).expect("inside final group");
    f.backend.payloads.lock().expect("reads").clear();
    let end = tail.next_page(4).expect("tail").expect("two");
    assert_eq!(end.rows, rows(&[4, 17]).rows);
    // Two short columns in one payload. Older pages and groups need no payload reads.
    assert!((1..=2).contains(&f.backend.payloads.lock().expect("reads").len()));
    assert_eq!(tail.position(), 15);
    assert!(tail.next_page(1).expect("done").is_none());
    let old = snapshot.select_sql(ALL).expect("old select");
    let mut cursor = snapshot.cursor(1).expect("skip one");
    store
        .append("t", "Events", 5, &rows(&[99]))
        .expect("replace tail");
    let mut collected = Vec::new();
    while let Some(page) = cursor.next_page(4).expect("read") {
        assert_eq!(page.version, old.version);
        assert_eq!(page.columns, old.columns);
        collected.extend(page.rows);
        assert_eq!(cursor.position(), 1 + collected.len() as u64);
    }
    assert_eq!(collected, old.rows[1..]);
    assert!(snapshot.cursor(16).is_err());
    assert_eq!(reader.open("t", "Events").expect("new").version().rows, 16);
}

#[test]
fn cursor_releases_read_slot_and_does_not_advance_on_error() {
    let f = Fixture::new();
    let mut store = f.open("limits");
    store.create("t", &schema()).expect("schema");
    let input = batch(vec![
        vec![V::Int64(1), V::Null],
        vec![V::Int64(2), V::String("x".repeat(4096))],
    ]);
    store.append("t", "Events", 0, &input).expect("append");
    store.work.max_winner_records = 2;
    store.work.max_winner_bytes = 512;
    let snapshot = store.open("t", "Events").expect("open");
    {
        let mut cursor = snapshot.cursor(0).expect("cursor");
        assert!(cursor.next_page(0).is_err());
        assert!(cursor.next_page(3).is_err());
        assert!(cursor.next_page(2).is_err());
        let (sender, stop) = tokio::sync::watch::channel(());
        drop(sender);
        assert!(ReadAdmission::with_scan_stop(stop, || cursor.next_page(1)).is_err());
        assert_eq!(cursor.position(), 0);
        let first = cursor.next_page(1).expect("retry").expect("first");
        assert_eq!(first.rows, input.rows[..1]);
        assert!(cursor.next_page(1).is_err());
        assert_eq!(cursor.position(), 1);
        assert!(snapshot.select_sql("SELECT n FROM Events LIMIT 2").is_ok());
    }
    assert!(snapshot.select_sql("SELECT n FROM Events LIMIT 2").is_ok());
}

#[test]
fn cursor_rejects_an_offset_gap_or_overlap_without_returning_a_partial_page() {
    let f = Fixture::new();
    let store = f.open("source");
    store.create("t", &schema()).expect("schema");
    store
        .append("t", "Events", 0, &rows(&[0, 1]))
        .expect("first");
    store
        .append("t", "Events", 1, &rows(&[2, 3]))
        .expect("second");
    for start in [1, 3] {
        let mut snapshot = store.open("t", "Events").expect("snapshot");
        let page = Arc::make_mut(snapshot.tail.as_mut().expect("tail"));
        page.groups[1].first_offset = start;
        let mut cursor = snapshot.cursor(1).expect("cursor");
        assert!(cursor.next_page(3).is_err());
        assert_eq!(cursor.position(), 1);
    }
}

#[test]
fn exact_fit_rejects_trailing_lane_bytes_and_a_hidden_overlap() {
    let f = Fixture::new();
    let store = f.open("source");
    store.create("t", &schema()).expect("schema");
    store.append("t", "Events", 0, &rows(&[1])).expect("first");
    {
        let mut snapshot = store.open("t", "Events").expect("open");
        // A four-byte decoder consumes the valid prefix but leaves four extra
        // bytes in a checksummed Int64 lane. The result exactly fits one page.
        snapshot.schema.columns[0].kind = ProjectionType::Int32;
        let mut cursor = snapshot.cursor(0).expect("cursor");
        assert!(cursor.next_page(1).is_err());
        assert_eq!(cursor.position(), 0);
    }
    store.append("t", "Events", 1, &rows(&[2])).expect("second");
    let mut snapshot = store.open("t", "Events").expect("open");
    let page = Arc::make_mut(snapshot.tail.as_mut().expect("tail"));
    page.groups[1].first_offset = 0;
    let mut cursor = snapshot.cursor(0).expect("cursor");
    assert!(cursor.next_page(1).is_err());
    assert_eq!(cursor.position(), 0);
}

#[test]
fn cursor_charges_only_decoded_frames_and_skips_prefix_payloads() {
    let f = Fixture::new();
    let mut writer = f.open("writer");
    writer.work.max_decoded_records = 2;
    writer.create("t", &schema()).expect("schema");
    writer
        .append("t", "Events", 0, &rows(&[1, 2, 3]))
        .expect("two frames");
    let mut reader = f.open("reader");
    reader.work.max_decoded_records = 1;
    let snapshot = reader.open("t", "Events").expect("snapshot");
    let entry = &snapshot.tail.as_ref().expect("page").groups[0];
    let manifest = snapshot
        .tier
        .load_group_cached(entry, &reader.control)
        .expect("manifest");
    assert_eq!(manifest.blocks.len(), 4);
    let last_frame = manifest.blocks[2].payload_offset;
    f.backend.payloads.lock().expect("reads").clear();
    assert!(snapshot.cursor(0).expect("begin").next_page(1).is_err());
    let page = snapshot
        .cursor(2)
        .expect("last")
        .next_page(1)
        .expect("read")
        .expect("page");
    assert_eq!(page.rows, rows(&[3]).rows);
    let reads = f.backend.payloads.lock().expect("reads");
    assert!(!reads.is_empty());
    assert!(reads.iter().all(|request| request.start >= last_frame));
}

#[test]
fn cancellation_after_materialization_rolls_back_full_and_partial_pages() {
    let f = Fixture::new();
    let store = f.open("source");
    store.create("t", &schema()).expect("schema");
    store
        .append("t", "Events", 0, &rows(&[1, 2]))
        .expect("append");
    let snapshot = store.open("t", "Events").expect("open");
    for limit in [2, 3] {
        let mut cursor = snapshot.cursor(0).expect("cursor");
        let materialized = snapshot.select_sql(ALL).expect("rows");
        let (sender, stop) = tokio::sync::watch::channel(());
        drop(sender);
        assert!(
            ReadAdmission::with_scan_stop(stop, || cursor.commit_page(limit, materialized))
                .is_err()
        );
        assert_eq!(cursor.position(), 0);
        assert_eq!(
            cursor.next_page(limit).expect("retry").expect("page").rows,
            rows(&[1, 2]).rows
        );
    }
}
