use super::*;
use crate::NativeQueryWorkLimits;
use crate::stripe::query_frame::PROJECTED_ORDINALS;

fn append(stripe: &mut LogStripe, first: u64, times: impl Iterator<Item = u64>) {
    let events = times
        .enumerate()
        .map(|(index, timestamp)| {
            let message: Arc<str> = format!("event {}", first + index as u64).into();
            OtlpLogEvent {
                timestamp_unix_nanos: timestamp,
                body: Some(TelemetryValue::String(Arc::clone(&message))),
                message,
                ..OtlpLogEvent::default()
            }
        })
        .collect::<Vec<_>>();
    let pack = prepare_ingest_pack(&events).expect("encode events");
    stripe
        .apply_indexed_ingest_pack(
            partition(),
            LogicalOffset::new(first),
            events.len() as u32,
            Bytes::from(pack.payload),
        )
        .expect("indexed append");
}

fn bounded() -> LogStripe {
    let mut stripe = LogStripe::new(ShardId::new(7), StripeConfig::default()).expect("stripe");
    stripe.set_query_work_limits(Some(NativeQueryWorkLimits::for_ram_budget(128 << 20, 1)));
    stripe
}

fn page() -> LogQuery {
    LogQuery::new(partition())
        .with_field("resource.loki.tenant", "test-tenant")
        .sort_by_timestamp()
        .newest_first()
        .with_limit(1)
}

fn head(stripe: &LogStripe, query: &LogQuery) -> DurableLog {
    let mut rows = stripe
        .query_checked_with_typed_metadata(query, false, true)
        .expect("projected page");
    assert_eq!(rows.len(), 1);
    rows.pop().expect("one match").record
}

#[test]
fn bounded_page_projects_only_the_winning_position() {
    let mut stripe = bounded();
    append(&mut stripe, 0, 1..=512);
    append(&mut stripe, 512, 513..=1024);
    PROJECTED_ORDINALS.set(0);
    let row = head(&stripe, &page());
    assert_eq!(row.timestamp_unix_nanos, 1024);
    assert_eq!(row.record_ref.offset.get(), 1023);
    assert_eq!(row.message.as_ref(), "event 1023");
    assert_eq!(PROJECTED_ORDINALS.get(), 1);
}

#[test]
fn cursors_keep_out_of_order_events_and_offset_ties_across_appends() {
    let mut stripe = bounded();
    append(&mut stripe, 0, [30, 10, 20, 30].into_iter());
    append(&mut stripe, 4, [20, 10, 20].into_iter());
    let cases: [(LogQuery, &[u64]); 6] = [
        (page(), &[3, 0, 6, 4, 2, 5, 1]),
        (page().oldest_first(), &[1, 5, 2, 4, 6, 0, 3]),
        (page().sort_by_offset(), &[6, 5, 4, 3, 2, 1, 0]),
        (page().with_timestamp_range(10, 30), &[6, 4, 2, 5, 1]),
        (
            page().with_offset_range(LogicalOffset::new(2), LogicalOffset::new(5)),
            &[3, 4, 2],
        ),
        (page().with_term("1"), &[1]),
    ];
    for (mut query, expected) in cases {
        for &offset in expected {
            let row = head(&stripe, &query);
            assert_eq!(row.record_ref.offset.get(), offset, "{query:?}");
            assert_eq!(row.message.as_ref(), format!("event {offset}"));
            let cursor = query.cursor_for(&row);
            query = query.after(cursor);
        }
        assert!(stripe.query_checked(&query).expect("last page").is_empty());
    }
    let other = LogQuery::new(partition())
        .with_limit(1)
        .with_field("resource.loki.tenant", "other");
    assert!(
        stripe
            .query_checked(&other)
            .expect("other tenant")
            .is_empty()
    );
}

#[test]
fn invalid_tail_offset_fails_before_returning_a_partial_page() {
    let mut stripe = bounded();
    append(&mut stripe, 0, (1..=512).rev());
    // The first position would win. The last relative offset falls outside
    // the advertised append and must fail even after a winner is known.
    let partition = stripe
        .indexed_frame_partitions
        .get_mut(&partition())
        .expect("indexed partition");
    partition.appends[0].record_count -= 1;
    PROJECTED_ORDINALS.set(0);
    assert!(matches!(
        stripe.query_checked(&page()),
        Err(TelemetryError::InvalidBlockEncoding(_))
    ));
    assert_eq!(PROJECTED_ORDINALS.get(), 0);
}

#[test]
fn cancelled_and_refused_reads_leave_the_next_head_visible() {
    let mut stripe = bounded();
    let regular = stripe.native_query_work.expect("work limits");
    for batch in 0..6u64 {
        let first = batch * 64;
        append(&mut stripe, first, (first + 1)..=(first + 64));
        let mut work = regular;
        work.max_winner_bytes = 1;
        stripe.set_query_work_limits(Some(work));
        assert!(matches!(
            stripe.query_checked(&page()),
            Err(TelemetryError::InvalidQuery(_))
        ));
        work = regular;
        work.max_decoded_records = 1;
        stripe.set_query_work_limits(Some(work));
        assert!(matches!(
            stripe.query_checked(&page()),
            Err(TelemetryError::InvalidQuery(_))
        ));
        stripe.set_query_work_limits(Some(regular));
        let (cancel, stopped) = tokio::sync::watch::channel(());
        drop(cancel);
        PROJECTED_ORDINALS.set(0);
        let result = crate::production::ReadAdmission::with_scan_stop(stopped, || {
            stripe.query_checked(&page())
        });
        assert!(matches!(
            result,
            Err(TelemetryError::QueryWorkerUnavailable(_))
        ));
        assert_eq!(PROJECTED_ORDINALS.get(), 0);
        assert_eq!(head(&stripe, &page()).record_ref.offset.get(), first + 63);
        assert_eq!(PROJECTED_ORDINALS.get(), 1);
        assert!(
            stripe.indexed_frame_partitions[&partition()]
                .visible()
                .flat_map(|a| &a.frames)
                .all(|f| stripe.cached_indexed_frame_if_present(f.frame_id).is_none())
        );
    }
}
