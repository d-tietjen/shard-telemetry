//! A field posting cannot rule out a severity stored only in the typed lane.
use super::*;

const SEVERITY: &str = "otel.severity_number";

fn mixed_severities() -> (LogStripe, LogStripe) {
    let stripe = || LogStripe::new(ShardId::new(7), StripeConfig::default()).expect("stripe");
    let mut hot = stripe();
    let mut packed = stripe();
    let mut events = Vec::new();
    for (offset, (number, field)) in [
        (9, None),
        (13, None),
        (17, Some("17")),
        (0, None),
        (0, Some("0")),
        (17, Some("9")),
        (17, None),
        (0, Some("17")),
    ]
    .into_iter()
    .enumerate()
    {
        let message = format!("request failed {}", offset + 41);
        let mut row = record(offset as u64, &message).with_field("service", "api");
        row.severity_number = number;
        if number == 13 {
            row.severity_text = Arc::from("warning");
        }
        if let Some(value) = field {
            row = row.with_field(SEVERITY, value);
        }
        events.push(OtlpLogEvent {
            timestamp_unix_nanos: row.timestamp_unix_nanos,
            message: Arc::clone(&row.message),
            fields: Arc::clone(&row.fields),
            severity_number: number,
            severity_text: Arc::clone(&row.severity_text),
            ..OtlpLogEvent::default()
        });
        hot.apply_durable(row).expect("index row");
    }
    let pack = prepare_ingest_pack(&events).expect("mixed pack");
    packed
        .apply_indexed_ingest_pack(
            partition(),
            LogicalOffset::new(0),
            events.len() as u32,
            Bytes::from(pack.payload),
        )
        .expect("index pack");
    (hot, packed)
}

fn assert_offsets(stripe: &LogStripe, query: &LogQuery, expected: &[u64]) {
    for typed in [false, true] {
        let offsets = stripe
            .query_checked_with_typed_metadata(query, typed, typed)
            .expect("rows")
            .into_iter()
            .map(|hit| hit.record.record_ref.offset.get())
            .collect::<Vec<_>>();
        assert_eq!(offsets, expected, "typed={typed} {query:?}");
    }
    let refs = stripe
        .query_refs(query)
        .into_iter()
        .map(|record| record.offset.get())
        .collect::<Vec<_>>();
    assert_eq!(refs, expected, "references {query:?}");
    if query.limit.is_none() {
        assert_eq!(
            stripe.count_query_checked(query).expect("count"),
            expected.len() as u64,
            "count {query:?}"
        );
    }
}

#[test]
fn typed_severity_matches_mixed_hot_and_packed_rows() {
    let (hot, packed) = mixed_severities();
    let at_least_warn =
        LogPredicate::field_numeric(SEVERITY, NumericComparison::GreaterThanOrEqual, 13);
    let zero = LogPredicate::field_numeric(SEVERITY, NumericComparison::Equal, 0);
    let query = |predicate| LogQuery::new(partition()).where_predicate(predicate);
    for stripe in [&hot, &packed] {
        // Existing fields take precedence. Unset OTLP severity is absent, but
        // an explicit structural "0" still participates in numeric comparisons.
        assert_offsets(stripe, &query(at_least_warn.clone()), &[1, 2, 6, 7]);
        assert_offsets(stripe, &query(zero.clone()), &[4]);
        let projected = stripe
            .query_checked_with_typed_metadata(&query(at_least_warn.clone()), false, false)
            .expect("projected severity");
        assert_eq!(projected[0].record.severity_text.as_ref(), "warning");
        // A numeric token varies inside this layout. Its posting only
        // identifies candidates, including for counts and references.
        assert_offsets(stripe, &query(at_least_warn.clone()).with_term("42"), &[1]);
        assert_offsets(
            stripe,
            &query(LogPredicate::negate(LogPredicate::or(vec![
                at_least_warn.clone(),
                zero.clone(),
            ]))),
            &[0, 3, 5],
        );
        assert_offsets(
            stripe,
            &query(at_least_warn.clone())
                .with_term("failed")
                .with_limit(1),
            &[1],
        );
        assert_offsets(
            stripe,
            &query(at_least_warn.clone())
                .with_field("service", "api")
                .sort_by_timestamp()
                .newest_first()
                .with_limit(3),
            &[7, 6, 2],
        );
    }
}
