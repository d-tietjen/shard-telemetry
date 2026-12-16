use super::*;

#[test]
fn inline_ordinals_preserve_decimal_spelling() {
    for position in [0, 1, 9, 10, 255, 256, u32::MAX as usize] {
        assert_eq!(
            SourceOrdinal::new(position).expect("ordinal").as_str(),
            position.to_string()
        );
    }
    if let Some(too_wide) = (u32::MAX as usize).checked_add(1) {
        assert!(SourceOrdinal::new(too_wide).is_err());
    }
}

#[test]
fn borrowed_keys_and_ids_preserve_changed_labels_and_mixed_case() {
    let limits = Limits {
        templates: 1,
        batches: 1,
        records: 3,
        values: 32,
        bytes: 1024,
    };
    let (sink, _reader) = Sink::new(limits).expect("pool");
    let mut batch = sink.batch(Source::default()).expect("batch");
    let labels: [&[(&str, &str)]; 3] = [
        &[("app", "api"), ("zone", "1")],
        &[("app", "web"), ("app", "jobs"), ("host", "a")],
        &[("zone", "2"), ("app", "db")],
    ];
    let trace = "0123456789abcdef0123456789abcdef";
    let span = "0123456789aBcDeF";
    for names in labels {
        let ctx = Context {
            timestamp_unix_nanos: 42,
            labels: names,
            trace_id: Some(trace),
            span_id: Some(span),
            ..Context::default()
        };
        assert_eq!(
            batch.push_raw(LogLevel::Info, LogAudience::Internal, ctx, "ready"),
            Ok(Outcome::Staged)
        );
    }
    let mut budget = Budget(64 << 10);
    let source = SourceFields::new(&batch, 7, &mut budget).expect("context");
    let mut definitions = HashMap::new();
    for (i, record) in batch.records().enumerate() {
        let row =
            Row::new(&record, &source, "tenant", i, &mut definitions, &mut budget).expect("row");
        assert_eq!(row.structural_field(0), Some((TENANT_FIELD, "tenant")));
        assert_eq!(
            row.structural_field(2),
            Some((ORDINAL, i.to_string().as_str()))
        );
        assert_eq!(row.structural_field(PREFIX_FIELDS), Some((TRACE, trace)));
        assert_eq!(row.structural_field(PREFIX_FIELDS + 1), Some((SPAN, span)));
        assert!(matches!(row.fields[2].1, Cow::Borrowed(_)));
        assert_eq!(
            row.structural_field(PREFIX_FIELDS + 2),
            Some(("otel.trace_id", trace))
        );
        assert_eq!(
            row.structural_field(PREFIX_FIELDS + 3),
            Some(("otel.span_id", "0123456789abcdef"))
        );
        for (index, &(name, value)) in labels[i].iter().enumerate() {
            let key = format!("{LABEL_PREFIX}{name}");
            assert_eq!(
                row.structural_field(PREFIX_FIELDS + 4 + index),
                Some((key.as_str(), value))
            );
            let same = labels[0].get(index).is_some_and(|(k, _)| *k == name);
            assert_eq!(matches!(row.fields[4 + index].0, Cow::Borrowed(_)), same);
        }
        assert_eq!(
            row.structural_field_count(),
            PREFIX_FIELDS + 4 + labels[i].len()
        );
        assert_eq!(row.structural_field(row.structural_field_count()), None);
    }
}
