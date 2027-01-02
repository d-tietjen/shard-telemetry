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
    let mut budget = Budget::logical(64 << 10);
    let source = SourceFields::new(&batch, 7, &mut budget).expect("context");
    let mut definitions = Definitions::Dynamic(HashMap::new());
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

#[test]
fn bounded_projection_charges_rendered_values_and_nested_storage_before_allocation() {
    use ::eden_logger::declared::{Kind, Parameter};

    static EVENT: Template = Template {
        id: "project",
        level: LogLevel::Info,
        audience: LogAudience::Internal,
        literals: &["text=", " count=", "!"],
        parameters: &[
            Parameter {
                name: "text",
                kind: Kind::Text,
                render: Render::Quoted,
                unit: None,
                missing: Some("unknown"),
            },
            Parameter {
                name: "count",
                kind: Kind::U64,
                render: Render::Decimal(64),
                unit: Some("rows"),
                missing: None,
            },
        ],
    };
    let limits = Limits {
        templates: 1,
        batches: 1,
        records: 3,
        values: 4096,
        bytes: 256 << 10,
    };
    let config = EdenLoggerConfig {
        tenant: "demo".into(),
        limits,
        max_batch_bytes: 1 << 20,
        max_buffer_bytes: EdenLoggerConfig::buffer_bytes(limits).expect("pool"),
        wait_for_index: false,
    };
    let (sink, _consumer) = Sink::new(limits).expect("logger");
    let definition = sink.register(&EVENT).expect("template");
    let mut batch = sink.batch(Source::default()).expect("batch");
    let router = TelemetryRouter::new(std::num::NonZeroU16::new(2).expect("owners"));
    let trace = |n| TraceId::from_bytes([n; 16]).expect("valid trace");
    let owner = |n| router.log(&config.tenant, Some(trace(n)), &[]);
    let other = (2..=255)
        .find(|&n| owner(n) != owner(1))
        .expect("second owner");
    let first = trace(1).to_string();
    let second = trace(other).to_string();
    let escaped = "\nα\"\\".repeat(4096);
    let expanded = format!("text={escaped:?} count={:064}!", u64::MAX);
    let attributes = vec![("n", Value::U64(u64::MAX)); 512];
    for (i, id) in [&first, &second].into_iter().enumerate() {
        let labels = [(if i == 0 { "host" } else { "zone" }, "lab")];
        let context = Context {
            trace_id: Some(id),
            span_id: Some("DEADBEEFDEADBEEF"),
            labels: &labels,
            attributes: &attributes,
            ..Context::default()
        };
        assert_eq!(
            batch.push(
                &definition,
                context,
                &[Value::Text(&escaped), Value::U64(u64::MAX)]
            ),
            Ok(Outcome::Staged)
        );
    }
    let raw = "z".repeat(32 << 10);
    let context = Context {
        trace_id: Some(&first),
        ..Context::default()
    };
    assert_eq!(
        batch.push_raw(EVENT.level, EVENT.audience, context, &raw),
        Ok(Outcome::Staged)
    );
    let blob = vec![0xff; 8193];
    let name = "s".repeat(128 << 10);
    let sources = [Source {
        resource: &[
            ("service.name", Value::Bytes(&blob[..512])),
            ("n", Value::U64(5)),
        ],
        scope_name: &name,
        scope: &[("data", Value::Bytes(&blob))],
        ..Source::default()
    }];
    let origins = [EdenLogOrigin {
        source: 0,
        severity: None,
    }; 3];
    let input = EdenLogGroup::new(&batch, &sources, &origins).expect("sources");
    input.validate_projection(&config).expect("valid batch");
    let logical = with_rows(router, &config, 1, input, |_, routes| {
        Ok(routes.values().map(|p| p.charge).sum::<usize>())
    })
    .expect("logical size");
    let mut exact = config.clone();
    exact.max_batch_bytes = logical;
    let check = |grant: usize| {
        let mut consumed = false;
        let mut accepted = false;
        let mut largest = 0usize;
        let observed = allocation_counter::measure(|| {
            let resize = |needed| {
                if needed > grant {
                    return Err(too_large());
                }
                largest = largest.max(needed);
                Ok(needed)
            };
            accepted = with_bounded_rows(router, &exact, 1, input, resize, |_, routes| {
                consumed = true;
                assert_eq!(routes.len(), 2);
                for (topic, projection) in routes {
                    assert_eq!(projection.rows.capacity(), projection.rows.len());
                    let row = &projection.rows[0];
                    assert_eq!(row.structural_message(), expanded);
                    assert_eq!(row.message.capacity(), row.message.len());
                    assert_eq!(row.source().scope.name.as_ref(), name);
                    assert_eq!(row.source().services[0].len(), 1024);
                    assert!(matches!(&row.attributes[2].value, Some(TelemetryValue::Array(v)) if v.len() == 1));
                    if topic == owner(1) {
                        assert_eq!(projection.rows.len(), 2);
                        assert_eq!(projection.rows[1].structural_message(), raw);
                    } else {
                        assert_eq!(projection.rows.len(), 1);
                    }
                }
                Ok(())
            }).is_ok();
        });
        assert_eq!(accepted, consumed);
        assert_eq!(observed.bytes_current, 0);
        assert!(largest <= grant);
        assert!(
            observed.bytes_max <= largest as u64,
            "grant={grant}, largest={largest}, {observed:?}"
        );
        (accepted, observed.bytes_max as usize)
    };

    let (ok, peak) = check(config.max_batch_bytes);
    assert!(ok);
    assert!(peak > logical);
    assert!(!check(logical).0);
    // This batch has a higher live heap cost than its logical size. Locate
    // the first admissible grant and exercise the last refused byte too.
    let mut left = 1024;
    let mut right = config.max_batch_bytes;
    while left < right {
        let mid = left + (right - left) / 2;
        if check(mid).0 {
            right = mid;
        } else {
            left = mid + 1;
        }
    }
    assert!(left >= peak);
    assert!(!check(left - 1).0);
    assert!(check(left).0);

    // A larger heap grant cannot waive the caller's logical input limit.
    exact.max_batch_bytes -= 1;
    let err = with_bounded_rows(
        router,
        &exact,
        1,
        input,
        |_| Ok(config.max_batch_bytes),
        |_, _| Ok(()),
    )
    .expect_err("one logical byte over");
    assert!(err.is_bad_request());
}
