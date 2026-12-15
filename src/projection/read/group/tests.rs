//! A repeated key must reuse its exact owned text, row and scratch buffers.

use super::*;

#[test]
fn aggregate_order_keeps_signed_zeros_and_nan_ties_stable() {
    for (descending, nulls_first, expected) in [
        (false, false, [4, 0, 3, 2, 1, 6, 5]),
        (true, false, [2, 0, 3, 4, 1, 6, 5]),
        (false, true, [5, 1, 6, 4, 0, 3, 2]),
        (true, true, [5, 1, 6, 2, 0, 3, 4]),
    ] {
        let order = ProjectionOrder {
            column: "mean".into(),
            descending,
            nulls_first,
        };
        let mut rows: Vec<_> = [
            Value::Float64(0.0),
            Value::Float64(f64::NAN),
            Value::Float64(1.0),
            Value::Float64(-0.0),
            Value::Float64(-1.0),
            Value::Null,
            Value::Float64(f64::NAN),
        ]
        .into_iter()
        .enumerate()
        .map(|(i, value)| vec![value, Value::Int32(i as i32)])
        .collect();
        sort_rows(&mut rows, &[(0, order)]);
        for (row, id) in rows.iter().zip(expected) {
            assert_eq!(row[1], Value::Int32(id));
        }
    }
}

#[test]
fn summing_reuses_allocated_group_state_for_repeated_records() {
    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[
            ViewColumn::key("tenant"),
            ViewColumn::bucket(ProjectionBucket::Hour, "timestamp", "hour"),
            ViewColumn::count("n"),
        ],
        &[],
    )
    .expect("plan");
    let mut work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    work.max_winner_records = 1;
    work.max_winner_bytes = 1024;
    let mut groups = plan.rows(work);
    let mut input = [Cell::Null; MAX_COLUMNS];
    input[schema.index("tenant").expect("tenant")] = Cell::String("demo");
    input[schema.index("timestamp").expect("timestamp")] = Cell::Int64(1);
    groups.add(&input).expect("first");
    let allocations = |g: &Groups<'_>| {
        let (key, _) = g.index.get_key_value(&g.key).expect("key");
        let State::Key(Value::String(tenant)) = &g.rows[0][0] else {
            panic!("tenant")
        };
        (
            g.index.capacity(),
            g.key.as_ptr(),
            key.as_ptr(),
            g.rows.as_ptr(),
            g.rows[0].as_ptr(),
            tenant.as_ptr(),
            g.charged,
        )
    };
    let first = allocations(&groups);
    for _ in 1..100 {
        groups.add(&input).expect("same");
        assert_eq!(allocations(&groups), first);
    }
    let bytes = groups.charged + groups.key.capacity();
    eprintln!(
        "summing input_rows=100 groups={} group_charge_bytes={bytes} scratch_capacity_bytes={} retained_index_capacity={} stable_buffers=5",
        groups.rows.len(),
        groups.key.capacity(),
        groups.index.capacity()
    );
    assert!(bytes <= work.max_winner_bytes);
    let rows = groups.finish(1, false).expect("finish");
    assert_eq!(rows[0][2], Value::UInt64(100));
}

#[test]
fn aggregating_reuses_accumulators_and_charges_text_before_replacement() {
    use ProjectionFunction as F;

    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[
            ViewColumn::key("tenant"),
            ViewColumn::count_state("n"),
            ViewColumn::state(F::Sum, "severity_number", "s"),
            ViewColumn::state(F::Avg, "severity_number", "a"),
            ViewColumn::state(F::Min, "message", "least"),
            ViewColumn::state(F::Max, "message", "greatest"),
        ],
        &[],
    )
    .expect("bind");
    let mut work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    work.max_winner_records = 1;
    work.max_winner_bytes = 2048;
    let mut groups = plan.rows(work);
    let mut input = [Cell::Null; MAX_COLUMNS];
    input[schema.index("tenant").expect("tenant")] = Cell::String("demo");
    input[schema.index("severity_number").expect("severity")] = Cell::Int32(12);
    let message = schema.index("message").expect("message");
    input[message] = Cell::String("same");
    groups.add(&input).expect("initial");
    let retained = |groups: &Groups<'_>| {
        (
            groups.index.capacity(),
            groups.rows.as_ptr(),
            groups.rows[0].as_ptr(),
            groups.key.as_ptr(),
            groups.charged,
            groups.key.capacity(),
        )
    };
    let first = retained(&groups);
    for _ in 1..1024 {
        groups.add(&input).expect("same group");
        assert_eq!(retained(&groups), first);
    }
    let charge = groups.charged + groups.key.capacity();
    eprintln!(
        "aggregating input_rows=1024 groups=1 charged_group_bytes={charge} winner_budget_bytes={} scratch_capacity_bytes={} retained_index_capacity={} stable_buffers=3",
        work.max_winner_bytes,
        groups.key.capacity(),
        groups.index.capacity()
    );
    let text = "z".repeat((work.max_winner_bytes - charge) / 2 + 1);
    input[message] = Cell::String(&text);
    assert!(
        groups
            .add(&input)
            .expect_err("too large")
            .to_string()
            .contains("byte capacity")
    );
    assert_eq!(retained(&groups), first);
}

#[test]
fn global_state_needs_no_key_table_even_for_a_wide_text_winner() {
    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[ViewColumn::state(
            ProjectionFunction::Max,
            "message",
            "biggest",
        )],
        &[],
    )
    .expect("global");
    let text = "界".repeat(4096);
    let mut cells = [Cell::Null; MAX_COLUMNS];
    cells[schema.index("message").expect("message")] = Cell::String(&text);
    let mut work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    work.max_winner_bytes = plan.row_charge + text.len() + 12 + text.len();
    let mut groups = plan.rows(work);
    groups.add(&cells).expect("exact capacity");
    groups.add(&cells).expect("same winner");
    assert_eq!(groups.charged, work.max_winner_bytes);
    assert_eq!((groups.index.capacity(), groups.key.capacity()), (0, 0));
    let output = groups.finish(1, false).expect("encode");
    let Value::State(state) = &output[0][0] else {
        panic!("state")
    };
    let Type::AggregateFunction(signature) = plan.output[0].kind else {
        panic!("signature")
    };
    let mut merged = Accumulator::default();
    merged
        .merge(
            signature,
            signature.decode(state.as_bytes()).expect("partial"),
            Type::String,
            work.max_winner_bytes,
        )
        .expect("merge");
    assert_eq!(
        merged.finalize(signature).expect("final"),
        Value::String(text.clone())
    );
    eprintln!(
        "global text_bytes={} state_heap_bytes={} group_allowance={} index_capacity=0",
        text.len(),
        state.heap_bytes(),
        work.max_winner_bytes
    );
    work.max_winner_bytes -= 1;
    assert!(
        plan.rows(work)
            .add(&cells)
            .expect_err("one byte short")
            .to_string()
            .contains("byte capacity")
    );
}

#[test]
fn grouped_limit_releases_discarded_slots_and_preserves_wide_ordered_keys() {
    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[ViewColumn::key("tenant"), ViewColumn::count_state("n")],
        &[ProjectionOrder {
            column: "tenant".into(),
            descending: true,
            nulls_first: false,
        }],
    )
    .expect("grouped");
    let work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    let mut groups = plan.rows(work);
    let slot = schema.index("tenant").expect("tenant");
    let mut last = String::new();
    for i in 0..64 {
        last = format!("{i:02}{}", "x".repeat(i * 64));
        let mut row = [Cell::Null; MAX_COLUMNS];
        row[slot] = Cell::String(&last);
        groups.add(&row).expect("key");
    }
    let bytes = groups.charged + groups.key.capacity();
    let output = groups.finish(1, false).expect("top group");
    assert_eq!(output.len(), 1);
    assert_eq!(output.capacity(), 1);
    assert_eq!(output[0][0], Value::String(last));
    let Value::State(state) = &output[0][1] else {
        panic!("state")
    };
    eprintln!(
        "ordered groups=64 group_charge={bytes} limit=1 result_capacity={} state_heap_bytes={}",
        output.capacity(),
        state.heap_bytes()
    );
}

#[test]
fn a_larger_key_cannot_borrow_the_live_group_budget() {
    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[ViewColumn::key("tenant"), ViewColumn::count("n")],
        &[],
    )
    .expect("plan");
    let mut work = NativeQueryWorkLimits::for_ram_budget(256 << 20, 1);
    work.max_winner_bytes = 768;
    let mut groups = plan.rows(work);
    let mut input = [Cell::Null; MAX_COLUMNS];
    let column = schema.index("tenant").expect("tenant");
    input[column] = Cell::String("first");
    groups.add(&input).expect("first");
    let charged = groups.charged;
    let capacity = groups.key.capacity();
    let larger = "n".repeat(512);
    input[column] = Cell::String(&larger);
    assert!(groups.add(&input).is_err());
    // Reject before growing the scratch key. The first aggregate remains
    // usable and an unsuccessful insert consumes no new row allowance.
    assert_eq!(groups.key.capacity(), capacity);
    assert_eq!(groups.charged, charged);
    // A different key of equal size fits scratch, but its new group does not.
    groups.work.max_winner_bytes = charged + capacity;
    input[column] = Cell::String("other");
    assert!(groups.add(&input).is_err());
    assert_eq!(groups.charged, charged);
    assert_eq!((groups.rows.len(), groups.index.len()), (1, 1));
    input[column] = Cell::String("first");
    groups.add(&input).expect("existing group");
    assert_eq!(
        groups.finish(1, false).expect("rows")[0][1],
        Value::UInt64(2)
    );
}

#[test]
fn summing_limited_output_releases_unselected_row_slots() {
    let schema = crate::AnalyticsRelation::Logs.scalar_schema();
    let plan = GroupPlan::bind(
        &schema,
        &[ViewColumn::key("tenant"), ViewColumn::count("n")],
        &[ProjectionOrder {
            column: "tenant".to_owned(),
            descending: true,
            nulls_first: false,
        }],
    )
    .expect("plan");
    let mut groups = plan.rows(NativeQueryWorkLimits::for_ram_budget(256 << 20, 1));
    let column = schema.index("tenant").expect("tenant");
    for i in 0..32 {
        let key = format!("tenant-{i:02}");
        let mut input = [Cell::Null; MAX_COLUMNS];
        input[column] = Cell::String(&key);
        groups.add(&input).expect("group");
    }
    let result = groups.finish(1, false).expect("limit");
    assert_eq!(
        result[0],
        [Value::String("tenant-31".into()), Value::UInt64(1)]
    );
    assert_eq!(result.capacity(), 1);
}
