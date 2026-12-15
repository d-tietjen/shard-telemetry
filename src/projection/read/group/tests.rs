//! A repeated key must reuse its exact owned text, row and scratch buffers.

use super::*;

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
