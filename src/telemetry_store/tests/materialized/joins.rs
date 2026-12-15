//! Production receipt, chain failure, activation and physical dependency tests.

use super::*;
use crate::{ProjectionColumn, ProjectionSchema, ProjectionType as T, ViewSource};

fn dimension(writer: &DurableTelemetryStore, name: &str) {
    writer
        .create_projection(
            "demo",
            &ProjectionSchema {
                name: name.into(),
                columns: vec![
                    ProjectionColumn {
                        name: "id".into(),
                        kind: T::UInt32,
                        nullable: false,
                    },
                    ProjectionColumn {
                        name: "label".into(),
                        kind: T::String,
                        nullable: false,
                    },
                ],
            },
        )
        .expect("dimension");
}
fn run(writer: &DurableTelemetryStore, sql: &str) -> ViewStatement {
    writer
        .execute_materialized_view_sql("demo", sql)
        .unwrap_or_else(|err| panic!("{sql}: {err}"))
}
fn answers(writer: &DurableTelemetryStore, name: &str) -> Vec<String> {
    writer
        .query_projection_sql(
            "demo",
            &format!("SELECT tag FROM {name} ORDER BY tag LIMIT 12"),
        )
        .expect("rows")
        .rows
        .into_iter()
        .map(|row| {
            let [V::String(label)] = row.as_slice() else {
                panic!("{row:?}")
            };
            label.clone()
        })
        .collect()
}
fn input() -> NativeTelemetryBatch {
    let rows = [1, 1, 2].map(|flags| OtlpLogEvent {
        flags,
        message: "keep".into(),
        timestamp_unix_nanos: 2_000_000_000_000_000_000,
        ..Default::default()
    });
    NativeTelemetryBatch {
        partitions: vec![NativePartitionAppend {
            topic_partition: TopicPartition::new(crate::LOGS_TOPIC_ID, LogicalPartitionId::new(0)),
            envelope: crate::prepare_log_envelope("demo", &rows).expect("events"),
            transient_context: None,
        }],
    }
}

const JOIN: &str = "CREATE MATERIALIZED VIEW enriched ENGINE=MergeTree ORDER BY tuple() AS SELECT e.id AS id, d.label AS tag FROM (SELECT flags AS id FROM logs WHERE message != 'skip') AS e INNER JOIN (SELECT id, label FROM dimensions WHERE label != 'hide') AS d ON d.id=e.id";

#[test]
fn join_uses_only_the_new_block_and_retries_the_original_receipt() {
    let root = Temp::new();
    let writer = root.open(32);
    dimension(&writer, "dimensions");
    run(&writer, "INSERT INTO dimensions VALUES (1,'A')");
    run(&writer, JOIN);
    run(
        &writer,
        "CREATE MATERIALIZED VIEW copies ENGINE=MergeTree ORDER BY tuple() AS SELECT tag FROM enriched",
    );
    let batch = input();
    let first = writer
        .append_telemetry_batch_with_retry_id(&batch, true, 101)
        .expect("first");
    let pin = writer.open_projection("demo", "enriched").expect("pin");
    assert_eq!(answers(&writer, "copies"), ["A", "A"]);
    run(
        &writer,
        "INSERT INTO dimensions VALUES (1,'B'),(2,'C'),(1,'hide')",
    );
    assert_eq!(answers(&writer, "enriched"), ["A", "A"]);
    assert_eq!(
        writer
            .append_telemetry_batch_with_retry_id(&batch, true, 101)
            .expect("retry"),
        first
    );
    assert_eq!(answers(&writer, "copies"), ["A", "A"]);
    let second = writer
        .append_telemetry_batch_with_retry_id(&batch, true, 102)
        .expect("independent");
    assert_eq!(
        writer
            .append_telemetry_batch_with_retry_id(&batch, true, 102)
            .expect("same"),
        second
    );
    let expected = ["A", "A", "A", "A", "B", "B", "C"];
    for name in ["enriched", "copies"] {
        assert_eq!(answers(&writer, name), expected);
    }
    assert_eq!(
        pin.select_sql("SELECT * FROM enriched LIMIT 10")
            .expect("pinned")
            .rows
            .len(),
        2
    );
    let ViewStatement::Definition(ddl) = run(&writer, "SHOW CREATE VIEW enriched") else {
        panic!("ddl")
    };
    let mirrored = ddl.replacen("VIEW enriched", "VIEW mirror", 1);
    run(&writer, &mirrored);
    let views = writer.materialized_views("demo").expect("views");
    assert_eq!(views[0].next_offsets, [2]);
    assert_eq!(views[1].next_offsets, [6]);
    assert_eq!(views[2].activation_offsets, [6]);
    assert!(matches!(
        views[1].definition.source,
        ViewSource::Tables { .. }
    ));
    assert!(writer.open_projection("other", "copies").is_err());
    drop(pin);
    drop(writer);
    let writer = root.open(32);
    assert_eq!(writer.retry_materialized_views().expect("caught up"), 0);
    assert_eq!(answers(&writer, "copies"), expected);
    assert_eq!(answers(&writer, "mirror").len(), 0);
}

#[test]
fn failed_child_preserves_selected_parent_after_dimension_change_and_wal_loss() {
    for ignore in [false, true] {
        let root = Temp::new();
        let writer = root.open(3);
        for name in ["dimensions", "multipliers"] {
            dimension(&writer, name);
        }
        run(&writer, "INSERT INTO dimensions VALUES (1,'A')");
        run(
            &writer,
            "INSERT INTO multipliers VALUES (1,'first'),(1,'second')",
        );
        run(&writer, JOIN);
        run(
            &writer,
            "CREATE MATERIALIZED VIEW child ENGINE=MergeTree ORDER BY tuple() AS SELECT p.tag AS tag FROM enriched AS p INNER JOIN multipliers AS m ON p.id=m.id",
        );
        run(
            &writer,
            "CREATE MATERIALIZED VIEW sibling ENGINE=MergeTree ORDER BY tuple() AS SELECT tag FROM enriched",
        );
        let retry_id = 71;
        let batch = input();
        let ack = if ignore {
            writer
                .append_telemetry_batch_with_settings(
                    &batch,
                    true,
                    crate::InsertSettings {
                        materialized_views_ignore_errors: true,
                    },
                )
                .expect("ignored but visible")
                .partitions[0]
        } else {
            let error = writer
                .append_telemetry_batch_with_retry_id(&batch, true, retry_id)
                .expect_err("child is over budget");
            let ack = error.committed_source().expect("committed");
            assert_eq!(
                writer
                    .append_telemetry_batch_with_retry_id(&batch, true, retry_id)
                    .expect_err("same failed child")
                    .committed_source(),
                Some(ack)
            );
            ack
        };
        let views = writer.materialized_views("demo").expect("status");
        assert_eq!(views[0].next_offsets, [0]);
        assert!(views[0].last_error.is_some());
        assert_eq!(
            (views[1].next_offsets.as_slice(), views[1].target.rows),
            (&[3][..], 2)
        );
        assert_eq!(
            (views[2].next_offsets.as_slice(), views[2].target.rows),
            (&[1][..], 2)
        );
        run(&writer, "INSERT INTO dimensions VALUES (1,'B'),(2,'C')");
        writer
            .service
            .flush_object_tier()
            .expect("publish source checkpoint");
        assert_eq!(
            writer
                .reclaim_source_packs()
                .expect("normal source reclamation"),
            3
        );
        assert_eq!(
            writer
                .engine
                .watermarks(ack.topic_partition)
                .expect("watermarks")
                .log_start,
            LogicalOffset::new(3)
        );
        drop(writer);
        let writer = root.open(16);
        assert_eq!(answers(&writer, "enriched"), ["A", "A"]);
        assert_eq!(answers(&writer, "child"), ["A", "A", "A", "A"]);
        assert_eq!(answers(&writer, "sibling"), ["A", "A"]);
        if !ignore {
            assert_eq!(
                writer
                    .append_telemetry_batch_with_retry_id(&batch, true, retry_id)
                    .expect("same receipt")
                    .partitions,
                [ack]
            );
        }
        assert_eq!(writer.retry_materialized_views().expect("settled"), 0);
        assert_eq!(answers(&writer, "child"), ["A", "A", "A", "A"]);
    }
}

#[test]
fn chain_rejects_alias_cycles_and_follows_manual_and_backfill_groups() {
    let root = Temp::new();
    let writer = root.open(32);
    for name in ["src", "dst"] {
        dimension(&writer, name);
    }
    run(&writer, "INSERT INTO src VALUES (7,'before')");
    run(
        &writer,
        "CREATE MATERIALIZED VIEW forward TO dst AS SELECT id,label FROM src",
    );
    run(
        &writer,
        "CREATE MATERIALIZED VIEW terminal ENGINE=MergeTree ORDER BY tuple() AS SELECT label AS tag FROM forward",
    );
    let before = writer.projection_object_stats().expect("stats");
    for sql in [
        "CREATE MATERIALIZED VIEW cycle TO src AS SELECT id,label FROM dst",
        "CREATE MATERIALIZED VIEW cycle TO src AS SELECT id,label FROM forward",
        "CREATE MATERIALIZED VIEW looped TO dst AS SELECT id,label FROM dst",
        "CREATE MATERIALIZED VIEW unn ENGINE=MergeTree ORDER BY tuple() AS SELECT id FROM src a JOIN dst b ON a.id=b.id",
        "CREATE MATERIALIZED VIEW wrong ENGINE=MergeTree ORDER BY tuple() AS SELECT a.id FROM src a JOIN dst b ON a.id=b.label",
        "CREATE MATERIALIZED VIEW other ENGINE=MergeTree ORDER BY tuple() AS SELECT a.id FROM src a JOIN dst b ON a.id<a.id",
        "DROP VIEW forward",
        "DETACH TABLE forward",
        "ALTER TABLE src ADD COLUMN unused String",
    ] {
        assert!(
            writer.execute_materialized_view_sql("demo", sql).is_err(),
            "{sql}"
        );
    }
    let after = writer.projection_object_stats().expect("stats");
    assert_eq!(
        (before.put_requests, before.compare_and_swaps),
        (after.put_requests, after.compare_and_swaps)
    );
    run(&writer, "INSERT INTO src VALUES (1,'direct'),(1,'direct')");
    run(&writer, "INSERT INTO dst VALUES (2,'external')");
    run(
        &writer,
        "INSERT INTO logs (timestamp,flags,message) VALUES (2000000000000000000,3,'past')",
    );
    run(
        &writer,
        "INSERT INTO src (id,label) SELECT flags,message FROM logs",
    );
    assert_eq!(
        answers(&writer, "terminal"),
        ["direct", "direct", "external", "past"]
    );
    run(&writer, "DETACH TABLE terminal PERMANENTLY");
    run(&writer, "INSERT INTO dst VALUES (4,'gap')");
    run(&writer, "ATTACH TABLE terminal");
    run(&writer, "INSERT INTO dst VALUES (5,'again')");
    assert_eq!(
        answers(&writer, "terminal"),
        ["again", "direct", "direct", "external", "past"]
    );
}

#[test]
fn joined_derived_inputs_apply_left_defaults_null_keys_and_block_groups() {
    let root = Temp::new();
    let writer = root.open(32);
    for name in ["facts", "pairs"] {
        writer
            .create_projection(
                "demo",
                &ProjectionSchema {
                    name: name.into(),
                    columns: [
                        ("first", true),
                        ("second", false),
                        ("label", false),
                        ("optional", true),
                    ]
                    .map(|(name, nullable)| ProjectionColumn {
                        name: name.into(),
                        kind: T::String,
                        nullable,
                    })
                    .to_vec(),
                },
            )
            .expect("table");
    }
    run(
        &writer,
        "INSERT INTO pairs VALUES ('ab','c','one','value'), ('a','bc','two',NULL), ('a','bc','three','extra'), (NULL,'bc','bad','bad')",
    );
    run(&writer, "INSERT INTO facts VALUES ('a','bc','old',NULL)");
    run(
        &writer,
        "CREATE MATERIALIZED VIEW lefts ENGINE=MergeTree ORDER BY tuple() POPULATE AS SELECT f.label AS fact,d.label AS tag,d.optional AS opt FROM facts f LEFT OUTER JOIN pairs d ON f.first=d.first AND d.second=f.second",
    );
    run(
        &writer,
        "CREATE MATERIALIZED VIEW frequencies ENGINE=SummingMergeTree ORDER BY tag AS SELECT d.label AS tag,count() AS n FROM facts f JOIN pairs d USING (first,second) GROUP BY tag",
    );
    run(
        &writer,
        "INSERT INTO facts VALUES ('ab','c','f1',NULL), ('a','bc','f2',NULL), ('a','bc','f2',NULL), (NULL,'bc','f3',NULL), ('none','none','f4',NULL)",
    );
    assert_eq!(
        answers(&writer, "lefts"),
        [
            "", "", "one", "three", "three", "three", "two", "two", "two"
        ]
    );
    let ViewStatement::Rows(rows) = run(
        &writer,
        "SELECT fact,tag,opt FROM lefts WHERE tag='' ORDER BY fact LIMIT 8",
    ) else {
        panic!("default rows")
    };
    assert_eq!(
        rows.rows,
        ["f3", "f4"].map(|f| vec![V::String(f.into()), V::String(String::new()), V::Null])
    );
    let ViewStatement::Rows(rows) = run(
        &writer,
        "SELECT tag,n FROM frequencies ORDER BY tag LIMIT 8",
    ) else {
        panic!("grouped rows")
    };
    assert_eq!(
        rows.rows,
        [("one", 1), ("three", 2), ("two", 2)]
            .map(|(tag, n)| vec![V::String(tag.into()), V::UInt64(n)])
    );
}

#[test]
fn joined_signal_dimension_and_projected_filter_bind_exact_types() {
    let root = Temp::new();
    let writer = root.open(32);
    dimension(&writer, "arrivals");
    run(
        &writer,
        "INSERT INTO logs (timestamp,flags,message) VALUES (2000000000000000000,1,'one'), (2000000000000000001,1,'dup')",
    );
    run(
        &writer,
        "CREATE MATERIALIZED VIEW found ENGINE=MergeTree ORDER BY tuple() AS SELECT DISTINCT e.message AS tag FROM arrivals AS a JOIN (SELECT flags, message FROM logs WHERE timestamp > 0) AS e ON e.flags=a.id WHERE a.label='find' ORDER BY tag LIMIT 2",
    );
    run(
        &writer,
        "INSERT INTO arrivals VALUES (1,'skip'),(1,'find'),(1,'find')",
    );
    assert_eq!(answers(&writer, "found"), ["dup", "one"]);
    run(
        &writer,
        "INSERT INTO logs (timestamp,flags,message) VALUES (2000000000000000002,1,'added')",
    );
    assert_eq!(answers(&writer, "found"), ["dup", "one"]);
    run(&writer, "INSERT INTO arrivals VALUES (1,'find')");
    assert_eq!(answers(&writer, "found"), ["added", "dup", "dup", "one"]);
}

#[test]
fn joined_chain_stock_control_second_target_failure_keeps_the_parent() {
    for ignore in [false, true] {
        let root = Temp::new();
        let writer = root.open(32);
        for name in ["parent_rows", "guarded"] {
            writer
                .create_projection(
                    "demo",
                    &ProjectionSchema {
                        name: name.into(),
                        columns: vec![ProjectionColumn {
                            name: "message".into(),
                            kind: T::String,
                            nullable: false,
                        }],
                    },
                )
                .expect("destination");
        }
        let guarded = root.0.join("objects").join(
            writer
                .projections()
                .expect("storage")
                .transactions_for_test("demo", "guarded")
                .expect("key"),
        );
        let offline = guarded.with_file_name("offline");
        let mut actual = String::new();
        for sql in include_str!("../../../../tests/data/joins/failure.sql").lines() {
            if sql.starts_with("CREATE TABLE ") {
                continue;
            }
            if sql.starts_with("SELECT message FROM logs") {
                let mut entries = writer.entries("demo").expect("source");
                entries.sort_by(|a, b| a.line.cmp(&b.line));
                for log in entries {
                    actual.push_str(&serde_json::to_string(&[log.line]).expect("log"));
                    actual.push('\n');
                }
                continue;
            }
            if sql.contains("'blocked'") {
                // Only the child's selected root becomes unavailable.
                // Its schema is already bound and the parent stays writable.
                fs::rename(&guarded, &offline).expect("fault");
                let sql = sql.replace(
                    "ignore_errors=0",
                    if ignore {
                        "ignore_errors=1"
                    } else {
                        "ignore_errors=0"
                    },
                );
                let receipt = writer.execute_materialized_view_sql("demo", &sql);
                fs::rename(&offline, &guarded).expect("restore");
                let ack = if ignore {
                    let ViewStatement::Inserted(ack) = receipt.expect("ignored") else {
                        panic!("source ack")
                    };
                    ack.partitions[0]
                } else {
                    receipt
                        .expect_err("strict failure")
                        .committed_source()
                        .expect("ack")
                };
                assert_eq!(ack.first_offset, 1);
                continue;
            }
            if let ViewStatement::Rows(rows) = run(&writer, sql) {
                for row in &rows.rows {
                    let [V::String(message)] = row.as_slice() else {
                        panic!("text")
                    };
                    actual.push_str(&serde_json::to_string(&[message]).expect("message"));
                    actual.push('\n');
                }
            }
        }
        assert_eq!(
            actual,
            include_str!("../../../../tests/data/joins/failure.jsonl")
        );
        let views = writer.materialized_views("demo").expect("status");
        assert_eq!(views[0].next_offsets, [1]);
        assert_eq!(views[1].next_offsets, [2]);
        assert!(views[0].last_error.is_some() && views[1].last_error.is_none());
        assert_eq!(
            writer.retry_materialized_views().expect("one parent group"),
            1
        );
        assert_eq!(writer.retry_materialized_views().expect("settled"), 0);
        assert_eq!(
            writer
                .open_projection("demo", "guarded")
                .expect("recovered")
                .version()
                .rows,
            2
        );
    }
}

#[test]
fn joined_insert_select_and_typed_history_forward_exactly_one_group_each() {
    let root = Temp::new();
    let writer = root.open(32);
    for name in ["facts", "dimensions", "output"] {
        dimension(&writer, name);
    }
    run(&writer, "INSERT INTO facts VALUES (1,'x'),(1,'x'),(2,'y')");
    run(&writer, "INSERT INTO dimensions VALUES (1,'A')");
    let sql = "SELECT f.id AS id,d.label AS label FROM facts f JOIN dimensions d ON f.id=d.id";
    run(
        &writer,
        &format!("CREATE MATERIALIZED VIEW materialized TO output AS {sql}"),
    );
    run(
        &writer,
        "CREATE MATERIALIZED VIEW copies ENGINE=MergeTree ORDER BY tuple() AS SELECT label AS tag FROM output",
    );
    run(&writer, &format!("INSERT INTO output (id,label) {sql}"));
    assert_eq!(answers(&writer, "copies"), ["A", "A"]);
    let definition = writer
        .materialized_views("demo")
        .expect("definition")
        .pop()
        .expect("view")
        .definition;
    let query = crate::ProjectionSelect::from(&definition);
    writer
        .insert_projection_select("demo", "output", &[], query)
        .expect("same typed selection");
    assert_eq!(answers(&writer, "copies"), ["A", "A", "A", "A"]);
    run(
        &writer,
        &format!("ALTER TABLE materialized MODIFY QUERY {sql} WHERE d.label='B'"),
    );
    run(&writer, "INSERT INTO dimensions VALUES (1,'B')");
    run(&writer, "INSERT INTO facts VALUES (1,'new')");
    assert_eq!(answers(&writer, "copies"), ["A", "A", "A", "A", "B"]);
    let views = writer.materialized_views("demo").expect("status");
    assert_eq!(views[0].next_offsets, [3]);
    assert_eq!(views[1].activation_offsets, [1]);
    assert_eq!(views[1].next_offsets, [2]);
}

#[test]
fn joined_aggregating_views_render_and_chain_states_but_reject_non_scalar_keys() {
    let root = Temp::new();
    let writer = root.open(16);
    dimension(&writer, "dimensions");
    run(&writer, "INSERT INTO dimensions VALUES (1,'A')");
    run(
        &writer,
        "CREATE MATERIALIZED VIEW parts ENGINE=AggregatingMergeTree ORDER BY tag AS SELECT d.label AS tag, countState() AS n, minState(l.message) AS lo FROM logs l JOIN dimensions d ON l.flags=d.id GROUP BY tag",
    );
    run(
        &writer,
        "CREATE MATERIALIZED VIEW copies ENGINE=MergeTree ORDER BY tuple() AS SELECT p.tag AS tag, countMerge(p.n) AS count, minMerge(p.lo) AS first FROM parts p GROUP BY tag",
    );
    let ViewStatement::Definition(ddl) = run(&writer, "SHOW CREATE VIEW parts") else {
        panic!("definition")
    };
    assert!(ddl.contains("AggregatingMergeTree") && ddl.contains("minState(l.message)"));
    let invalid = "CREATE MATERIALIZED VIEW invalid_key ENGINE=MergeTree ORDER BY tuple() AS SELECT a.tag AS tag FROM parts a JOIN parts b ON a.n=b.n";
    let error = writer
        .execute_materialized_view_sql("demo", invalid)
        .expect_err("state key");
    assert!(error.to_string().contains("join key"), "{error}");
    assert_eq!(
        writer.materialized_views("demo").expect("unchanged").len(),
        2
    );
    run(
        &writer,
        "INSERT INTO logs (flags,message) VALUES (1,'z'),(1,'a')",
    );
    run(&writer, "INSERT INTO logs (flags,message) VALUES (1,'b')");
    let pin = writer.open_projection("demo", "parts").expect("pin");
    run(&writer, "OPTIMIZE TABLE parts FINAL");
    let partials = pin
        .select_sql("SELECT countMerge(n) AS n FROM parts")
        .expect("old parts");
    assert_eq!(partials.version.rows, 2);
    assert_eq!(partials.rows, [vec![V::UInt64(3)]]);
    drop(pin);
    drop(writer);
    let writer = root.open(16);
    let result = writer
        .query_projection_sql(
            "demo",
            "SELECT tag,count,first FROM copies ORDER BY first LIMIT 10",
        )
        .expect("reopen");
    assert_eq!(
        result.rows,
        [
            vec![V::String("A".into()), V::UInt64(2), V::String("a".into())],
            vec![V::String("A".into()), V::UInt64(1), V::String("b".into())],
        ]
    );
    assert_eq!(writer.retry_materialized_views().expect("caught up"), 0);
}
