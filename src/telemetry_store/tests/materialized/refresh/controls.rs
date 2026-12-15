//! Run public controls with the real worker, including a blocked first
//! selection, same-named views in separate tenants and a rejected SELECT.

use super::*;

const PARENT: &str = "CREATE MATERIALIZED VIEW upstream REFRESH EVERY 5 YEAR ENGINE = MergeTree ORDER BY tuple() EMPTY AS SELECT message FROM logs";
const CHILD: &str = "CREATE MATERIALIZED VIEW snapshot REFRESH EVERY 5 YEAR DEPENDS ON upstream ENGINE = MergeTree ORDER BY tuple() AS SELECT message FROM upstream";

#[test]
fn refresh_control_wait_for_idle_dependencies_tenant_isolation_and_queued_manual_work() {
    let dir = Temp::new();
    let store = dir.open(32);
    for (tenant, message) in [("demo", "here"), ("other", "there")] {
        let execute = |sql: &str| {
            store
                .execute_materialized_view_sql(tenant, sql)
                .expect("SQL")
        };
        execute(&format!(
            "INSERT INTO logs (timestamp,message) VALUES (2000000000000000000,'{message}')"
        ));
        execute(PARENT);
        execute(CHILD);
        // WAIT returns when no attempt can start. It must not wait five years.
        assert_eq!(
            execute("SYSTEM WAIT VIEW snapshot"),
            ViewStatement::Waited(ProjectionVersion::default())
        );
        let ViewStatement::Rows(result) =
            execute("SELECT status FROM system.view_refreshes WHERE view='snapshot' LIMIT 1")
        else {
            panic!("expected status")
        };
        assert_eq!(result.rows, results(&["WaitingForDependencies"]));
    }
    assert_eq!(
        run(&store, "SYSTEM STOP VIEW snapshot"),
        ViewStatement::Stopped(true)
    );
    store
        .refresh_materialized_view("demo", "upstream")
        .expect("manual");
    assert_eq!(
        store
            .wait_materialized_view("demo", "upstream")
            .expect("parent")
            .rows,
        1
    );
    assert_eq!(wait(&store).rows, 0);
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(wait(&store).rows, 0);
    assert_eq!(
        run(&store, "SYSTEM START VIEW snapshot"),
        ViewStatement::Started(true)
    );
    assert_eq!(wait(&store).rows, 1);
    assert_eq!(read(&store), results(&["here"]));
    assert_eq!(
        store
            .wait_materialized_view("other", "snapshot")
            .expect("still blocked")
            .rows,
        0
    );
    let read_other = || {
        store
            .query_projection_sql("other", READ)
            .expect("other")
            .rows
    };
    assert!(read_other().is_empty());
    store
        .refresh_materialized_view("other", "upstream")
        .expect("other parent");
    store
        .wait_materialized_view("other", "upstream")
        .expect("ready");
    // Queue an explicit run to eliminate any dependence on poll order.
    store
        .refresh_materialized_view("other", "snapshot")
        .expect("other child");
    store
        .wait_materialized_view("other", "snapshot")
        .expect("selected");
    assert_eq!(read_other(), results(&["there"]));
    assert_eq!(read(&store), results(&["here"]));
    let mut policy = RefreshSchedule::new(RefreshEvery::Months(60));
    policy.depends_on.push("upstream".into());
    store
        .modify_materialized_view_refresh("demo", "snapshot", &policy)
        .expect("typed ALTER");
    let ViewStatement::Definition(ddl) = run(&store, "SHOW CREATE TABLE snapshot") else {
        panic!("definition")
    };
    assert!(ddl.contains("REFRESH EVERY 60 MONTH DEPENDS ON upstream"));
    for sql in [
        "ALTER TABLE snapshot MODIFY REFRESH EVERY 5 YEAR DEPENDS ON upstream, upstream",
        "ALTER TABLE snapshot MODIFY REFRESH EVERY 5 YEAR DEPENDS ON other.upstream",
        "ALTER TABLE upstream MODIFY REFRESH EVERY 5 YEAR DEPENDS ON snapshot",
        "ALTER TABLE snapshot MODIFY REFRESH EVERY 5 YEAR (message String)",
        "SYSTEM START VIEW snapshot; DROP VIEW snapshot",
        "SYSTEM STOP REPLICATED VIEW snapshot",
        "SYSTEM STOP VIEWS",
        "SYSTEM PAUSE VIEW snapshot",
        "SELECT last_refresh_result FROM system.view_refreshes LIMIT 1",
    ] {
        assert!(
            store.execute_materialized_view_sql("demo", sql).is_err(),
            "{sql}"
        );
    }
    assert_eq!(read(&store), results(&["here"]));
}

#[test]
fn refresh_failed_parent_wait_and_status_survive_backoff_without_blocking_other_work() {
    let dir = Temp::new();
    let store = dir.open(2);
    store
        .append_telemetry_batch(&insert(), true)
        .expect("source committed");
    run(&store, &PARENT.replace(" ENGINE", " SETTINGS refresh_retries = -1, refresh_retry_initial_backoff_ms = 3600000, refresh_retry_max_backoff_ms = 3600000 ENGINE").replace(" EMPTY",""));
    for _ in 0..2 {
        let error = store
            .wait_materialized_view("demo", "upstream")
            .expect_err("admission refused");
        assert!(error.to_string().contains("capacity"), "{error}");
    }
    run(&store, CHILD);
    assert_eq!(wait(&store), ProjectionVersion::default());
    let inspect =
        "SELECT view, status, retry, exception FROM system.view_refreshes ORDER BY view LIMIT 2";
    let check = |runtime: &DurableTelemetryStore| {
        let observed = runtime
            .query_projection_sql("demo", inspect)
            .expect("status");
        let [child, parent] = observed.rows.as_slice() else {
            panic!("two views")
        };
        assert_eq!(child[1], V::String("WaitingForDependencies".into()));
        assert_eq!(parent[1], V::String("Scheduled".into()));
        assert_eq!(parent[2], V::UInt64(1));
        assert!(matches!(&parent[3],V::String(s) if s.contains("capacity")));
    };
    check(&store);
    drop(store);
    let store = dir.open(16);
    assert_eq!(wait(&store), ProjectionVersion::default());
    check(&store);
    assert!(store.wait_materialized_view("demo", "upstream").is_err());
    run(&store, "SYSTEM REFRESH VIEW upstream");
    assert_eq!(
        store
            .wait_materialized_view("demo", "upstream")
            .expect("recovered")
            .rows,
        3
    );
    run(&store, "SYSTEM REFRESH VIEW snapshot");
    assert_eq!(wait(&store).rows, 3);
    assert_eq!(read(&store), results(&["a", "b", "c"]));
}
