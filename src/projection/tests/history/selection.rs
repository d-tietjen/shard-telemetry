//! Expiring a transaction cannot recall an already dispatched CURRENT write.

use super::*;
use crate::projection::tests::materialized::{incremental, publish};
use crate::{TelemetryObjectStore, ViewTarget};
use serde_json::Value;

struct Delayed {
    current: String,
    expected: Option<String>,
    candidate: Vec<u8>,
    pending: String,
    owned: Vec<String>,
}

impl Delayed {
    fn capture(f: &Fixture, submit: impl FnOnce()) -> Self {
        let backend = &f.backend;
        let (send, receive) = channel();
        *backend.defer_selection.lock().expect("arm") = Some(send);
        submit();
        let (current, expected, candidate) = receive.try_recv().expect("dispatched");
        let namespace = current.strip_suffix("/CURRENT").expect("namespace");
        let pending = format!("{namespace}/PENDING");
        let marker = backend.head(&pending).expect("probe").expect("PENDING");
        let mut staged: Value =
            serde_json::from_slice(&backend.get(&pending, marker.bytes).expect("ownership"))
                .expect("transaction");
        let pointer: Value = serde_json::from_slice(&candidate).expect("candidate");
        assert_eq!(staged["target_root_key"], pointer["root_key"]);
        staged["reclaim_after_unix_millis"] = 1.into();
        backend
            .compare_and_swap(
                &pending,
                Some(&marker.version_token),
                &serde_json::to_vec(&staged).expect("expire"),
            )
            .expect("expire after dispatch");
        let owned: Vec<String> =
            serde_json::from_value(staged["owned_objects"].take()).expect("exact keys");
        assert!(!owned.is_empty());
        let request = Self {
            current,
            expected,
            candidate,
            pending,
            owned,
        };
        request.assert_staged(f, true);
        request
    }

    fn assert_staged(&self, f: &Fixture, present: bool) {
        for key in self.owned.iter().chain([&self.pending]) {
            assert_eq!(
                f.backend.head(key).expect("probe").is_some(),
                present,
                "{key}"
            );
        }
    }

    fn reject_after_cleanup(&self, f: &Fixture) {
        self.assert_staged(f, false);
        // No successful successor write may mask a missing recovery fence.
        assert!(
            matches!(
                f.backend.compare_and_swap(
                    &self.current,
                    self.expected.as_deref(),
                    &self.candidate
                ),
                Err(TelemetryError::StaleCatalog { .. })
            ),
            "a late selection could publish reclaimed objects"
        );
    }
}

#[test]
fn expired_alter_cannot_select_reclaimed_objects_without_a_view_cursor() {
    for populated in [false, true] {
        let f = Fixture::new();
        let writer = f.open("writer");
        writer.create("demo", &schema()).expect("create");
        if populated {
            writer
                .append("demo", "Events", 0, &rows(&[1]))
                .expect("seed");
        }
        let pin = writer.open("demo", "Events").expect("pin");
        let before = pin.select_sql(ALL).expect("old");
        let delayed = Delayed::capture(&f, || {
            writer
                .add_column("demo", "Events", added(), None)
                .expect_err("timeout");
        });
        assert_eq!(delayed.expected.is_some(), populated);
        let recovery = f.open("retry");
        assert_eq!(recovery.sql("demo", ALL).expect("read only"), before);
        delayed.assert_staged(&f, true);
        f.backend.fail_page.store(true, Ordering::Relaxed);
        recovery
            .append("demo", "Events", before.version.generation, &rows(&[2]))
            .expect_err("stop after recovery");
        assert!(!f.backend.fail_page.load(Ordering::Relaxed));
        delayed.reject_after_cleanup(&f);

        let cold = f.open("reopen");
        assert_eq!(cold.sql("demo", ALL).expect("unchanged"), before);
        let after = cold
            .add_column("demo", "Events", added(), None)
            .expect("retry");
        assert_eq!(after.generation, before.version.generation + 1);
        assert_eq!(after.rows, before.version.rows);
        assert_eq!(pin.select_sql(ALL).expect("pin retained"), before);
    }
}

fn external_view(writer: &Storage) {
    let schema = ProjectionSchema {
        name: "Events".into(),
        columns: vec![ProjectionColumn {
            name: "value".into(),
            ..added()
        }],
    };
    writer.create("demo", &schema).expect("create");
    let mut view = incremental("copy");
    view.target = ViewTarget::To(schema.name);
    writer
        .create_view("demo", &view, false, || Ok(vec![0]))
        .expect("trigger");
}

#[test]
fn lost_first_view_fence_reply_never_selects_unconfirmed_positions() {
    let f = Fixture::new();
    let writer = f.open("writer");
    external_view(&writer);
    let append = |s: &Storage| publish(s, 0, &["a"], 3);
    let delayed = Delayed::capture(&f, || {
        append(&writer).expect_err("timeout");
    });
    assert!(delayed.expected.is_none());
    f.backend.lose_ack.store(true, Ordering::Relaxed);
    append(&writer).expect_err("uncertain fence");
    delayed.assert_staged(&f, true);
    let recovery = f.open("restart");
    recovery.load_views(1).expect("views");
    let status = recovery.views.list("demo").expect("status").remove(0);
    assert_eq!(status.target, ProjectionVersion::default());
    assert_eq!(status.next_offsets, [0]);
    f.backend.fail_page.store(true, Ordering::Relaxed);
    append(&recovery).expect_err("stop after recovery");
    assert!(!f.backend.fail_page.load(Ordering::Relaxed));
    delayed.reject_after_cleanup(&f);
    append(&recovery).expect("retry");
    append(&recovery).expect("replay");
    assert_eq!(
        recovery.sql("demo", ALL).expect("rows").rows,
        [vec![V::String("a".into())]]
    );
}

#[test]
fn first_filtered_view_block_can_replace_an_empty_fence_before_alter() {
    let f = Fixture::new();
    let writer = f.open("writer");
    external_view(&writer);
    let batch = ProjectionBatch {
        columns: vec!["value".into()],
        rows: vec![vec![V::String("manual".into())]],
    };
    let delayed = Delayed::capture(&f, || {
        writer
            .append("demo", "Events", 0, &batch)
            .expect_err("timeout");
    });
    let mut empty = writer.open("demo", "Events").expect("empty");
    empty.tier.confirm_empty_view().expect("recover");
    delayed.reject_after_cleanup(&f);
    publish(&writer, 0, &["skip"], 0).expect("select position only");
    let pin = writer.open("demo", "Events").expect("position");
    assert_eq!(pin.version(), ProjectionVersion::default());
    let positions = pin.tier.view_positions.as_ref().expect("one cursor");
    assert_eq!(positions.len(), 1);
    assert_eq!(positions.values().next().expect("offset"), &[1]);
    writer
        .detach_view("demo", "copy", true, false, |_| Ok(vec![1]))
        .expect("detach");
    let next = writer
        .add_column("demo", "Events", added(), Some(V::String("local".into())))
        .expect("empty alter");
    assert_eq!(
        next,
        ProjectionVersion {
            generation: 1,
            rows: 0
        }
    );
    let cold = f.open("reopen");
    cold.load_views(1).expect("directory");
    let revised = cold.open("demo", "Events").expect("new layout");
    assert_eq!(revised.tier.view_positions, pin.tier.view_positions);
    assert!(revised.tier.projection_schema_revision.is_some());
    cold.attach_view("demo", "copy", false, |_| Ok(vec![1]))
        .expect("attach");
    publish(&cold, 1, &["a"], 3).expect("next block");
    assert_eq!(
        cold.sql("demo", ALL).expect("rows").rows,
        [vec![V::String("a".into()), V::String("local".into())]]
    );
    assert!(
        pin.select_sql(ALL)
            .expect("original layout")
            .rows
            .is_empty()
    );
}

#[test]
fn shared_target_rejects_a_rewind_after_another_view_attaches_or_appends() {
    for later in [false, true] {
        let f = Fixture::new();
        let writer = f.open("writer");
        external_view(&writer);
        let mut peer = incremental("peer");
        peer.target = ViewTarget::To("Events".into());
        writer
            .create_view("demo", &peer, false, || Ok(vec![0]))
            .expect("peer");
        publish(&writer, 0, &["first"; 8], 3).expect("both at eight");
        writer
            .detach_view("demo", "copy", true, false, |_| Ok(vec![8]))
            .expect("detach");
        if later {
            publish(&writer, 8, &["peer only"], 3).expect("advance peer");
        } else {
            writer
                .detach_view("demo", "peer", true, false, |_| Ok(vec![8]))
                .expect("detach peer");
            writer
                .attach_view("demo", "peer", false, |_| Ok(vec![8]))
                .expect("reattach peer");
        }

        let owner = f.open("restart");
        owner.load_views(1).expect("reopen");
        let before = owner.sql("demo", ALL).expect("target");
        assert_eq!(before.rows.len(), 16 + usize::from(later));
        let stats = owner.stats();
        owner
            .attach_view("demo", "copy", false, |_| Ok(vec![6]))
            .expect_err("would rewind");
        let refused = owner.stats();
        assert_eq!(refused.put_requests, stats.put_requests);
        assert_eq!(refused.compare_and_swaps, stats.compare_and_swaps);
        assert_eq!(refused.delete_requests, stats.delete_requests);
        assert_eq!(owner.sql("demo", ALL).expect("unchanged"), before);
        assert_eq!(owner.views.list("demo").expect("still detached").len(), 1);

        let next = if later { 9 } else { 8 };
        owner
            .attach_view("demo", "copy", false, |_| Ok(vec![next]))
            .expect("new interval");
        assert_eq!(owner.sql("demo", ALL).expect("no backfill"), before);
        owner.drop_view("demo", "peer", false).expect("drop peer");
        publish(&owner, next, &["next"], 3).expect("advance only copy");
        publish(&owner, next, &["next"], 3).expect("replay");
        let cold = f.open("cold");
        cold.load_views(1).expect("restore");
        let status = cold.views.list("demo").expect("copy").remove(0);
        assert_eq!(status.activation_offsets, [next]);
        assert_eq!(status.next_offsets, [next + 1]);
        let selected = cold.open("demo", "Events").expect("target");
        assert_eq!(
            selected
                .tier
                .view_positions
                .as_ref()
                .expect("positions")
                .len(),
            1
        );
        let mut expected = before.rows;
        expected.push(vec![V::String("next".into())]);
        assert_eq!(
            selected.select_sql(ALL).expect("one new row").rows,
            expected
        );
    }
}
