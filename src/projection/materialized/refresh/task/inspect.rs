//! The single-owner columns of system.view_refreshes in upstream order.
//! The native scalar surface uses canonical UUID strings and UTC seconds.
//! A detached catalog has no live worker or replica to interrogate.

use super::*;
use read::Cell;

impl Registry {
    pub(in crate::projection) fn refresh_schema() -> ProjectionSchema {
        use ProjectionType::{Float64, String, UInt64};
        let fields = [
            ("database", String, false),
            ("view", String, false),
            ("uuid", String, false),
            ("status", String, false),
            ("last_success_time", UInt64, true),
            ("last_success_duration_ms", UInt64, true),
            ("last_refresh_time", UInt64, true),
            ("last_refresh_replica", String, false),
            ("next_refresh_time", UInt64, true),
            ("exception", String, false),
            ("retry", UInt64, false),
            ("progress", Float64, true),
            ("read_rows", UInt64, true),
            ("read_bytes", UInt64, true),
            ("total_rows", UInt64, true),
            ("written_rows", UInt64, true),
            ("written_bytes", UInt64, true),
        ];
        ProjectionSchema {
            name: "system.view_refreshes".into(),
            columns: fields
                .into_iter()
                .map(|(name, kind, nullable)| ProjectionColumn {
                    name: name.into(),
                    kind,
                    nullable,
                })
                .collect(),
        }
    }

    pub(in crate::projection) fn visit_refreshes(
        &self,
        tenant: &str,
        detached: bool,
        mut offer: impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
    ) -> Result<ProjectionVersion, LokiApiError> {
        let catalog = self.read()?;
        let mut rows = 0;
        let mut done = false;
        for view in &catalog.views {
            if view.definition.tenant != tenant {
                continue;
            }
            let Some(task) = &view.task else { continue };
            if !done {
                let id = &view.definition.id;
                // A definition ID is a checked 64-character hexadecimal hash.
                let uuid = format!(
                    "{}-{}-{}-{}-{}",
                    &id[..8],
                    &id[8..12],
                    &id[12..16],
                    &id[16..20],
                    &id[20..32]
                );
                let state = task.state.lock().map_err(poisoned)?;
                let outcome = &state.outcome;
                let local = !detached && (state.running.is_some() || state.attempts != 0);
                let status = if detached || state.closed.is_some() {
                    "Disabled"
                } else if state.running.is_some() {
                    "Running"
                } else if state.disabled {
                    "Disabled"
                } else if state.requested {
                    "Scheduling"
                } else if state.waiting {
                    "WaitingForDependencies"
                } else {
                    "Scheduled"
                };
                let optional = |n: Option<u64>| n.map_or(Cell::Null, Cell::UInt64);
                let counter = |n| optional(local.then_some(n));
                let last = state.running.map(|ms| ms / 1000).or(state.last_attempt);
                let read_rows = task.read_rows.load(Ordering::Relaxed);
                let progress = state.total_rows.map_or(Cell::Null, |total| {
                    Cell::Float64(read_rows as f64 / total.max(1) as f64)
                });
                done = offer(
                    rows,
                    &[
                        Cell::String(tenant),
                        Cell::String(&view.definition.view.name),
                        Cell::String(&uuid),
                        Cell::String(status),
                        optional(state.success.map(|(at, _)| at)),
                        optional(state.success.and_then(|(_, duration)| duration)),
                        optional(last),
                        Cell::String(""),
                        optional((status == "Scheduled").then_some(state.upcoming.due / 1000)),
                        Cell::String(
                            state
                                .closed
                                .or(outcome.error.as_deref())
                                .unwrap_or_default(),
                        ),
                        Cell::UInt64(outcome.failures),
                        progress,
                        counter(read_rows),
                        counter(task.read_bytes.load(Ordering::Relaxed)),
                        optional(state.total_rows),
                        counter(state.written_rows),
                        counter(state.written_bytes),
                    ],
                )
                .map_err(api_error)?;
            }
            rows += 1;
        }
        Ok(ProjectionVersion {
            generation: catalog.revision,
            rows,
        })
    }
}
