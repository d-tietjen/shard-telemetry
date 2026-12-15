//! Limited scans consume each snapshot once. Neither a time heap nor an
//! unspecified row order requires reordering interleaved compression cohorts.

use super::*;

impl LogScan {
    /// Resident tails and direct records have no catalog proof. Give them
    /// priority and always inspect them, even after a page fills.
    pub(crate) fn newest_bound(&self) -> (u64, u64) {
        if self.pull_owner().is_some() {
            return (u64::MAX, u64::MAX);
        }
        self.window
            .published
            .iter()
            .flat_map(|snapshot| &snapshot.tier.root().pages)
            .map(|page| (page.max_timestamp_unix_nanos, page.last_offset))
            .max()
            .unwrap_or_default()
    }

    pub(crate) fn visit_page(
        self,
        query: &LogQuery,
        typed: bool,
        fields: bool,
        newest: Option<&dyn Fn(u64, u64) -> bool>,
        emit: &mut dyn FnMut(LogMatch) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        debug_assert!(query.limit.is_some());
        self.visit_inner(
            query,
            typed,
            fields,
            None,
            ProjectedRead::Page(newest),
            &mut |matched, _| emit(matched),
        )
    }
}
