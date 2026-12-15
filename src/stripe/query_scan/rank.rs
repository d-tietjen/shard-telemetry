//! Score one decoder window while its messages and positions are borrowed.
//! Keep positions in source order for the column decoder. Nothing here
//! outlives the frame or requires another object read.

use super::*;

pub(crate) struct RankedCandidates<'a> {
    /// Set to usize::MAX when a delete or residual filter can reject a row
    /// after message matching. A verified global cutoff is still safe.
    pub window_limit: usize,
    pub score: &'a mut dyn FnMut(&str, u64, u64) -> Option<f64>,
}

pub(super) struct Positions<'a> {
    pub query: &'a LogQuery,
    pub base: u64,
    pub offsets: &'a [LogicalOffset],
    pub timestamps: &'a [u64],
}

impl Positions<'_> {
    /// A window's K best exact hits are sufficient for the global top K.
    /// Unknown predicates must retain every contender until fields are read.
    pub(super) fn select(
        &self,
        rank: &mut RankedCandidates<'_>,
        selected: &mut Vec<u32>,
        messages: &mut Vec<Arc<str>>,
        scores: &mut [f64; WINDOW],
    ) -> TelemetryResult<bool> {
        const { assert!(WINDOW <= u128::BITS as usize) };
        debug_assert_eq!(selected.len(), messages.len());
        debug_assert!(selected.len() <= WINDOW);
        let mut verified = true;
        let mut indices = [0_u8; WINDOW];
        let mut count = 0;
        for (i, message) in messages.iter().enumerate() {
            let ordinal = selected[i] as usize;
            let timestamp = self.timestamps[ordinal];
            let offset = self
                .base
                .checked_add(self.offsets[ordinal].get())
                .ok_or(TelemetryError::OffsetExhausted(self.query.topic_partition))?;
            if !self
                .query
                .matches_position(LogicalOffset::new(offset), timestamp)
            {
                continue;
            }
            match self.query.message_candidate_matches(message) {
                Some(false) => continue,
                None => verified = false,
                Some(true) => {}
            }
            // Keep invalid timestamps on the ordinary projection error path.
            if timestamp > i64::MAX as u64 {
                verified = false;
            }
            if let Some(score) = (rank.score)(message, timestamp, offset) {
                scores[i] = score;
                indices[count] = i as u8;
                count += 1;
            }
        }
        if verified && count > rank.window_limit {
            let compare = |&a: &u8, &b: &u8| {
                let (a, b) = (a as usize, b as usize);
                let (left, right) = (selected[a] as usize, selected[b] as usize);
                scores[b]
                    .total_cmp(&scores[a])
                    .then_with(|| self.timestamps[right].cmp(&self.timestamps[left]))
                    // All positions in the window use the same base.
                    .then_with(|| self.offsets[right].cmp(&self.offsets[left]))
            };
            indices[..count].select_nth_unstable_by(rank.window_limit, compare);
            count = rank.window_limit;
        }
        if count < messages.len() {
            let mut keep = 0_u128;
            for &i in &indices[..count] {
                keep |= 1_u128 << i;
            }
            // Compact the three parallel vectors together without allocating
            // or cloning a message. All record decoders require sorted ordinals.
            let mut i = 0;
            let mut out = 0;
            messages.retain(|_| {
                let retain = (keep >> i) & 1 != 0;
                if retain {
                    selected[out] = selected[i];
                    scores[out] = scores[i];
                    out += 1;
                }
                i += 1;
                retain
            });
            selected.truncate(out);
        }
        Ok(verified)
    }
}
