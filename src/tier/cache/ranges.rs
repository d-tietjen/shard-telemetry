//! Forward-only scatter reads. Each cursor owns at most one fetch at a time.
//! Never keep a sub-slice of a joined response in the long-lived cache.

use super::*;
use crate::production::ReadAdmission;
use bytes::{Bytes, BytesMut};
use std::time::Instant;

const JOIN_BYTES: u64 = 8 * 1024 * 1024;
const MAX_GAP_BYTES: u64 = 64 * 1024;

struct Extent {
    chunk: Range<u64>,
    wanted: Range<u64>,
    waste: u64,
}

enum Access {
    Independent,
    Batch,
    Scan,
}

struct Plan<'a> {
    ranges: &'a [Range<u64>],
    #[cfg(feature = "s3-client-observations")]
    selected: Option<&'a [Range<u64>]>,
    size: u64,
    chunk: u64,
    transfer: u64,
    access: Access,
    deadline: Option<Instant>,
}

impl<'a> Plan<'a> {
    fn new(
        config: SsdCacheConfig,
        size: u64,
        ranges: &'a [Range<u64>],
        access: Access,
    ) -> TelemetryResult<Self> {
        let admission = ReadAdmission::current();
        let mut remaining = admission.as_ref().map_or(config.max_read_bytes, |read| {
            config.max_read_bytes.min(read.reserved_bytes() as u64)
        });
        let transfer = remaining
            .min(JOIN_BYTES.max(config.chunk_bytes))
            .min(config.chunk_bytes.saturating_mul(64));
        // Empty and overlapping ranges still cost result descriptors.
        let max_results = descriptor_limit(remaining);
        if ranges.len() > max_results {
            return Err(TelemetryError::ObjectStore(
                "too many SSD cache ranges".into(),
            ));
        }
        let mut previous = 0;
        for range in ranges {
            if range.start < previous
                || range.end < range.start
                || range.end > size
                || range.end - range.start > remaining
                || isize::try_from(range.end - range.start).is_err()
            {
                return Err(TelemetryError::ObjectStore(
                    "invalid, unsorted or over-budget SSD cache range batch".into(),
                ));
            }
            remaining -= range.end - range.start;
            previous = range.start;
        }
        let plan = Self {
            ranges,
            #[cfg(feature = "s3-client-observations")]
            selected: None,
            size,
            chunk: config.chunk_bytes.min(transfer),
            transfer,
            access,
            deadline: admission.as_deref().map(ReadAdmission::deadline),
        };
        check_deadline(plan.deadline)?;
        Ok(plan)
    }

    // Coalesce the union, never counting overlapping bytes twice toward
    // the gap allowance. One eighth of useful bytes, at most 64 KiB.
    fn extent(&self, index: usize, offset: u64) -> Extent {
        self.extent_before(index, offset, self.size)
    }

    fn extent_before(&self, index: usize, offset: u64, stop: u64) -> Extent {
        let first = &self.ranges[index];
        let start = first.start.max(offset);
        let base = start - start % self.chunk;
        let chunk = base..base.saturating_add(self.chunk).min(stop);
        let mut wanted = start..first.end.min(chunk.end);
        let mut waste = 0;
        if matches!(self.access, Access::Scan) {
            // A block visitor may start in an already cached sparse extent.
            // Never demand a prefix that precedes the requested block.
            wanted.end = chunk.end;
        } else {
            for next in &self.ranges[index + 1..] {
                if wanted.end == chunk.end || next.start >= chunk.end {
                    break;
                }
                if next.is_empty() || next.end <= wanted.end {
                    continue;
                }
                let end = next.end.min(chunk.end);
                let gap = next.start.saturating_sub(wanted.end);
                let holes = waste + gap;
                if holes > MAX_GAP_BYTES || holes > (end - start - holes) / 8 {
                    break;
                }
                waste = holes;
                wanted.end = end;
            }
        }
        Extent {
            chunk,
            wanted,
            waste,
        }
    }

    // Even a batch must not pin an oversized cache hit for a few small
    // slices. Count only unique, fully contained ranges that can share it.
    fn share_response(&self, index: usize, offset: u64, fetched: &Range<u64>) -> bool {
        if !matches!(self.access, Access::Batch) {
            return false;
        }
        let start = offset.max(fetched.start);
        let mut covered_until = start;
        let mut needed = (fetched.end - fetched.start).div_ceil(2);
        for range in &self.ranges[index..] {
            if range.start >= fetched.end {
                break;
            }
            if range.start < start || range.end > fetched.end || range.end <= covered_until {
                continue;
            }
            let useful = range.end - covered_until.max(range.start);
            if useful >= needed {
                return true;
            }
            needed -= useful;
            covered_until = range.end;
        }
        false
    }

    fn advance(&self, mut index: usize, offset: u64) -> usize {
        while self
            .ranges
            .get(index)
            .is_some_and(|r| r.is_empty() || r.end <= offset)
        {
            index += 1;
        }
        index
    }
}

fn descriptor_limit(limit: u64) -> usize {
    (limit / 64).clamp(16, 65_536) as usize
}

fn outputs<T: Default>(len: usize) -> TelemetryResult<Vec<T>> {
    let mut result = Vec::new();
    result
        .try_reserve_exact(len)
        .map_err(|_| TelemetryError::RecordTooLarge)?;
    result.resize_with(len, T::default);
    Ok(result)
}

fn check_deadline(deadline: Option<Instant>) -> TelemetryResult<()> {
    if ReadAdmission::scan_stopped() {
        return Err(TelemetryError::QueryWorkerUnavailable(
            "scan consumer stopped".into(),
        ));
    }
    if deadline.is_some_and(|end| Instant::now() >= end) {
        return Err(TelemetryError::QueryWorkerUnavailable(
            "object cache read deadline exceeded".into(),
        ));
    }
    Ok(())
}

trait Output {
    fn append(&mut self, len: usize, bytes: &Bytes, slice: Range<usize>, share: bool);
}

impl Output for Vec<u8> {
    fn append(&mut self, len: usize, bytes: &Bytes, slice: Range<usize>, _share: bool) {
        if self.is_empty() {
            self.reserve_exact(len);
        }
        self.extend_from_slice(&bytes[slice]);
    }
}

impl Output for CachedObjectRange {
    fn append(&mut self, len: usize, bytes: &Bytes, slice: Range<usize>, share: bool) {
        // A short result must not pin a large provider response after eviction.
        if slice.len() == len && (share || bytes.len() <= len.saturating_mul(2)) {
            self.bytes = bytes.slice(slice);
            return;
        }
        let mut joined = if self.bytes.is_empty() {
            BytesMut::with_capacity(len)
        } else {
            // Partial output has exactly one owner until the read completes.
            std::mem::take(&mut self.bytes)
                .try_into_mut()
                .expect("unique partial range")
        };
        joined.extend_from_slice(&bytes[slice]);
        self.bytes = joined.freeze();
    }
}

enum Order {
    Forward,
    Reverse,
    Scattered,
}

/// Read large historical packs in bounded windows. Results can be consumed in
/// timestamp order, which need not match the ascending on-disk positions.
pub(crate) struct Payloads<'a, S> {
    cache: &'a SsdObjectCache,
    store: &'a S,
    key: &'a str,
    metadata: &'a ObjectMetadata,
    first: usize,
    loaded: Vec<CachedObjectRange>,
    order: Order,
}

/// Identifies the immutable extent using the version bound at dispatch. Only
/// the synchronous owner installs it, in order, after the GET has settled.
pub(crate) struct Prefetched {
    pending: crate::tier::object_store::PendingRange,
    object: [u8; 32],
    range: Range<u64>,
    chunk: u64,
    deadline: Option<Instant>,
}

impl Prefetched {
    pub(crate) fn finish(
        self,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<(Bytes, crate::s3_object_store::SpanTiming)> {
        let response = self.pending.finish()?;
        let bytes = Bytes::from(response.bytes);
        cache.install_run(
            self.object,
            &self.range,
            self.chunk,
            self.deadline,
            &bytes,
            true,
        )?;
        Ok((bytes, response.timing))
    }
}

impl Payloads<'_, SharedTelemetryObjectStore> {
    fn cold_span(&self, plan: &Plan<'_>, range: &Range<u64>) -> TelemetryResult<Option<[u8; 32]>> {
        if range.is_empty() {
            return Ok(None);
        }
        let object = object_id(self.key, &self.metadata.version_token);
        let first = plan.extent(0, range.start);
        if self.cache.nearby(object, &first)?.is_none()
            && self.cache.join_misses(object, plan, 0, first)? == *range
        {
            return Ok(Some(object));
        }
        Ok(None)
    }

    /// Queue a single complete miss. Mixed hits retain the ordinary cache
    /// cursor, including its bounds on scatter reads and corrupt-entry retries.
    pub(crate) fn prefetch(
        &self,
        range: Range<u64>,
        buffer: &mut Vec<u8>,
        #[cfg(feature = "s3-client-observations")] selected: &[Range<u64>],
    ) -> TelemetryResult<Option<Prefetched>> {
        let plan = Plan::new(
            self.cache.config,
            self.metadata.bytes,
            std::slice::from_ref(&range),
            Access::Independent,
        )?;
        let Some(object) = self.cold_span(&plan, &range)? else {
            return Ok(None);
        };
        let mut start = || self.store.prefetch_range(self.key, range.clone(), buffer);
        #[cfg(feature = "s3-client-observations")]
        let mut start = || crate::s3_object_store::with_selection(&range, selected, &mut start);
        let pending = start()?;
        Ok(pending.map(|pending| Prefetched {
            pending,
            object,
            chunk: plan.chunk,
            deadline: plan.deadline,
            range,
        }))
    }

    /// A contiguous cold miss can use the caller's allocation from the
    /// previous window. Keep ordinary scatter semantics around cache hits.
    pub(crate) fn span(
        &self,
        range: Range<u64>,
        buffer: Option<Vec<u8>>,
        #[cfg(feature = "s3-client-observations")] selected: &[Range<u64>],
    ) -> TelemetryResult<Bytes> {
        let plan = Plan::new(
            self.cache.config,
            self.metadata.bytes,
            std::slice::from_ref(&range),
            Access::Independent,
        )?;
        if let Some(buffer) = buffer
            && let Some(object) = self.cold_span(&plan, &range)?
        {
            let read = || self.store.read_span(self.key, range.clone(), buffer);
            #[cfg(feature = "s3-client-observations")]
            let read = || crate::s3_object_store::with_selection(&range, selected, read);
            let received = read()?;
            let bytes = Bytes::from(received);
            self.cache
                .install_run(object, &range, plan.chunk, plan.deadline, &bytes, true)?;
            return Ok(bytes);
        }
        // Even a split fetch must retain the original frame boundaries.
        #[cfg(feature = "s3-client-observations")]
        let plan = Plan {
            selected: Some(selected),
            ..plan
        };
        self.cache
            .read_one(self.store, self.key, self.metadata, plan)
    }
}

impl<S: TelemetryObjectStore> Payloads<'_, S> {
    pub(crate) fn set_order(&mut self, order: impl DoubleEndedIterator<Item = usize> + Clone) {
        self.order = if order.clone().is_sorted() {
            Order::Forward
        } else if order.rev().is_sorted() {
            Order::Reverse
        } else {
            Order::Scattered
        };
    }

    pub(crate) fn single(&self, range: Range<u64>) -> TelemetryResult<Bytes> {
        self.cache
            .read_block(self.store, self.key, self.metadata, range, false)
    }

    pub(crate) fn take(&mut self, ranges: &[Range<u64>], index: usize) -> TelemetryResult<Bytes> {
        if let Some(slot) = index
            .checked_sub(self.first)
            .and_then(|i| self.loaded.get_mut(i))
            && !slot.bytes.is_empty()
        {
            return Ok(std::mem::take(&mut slot.bytes));
        }
        let current = ranges.get(index).ok_or_else(|| {
            TelemetryError::CorruptTier("tiered frame payload range is missing".into())
        })?;
        let max = self.cache.max_read_bytes();
        let mut room =
            ReadAdmission::current().map_or(max, |read| max.min(read.reserved_bytes() as u64));
        let limit = descriptor_limit(room);
        let fits = |range: &&Range<u64>| {
            let Some(left) = room.checked_sub(range.end.saturating_sub(range.start)) else {
                return false;
            };
            room = left;
            true
        };
        self.loaded.clear();
        let batch = match self.order {
            Order::Forward => {
                let count = ranges[index..].iter().take(limit).take_while(fits).count();
                self.first = index;
                &ranges[index..index + count]
            }
            Order::Reverse => {
                let count = ranges[..=index]
                    .iter()
                    .rev()
                    .take(limit)
                    .take_while(fits)
                    .count();
                self.first = index + 1 - count;
                &ranges[self.first..index + 1]
            }
            // Unordered timestamps can revisit a window many times. Never
            // prefetch its already-consumed suffix for each individual result.
            Order::Scattered => return self.single(current.clone()),
        };
        let count = batch.len();
        if count <= 1 {
            return self.single(current.clone());
        }
        let plan = Plan::new(self.cache.config, self.metadata.bytes, batch, Access::Batch)?;
        self.loaded
            .try_reserve_exact(count)
            .map_err(|_| TelemetryError::RecordTooLarge)?;
        self.loaded.resize_with(count, CachedObjectRange::default);
        self.cache
            .read_into(self.store, self.key, self.metadata, plan, &mut self.loaded)?;
        Ok(std::mem::take(&mut self.loaded[index - self.first].bytes))
    }
}

impl SsdObjectCache {
    pub(crate) fn payloads<'a, S: TelemetryObjectStore>(
        &'a self,
        store: &'a S,
        key: &'a str,
        metadata: &'a ObjectMetadata,
    ) -> Payloads<'a, S> {
        Payloads {
            cache: self,
            store,
            key,
            metadata,
            first: 0,
            loaded: Vec::new(),
            order: Order::Forward,
        }
    }

    /// Read an immutable range without a HEAD. Only the requested bytes are
    /// needed on a cold miss, even if the configured chunk is much larger.
    pub fn read_range_with_metadata<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        range: Range<u64>,
    ) -> TelemetryResult<Vec<u8>> {
        let plan = Plan::new(
            self.config,
            metadata.bytes,
            std::slice::from_ref(&range),
            Access::Independent,
        )?;
        let mut result = Vec::new();
        self.read_into(
            store,
            key,
            metadata,
            plan,
            std::slice::from_mut(&mut result),
        )?;
        Ok(result)
    }

    /// Read ranges in ascending start order, including overlaps. The sum of
    /// requested result lengths must fit `max_read_bytes`. Each overlap is
    /// fetched once. Cold adjacent extents may share a bounded GET.
    pub fn read_ranges_with_metadata<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        ranges: &[Range<u64>],
    ) -> TelemetryResult<Vec<Vec<u8>>> {
        let plan = Plan::new(self.config, metadata.bytes, ranges, Access::Independent)?;
        let mut results = outputs(ranges.len())?;
        self.read_into(store, key, metadata, plan, &mut results)?;
        Ok(results)
    }

    /// The same ordering and byte bounds as `read_ranges_with_metadata`.
    /// Share backing storage when it is proportionate to the result.
    pub fn read_shared_ranges_with_metadata<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        ranges: &[Range<u64>],
    ) -> TelemetryResult<Vec<CachedObjectRange>> {
        let plan = Plan::new(self.config, metadata.bytes, ranges, Access::Independent)?;
        let mut results = outputs(ranges.len())?;
        self.read_into(store, key, metadata, plan, &mut results)?;
        Ok(results)
    }

    /// Read sorted ranges for a consumer that processes the whole batch.
    /// The byte and count limits match `read_ranges_with_metadata`. Borrowed
    /// results can share dense responses. Use `read_shared_ranges_with_metadata`
    /// instead when individual results need to outlive their siblings.
    pub fn read_range_batch_with_metadata<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        ranges: &[Range<u64>],
    ) -> TelemetryResult<CachedRangeBatch> {
        let plan = Plan::new(self.config, metadata.bytes, ranges, Access::Batch)?;
        let mut batch = CachedRangeBatch {
            ranges: outputs(ranges.len())?,
        };
        self.read_into(store, key, metadata, plan, &mut batch.ranges)?;
        Ok(batch)
    }

    /// A bounded traversal consumes one block at a time. Preserve chunk reuse
    /// when the visitor will consume the entire pack.
    pub(crate) fn read_block<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        range: Range<u64>,
        scan: bool,
    ) -> TelemetryResult<Bytes> {
        let plan = Plan::new(
            self.config,
            metadata.bytes,
            std::slice::from_ref(&range),
            if scan {
                Access::Scan
            } else {
                Access::Independent
            },
        )?;
        self.read_one(store, key, metadata, plan)
    }

    fn read_one<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        plan: Plan<'_>,
    ) -> TelemetryResult<Bytes> {
        let mut result = CachedObjectRange::default();
        self.read_into(
            store,
            key,
            metadata,
            plan,
            std::slice::from_mut(&mut result),
        )?;
        Ok(result.bytes)
    }

    fn read_into<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        plan: Plan<'_>,
        results: &mut [impl Output],
    ) -> TelemetryResult<()> {
        let object = object_id(key, &metadata.version_token);
        let mut offset = 0;
        let mut index = plan.advance(0, offset);
        while index < plan.ranges.len() {
            check_deadline(plan.deadline)?;
            let mut extent = plan.extent(index, offset);
            let next = self.nearby(object, &extent)?;
            let (fetched, bytes) =
                if let Some(hit) = next.filter(|id| id.start <= extent.wanted.start) {
                    // A concurrent eviction or a corrupt frame invalidates only
                    // this extent. Re-plan from the same first unread byte.
                    let Some((bytes, _)) = self.cached_bytes(&hit)? else {
                        continue;
                    };
                    (hit.start..hit.end, bytes)
                } else {
                    if let Some(hit) = next {
                        if extent.waste > 0 {
                            // Recompute the prefix. Cached suffixes cannot pay for
                            // gaps, but adjacent misses can still travel together.
                            extent = plan.extent_before(index, offset, hit.start);
                        } else {
                            extent.wanted.end = hit.start;
                        }
                    }
                    let run = self.join_misses(object, &plan, index, extent)?;
                    let read = || self.fetch(store, key, object, &run, plan.chunk, plan.deadline);
                    #[cfg(feature = "s3-client-observations")]
                    let read = || {
                        crate::s3_object_store::with_selection(
                            &run,
                            plan.selected.unwrap_or(&plan.ranges[index..]),
                            read,
                        )
                    };
                    let bytes = read()?;
                    (run, bytes)
                };
            let share = plan.share_response(index, offset, &fetched);
            for (range, output) in plan.ranges[index..].iter().zip(&mut results[index..]) {
                if range.start >= fetched.end {
                    break;
                }
                let start = range.start.max(fetched.start).max(offset);
                let end = range.end.min(fetched.end);
                if start < end {
                    output.append(
                        (range.end - range.start) as usize,
                        &bytes,
                        (start - fetched.start) as usize..(end - fetched.start) as usize,
                        share,
                    );
                }
            }
            offset = fetched.end;
            index = plan.advance(index, offset);
        }
        check_deadline(plan.deadline)
    }

    fn join_misses(
        &self,
        object: [u8; 32],
        plan: &Plan<'_>,
        mut index: usize,
        first: Extent,
    ) -> TelemetryResult<Range<u64>> {
        let mut run = first.wanted;
        let mut holes = first.waste;
        let limit = run.start.saturating_add(plan.transfer);
        while run.end < limit && run.end.is_multiple_of(plan.chunk) {
            index = plan.advance(index, run.end);
            if index == plan.ranges.len() || plan.ranges[index].start > run.end {
                break;
            }
            let next = plan.extent(index, run.end);
            if next.wanted.end > limit
                || next.waste + holes > MAX_GAP_BYTES
                || self.nearby(object, &next)?.is_some()
            {
                break;
            }
            holes += next.waste;
            run.end = next.wanted.end;
        }
        Ok(run)
    }

    fn nearby(&self, object: [u8; 32], extent: &Extent) -> TelemetryResult<Option<CacheKey>> {
        // A full hit or a differently shaped sparse read can satisfy this
        // request. Stop coalescing at the next resident byte in either tier.
        let state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        let whole = CacheKey::new(object, &extent.chunk);
        if state.memory_entries.contains_key(&whole) || state.entries.contains_key(&whole) {
            return Ok(Some(whole));
        }
        fn first<T>(
            map: &BTreeMap<CacheKey, T>,
            key: CacheKey,
            range: &Range<u64>,
        ) -> Option<CacheKey> {
            let low = CacheKey { end: 0, ..key };
            let at = CacheKey {
                start: range.start,
                end: u64::MAX,
                ..key
            };
            let high = CacheKey {
                start: range.end,
                end: 0,
                ..key
            };
            map.range(low..=at)
                .rev()
                .take(8)
                .find(|(id, _)| id.end > range.start && id.end <= key.end)
                .or_else(|| {
                    map.range(at..high)
                        .take(8)
                        .find(|(id, _)| id.end <= key.end)
                })
                .map(|(id, _)| *id)
        }
        let memory = first(&state.memory_entries, whole, &extent.wanted);
        let disk = first(&state.entries, whole, &extent.wanted);
        Ok(memory
            .into_iter()
            .chain(disk)
            .min_by_key(|k| (k.start, std::cmp::Reverse(k.end))))
    }

    /// The second result is true only on reuse of an immutable RAM chunk.
    pub(in crate::tier) fn shared_chunk_status<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        metadata: &ObjectMetadata,
        range: Range<u64>,
    ) -> TelemetryResult<(Bytes, bool)> {
        let plan = Plan::new(
            self.config,
            metadata.bytes,
            std::slice::from_ref(&range),
            Access::Independent,
        )?;
        let object = object_id(key, &metadata.version_token);
        if let Some(hit) = self.cached_bytes(&CacheKey::new(object, &range))? {
            return Ok(hit);
        }
        self.fetch(store, key, object, &range, plan.chunk, plan.deadline)
            .map(|bytes| (bytes, false))
    }

    fn cached_bytes(&self, cache_key: &CacheKey) -> TelemetryResult<Option<(Bytes, bool)>> {
        if let Some(bytes) = self.memory_cache_hit(cache_key)? {
            return Ok(Some((bytes, true)));
        }
        if let Some(path) = self.cache_hit(cache_key)? {
            let len = usize::try_from(cache_key.end - cache_key.start)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            match read_cache_chunk(&path, *cache_key, len) {
                Ok(payload) => {
                    self.record_cache_hit()?;
                    let bytes = Bytes::from(payload);
                    self.keep(cache_key, &bytes, 0..len)?;
                    return Ok(Some((bytes, false)));
                }
                Err(_) => self.remove_entry(cache_key)?,
            }
        }
        Ok(None)
    }

    fn fetch<S: TelemetryObjectStore>(
        &self,
        store: &S,
        key: &str,
        object: [u8; 32],
        run: &Range<u64>,
        chunk: u64,
        deadline: Option<Instant>,
    ) -> TelemetryResult<Bytes> {
        check_deadline(deadline)?;
        let received = store.get_range(key, run.clone())?;
        let bytes = Bytes::from(received.into_boxed_slice());
        self.install_run(object, run, chunk, deadline, &bytes, false)?;
        Ok(bytes)
    }

    fn install_run(
        &self,
        object: [u8; 32],
        run: &Range<u64>,
        chunk: u64,
        deadline: Option<Instant>,
        bytes: &Bytes,
        recycle: bool,
    ) -> TelemetryResult<()> {
        self.record_cache_miss(bytes.len() as u64)?;
        if bytes.len() as u64 != run.end - run.start {
            return Err(TelemetryError::ObjectStore(
                "immutable range response has the wrong length".into(),
            ));
        }
        let mut start = run.start;
        while start < run.end {
            check_deadline(deadline)?;
            let end = (start - start % chunk).saturating_add(chunk).min(run.end);
            let cache_key = CacheKey { object, start, end };
            let bounds = (start - run.start) as usize..(end - run.start) as usize;
            self.install_chunk(&cache_key, &bytes[bounds.clone()], Fill::Demand)?;
            if recycle && bounds.len() == bytes.len() {
                // The scan retains its allocation. Never let a short final
                // window pin a larger backing buffer in the memory cache.
                if bytes.len() as u64 <= self.config.memory_bytes {
                    self.admit_memory_chunk(cache_key, Bytes::copy_from_slice(bytes))?;
                }
            } else {
                self.keep(&cache_key, bytes, bounds)?;
            }
            start = end;
        }
        check_deadline(deadline)
    }

    fn keep(&self, key: &CacheKey, bytes: &Bytes, bounds: Range<usize>) -> TelemetryResult<()> {
        if bounds.len() as u64 > self.config.memory_bytes {
            return Ok(());
        }
        let exact = if bounds.len() == bytes.len() {
            bytes.clone()
        } else {
            Bytes::copy_from_slice(&bytes[bounds])
        };
        self.admit_memory_chunk(*key, exact)
    }
}
