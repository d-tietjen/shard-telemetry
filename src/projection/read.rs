//! One physical plan for typed and SQL SELECT. Decode only the projected,
//! predicate and ORDER BY lanes. Batches share one reusable scratch buffer.

use std::time::Instant;

use super::*;
use crate::production::ReadAdmission;
use crate::{
    CatalogGroupEntry, NativeQueryWorkLimits, ObjectMetadata, TierArtifactKind, TierBlockEntry,
    TierGroupManifest,
};

mod group;
mod materialize;
mod relations;
pub(super) use materialize::ViewPlan;
pub(super) use relations::{Evaluation, InputBlock, Published, Relation, Relations};
mod value;
mod winners;

pub(crate) use value::Cell;
use winners::Winners;

type ObserveRefresh<'a> = &'a dyn Fn(u64) -> Result<(), LokiApiError>;

struct Plan<'a> {
    width: usize,
    retained: Vec<usize>,
    needed: Vec<usize>,
    filters: Vec<(usize, &'a ProjectionFilter)>,
    order: Vec<(usize, &'a ProjectionOrder)>,
    limit: usize,
}

impl<'a> Plan<'a> {
    fn bind(
        schema: &ProjectionSchema,
        query: &'a ProjectionQuery,
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        Self::terms(
            schema,
            &query.columns,
            &query.filters,
            &query.order_by,
            query.limit,
            work,
        )
    }

    fn terms(
        schema: &ProjectionSchema,
        columns: &[String],
        predicates: &'a [ProjectionFilter],
        order_by: &'a [ProjectionOrder],
        limit: usize,
        work: NativeQueryWorkLimits,
    ) -> TelemetryResult<Self> {
        work.winners(limit)?;
        if columns.len() > MAX_COLUMNS
            || predicates.len() > MAX_COLUMNS
            || order_by.len() > MAX_COLUMNS
        {
            return Err(invalid("too many projection query terms"));
        }
        let mut retained = Vec::new();
        if columns.is_empty() {
            retained.extend(0..schema.columns.len());
        }
        for name in columns {
            let index = schema.index(name)?;
            if retained.contains(&index) {
                return Err(invalid("duplicate projection result column"));
            }
            retained.push(index);
        }
        let width = retained.len();
        let mut order = Vec::new();
        for term in order_by {
            let index = schema.index(&term.column)?;
            if matches!(
                schema.columns[index].kind,
                ProjectionType::AggregateFunction(_)
            ) {
                return Err(invalid("ORDER BY requires a scalar"));
            }
            let slot = retained
                .iter()
                .position(|&c| c == index)
                .unwrap_or_else(|| {
                    retained.push(index);
                    retained.len() - 1
                });
            order.push((slot, term));
        }
        let mut filters = Vec::new();
        let mut needed = retained.clone();
        let mut literal_bytes = 0usize;
        for filter in predicates {
            let index = schema.index(&filter.column)?;
            if matches!(
                schema.columns[index].kind,
                ProjectionType::AggregateFunction(_)
            ) {
                return Err(invalid("WHERE requires a scalar"));
            }
            let null_test = matches!(filter.op, ProjectionOp::IsNull | ProjectionOp::IsNotNull);
            if filter.value != ProjectionValue::Null
                && (null_test || !filter.value.valid_for(&schema.columns[index]))
            {
                return Err(invalid("projection filter operand has the wrong type"));
            }
            literal_bytes = literal_bytes.saturating_add(filter.value.cell().bytes());
            if literal_bytes > work.max_control_object_bytes {
                return Err(invalid("projection filter bytes exceed query capacity"));
            }
            filters.push((index, filter));
            needed.push(index);
        }
        needed.sort_unstable();
        needed.dedup();
        Ok(Self {
            width,
            retained,
            needed,
            filters,
            order,
            limit,
        })
    }

    fn possible(&self, counts: &[u32], rows: u32) -> bool {
        self.filters.iter().all(|&(i, filter)| match filter.op {
            ProjectionOp::IsNull => counts[i] != 0,
            ProjectionOp::IsNotNull => counts[i] < rows,
            _ => counts[i] < rows && filter.value != ProjectionValue::Null,
        })
    }
}

impl Storage {
    pub(crate) fn view_refreshes(
        &self,
        tenant: &str,
        query: &ProjectionQuery,
        detached: Option<usize>,
    ) -> Result<ProjectionResult, LokiApiError> {
        let schema = materialized::Registry::refresh_schema();
        self.select_refreshes(tenant, query, detached, &schema)
    }

    pub(super) fn select_refreshes(
        &self,
        tenant: &str,
        query: &ProjectionQuery,
        detached: Option<usize>,
        schema: &ProjectionSchema,
    ) -> Result<ProjectionResult, LokiApiError> {
        let plan = Plan::bind(schema, query, self.work).map_err(api_error)?;
        if let Some(partitions) = detached {
            self.load_views(partitions)?;
        }
        let _slot = self.reader()?;
        let columns = plan.retained[..plan.width]
            .iter()
            .map(|&i| schema.columns[i].clone())
            .collect();
        let mut winners = Winners::new(&plan, self.work.max_winner_bytes);
        let version = self
            .views
            .visit_refreshes(tenant, detached.is_some(), |offset, cells| {
                if plan.limit == 0 {
                    return Ok(true);
                }
                self.work.rows(offset as usize + 1)?;
                winners.offer(offset, cells)
            })?;
        Ok(ProjectionResult {
            version,
            columns,
            rows: winners.finish(),
        })
    }
}

impl ProjectionSnapshot<'_> {
    // Signal catalogs may be sparse. Only use binary search once the selected
    // projection has proven dense page ranges and generation continuity.
    pub(super) fn validate_cursor_ranges(&self) -> TelemetryResult<()> {
        let mut generation = self.tier.view_base_generation.unwrap_or_default();
        let mut offset = 0;
        for (index, page) in self.tier.root().pages.iter().enumerate() {
            if page.page_sequence != index as u64
                || page.first_offset != offset
                || page.first_offset > page.last_offset
                || page.group_count == 0
                || generation.checked_add(1) != Some(page.first_group_sequence)
                || generation.checked_add(u64::from(page.group_count))
                    != Some(page.last_group_sequence)
                || page.last_group_sequence != page.last_checkpoint.next_placement_sequence
                || page.last_offset.checked_add(1) != Some(page.last_checkpoint.next_offset)
            {
                return Err(corrupt());
            }
            generation = page.last_group_sequence;
            offset = page.last_checkpoint.next_offset;
        }
        if offset != self.version.rows || generation != self.version.generation {
            return Err(corrupt());
        }
        Ok(())
    }

    pub(super) fn scan(&self, query: &ProjectionQuery) -> TelemetryResult<ProjectionResult> {
        self.scan_from(query, None)
    }

    pub(super) fn scan_from(
        &self,
        query: &ProjectionQuery,
        first: Option<u64>,
    ) -> TelemetryResult<ProjectionResult> {
        let work = self.storage.work;
        let plan = Plan::bind(&self.schema, query, work)?;
        let columns = plan.retained[..plan.width]
            .iter()
            .map(|&i| self.schema.columns[i].clone())
            .collect();
        let mut winners = Winners::new(&plan, work.max_winner_bytes);
        if query.limit != 0 && self.version.rows != 0 {
            self.visit_groups_from(
                &plan,
                first,
                |_, _| Ok(()),
                |offset, cells| winners.offer(offset, cells),
            )?;
        }
        Ok(ProjectionResult {
            version: self.version,
            columns,
            rows: winners.finish(),
        })
    }

    fn visit(
        &self,
        plan: &Plan<'_>,
        offer: impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        self.visit_groups(plan, |_, _| Ok(()), offer)
    }

    fn visit_groups(
        &self,
        plan: &Plan<'_>,
        inspect: impl FnMut(&CatalogGroupEntry, &TierGroupManifest) -> TelemetryResult<()>,
        offer: impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        self.visit_groups_from(plan, None, inspect, offer)
    }

    fn visit_groups_from(
        &self,
        plan: &Plan<'_>,
        first: Option<u64>,
        mut inspect: impl FnMut(&CatalogGroupEntry, &TierGroupManifest) -> TelemetryResult<()>,
        mut offer: impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        let mut scratch = Scratch::new()?;
        scratch.first = first;
        let mut next = ProjectionVersion {
            generation: self.tier.view_base_generation.unwrap_or_default(),
            rows: 0,
        };
        let pages = &self.tier.root().pages;
        let start = first.map_or(0, |row| pages.partition_point(|p| p.last_offset < row));
        if start > 0 {
            let previous = &pages[start - 1];
            next.generation = previous.last_group_sequence;
            next.rows = previous.last_checkpoint.next_offset;
        }
        for (i, reference) in pages.iter().enumerate().skip(start) {
            scratch.check()?;
            let page = if i + 1 == pages.len() {
                Arc::clone(self.tail.as_ref().ok_or_else(corrupt)?)
            } else {
                self.tier
                    .load_page_cached(reference, &self.storage.control)?
            };
            if first.is_some() {
                // Validate even the part after a potential early stop. A second
                // group must never be able to hide behind a full first group.
                let mut position = next;
                for entry in &page.groups {
                    position = group_end(position, entry, self.version.rows)?;
                }
                if page.groups.len() != reference.group_count as usize
                    || page.page_sequence != reference.page_sequence
                    || position.generation != reference.last_group_sequence
                    || position.rows != reference.last_checkpoint.next_offset
                {
                    return Err(corrupt());
                }
            }
            for entry in &page.groups {
                scratch.check()?;
                next = group_end(next, entry, self.version.rows)?;
                if entry.last_offset >= first.unwrap_or_default()
                    && self.group(entry, plan, &mut inspect, &mut offer, &mut scratch)?
                {
                    scratch.check()?;
                    return Ok(());
                }
            }
        }
        if next != self.version {
            return Err(corrupt());
        }
        Ok(())
    }

    fn group(
        &self,
        entry: &CatalogGroupEntry,
        plan: &Plan<'_>,
        inspect: &mut impl FnMut(&CatalogGroupEntry, &TierGroupManifest) -> TelemetryResult<()>,
        offer: &mut impl FnMut(u64, &[Cell<'_>]) -> TelemetryResult<bool>,
        scratch: &mut Scratch,
    ) -> TelemetryResult<bool> {
        let storage = self.storage;
        let work = storage.work;
        let store = self.tier.object_store();
        store.check(&entry.manifest_key)?;
        let count = entry.block_count as usize;
        let width = self.schema.columns.len();
        if !count.is_multiple_of(width)
            || count > work.max_control_object_bytes / size_of::<TierBlockEntry>()
        {
            return Err(corrupt());
        }
        let manifest = self.tier.load_group_cached(entry, &storage.control)?;
        let index = manifest
            .artifact(TierArtifactKind::QueryIndex)
            .ok_or_else(corrupt)?;
        let pack = manifest
            .artifact(TierArtifactKind::PayloadPack)
            .ok_or_else(corrupt)?;
        store.check(&index.object_key)?;
        store.check(&pack.object_key)?;
        inspect(entry, &manifest)?;
        let header = pack::MAGIC.len() + self.digest.len();
        let expected = header + count * 4;
        work.control(expected as u64)?;
        if index.bytes != expected as u64 || manifest.blocks.len() != count {
            return Err(corrupt());
        }
        let bytes = self
            .tier
            .read_artifact_cached(index, expected as u64, &storage.control)?;
        if !bytes.starts_with(pack::MAGIC) || bytes[pack::MAGIC.len()..header] != self.digest {
            return Err(corrupt());
        }
        let metadata = ObjectMetadata {
            bytes: pack.bytes,
            version_token: pack.checksum.clone(),
            content_digest: pack.checksum.clone(),
        };
        let mut payloads = storage.payload.payloads(store, &pack.object_key, &metadata);
        let mut offset = entry.first_offset;
        let mut counts = [0u32; MAX_COLUMNS];
        let nulls = bytes[header..].chunks_exact(4 * width);
        let first = scratch.first.unwrap_or_default();
        for (frame, (blocks, group)) in manifest.blocks.chunks_exact(width).zip(nulls).enumerate() {
            scratch.check()?;
            let rows = blocks[0].record_count;
            let end = offset.checked_add(u64::from(rows)).ok_or_else(corrupt)?;
            if rows == 0
                || rows as usize > pack::ROWS
                || end > entry.checkpoint.next_offset
                || (end == entry.checkpoint.next_offset) != (frame + 1 == count / width)
            {
                return Err(corrupt());
            }
            for (i, (block, n)) in blocks.iter().zip(group.chunks_exact(4)).enumerate() {
                counts[i] = u32::from_le_bytes(n.try_into().map_err(|_| corrupt())?);
                if counts[i] > rows
                    || (counts[i] > 0 && !self.schema.columns[i].nullable)
                    || block.first_offset != offset
                    || block.last_offset != end - 1
                    || block.record_count != rows
                    || block.compression_codec != "zstd"
                    || block.dictionary_id.is_some()
                {
                    return Err(corrupt());
                }
            }
            if end > first {
                work.rows(rows as usize)?;
            }
            if end > first && plan.possible(&counts, rows) {
                let ranges = &mut scratch.ranges;
                ranges.clear();
                ranges.reserve_exact(plan.needed.len());
                let mut decoded = 0usize;
                for &i in &plan.needed {
                    let block = &blocks[i];
                    work.encoded(usize::try_from(block.payload_bytes).map_err(|_| corrupt())?)?;
                    let size = usize::try_from(block.structural_bytes).map_err(|_| corrupt())?;
                    if size > pack::FRAME_BYTES
                        || block.payload_bytes > zstd::zstd_safe::compress_bound(size) as u64
                    {
                        return Err(corrupt());
                    }
                    decoded = decoded.checked_add(size).ok_or_else(corrupt)?;
                    ranges.push(block.payload_offset..block.payload_offset + block.payload_bytes);
                }
                let limit = work.max_decoded_sidecar_bytes.min(pack::FRAME_BYTES);
                if decoded > limit {
                    return Err(invalid(
                        "projection decoded column bytes exceed query capacity",
                    ));
                }
                pack::reserve_bounded(&mut scratch.decoded, decoded, limit)?;
                scratch.decoded.resize(decoded, 0);
                let mut output = scratch.decoded.as_mut_slice();
                let mut lanes = [&[][..]; MAX_COLUMNS];
                for (position, &i) in plan.needed.iter().enumerate() {
                    let block = &blocks[i];
                    let compressed = payloads.take(ranges, position)?;
                    work.sidecar(&compressed, block.structural_bytes as usize)?;
                    let (dest, rest) = output.split_at_mut(block.structural_bytes as usize);
                    output = rest;
                    if blake3::hash(&compressed).to_hex().as_str() != block.payload_checksum
                        || scratch
                            .decoder
                            .decompress_to_buffer(&compressed, dest)
                            .map_err(|_| corrupt())?
                            != dest.len()
                    {
                        return Err(corrupt());
                    }
                    lanes[i] = dest;
                }
                let mut cells = [Cell::Null; MAX_COLUMNS];
                let mut complete = false;
                for position in offset..end {
                    for &i in &plan.needed {
                        cells[i] = Cell::decode(&mut lanes[i], &self.schema.columns[i])?;
                    }
                    if !complete && position >= first && offer(position, &cells)? {
                        if scratch.first.is_none() {
                            return Ok(true);
                        }
                        // Verify the complete decoded frame before advancing a
                        // cursor, even if this row exactly filled the result.
                        complete = true;
                    }
                }
                if lanes.iter().any(|lane| !lane.is_empty()) {
                    return Err(corrupt());
                }
                if complete {
                    return Ok(true);
                }
            }
            offset = end;
        }
        if offset != entry.checkpoint.next_offset {
            return Err(corrupt());
        }
        Ok(false)
    }
}

fn group_end(
    previous: ProjectionVersion,
    entry: &CatalogGroupEntry,
    total: u64,
) -> TelemetryResult<ProjectionVersion> {
    if previous.generation.checked_add(1) != Some(entry.group_sequence)
        || entry.group_sequence != entry.checkpoint.next_placement_sequence
        || entry.first_offset != previous.rows
        || entry.first_offset > entry.last_offset
        || entry.last_offset.checked_add(1) != Some(entry.checkpoint.next_offset)
        || entry.checkpoint.next_offset > total
    {
        return Err(corrupt());
    }
    Ok(ProjectionVersion {
        generation: entry.group_sequence,
        rows: entry.checkpoint.next_offset,
    })
}

pub(super) fn check_admission() -> TelemetryResult<()> {
    check_read(ReadAdmission::current_deadline())
}

fn check_read(deadline: Option<Instant>) -> TelemetryResult<()> {
    if deadline.is_some_and(|d| Instant::now() >= d) || ReadAdmission::scan_stopped() {
        return Err(invalid("projection read cancelled or deadline exceeded"));
    }
    Ok(())
}

struct Scratch {
    first: Option<u64>,
    ranges: Vec<std::ops::Range<u64>>,
    decoder: zstd::bulk::Decompressor<'static>,
    decoded: Vec<u8>,
    deadline: Option<Instant>,
}

impl Scratch {
    fn new() -> TelemetryResult<Self> {
        Ok(Self {
            first: None,
            ranges: Vec::new(),
            decoder: zstd::bulk::Decompressor::new().map_err(|_| corrupt())?,
            decoded: Vec::new(),
            deadline: ReadAdmission::current().map(|read| read.deadline()),
        })
    }

    fn check(&self) -> TelemetryResult<()> {
        check_read(self.deadline)
    }
}
