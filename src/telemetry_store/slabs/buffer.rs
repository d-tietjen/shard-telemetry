//! One checked-out owner slot. Retained vector capacity counts even while idle.
use super::*;
use crate::{DurableSpan, NativePartitionAck, OtlpMetricEvent};

#[derive(Default)]
pub(super) struct Slab {
    groups: Vec<Group>,
    active: usize,
    used: usize,
    limit: usize,
    #[cfg(test)]
    pub(super) growths: usize,
}

struct Group {
    topic: TopicPartition,
    rows: Rows,
    heap: usize,
    frame: Option<Encoded>,
    ack: Option<NativePartitionAck>,
}

pub(super) enum Rows {
    Logs(Vec<OtlpLogEvent>),
    Spans(Vec<DurableSpan>),
    Metrics(SeriesFingerprint, Vec<DurableMetricPoint>),
    // Native partition index or row count of a scoped logger projection.
    Borrowed(usize),
}

#[derive(PartialEq, Eq, PartialOrd, Ord)]
enum Key<'a> {
    Logs,
    Spans(&'a str),
    Metrics(SeriesFingerprint),
    Borrowed(usize),
}

impl Rows {
    fn key(&self) -> Key<'_> {
        match self {
            Self::Logs(_) => Key::Logs,
            Self::Spans(v) => Key::Spans(&v[0].tenant),
            Self::Metrics(series, _) => Key::Metrics(*series),
            Self::Borrowed(index) => Key::Borrowed(*index),
        }
    }

    fn reuse(&mut self, key: Key<'_>) {
        match key {
            Key::Logs if !matches!(self, Self::Logs(_)) => *self = Self::Logs(Vec::new()),
            Key::Spans(_) if !matches!(self, Self::Spans(_)) => *self = Self::Spans(Vec::new()),
            Key::Metrics(series) => match self {
                Self::Metrics(old, _) => *old = series,
                _ => *self = Self::Metrics(series, Vec::new()),
            },
            Key::Borrowed(i) => *self = Self::Borrowed(i),
            _ => {}
        }
    }

    fn storage(&self) -> usize {
        match self {
            Self::Logs(v) => v.capacity() * size_of::<OtlpLogEvent>(),
            Self::Spans(v) => v.capacity() * size_of::<DurableSpan>(),
            Self::Metrics(_, v) => v.capacity() * size_of::<DurableMetricPoint>(),
            Self::Borrowed(_) => 0,
        }
    }

    fn clear(&mut self) {
        match self {
            Self::Logs(v) => v.clear(),
            Self::Spans(v) => v.clear(),
            Self::Metrics(_, v) => v.clear(),
            Self::Borrowed(_) => {}
        }
    }

    fn trim(&mut self) {
        match self {
            Self::Logs(v) => v.shrink_to_fit(),
            Self::Spans(v) => v.shrink_to_fit(),
            Self::Metrics(_, v) => v.shrink_to_fit(),
            Self::Borrowed(_) => {}
        }
    }
}

// Reserve before appending. Near the bound grow only by the amount needed.
// No individual row crosses a queue or performs a synchronization operation.
fn reserve<T>(v: &mut Vec<T>, room: usize) -> Result<usize, LokiApiError> {
    let old = v.capacity();
    if v.len() < old {
        return Ok(0);
    }
    let more = old.max(1).min(room / size_of::<T>());
    if more == 0 {
        return Err(full());
    }
    v.try_reserve_exact(more).map_err(|_| full())?;
    Ok((v.capacity() - old) * size_of::<T>())
}

impl Slab {
    // Empty capacity can be reclaimed by compact(). Only active row heaps
    // are certain to remain live through the next append.
    pub(super) fn heap_room(&self) -> usize {
        self.groups[..self.active]
            .iter()
            .try_fold(self.limit, |left, group| left.checked_sub(group.heap))
            .unwrap_or(0)
    }

    pub(super) fn charge(&self) -> usize {
        self.used
    }

    pub(super) fn selected_rows(&self) -> impl Iterator<Item = (TopicPartition, usize)> + '_ {
        self.groups[..self.active].iter().map(|g| {
            let n = match (&g.rows, &g.frame) {
                (_, Some(frame)) => frame.count as usize,
                (Rows::Logs(rows), None) => rows.len(),
                (Rows::Spans(rows), None) => rows.len(),
                (Rows::Metrics(_, rows), None) => rows.len(),
                (Rows::Borrowed(n), None) => *n,
            };
            (g.topic, n)
        })
    }

    pub(super) fn replay_rows(
        &self,
    ) -> impl Iterator<Item = (TopicPartition, &Rows, Option<&Encoded>)> {
        self.groups[..self.active]
            .iter()
            .map(|g| (g.topic, &g.rows, g.frame.as_ref()))
    }

    pub(super) fn for_topic(
        &mut self,
        topic: TopicPartition,
    ) -> impl Iterator<Item = (&mut Rows, &mut Option<Encoded>)> {
        self.groups[..self.active]
            .iter_mut()
            .filter(move |g| g.topic == topic)
            .map(|g| (&mut g.rows, &mut g.frame))
    }

    pub(super) fn unused(&self) -> bool {
        self.groups.is_empty()
    }

    pub(super) fn same_signal(&self, topic: TopicPartition) -> bool {
        self.groups
            .first()
            .is_some_and(|g| g.topic.topic_id == topic.topic_id)
    }

    pub(super) fn begin(&mut self, limit: usize) {
        self.limit = limit;
        self.used = self.storage();
    }

    fn storage(&self) -> usize {
        // Include both the empty pool entry and the live dispatch handle.
        size_of::<Self>()
            + size_of::<Lease<'_>>()
            + self.groups.capacity() * size_of::<Group>()
            + self
                .groups
                .iter()
                .map(|g| g.rows.storage() + g.heap)
                .sum::<usize>()
    }

    fn compact(&mut self) {
        self.groups.truncate(self.active);
        self.groups.shrink_to_fit();
        for group in &mut self.groups {
            group.rows.trim();
        }
        self.used = self.storage();
    }

    // The sort buffers are gone before the point itself is moved into the
    // slot. Retry after dropping spare capacity left by an earlier shape.
    pub(super) fn fingerprint(
        &mut self,
        identity: &crate::MetricIdentity,
    ) -> Option<SeriesFingerprint> {
        identity
            .try_fingerprint(self.limit.saturating_sub(self.used))
            .or_else(|| {
                self.compact();
                identity.try_fingerprint(self.limit.saturating_sub(self.used))
            })
    }

    // A previous, differently shaped batch cannot take capacity from this one.
    fn room(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        if bytes > self.limit {
            return Err(full());
        }
        if self.used.saturating_add(bytes) > self.limit {
            self.compact();
        }
        if self.used.saturating_add(bytes) > self.limit {
            return Err(full());
        }
        Ok(())
    }

    fn growth(&mut self, bytes: usize) {
        self.used += bytes;
        #[cfg(test)]
        if bytes > 0 {
            self.growths += 1;
        }
    }

    fn group(&mut self, topic: TopicPartition, key: Key<'_>) -> Result<usize, LokiApiError> {
        let at = match self.groups[..self.active]
            .binary_search_by(|g| g.topic.cmp(&topic).then_with(|| g.rows.key().cmp(&key)))
        {
            Ok(index) => return Ok(index),
            Err(index) => index,
        };
        if self.active == self.groups.len() {
            if self.groups.len() == self.groups.capacity() {
                self.room(size_of::<Group>())?;
            }
            let bytes = reserve(&mut self.groups, self.limit - self.used)?;
            self.growth(bytes);
            self.groups.push(Group {
                topic,
                rows: Rows::Logs(Vec::new()),
                heap: 0,
                frame: None,
                ack: None,
            });
        }
        let group = &mut self.groups[self.active];
        self.used -= group.rows.storage();
        group.rows.reuse(key);
        self.used += group.rows.storage();
        group.topic = topic;
        self.groups[at..=self.active].rotate_right(1);
        self.active += 1;
        Ok(at)
    }

    fn push<T>(
        &mut self,
        index: usize,
        heap: usize,
        lane: fn(&mut Rows) -> &mut Vec<T>,
        item: impl FnOnce(LogicalOffset) -> T,
    ) -> Result<(), LokiApiError> {
        let rows = lane(&mut self.groups[index].rows);
        let growth = if rows.len() == rows.capacity() {
            size_of::<T>()
        } else {
            0
        };
        self.room(heap.saturating_add(growth))?;
        let group = &mut self.groups[index];
        let rows = lane(&mut group.rows);
        let bytes = reserve(rows, self.limit - self.used - heap)?;
        rows.push(item(LogicalOffset::new(rows.len() as u64)));
        group.heap += heap;
        self.used += heap;
        self.growth(bytes);
        Ok(())
    }

    pub(super) fn log(
        &mut self,
        topic: TopicPartition,
        event: OtlpLogEvent,
        heap: usize,
    ) -> Result<(), LokiApiError> {
        let index = self.group(topic, Key::Logs)?;
        self.push(
            index,
            heap,
            |rows| {
                let Rows::Logs(v) = rows else { unreachable!() };
                v
            },
            |_| event,
        )
    }

    pub(super) fn span(
        &mut self,
        topic: TopicPartition,
        event: OtlpSpanEvent,
    ) -> Result<(), LokiApiError> {
        let index = self.group(topic, Key::Spans(event.tenant()))?;
        let span = event.into_durable(ShardId::new(0), topic, LogicalOffset::new(0));
        self.push(
            index,
            span.estimated_head_bytes()
                .saturating_sub(size_of::<DurableSpan>()),
            |rows| {
                let Rows::Spans(v) = rows else { unreachable!() };
                v
            },
            |offset| DurableSpan {
                record_ref: crate::TelemetryRecordRef::for_signal(
                    crate::TelemetrySignal::Traces,
                    topic,
                    offset,
                ),
                ..span
            },
        )
    }

    pub(super) fn point(
        &mut self,
        topic: TopicPartition,
        event: OtlpMetricEvent,
        heap: usize,
    ) -> Result<(), LokiApiError> {
        let index = self.group(topic, Key::Metrics(event.series_fingerprint()))?;
        let point = event.into_durable(ShardId::new(0), topic, LogicalOffset::new(0));
        self.push(
            index,
            heap,
            |rows| {
                let Rows::Metrics(_, v) = rows else {
                    unreachable!()
                };
                v
            },
            |offset| DurableMetricPoint {
                record_ref: crate::TelemetryRecordRef::for_signal(
                    crate::TelemetrySignal::Metrics,
                    topic,
                    offset,
                ),
                ..point
            },
        )
    }

    pub(super) fn borrowed(
        &mut self,
        topic: TopicPartition,
        index: usize,
        charge: usize,
    ) -> Result<(), LokiApiError> {
        let group = self.group(topic, Key::Borrowed(index))?;
        self.room(charge)?;
        self.groups[group].heap = charge;
        self.used += charge;
        Ok(())
    }

    pub(super) fn encode<E: Into<WorkerError>>(
        &mut self,
        keep_projection: bool,
        encode: impl Fn(TopicPartition, &mut Rows, usize) -> Result<Encoded, E>,
    ) -> Result<(), WorkerError> {
        for i in 0..self.active {
            let group = &mut self.groups[i];
            let frame = encode(group.topic, &mut group.rows, self.limit)
                .map_err(Into::<WorkerError>::into)?;
            group.rows.clear();
            // Borrowed projections stay live across the admission barrier.
            // Keep their charge alongside each encoded frame until release.
            if !keep_projection {
                self.used -= std::mem::take(&mut group.heap);
            }
            let size = frame.bytes();
            self.room(size).map_err(WorkerError::SlotBytes)?;
            self.groups[i].frame = Some(frame);
            self.groups[i].heap += size;
            self.used += size;
        }
        Ok(())
    }

    pub(super) fn frames(&self) -> impl Iterator<Item = (TopicPartition, &Encoded)> + Clone {
        self.groups[..self.active]
            .iter()
            .map(|g| (g.topic, g.frame.as_ref().expect("encoded")))
    }

    #[cfg(feature = "eden-logger")]
    pub(super) fn take_frames(&mut self) -> impl Iterator<Item = (TopicPartition, Encoded)> + '_ {
        self.groups[..self.active]
            .iter_mut()
            .map(|g| (g.topic, g.frame.take().expect("encoded")))
    }

    pub(super) fn commit(
        &mut self,
        store: &DurableTelemetryStore,
        wait: bool,
        settings: crate::InsertSettings,
    ) -> Result<(), LokiApiError> {
        for group in &mut self.groups[..self.active] {
            let frame = group.frame.take().expect("admitted");
            group.ack = Some(
                store
                    .append_telemetry_partition_with_fields(
                        group.topic,
                        frame.count,
                        frame.payload,
                        frame.context,
                        wait,
                    )
                    .or_else(|e| settings.resolve(e))?,
            );
        }
        Ok(())
    }

    pub(super) fn acks(&self) -> impl Iterator<Item = NativePartitionAck> + '_ {
        self.groups[..self.active]
            .iter()
            .map(|g| g.ack.expect("committed"))
    }

    #[cfg(test)]
    pub(super) fn buffers(&self) -> (*const OtlpLogEvent, *const u8, usize) {
        let Rows::Logs(logs) = &self.groups[0].rows else {
            unreachable!()
        };
        (logs.as_ptr(), logs[0].message.as_ptr(), self.growths)
    }

    pub(super) fn reset(&mut self) {
        for group in &mut self.groups[..self.active] {
            group.frame = None;
            group.ack = None;
            group.heap = 0;
            group.rows.clear();
        }
        self.active = 0;
    }
}
