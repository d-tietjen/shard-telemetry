//! A diskless seal has all its inputs at once. Check conflicts over the
//! complete submission before writing any chunks. Reopening an earlier chunk
//! would require an unbudgeted native decompression context.
use super::*;
use crate::encoding_work::object::{measure, reserve, retain_block};

type Row<'a> = (SeriesFingerprint, &'a DurableMetricPoint);

pub(crate) fn seal(
    topic: TopicPartition,
    rows: &mut [Row<'_>],
    previous: &[u8],
    mut work: usize,
    mut payload: usize,
    max_state: usize,
) -> TelemetryResult<(Vec<SignalTierPayload>, Vec<u8>)> {
    let mut state = checkpoints(topic, previous, rows.len(), &mut work)?;
    let prior = state.len();
    let mut blocks = reserve(rows.len(), &mut work)?;
    // A point clone copies the fixed fields and Arc handles only.
    let mut chunk = reserve(rows.len().min(DEFAULT_CHUNK_POINTS), &mut work)?;

    // The original offsets define accumulator order, including for out-of-
    // order arrivals. A later timestamp sort must never change a delta sum.
    rows.sort_unstable_by_key(|(series, p)| (*series, p.record_ref.offset));
    for run in rows.chunk_by_mut(|a, b| a.0 == b.0) {
        let (series, first) = run[0];
        let index = match state[..prior].binary_search_by_key(&series, |s| s.series) {
            Ok(i) => i,
            Err(_) => {
                state.push(SeriesAccumulatorCheckpoint {
                    series,
                    topic_partition: topic,
                    reset_generation: 0,
                    latest_timestamp_unix_nanos: first.timestamp_unix_nanos,
                    cumulative: None,
                });
                state.len() - 1
            }
        };
        let checkpoint = &mut state[index];
        for &(_, point) in run.iter() {
            if point.identity != first.identity || point.record_ref.topic_partition != topic {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "series fingerprint collision",
                ));
            }
            let time = point.timestamp_unix_nanos;
            if time.saturating_add(DEFAULT_OUT_OF_ORDER_NANOS)
                < checkpoint.latest_timestamp_unix_nanos
            {
                return Err(TelemetryError::InvalidBlockEncoding(
                    "metric outside out-of-order window",
                ));
            }
            checkpoint.latest_timestamp_unix_nanos =
                checkpoint.latest_timestamp_unix_nanos.max(time);
            accumulate(
                &mut checkpoint.cumulative,
                &mut checkpoint.reset_generation,
                point,
            );
        }
        run.sort_unstable_by_key(|(_, p)| p.timestamp_unix_nanos);
        if run
            .windows(2)
            .any(|pair| pair[0].1.timestamp_unix_nanos == pair[1].1.timestamp_unix_nanos)
        {
            return Err(TelemetryError::InvalidBlockEncoding(
                "conflicting metric samples in object batch",
            ));
        }

        let mut bytes = 0usize;
        for (i, &(_, point)) in run.iter().enumerate() {
            chunk.push(point.clone());
            bytes = bytes.saturating_add(point.estimated_head_bytes());
            if i + 1 < run.len()
                && chunk.len() < DEFAULT_CHUNK_POINTS
                && bytes < DEFAULT_CHUNK_BYTES
                && point.timestamp_unix_nanos - chunk[0].timestamp_unix_nanos < DEFAULT_CHUNK_NANOS
            {
                continue;
            }
            let mut encoded = Vec::new();
            codec::append_chunk(
                &mut encoded,
                &chunk,
                Some(series),
                work.min(MAX_METRIC_DECODED_BYTES),
                true,
            )?;
            let first_offset = chunk
                .iter()
                .map(|p| p.record_ref.offset.get())
                .min()
                .expect("nonempty chunk");
            let last_offset = chunk
                .iter()
                .map(|p| p.record_ref.offset.get())
                .max()
                .expect("nonempty chunk");
            blocks.push(SignalTierPayload {
                resident_id: 1 + blocks.len() as u64,
                topic_partition: topic,
                min_signal_identity: series.get(),
                max_signal_identity: series.get(),
                first_offset,
                last_offset,
                record_count: chunk.len() as u32,
                min_timestamp_unix_nanos: chunk[0].timestamp_unix_nanos,
                max_timestamp_unix_nanos: point.timestamp_unix_nanos,
                payload: retain_block(encoded, &mut payload)?,
                // The exact query checks attributes and exemplars. Never
                // prune on a partial set of metadata fingerprints.
                correlation_filter: CorrelationBlockFilter::from_words([u64::MAX; 16]),
            });
            chunk.clear();
            bytes = 0;
        }
    }
    state.sort_unstable_by_key(|s| s.series);
    let len = measure(&state, work.min(max_state))?;
    let mut bytes = reserve(len, &mut work)?;
    rmp_serde::encode::write(&mut bytes, &state).map_err(|_| TelemetryError::RecordTooLarge)?;
    Ok((blocks, bytes))
}

fn checkpoints(
    topic: TopicPartition,
    mut previous: &[u8],
    rows: usize,
    work: &mut usize,
) -> TelemetryResult<Vec<SeriesAccumulatorCheckpoint>> {
    let invalid = || TelemetryError::InvalidBlockEncoding("invalid metric accumulator checkpoint");
    let count = if previous.is_empty() {
        0
    } else {
        rmp::decode::read_array_len(&mut previous).map_err(|_| invalid())? as usize
    };
    let mut state = reserve(
        count
            .checked_add(rows)
            .ok_or(TelemetryError::RecordTooLarge)?,
        work,
    )?;
    let mut source = rmp_serde::Deserializer::from_read_ref(previous);
    for _ in 0..count {
        let checkpoint =
            SeriesAccumulatorCheckpoint::deserialize(&mut source).map_err(|_| invalid())?;
        if checkpoint.topic_partition != topic
            || state
                .last()
                .is_some_and(|s: &SeriesAccumulatorCheckpoint| s.series >= checkpoint.series)
        {
            return Err(invalid());
        }
        state.push(checkpoint);
    }
    Ok(state)
}
