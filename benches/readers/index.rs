//! Separate the packed query primitives used by the standalone pack benchmark.
//! These use an equivalent generated fixture. The archive's own work comes
//! from read observations, never by subtraction from these local timings.
use super::{Result, Server, Trial, fixture, json};
use shard_stream_core::{LogicalOffset, LogicalPartitionId, TopicPartition};
use shard_telemetry::{
    BlockQueryIndex, DecodedStructuralRecord, LOGS_TOPIC_ID, LogQuery, PersistentQueryIndex,
    QueryBlockMetadata, decode_structural_records, encode_structural_records,
};
use std::collections::BTreeMap;

const BLOCK: usize = 128;

fn record(i: usize) -> DecodedStructuralRecord {
    let e = fixture::log(i);
    DecodedStructuralRecord {
        offset: LogicalOffset::new(i as u64),
        timestamp_unix_nanos: e.timestamp_unix_nanos,
        message: e.message,
        fields: e.fields,
        observed_timestamp_unix_nanos: e.observed_timestamp_unix_nanos,
        body: e.body,
        attributes: e.attributes,
        resource: e.resource,
        scope: e.scope,
        severity_number: e.severity_number,
        severity_text: e.severity_text,
        dropped_attributes_count: e.dropped_attributes_count,
        flags: e.flags,
        trace_id: e.trace_id,
        span_id: e.span_id,
        event_name: e.event_name,
    }
}

pub(super) fn run(trial: &mut Trial, server: &Server, n: usize) -> Result<()> {
    let tp = TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0));
    let all = (0..n).map(record).collect::<Vec<_>>();
    let mut blocks = Vec::new();
    let mut frames = Vec::new();
    for (block, records) in all.chunks(BLOCK).enumerate() {
        let a = &records[0];
        let b = &records[records.len() - 1];
        blocks.push((
            QueryBlockMetadata {
                block_ordinal: block as u32,
                topic_partition: tp,
                first_offset: a.offset,
                last_offset: b.offset,
                min_timestamp_unix_nanos: a.timestamp_unix_nanos,
                max_timestamp_unix_nanos: b.timestamp_unix_nanos,
                record_count: records.len() as u32,
            },
            BlockQueryIndex::build(records)?,
        ));
        let plain = encode_structural_records(records)?;
        frames.push((zstd::bulk::compress(&plain, 1)?, plain.len()));
    }
    let encoded = PersistentQueryIndex::from_blocks(blocks)?.encode_compressed(1)?;
    let index = trial.measure(server, "index-decode", encoded.len(), || {
        Ok(PersistentQueryIndex::decode_compressed(&encoded)?)
    })?;
    if index.blocks().len() != frames.len() {
        return Err("pack index lost blocks".into());
    }
    for (term, [plan, postings, inflate, decode, filter]) in [
        (
            "completed",
            [
                "dense-plan",
                "dense-postings",
                "dense-inflate",
                "dense-decode",
                "dense-filter",
            ],
        ),
        (
            "needle",
            [
                "sparse-plan",
                "sparse-postings",
                "sparse-inflate",
                "sparse-decode",
                "sparse-filter",
            ],
        ),
    ] {
        // The source count is a tight upper bound even for the dense predicate.
        let query = LogQuery::new(tp).with_term(term).with_limit(n);
        let selected = trial.measure(server, plan, frames.len(), || {
            Ok(index.candidate_blocks(&query))
        })?;
        let hits = trial.measure(server, postings, selected.len(), || {
            Ok(index.candidate_hits(&query))
        })?;
        let mut groups = BTreeMap::new();
        for hit in &hits {
            if !selected.contains(&hit.block_ordinal) {
                return Err("hit outside candidate blocks".into());
            }
            groups
                .entry(hit.block_ordinal)
                .or_insert_with(Vec::new)
                .push(hit.record_ordinal);
        }
        let mut decoded = Vec::with_capacity(hits.len());
        let mut decoder = zstd::bulk::Decompressor::new()?;
        for (block, ordinals) in &groups {
            let (bytes, size) = &frames[*block as usize];
            let plain = trial
                .stages
                .time(inflate, bytes.len(), || decoder.decompress(bytes, *size))?;
            decoded.extend(trial.stages.time(decode, ordinals.len(), || {
                decode_structural_records(&plain, ordinals)
            })?);
        }
        let found = trial.measure(server, filter, decoded.len(), || Ok(query.select(decoded)))?;
        let expected = all
            .iter()
            .filter(|r| r.message.split_ascii_whitespace().any(|s| s == term));
        if found.is_empty() || !found.iter().eq(expected) {
            return Err("index disagrees with full scan".into());
        }
        trial.details.insert(
            plan,
            json!({"blocks":frames.len(),"selected":selected.len(),
            "inflated":groups.len(),"candidates":hits.len(),"matched":found.len()}),
        );
    }
    Ok(())
}
