//! File and stream baselines. Neither is charged as embedded index throughput.
use std::{
    fs::{self, File},
    io::Write,
    path::Path,
    time::Duration,
};

use bytes::Bytes;
use shard_stream_core::{LogicalOffset, LogicalPartitionId, ShardId, TopicPartition};
use shard_stream_engine::{EngineConfig, StreamEngine, TopicConfig};
use shard_stream_protocol::{AppendRequest, Durability, FetchMode, FetchRequest};
use shard_telemetry::{
    CompressionCohortId, DurableLog, LOGS_TOPIC_ID, LogQuery, LogStripe, StripeConfig,
    prepare_log_envelope, write_staged_payload_pack,
};

use super::{Args, Event, Result, TENANT, Trial, json, log};

fn partition() -> TopicPartition {
    TopicPartition::new(LOGS_TOPIC_ID, LogicalPartitionId::new(0))
}

pub(super) fn wal(args: &Args, root: &Path) -> Result<Trial> {
    let mut trial = Trial::default();
    let config = EngineConfig {
        data_dir: root.join("wal"),
        object_store_dir: None,
        shard_count: 1,
        virtual_lane_count: 1,
        replication_factor: 1,
        min_in_sync_replicas: 1,
        queue_slots_per_shard: 64,
        queue_bytes_per_shard: 2 << 20,
        target_pack_bytes: 1 << 20,
        max_pack_age: Duration::from_secs(1),
        max_batch_bytes: 256 << 10,
        max_fetch_bytes: 1 << 20,
        append_linger: Duration::ZERO,
    };
    let e = StreamEngine::open(config.clone())?;
    e.create_topic(TopicConfig {
        topic_id: LOGS_TOPIC_ID,
        partitions: 1,
        shards: None,
    })?;
    let mut baseline = File::create_new(root.join("sync"))?;
    let events: Vec<_> = (0..args.rows).map(log).collect();
    let mut bytes = Vec::new();
    let mut frames = Vec::new();
    for group in events.chunks(args.batch_rows) {
        let rows = group.len();
        let payload = trial.stages.time("envelope", rows, || -> Result<Bytes> {
            Ok(Bytes::from(prepare_log_envelope(TENANT, group)?.encode()?))
        })?;
        // A sync call on an already synced WAL measures an empty barrier.
        // Instead exercise a dirty file per call on the same filesystem,
        // then the complete stream commit with the same prepared bytes.
        trial
            .stages
            .time("file-write", rows, || baseline.write_all(&payload))?;
        trial
            .stages
            .time("file-sync", rows, || baseline.sync_data())?;
        bytes.extend_from_slice(&payload);
        frames.push((rows, payload));
    }
    drop(baseline);
    if fs::read(root.join("sync"))? != bytes {
        return Err("dirty-file baseline readback changed".into());
    }
    let mut next = 0;
    for (rows, payload) in &frames {
        let request = AppendRequest {
            topic_id: LOGS_TOPIC_ID,
            partition_id: partition().partition_id,
            record_count: *rows as u32,
            request_id: next as u128 + 1,
            payload: payload.clone(),
            durability: Durability::Leader,
            producer: None,
            atomic_group: None,
            leader_epoch: None,
            extension_context: None,
        };
        let ack = trial
            .stages
            .time("stream-append", *rows, || e.append(request))?;
        if ack.first_offset.get() != next || ack.last_offset.get() + 1 != next + *rows as u64 {
            return Err("stream did not acknowledge a contiguous interval".into());
        }
        next += *rows as u64;
    }
    drop(e);
    let reopened = trial
        .stages
        .time("stream-reopen", args.rows, || StreamEngine::open(config))?;
    let mut expected = frames.iter();
    loop {
        let batches = reopened.fetch(FetchRequest {
            request_id: 0,
            topic_id: LOGS_TOPIC_ID,
            partition_id: partition().partition_id,
            start_offset: LogicalOffset::new(trial.verified_rows as u64),
            max_bytes: 1 << 20,
            mode: FetchMode::Ordered,
        })?;
        if batches.is_empty() {
            break;
        }
        for batch in batches {
            let (len, original) = expected.next().ok_or("unexpected extra stream batch")?;
            if batch.first_offset.get() != trial.verified_rows as u64
                || batch.last_offset.get() + 1 != (trial.verified_rows + len) as u64
                || batch.payload.as_ref() != original.as_ref()
            {
                return Err("reopened stream differs from the prepared batches".into());
            }
            trial.verified_rows += len;
        }
    }
    if expected.next().is_some() {
        return Err("missing stream suffix".into());
    }
    trial.encoded_bytes = Some(bytes.len() as u64);
    trial.details = json!({"frames":frames.len(),"local_rows":trial.verified_rows});
    Ok(trial)
}

// This is the file-backed stripe path. Direct memory publication is exercised
// separately by the placed writer against the loopback object service.
pub(super) fn pack(args: &Args, root: &Path) -> Result<Trial> {
    let mut trial = Trial::default();
    let mut stripe = LogStripe::new(ShardId::new(0), StripeConfig::default())?;
    let mut ids = Vec::new();
    for first in (0..args.rows).step_by(args.batch_rows) {
        let end = (first + args.batch_rows).min(args.rows);
        let records: Vec<_> = (first..end)
            .map(|i| {
                let event = Event::new(i);
                DurableLog::new(
                    ShardId::new(0),
                    partition(),
                    LogicalOffset::new(i as u64),
                    event.time,
                    event.render(),
                    CompressionCohortId::new(1),
                )
            })
            .collect();
        trial
            .stages
            .time("stripe-apply", records.len(), || -> Result<()> {
                for record in records {
                    if !stripe.apply_durable(record)?.sealed_blocks.is_empty() {
                        return Err("unexpected seal inside apply".into());
                    }
                }
                Ok(())
            })?;
        let blocks = trial
            .stages
            .time("stripe-seal", end - first, || stripe.seal_active_blocks())?;
        if blocks
            .iter()
            .map(|b| b.record_count as usize)
            .sum::<usize>()
            != end - first
        {
            return Err("sealed block count mismatch".into());
        }
        ids.extend(blocks.into_iter().map(|b| b.block_id));
    }
    let destination = root.join("pack");
    let entries = trial.stages.time("file-pack", args.rows, || {
        write_staged_payload_pack(stripe.catalog_mut(), &ids, &destination)
    })?;
    let written = fs::read(destination)?;
    let mut offset = 0;
    for (&id, entry) in ids.iter().zip(&entries) {
        let frame = stripe
            .catalog_mut()
            .staged_payload(id)
            .ok_or("missing staged frame")?;
        if entry.block_id != id.get()
            || entry.payload_offset != offset as u64
            || entry.stored_bytes != frame.len() as u64
            || written.get(offset..offset + frame.len()) != Some(frame.as_ref())
        {
            return Err("payload pack does not reproduce the staged frames".into());
        }
        offset += frame.len();
    }
    if offset != written.len() || entries.len() != ids.len() {
        return Err("payload pack extent mismatch".into());
    }
    for (i, row) in stripe
        .query(&LogQuery::new(partition()))
        .into_iter()
        .enumerate()
    {
        let event = Event::new(i);
        if row.record.record_ref.offset.get() != i as u64
            || row.record.timestamp_unix_nanos != event.time
            || row.record.message.as_ref() != event.render()
        {
            return Err("stripe query did not reproduce the log".into());
        }
        trial.verified_rows += 1;
    }
    trial.encoded_bytes = Some(written.len() as u64);
    trial.details = json!({"blocks":ids.len(),"pack_bytes":written.len()});
    Ok(trial)
}
