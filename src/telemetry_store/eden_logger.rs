//! Direct log settlement under the existing durable receipt and query limits.

use super::*;
use crate::eden_logger::{BATCH_FIELD, prepare, recover};
use crate::{EdenLogAck, EdenLogRecord, EdenLoggerConfig, NativeTelemetryAppendAck};

#[cfg(test)]
mod tests;

impl DurableTelemetryStore {
    pub(crate) fn append_eden_batch(
        &self,
        config: &EdenLoggerConfig,
        id: u128,
        batch: crate::EdenLogGroup<'_>,
    ) -> EdenLogAck {
        let partitions = match prepare(self.telemetry_router, config, id, batch) {
            Ok(partitions) => partitions,
            Err(error) => return EdenLogAck::Rejected(error),
        };
        if let Err(error) = self.check_append_partitions(&partitions) {
            return EdenLogAck::Rejected(error);
        }
        // The first receipt binds the *whole* ordered set, even if a retry
        // changes every trace route. A different acknowledgement boundary
        // cannot turn a previous WAL-only receipt into an indexed receipt.
        let mut identity = blake3::Hasher::new();
        identity.update(b"shard-telemetry/eden-logger/v1\0");
        identity.update(&(config.tenant.len() as u64).to_le_bytes());
        identity.update(config.tenant.as_bytes());
        identity.update(&id.to_le_bytes());
        let mut digest = identity.clone();
        digest.update(&[u8::from(config.wait_for_index)]);
        let mut encoded = Vec::with_capacity(partitions.len());
        for partition in partitions {
            let payload = match partition.envelope.encode() {
                Ok(payload) => Bytes::from(payload),
                Err(error) => {
                    return EdenLogAck::Rejected(LokiApiError::bad_request(error.to_string()));
                }
            };
            digest.update(&partition.topic_partition.partition_id.get().to_le_bytes());
            digest.update(&(payload.len() as u64).to_le_bytes());
            digest.update(&payload);
            encoded.push((
                partition.topic_partition,
                partition.envelope.item_count,
                payload,
                partition.transient_context.map(Bytes::from_owner),
            ));
        }
        let digest = digest.finalize().to_hex().to_string();
        let mut confirmed = NativeTelemetryAppendAck {
            partitions: Vec::with_capacity(encoded.len()),
        };
        for (index, (topic, count, payload, context)) in encoded.into_iter().enumerate() {
            let hash = identity
                .clone()
                .update(&(index as u64).to_le_bytes())
                .finalize();
            let retry_id = u128::from_le_bytes(hash.as_bytes()[..16].try_into().expect("digest"));
            let result = self.append_validated_native_metadata_with_retry_id_and_encoded_envelope(
                topic,
                count,
                payload,
                context,
                config.wait_for_index,
                retry_id,
                digest.clone(),
            );
            match result {
                Ok(ack) => confirmed.partitions.extend(ack.partitions),
                Err(error) if index == 0 && error.is_bad_request() => {
                    return EdenLogAck::Rejected(error);
                }
                Err(error) => {
                    return EdenLogAck::Uncertain {
                        confirmed,
                        partition: topic,
                        error,
                    };
                }
            }
        }
        if config.wait_for_index {
            EdenLogAck::Indexed(confirmed)
        } else {
            EdenLogAck::Wal(confirmed)
        }
    }

    pub(crate) fn query_eden_batch(
        &self,
        tenant: &str,
        id: u128,
        max_records: u32,
    ) -> Result<Vec<EdenLogRecord>, LokiApiError> {
        let limit = (max_records as usize)
            .checked_add(1)
            .filter(|_| max_records != 0)
            .ok_or_else(|| LokiApiError::bad_request("invalid Eden Logger result limit"))?;
        let key: Arc<str> = format!("{id:032x}").into();
        let start = self.retained_query_start(None);
        let queries = self
            .log_partitions_in(tenant, start, None)?
            .into_iter()
            .map(|partition| {
                let mut query = LogQuery::new(partition)
                    .with_limit(limit)
                    .with_field(TENANT_FIELD, tenant)
                    .with_field(BATCH_FIELD, Arc::clone(&key));
                query.start_timestamp_unix_nanos = start;
                query
            })
            .collect::<Vec<_>>();
        let deletes = LogicalDeleteFilter::compile(&self.deletes.list(tenant)?)?;
        let matches = self
            .service
            .query_partitions_projected_with_fields(&queries, true, true)
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        if matches.len() >= limit {
            return Err(LokiApiError::bad_request(
                "Eden Logger batch exceeds result limit",
            ));
        }
        if deletes.is_empty() {
            return recover(matches.into_iter().map(|matched| matched.record));
        }
        let mut logs = Vec::with_capacity(matches.len());
        for matched in matches {
            if !deletes.matches(&log_match_to_entry(matched.clone())?) {
                logs.push(matched.record);
            }
        }
        recover(logs)
    }
}
