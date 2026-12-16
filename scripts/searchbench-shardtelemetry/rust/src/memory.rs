//! Plan one host allowance for every ingestion arm. Only the engine share
//! goes to the embedded runtime. A separate host cap must cover real RSS.
use eden_logger::declared::{Attribute, Limits, Registered};
use serde::Serialize;
use shard_telemetry::{EdenLoggerConfig, MetadataField, OtlpLogEvent, TelemetryAttribute};

use crate::Result;
use crate::config::{Config, number};
use crate::input::{MAX_PAIRS, MAX_STREAM_BATCH, MIB, Pin, Row};
use crate::mapping::{SOURCE_INDEX_BYTES, TEMPLATE_COUNT, group::BYTES_PER_ROW};

pub const SENDER_BYTES: usize = 32 * MIB;
// Reserve the same allowance on every arm for the observer's bounded file
// buffer, record scratch, HTTP/1 connection and limited response buffer.
pub const OBSERVATION_BYTES: u64 = 512 << 10;

pub fn producer_limits(pin: &Pin, declared: bool) -> Limits {
    Limits {
        templates: if declared { TEMPLATE_COUNT } else { 0 },
        // Only one source batch can be in flight. Drop returns its storage.
        batches: 1,
        records: pin.batch_rows,
        values: MAX_PAIRS,
        bytes: pin.max_request_bytes,
    }
}

#[derive(Debug, Serialize)]
pub struct Plan {
    pub engine_bytes: u64,
    pub loader_bytes: u64,
    input_bytes: u64,
    logger_bytes: u64,
    projection_bytes: u64,
    headroom_bytes: u64,
    observation_bytes: u64,
}

impl Plan {
    pub fn from_config(config: &Config, pin: &Pin) -> Result<Self> {
        let headroom = number("ST_LOAD_HEADROOM_BYTES", (2 * MAX_STREAM_BATCH) as u64)?;
        Self::split(pin, config.ram, config.max_request_bytes, headroom)
    }

    fn split(pin: &Pin, ram: u64, request: usize, headroom_bytes: u64) -> Result<Self> {
        if pin.max_request_bytes != request {
            return Err("request allowance differs from the pinned source".into());
        }
        // All terms except host overrides are bounded in Pin::open. The
        // producer can retain its Arrow batch and output while Rust holds
        // a decoded batch, line scratch and growing attribute vectors.
        let input_bytes = (pin.arrow_bytes
            + 2 * MAX_STREAM_BATCH
            + 2 * MIB
            + pin.batch_rows * size_of::<Row>()
            + 4 * MAX_PAIRS * size_of::<(String, String)>()) as u64;
        // Budget the source index and worst case of one distinct context
        // per row. Resource/scope views and event scratch together borrow
        // at most the validated number of pairs in the neutral batch.
        let pool = EdenLoggerConfig::buffer_bytes(producer_limits(pin, true))
            .ok_or("invalid logger pool size")?;
        let logger_bytes = (pool
            + TEMPLATE_COUNT * size_of::<Registered>()
            + SOURCE_INDEX_BYTES
            + pin.batch_rows * BYTES_PER_ROW
            + MAX_PAIRS * size_of::<Attribute<'static>>()
            + SENDER_BYTES) as u64;
        // The direct and mapped controls can project owned values plus
        // indexed metadata and a serialized payload instead of a logger pool.
        let projection_bytes = (2 * MAX_STREAM_BATCH
            + request
            + SOURCE_INDEX_BYTES
            + pin.batch_rows * size_of::<OtlpLogEvent>()
            + MAX_PAIRS * size_of::<TelemetryAttribute>()
            + (MAX_PAIRS + 12 * pin.batch_rows) * size_of::<MetadataField>())
            as u64;
        let loader_bytes = headroom_bytes
            .checked_add(OBSERVATION_BYTES)
            .and_then(|bytes| bytes.checked_add(input_bytes))
            .and_then(|bytes| bytes.checked_add(logger_bytes.max(projection_bytes)))
            .ok_or("loader reservation overflow")?;
        let engine_bytes = ram
            .checked_sub(loader_bytes)
            .filter(|&bytes| bytes > 0)
            .ok_or("no engine memory left after the loader reservation")?;
        Ok(Self {
            engine_bytes,
            loader_bytes,
            input_bytes,
            logger_bytes,
            projection_bytes,
            headroom_bytes,
            observation_bytes: OBSERVATION_BYTES,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::input::{MAX_ROWS, Reference};

    #[test]
    fn same_split_reserves_both_producer_paths_and_refuses_exhaustion() -> Result<()> {
        let pin = Pin {
            version: 1,
            source_id: String::new(),
            ordered_digest: String::new(),
            batch_rows: MAX_ROWS,
            arrow_bytes: 64 * MIB,
            max_request_bytes: 16 * MIB,
            reference: Reference {
                rows: 1,
                multiset_digest: String::new(),
                min_timestamp_ns: 1,
                max_timestamp_ns: 1,
            },
        };
        let host = 2_u64 << 30;
        let headroom = 128 << 20;
        let request = pin.max_request_bytes;
        let plan = Plan::split(&pin, host, request, headroom)?;
        assert_eq!(plan.loader_bytes + plan.engine_bytes, host);
        for mode in [true, false] {
            let pool = producer_limits(&pin, mode);
            assert!(
                plan.logger_bytes
                    >= (EdenLoggerConfig::buffer_bytes(pool).expect("pool") + SENDER_BYTES) as u64
            );
            assert!(
                plan.logger_bytes >= (pool.storage_bytes().expect("pool") + SENDER_BYTES) as u64
            );
        }
        for path in [plan.logger_bytes, plan.projection_bytes] {
            assert!(plan.loader_bytes >= plan.input_bytes + path + headroom + OBSERVATION_BYTES);
        }
        assert!(Plan::split(&pin, host, request - 1, headroom).is_err());
        assert!(Plan::split(&pin, plan.loader_bytes, request, headroom).is_err());
        assert!(Plan::split(&pin, host, request, u64::MAX).is_err());
        Ok(())
    }
}
