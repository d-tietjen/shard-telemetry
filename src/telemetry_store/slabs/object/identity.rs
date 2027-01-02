//! Fingerprint routed content before any exporter assigns offsets or moves a
//! frame. A retry can therefore change neither the values nor the target set.
use super::*;
use blake3::Hasher;
use serde::Serialize;

fn write(hash: &mut Hasher, value: &impl Serialize) -> Result<(), LokiApiError> {
    rmp_serde::encode::write(hash, value)
        .map_err(|_| LokiApiError::bad_request("cannot identify object submission"))
}

fn log(hash: &mut Hasher, event: &OtlpLogEvent) -> Result<(), LokiApiError> {
    write(
        hash,
        &(
            event.timestamp_unix_nanos,
            event.observed_timestamp_unix_nanos,
            &event.body,
            &event.message,
            &event.attributes,
            &event.resource,
            &event.scope,
            event.severity_number,
            &event.severity_text,
            event.dropped_attributes_count,
            event.flags,
            event.trace_id,
            event.span_id,
            &event.event_name,
            event.compression_cohort.get(),
            event.fields.len(),
        ),
    )?;
    for field in event.fields.iter() {
        write(hash, &(&field.key, &field.value))?;
    }
    Ok(())
}

pub(super) fn claim(
    slots: &Batch<'_>,
    tenant: &str,
    source: Source,
    id: u128,
) -> Result<Claim, LokiApiError> {
    let mut hash = Hasher::new();
    write(&mut hash, &("object-batch-v1", tenant, source as u8))?;
    for lease in slots.leases() {
        for (topic, rows, frame) in lease.slab.replay_rows() {
            write(&mut hash, &topic)?;
            match (rows, frame) {
                (Rows::Logs(events), None) => {
                    write(&mut hash, &events.len())?;
                    for event in events {
                        log(&mut hash, event)?;
                    }
                }
                (Rows::Spans(spans), None) => write(&mut hash, spans)?,
                (Rows::Metrics(_, points), None) => write(&mut hash, points)?,
                (Rows::Borrowed(_), Some(frame)) => {
                    let context = frame.context.as_deref().unwrap_or_default();
                    write(
                        &mut hash,
                        &(frame.count, frame.payload.len(), context.len()),
                    )?;
                    hash.update(&frame.payload);
                    hash.update(context);
                }
                _ => return Err(LokiApiError::bad_request("invalid object submission")),
            }
        }
    }
    Ok(Claim {
        source,
        key: Key {
            id: id.to_be_bytes(),
            digest: *hash.finalize().as_bytes(),
        },
    })
}
