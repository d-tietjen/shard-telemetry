//! Diskless writers use the existing fallback layout and direct values.
//! Keep the membership filter and one residual layout so the ordinary
//! query engine verifies each candidate against the original row.
use super::*;
use crate::encoding_work::object::{measure, numbers, packed, reserve};

fn vector<T>(count: usize, left: &mut usize) -> Result<Vec<T>, EncodeError> {
    reserve(count, left).map_err(EncodeError::workspace)
}

// Consecutive equal values share a dictionary ID. The vectors below hold
// references into immutable input, including nested attributes and bodies.
fn intern<'a, T: PartialEq + ?Sized>(values: &mut Vec<&'a T>, value: &'a T) -> u32 {
    if values.last().copied() != Some(value) {
        values.push(value);
    }
    (values.len() - 1) as u32
}

fn string<'a>(values: &mut Vec<&'a str>, value: &'a str) -> u32 {
    if value.is_empty() {
        EMPTY_STRING_ID
    } else {
        intern(values, value) + STRING_DICTIONARY_ID_BASE
    }
}

fn metadata<R: StructuralRecordView>(records: &[R], limit: usize) -> Result<Vec<u8>, EncodeError> {
    if records
        .iter()
        .all(|r| r.structural_log_metadata().is_none())
    {
        return Ok(Vec::new());
    }
    let n = records.len();
    if n > u32::MAX as usize / 2 {
        return Err(EncodeError::FormatLimit);
    }
    let mut left = limit;
    let mut bodies = vector(n, &mut left)?;
    let mut attributes = vector(n, &mut left)?;
    let mut resources = vector(n, &mut left)?;
    let mut scopes = vector(n, &mut left)?;
    let mut strings = vector(2 * n, &mut left)?;
    let mut rows = vector(n, &mut left)?;
    for record in records {
        let Some(meta) = record.structural_log_metadata() else {
            rows.push(None);
            continue;
        };
        let body_id = match meta.body {
            None => ABSENT_LOG_BODY_ID,
            Some(TelemetryValue::String(s)) if s.as_ref() == record.structural_message() => {
                MESSAGE_LOG_BODY_ID
            }
            Some(body) => intern(&mut bodies, body) + LOG_BODY_DICTIONARY_ID_BASE,
        };
        rows.push(Some(PackedLogMetadataRow {
            observed_timestamp_delta: meta
                .observed_timestamp_unix_nanos
                .wrapping_sub(record.structural_timestamp_unix_nanos())
                as i64,
            body_id,
            attributes_id: intern(&mut attributes, meta.attributes),
            resource_id: intern(&mut resources, meta.resource),
            scope_id: intern(&mut scopes, meta.scope),
            severity_number: meta.severity_number,
            severity_text_id: string(&mut strings, meta.severity_text),
            dropped_attributes_count: meta.dropped_attributes_count,
            flags: meta.flags,
            trace_id: meta.trace_id,
            trace_id_from_fields: false,
            span_id: meta.span_id,
            span_id_from_fields: false,
            event_name_id: string(&mut strings, meta.event_name),
        }));
    }
    // MessagePack structs are positional. Match PackedLogMetadata's six
    // columns without copying the fields into its owned decoder types.
    let columns = (bodies, attributes, resources, scopes, strings, rows);
    let size = measure(&columns, left.min(MAX_TYPED_METADATA_BYTES)).map_err(|err| {
        if left < MAX_TYPED_METADATA_BYTES {
            EncodeError::workspace(err)
        } else {
            err.into()
        }
    })?;
    packed(&columns, size, &(size as u32).to_le_bytes(), left).map_err(EncodeError::workspace)
}

fn finish_lane(lane: &mut Vec<u8>, checkpoints: &[usize]) -> TelemetryResult<()> {
    let tail = seekable_directory(lane.len(), checkpoints, |word| {
        write_varint(word, lane);
        Ok(())
    })?;
    lane.extend_from_slice(&tail);
    Ok(())
}

pub(crate) fn encode<R: StructuralRecordView>(
    records: &[R],
    limit: usize,
) -> Result<(Vec<u8>, Vec<u8>), EncodeError> {
    // Retain the common admission limits on row, token and field complexity.
    // Independently prepay the actual buffers of the literal representation.
    encoder::metadata_room(records, limit)?;
    let n = records.len();
    let mut left = limit;
    let marks = n.div_ceil(SEEK_CHECKPOINT_INTERVAL);
    let directory = 24 + marks * 10;
    let mut bodies_size = directory;
    let mut fields_size = directory;
    let mut keys_size = 10usize;
    let mut pairs = 0usize;
    for r in records {
        #[cfg(feature = "eden-logger")]
        if let Some(slots) = r.structural_slots() {
            let mut end = 0;
            for slot in slots {
                if slot.start < end || r.structural_message().get(slot.clone()).is_none() {
                    return Err(
                        TelemetryError::InvalidBlockEncoding("invalid declared slot").into(),
                    );
                }
                end = slot.end;
            }
        }
        bodies_size = bodies_size.saturating_add(10 + r.structural_message().len());
        fields_size = fields_size.saturating_add(10);
        r.try_for_each_structural_field(|key, value| {
            keys_size = keys_size.saturating_add(11 + key.len());
            fields_size = fields_size.saturating_add(21 + value.len());
            pairs += 1;
            Ok(())
        })?;
    }
    let mut offsets = vector(n.saturating_mul(10), &mut left)?;
    let mut times = vector(n, &mut left)?;
    let mut bodies = vector(bodies_size, &mut left)?;
    let mut fields = vector(fields_size, &mut left)?;
    let mut keys = vector(keys_size, &mut left)?;
    let mut body_marks = vector(marks, &mut left)?;
    let mut field_marks = vector(marks, &mut left)?;
    // One membership word and the two single-ID columns, including the
    // encoder's temporary RLE run and the residual zero ID.
    left = left.checked_sub(128).ok_or(EncodeError::Capacity)?;
    let mut membership = MembershipFilter::new();
    write_varint(pairs as u64, &mut keys);
    let mut previous = 0;
    let mut key_id = 0;
    for (i, r) in records.iter().enumerate() {
        if i % SEEK_CHECKPOINT_INTERVAL == 0 {
            body_marks.push(bodies.len());
            field_marks.push(fields.len());
        }
        let offset = r.structural_offset().get();
        let delta = offset
            .checked_sub(previous)
            .ok_or(TelemetryError::InvalidBlockEncoding(
                "offsets must increase",
            ))?;
        previous = offset;
        write_varint(delta, &mut offsets);
        times.push(r.structural_timestamp_unix_nanos());
        let message = r.structural_message();
        append_bytes(&mut bodies, message.as_bytes())?;
        if message.is_ascii() {
            for term in message
                .split(|c: char| !c.is_ascii_alphanumeric())
                .filter(|t| !t.is_empty())
            {
                membership.insert_hash(hash_bytes(term.bytes().map(|b| b.to_ascii_lowercase())));
            }
        } else {
            // Unicode lowercase may expand or depend on adjacent characters.
            // Defer it to the exact reader instead of allocating folded text.
            membership.words.fill(u64::MAX);
        }
        write_varint(r.structural_field_count() as u64, &mut fields);
        r.try_for_each_structural_field(|key, value| {
            // A direct value requires a key ID but no value dictionary.
            append_bytes(&mut keys, key.as_bytes())?;
            write_varint(0, &mut keys);
            write_varint(key_id, &mut fields);
            key_id += 1;
            fields.push(DIRECT_ATTRIBUTE_VALUE);
            append_bytes(&mut fields, value.as_bytes())?;
            membership.insert_pair(key.as_bytes(), value.as_bytes());
            Ok(())
        })?;
    }
    finish_lane(&mut bodies, &body_marks)?;
    finish_lane(&mut fields, &field_marks)?;
    let ordered = times.is_sorted();
    let timestamps = numbers(&times, left).map_err(EncodeError::workspace)?;
    left -= timestamps.capacity();
    let mut index = vector(32, &mut left)?;
    let zero = PackedIdColumn {
        bits_per_id: 0,
        values: Vec::new(),
    };
    let count = u32::try_from(n).map_err(|_| EncodeError::FormatLimit)?;
    encode_packed_column(&zero, 1, count, ordered, &mut index)?;
    encode_optional_sorted_ids(&[0], 1, &mut index)?;
    encode_membership_filter(&membership, &mut index);
    write_varint(0, &mut index);
    encode_packed_column(&zero, 1, count, false, &mut index)?;
    write_varint(0, &mut index);

    let typed = metadata(records, left)?;
    left -= typed.capacity();
    let sections: [&[u8]; 8] = [
        &offsets,
        &timestamps,
        &[0],
        &bodies,
        &keys,
        &fields,
        &typed,
        &index,
    ];
    let size = sections.iter().fold(14usize, |sum, section| {
        sum.saturating_add(10).saturating_add(section.len())
    });
    let mut structural = vector(size, &mut left)?;
    structural.extend_from_slice(STRUCTURAL_BLOCK_MAGIC);
    write_varint(n as u64, &mut structural);
    for section in sections {
        append_bytes(&mut structural, section)?;
    }
    Ok((structural, index))
}
