use super::*;

#[derive(Debug, Deserialize)]
pub(super) struct JsonPushRequest {
    pub(super) streams: Vec<JsonPushStream>,
}

#[derive(Debug, Deserialize)]
pub(super) struct JsonPushStream {
    stream: BTreeMap<String, String>,
    values: Vec<Vec<Value>>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ProtoPushRequest {
    #[prost(message, repeated, tag = "1")]
    pub(super) streams: Vec<ProtoStream>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ProtoStream {
    #[prost(string, tag = "1")]
    pub(super) labels: String,
    #[prost(message, repeated, tag = "2")]
    pub(super) entries: Vec<ProtoEntry>,
    #[prost(uint64, tag = "3")]
    pub(super) hash: u64,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ProtoEntry {
    #[prost(message, optional, tag = "1")]
    pub(super) timestamp: Option<prost_types::Timestamp>,
    #[prost(string, tag = "2")]
    pub(super) line: String,
    #[prost(message, repeated, tag = "3")]
    pub(super) structured_metadata: Vec<ProtoLabelPair>,
    #[prost(message, repeated, tag = "4")]
    pub(super) parsed: Vec<ProtoLabelPair>,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct ProtoLabelPair {
    #[prost(string, tag = "1")]
    pub(super) name: String,
    #[prost(string, tag = "2")]
    pub(super) value: String,
}

struct PushExpansion {
    remaining: usize,
}

impl PushExpansion {
    fn charge(&mut self, bytes: usize) -> Result<(), LokiApiError> {
        self.remaining = self
            .remaining
            .checked_sub(bytes)
            .ok_or_else(|| LokiApiError {
                committed_source: None,
                object_writer_startup: None,
                status: StatusCode::PAYLOAD_TOO_LARGE,
                message: "expanded Loki push exceeds the configured request limit".into(),
            })?;
        Ok(())
    }

    fn charge_stream(
        &mut self,
        labels: &BTreeMap<String, String>,
        rows: usize,
    ) -> Result<(), LokiApiError> {
        let labels = labels
            .iter()
            .fold(map_allocation(labels.len()), |bytes, (key, value)| {
                bytes.saturating_add(key.len()).saturating_add(value.len())
            });
        // Account for spare Vec capacity and the line's allocation as well as the row.
        let row = 2 * std::mem::size_of::<LokiEntry>() + 32;
        self.charge(rows.saturating_mul(row.saturating_add(labels)))
    }
}

fn map_allocation(pairs: usize) -> usize {
    if pairs == 0 {
        return 0;
    }
    // Allow a whole B-tree node for a small map and spare node slots, pointers,
    // and allocation overhead as more pairs are added.
    const ROOT: usize =
        12 * std::mem::size_of::<(String, String)>() + 16 * std::mem::size_of::<usize>();
    const PAIR: usize =
        2 * std::mem::size_of::<(String, String)>() + 4 * std::mem::size_of::<usize>();
    ROOT.saturating_add(pairs.saturating_mul(PAIR))
}

pub(super) async fn push_logs(
    State(state): State<ApiState>,
    buffer: Option<axum::Extension<crate::production::IngestBufferAdmission>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, LokiApiError> {
    let source_bytes = body.len();
    let ingest_permit = production_ingest_permit(&state, source_bytes)?;
    let tenant = tenant(&headers, &state.config);
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default();
    let json = content_type.starts_with("application/json");
    let store = Arc::clone(&state.store);
    let durable_tenant = tenant.clone();
    let request_limit = state.config.max_request_bytes;
    let (entries, _staging) = tokio::task::spawn_blocking(move || {
        // A reserved ingress slot covers the normalized rows and the copy for
        // the store as well as the independently limited wire/decoded input.
        let expansion = buffer.as_ref().map(|_| PushExpansion {
            remaining: request_limit,
        });
        let _admission = ingest_permit;
        let entries = if json {
            decode_json_push_with_limit(&body, expansion)?
        } else {
            if expansion.is_some()
                && snap::raw::decompress_len(&body).is_ok_and(|len| len > request_limit)
            {
                return Err(LokiApiError::bad_request(
                    "decompressed push exceeds the configured request limit",
                ));
            }
            decode_protobuf_push(&body, expansion)?
        };
        store.push(&durable_tenant, entries.clone())?;
        Ok::<_, LokiApiError>((entries, buffer))
    })
    .await
    .map_err(|error| LokiApiError::internal(format!("ingest worker failed: {error}")))??;
    if let Some(runtime) = &state.production {
        runtime.record_ingest(source_bytes, entries.len());
    }
    state.publish_live_push(tenant, entries);
    Ok(StatusCode::NO_CONTENT)
}

#[cfg(test)]
pub(super) fn decode_json_push(body: &[u8]) -> Result<Vec<LokiEntry>, LokiApiError> {
    decode_json_push_with_limit(body, None)
}

fn decode_json_push_with_limit(
    body: &[u8],
    mut expansion: Option<PushExpansion>,
) -> Result<Vec<LokiEntry>, LokiApiError> {
    let request: JsonPushRequest = serde_json::from_slice(body)
        .map_err(|error| LokiApiError::bad_request(format!("invalid push JSON: {error}")))?;
    let mut entries = Vec::new();
    for stream in request.streams {
        validate_labels(&stream.stream)?;
        let labels = normalize_stream_labels(stream.stream);
        if let Some(expansion) = expansion.as_mut() {
            expansion.charge_stream(&labels, stream.values.len())?;
        }
        for value in stream.values {
            if !(2..=3).contains(&value.len()) {
                return Err(LokiApiError::bad_request(
                    "push value must contain timestamp, line, and optional metadata",
                ));
            }
            let timestamp = value[0]
                .as_str()
                .ok_or_else(|| LokiApiError::bad_request("push timestamp must be a string"))?
                .parse::<i64>()
                .map_err(|_| LokiApiError::bad_request("push timestamp is not an integer"))?;
            let line = value[1]
                .as_str()
                .ok_or_else(|| LokiApiError::bad_request("push line must be a string"))?;
            if let Some(expansion) = expansion.as_mut() {
                expansion.charge(line.len())?;
            }
            let metadata = value
                .get(2)
                .map(|value| parse_metadata(value, expansion.as_mut()))
                .transpose()?
                .unwrap_or_default();
            entries.push(LokiEntry {
                timestamp_unix_nanos: timestamp,
                labels: labels.clone(),
                line: line.to_owned(),
                structured_metadata: metadata,
            });
        }
    }
    Ok(entries)
}

#[cfg(test)]
pub(super) fn decode_snappy_push(body: &[u8]) -> Result<Vec<LokiEntry>, LokiApiError> {
    decode_protobuf_push(body, None)
}

fn decode_protobuf_push(
    body: &[u8],
    mut expansion: Option<PushExpansion>,
) -> Result<Vec<LokiEntry>, LokiApiError> {
    let decoded = snap::raw::Decoder::new()
        .decompress_vec(body)
        .map_err(|error| LokiApiError::bad_request(format!("invalid Snappy payload: {error}")))?;
    let request = ProtoPushRequest::decode(decoded.as_slice())
        .map_err(|error| LokiApiError::bad_request(format!("invalid push protobuf: {error}")))?;
    let mut entries = Vec::new();
    for stream in request.streams {
        let labels = normalize_stream_labels(parse_label_set(&stream.labels)?);
        if let Some(expansion) = expansion.as_mut() {
            expansion.charge_stream(&labels, stream.entries.len())?;
        }
        for entry in stream.entries {
            let timestamp = entry
                .timestamp
                .ok_or_else(|| LokiApiError::bad_request("push entry has no timestamp"))?;
            let nanos = timestamp
                .seconds
                .checked_mul(1_000_000_000)
                .and_then(|seconds| seconds.checked_add(i64::from(timestamp.nanos)))
                .ok_or_else(|| LokiApiError::bad_request("push timestamp is out of range"))?;
            if let Some(expansion) = expansion.as_mut() {
                let bytes = entry.structured_metadata.iter().fold(
                    map_allocation(entry.structured_metadata.len())
                        .saturating_add(entry.line.len()),
                    |bytes, pair| {
                        bytes
                            .saturating_add(pair.name.len())
                            .saturating_add(pair.value.len())
                    },
                );
                expansion.charge(bytes)?;
            }
            entries.push(LokiEntry {
                timestamp_unix_nanos: nanos,
                labels: labels.clone(),
                line: entry.line,
                structured_metadata: entry
                    .structured_metadata
                    .into_iter()
                    .map(|pair| (pair.name, pair.value))
                    .collect(),
            });
        }
    }
    Ok(entries)
}

fn parse_metadata(
    value: &Value,
    expansion: Option<&mut PushExpansion>,
) -> Result<BTreeMap<String, String>, LokiApiError> {
    let object = value
        .as_object()
        .ok_or_else(|| LokiApiError::bad_request("structured metadata must be an object"))?;
    if let Some(expansion) = expansion {
        let bytes = object
            .iter()
            .fold(map_allocation(object.len()), |bytes, (key, value)| {
                bytes
                    .saturating_add(key.len())
                    .saturating_add(value.as_str().map_or(0, str::len))
            });
        expansion.charge(bytes)?;
    }
    object
        .iter()
        .map(|(key, value)| {
            value
                .as_str()
                .map(|value| (key.clone(), value.to_owned()))
                .ok_or_else(|| {
                    LokiApiError::bad_request("structured metadata values must be strings")
                })
        })
        .collect()
}

pub(super) async fn push_otlp(
    State(state): State<ApiState>,
    buffer: Option<axum::Extension<crate::production::IngestBufferAdmission>>,
    headers: HeaderMap,
    body: Bytes,
) -> Result<StatusCode, LokiApiError> {
    let source_bytes = body.len();
    let ingest_permit = production_ingest_permit(&state, source_bytes)?;
    let tenant = tenant(&headers, &state.config);
    let store = Arc::clone(&state.store);
    let durable_tenant = tenant.clone();
    let (entries, _staging) = tokio::task::spawn_blocking(move || {
        let _admission = ingest_permit;
        let events = crate::OtlpLogDecoder
            .decode(&body)
            .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        let entries = events
            .into_iter()
            .map(|event| {
                let mut labels = BTreeMap::new();
                let mut structured_metadata = BTreeMap::new();
                for field in event.fields.iter() {
                    let key = field.key.to_string();
                    let value = field.value.to_string();
                    if key == "service.name" || key == "resource.service.name" {
                        labels.insert("service_name".to_owned(), value);
                    } else {
                        structured_metadata.insert(normalize_otlp_name(&key), value);
                    }
                }
                LokiEntry {
                    timestamp_unix_nanos: event.timestamp_unix_nanos.min(i64::MAX as u64) as i64,
                    labels: normalize_stream_labels(labels),
                    line: event.message.to_string(),
                    structured_metadata,
                }
            })
            .collect::<Vec<_>>();
        store.push(&durable_tenant, entries.clone())?;
        Ok::<_, LokiApiError>((entries, buffer))
    })
    .await
    .map_err(|error| LokiApiError::internal(format!("OTLP ingest worker failed: {error}")))??;
    if let Some(runtime) = &state.production {
        runtime.record_ingest(source_bytes, entries.len());
    }
    state.publish_live_push(tenant, entries);
    Ok(StatusCode::OK)
}

pub(super) fn production_ingest_permit(
    state: &ApiState,
    source_bytes: usize,
) -> Result<Option<tokio::sync::OwnedSemaphorePermit>, LokiApiError> {
    let Some(runtime) = &state.production else {
        return Ok(None);
    };
    runtime.try_ingest(source_bytes).map(Some).ok_or_else(|| {
        if runtime.lifecycle().state() != ServiceState::Ready {
            LokiApiError::unavailable("ingestion is draining or unavailable")
        } else {
            LokiApiError::too_many_requests("ingest concurrency or rate limit exceeded")
        }
    })
}

pub(super) fn normalize_otlp_name(name: &str) -> String {
    name.chars()
        .map(|character| {
            if character.is_ascii_alphanumeric() || character == '_' {
                character
            } else {
                '_'
            }
        })
        .collect()
}
