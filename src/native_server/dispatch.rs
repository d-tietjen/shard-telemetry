use super::*;

pub(super) async fn dispatch(
    header: NativeFrameHeader,
    payload: Vec<u8>,
    payload_hash: blake3::Hash,
    store: Arc<DurableTelemetryStore>,
    config: &NativeServerConfig,
    read: Option<&BudgetedNativeRead>,
) -> NativeFrame {
    if is_native_query(header.opcode)
        && let Some(gate) = &config.request_gate
        && let Err(error) = gate.check_query()
    {
        return error_frame(header, NativeStatus::Unavailable, &error);
    }
    match header.opcode {
        NativeOpcode::ProviderStatus => {
            super::provider_status::dispatch_provider_status(header, payload, store, config, read)
                .await
        }
        NativeOpcode::Ping => ok_frame(header, payload),
        NativeOpcode::Describe => {
            if let Some(gate) = &config.request_gate
                && let Err(error) = gate.check()
            {
                return error_frame(header, NativeStatus::Unavailable, &error);
            }
            let mut capabilities = NativeCapabilities {
                protocol_version: 1,
                append_v1: true,
                logical_partitions: [
                    u16::try_from(store.telemetry_partition_count())
                        .expect("DurableTelemetryStore validates the v1 partition space"),
                    u16::try_from(store.telemetry_partition_count())
                        .expect("DurableTelemetryStore validates the v1 partition space"),
                    u16::try_from(store.telemetry_partition_count())
                        .expect("DurableTelemetryStore validates the v1 partition space"),
                ],
                query_logs: true,
                query_metrics: true,
                query_traces: true,
                query_series: false,
                append_queryable: config.wait_for_index,
            };
            if let Some(gate) = &config.request_gate {
                capabilities = gate.capabilities(capabilities);
            }
            let encoded = encode_native_capabilities(&capabilities).and_then(|value| {
                if payload == compact::PROBE && capabilities.append_v1 {
                    config.log_allowance(&store).offer(&value)
                } else {
                    Ok(value)
                }
            });
            match encoded {
                Ok(encoded)
                    if capabilities.query_logs
                        || capabilities.query_metrics
                        || capabilities.query_traces
                        || capabilities.query_series
                        || capabilities.append_queryable =>
                {
                    query_ok_frame(header, encoded, config)
                }
                Ok(encoded) => ok_frame(header, encoded),
                Err(error) => error_frame(header, NativeStatus::Internal, &error.to_string()),
            }
        }
        NativeOpcode::Authenticate => error_frame(
            header,
            NativeStatus::BadRequest,
            "connection is already authenticated",
        ),
        NativeOpcode::Append | NativeOpcode::AppendUntracked => {
            let runtime = config.production.clone();
            let ingest_permit = match runtime.as_ref() {
                Some(runtime) => match runtime.try_ingest(payload.len()) {
                    Some(permit) => Some(permit),
                    None if runtime.lifecycle().state() != ServiceState::Ready => {
                        return error_frame(
                            header,
                            NativeStatus::Unavailable,
                            "native ingestion is draining or unavailable",
                        );
                    }
                    None => {
                        return error_frame(
                            header,
                            NativeStatus::TooManyRequests,
                            "native ingest concurrency or rate limit exceeded",
                        );
                    }
                },
                None => None,
            };
            let source_bytes = payload.len();
            // The connection reader holds the additional expansion permit.
            // Keep the original frame hash as the durable idempotency digest.
            let (columns, payload) = if header.opcode == NativeOpcode::Append
                && payload.starts_with(compact::MAGIC)
            {
                let Some(deadline) = std::time::Instant::now().checked_add(config.write_timeout)
                else {
                    return error_frame(
                        header,
                        NativeStatus::BadRequest,
                        "invalid column deadline",
                    );
                };
                let converted = tokio::task::spawn_blocking(move || {
                    compact::ColumnBatch::parse(&payload)?.into_append(deadline)
                })
                .await;
                match converted {
                    Ok(Ok((batch, bytes))) => (Some(batch), bytes),
                    Ok(Err(error)) => {
                        return error_frame(header, NativeStatus::BadRequest, &error.to_string());
                    }
                    Err(_) => {
                        return error_frame(
                            header,
                            NativeStatus::Internal,
                            "log page conversion failed",
                        );
                    }
                }
            } else {
                (None, payload)
            };
            if columns.is_none() && !is_native_telemetry_batch(&payload) {
                return error_frame(
                    header,
                    NativeStatus::BadRequest,
                    "native append requires the signal-aware STB1 payload",
                );
            }
            let retryable = header.opcode == NativeOpcode::Append;
            let multi_partition_untracked = !retryable
                && payload.len() >= 6
                && u16::from_le_bytes([payload[4], payload[5]]) > 1;
            let validated = if config.request_gate.is_some() || columns.is_some() {
                let (telemetry_batch, wire_ranges) = if let Some(batch) = columns {
                    // The page worker produced one verified STEL allocation.
                    // Send it straight to storage without building a second
                    // transport envelope or repeating its checksum.
                    (batch, vec![(0..payload.len(), None)])
                } else if retryable {
                    let (batch, envelope_range) =
                        match NativeTelemetryBatch::decode_native_append_with_envelope_range(
                            &payload,
                        ) {
                            Ok(batch) => batch,
                            Err(error) => {
                                return error_frame(
                                    header,
                                    NativeStatus::BadRequest,
                                    &error.to_string(),
                                );
                            }
                        };
                    (batch, vec![(envelope_range, None)])
                } else {
                    match NativeTelemetryBatch::decode_with_envelope_ranges(&payload) {
                        Ok(batch) => batch,
                        Err(error) => {
                            return error_frame(
                                header,
                                NativeStatus::BadRequest,
                                &error.to_string(),
                            );
                        }
                    }
                };
                if let Some(gate) = &config.request_gate
                    && let Err(error) = gate.check_partitions(&telemetry_batch.partitions)
                {
                    return error_frame(header, NativeStatus::Unavailable, &error);
                }
                if telemetry_batch.partitions.windows(2).any(|partitions| {
                    partitions[0].envelope.tenant != partitions[1].envelope.tenant
                }) {
                    return error_frame(
                        header,
                        NativeStatus::BadRequest,
                        "native telemetry batch must contain one tenant",
                    );
                }
                ValidatedNativeAppend::Owned {
                    batch: telemetry_batch,
                    wire_ranges,
                }
            } else if multi_partition_untracked {
                let (views, wire_ranges) =
                    match NativeTelemetryBatch::decode_native_append_views_with_ranges(&payload) {
                        Ok(views) => views,
                        Err(error) => {
                            return error_frame(
                                header,
                                NativeStatus::BadRequest,
                                &error.to_string(),
                            );
                        }
                    };
                if views.is_empty() {
                    return error_frame(
                        header,
                        NativeStatus::BadRequest,
                        "native telemetry batch requires at least one partition",
                    );
                }
                if views
                    .windows(2)
                    .any(|partitions| partitions[0].tenant != partitions[1].tenant)
                {
                    return error_frame(
                        header,
                        NativeStatus::BadRequest,
                        "native telemetry batch must contain one tenant",
                    );
                }
                let partitions: Vec<NativeEncodedPartitionAppend> = views
                    .into_iter()
                    .zip(wire_ranges)
                    .map(
                        |(view, (envelope_range, transient_range))| NativeEncodedPartitionAppend {
                            topic_partition: view.topic_partition,
                            tenant: Arc::from(view.tenant),
                            item_count: view.item_count,
                            envelope_range,
                            transient_range,
                        },
                    )
                    .collect();
                ValidatedNativeAppend::BorrowedMany { partitions }
            } else {
                let (view, envelope_range, transient_range) =
                    match NativeTelemetryBatch::decode_native_append_view_with_ranges(&payload) {
                        Ok(view) => view,
                        Err(error) => {
                            return error_frame(
                                header,
                                NativeStatus::BadRequest,
                                &error.to_string(),
                            );
                        }
                    };
                ValidatedNativeAppend::Borrowed {
                    topic_partition: view.topic_partition,
                    tenant: Arc::from(view.tenant),
                    item_count: view.item_count,
                    envelope_range,
                    transient_range,
                }
            };
            let tenant = match &validated {
                ValidatedNativeAppend::Owned { batch, .. } => {
                    Arc::clone(&batch.partitions[0].envelope.tenant)
                }
                ValidatedNativeAppend::Borrowed { tenant, .. } => Arc::clone(tenant),
                ValidatedNativeAppend::BorrowedMany { partitions } => {
                    Arc::clone(&partitions[0].tenant)
                }
            };
            if let Some(runtime) = &runtime
                && tenant.as_ref() != runtime.tenant()
            {
                return error_frame(
                    header,
                    NativeStatus::Unauthorized,
                    "native telemetry tenant does not match the authenticated tenant",
                );
            }
            let wait_for_index = config.wait_for_index;
            let payload_digest = retryable.then(|| payload_hash.to_hex().to_string());
            let wire = Bytes::from(payload);
            let retry_id = header.request_id;
            let append_result = match validated {
                ValidatedNativeAppend::Owned { batch, wire_ranges } => {
                    let records = batch
                        .partitions
                        .iter()
                        .map(|partition| partition.envelope.item_count as usize)
                        .sum::<usize>();
                    tokio::task::spawn_blocking(move || {
                        let result = if retryable {
                            let encoded_envelope = wire.slice(
                                wire_ranges
                                    .first()
                                    .expect("retryable native append has one range")
                                    .0
                                    .clone(),
                            );
                            store
                                .append_validated_telemetry_batch_with_retry_id_and_encoded_envelope(
                                    &batch,
                                    encoded_envelope,
                                    wait_for_index,
                                    retry_id,
                                    payload_digest.expect("retryable native append has a digest"),
                                )
                        } else {
                            store.append_validated_telemetry_batch_with_encoded_envelopes(
                                &batch,
                                wire,
                                &wire_ranges,
                                wait_for_index,
                            )
                        }
                            .and_then(|ack| {
                                ack.encode()
                                    .map(|encoded| (encoded, records))
                                    .map_err(|error| LokiApiError::internal(error.to_string()))
                            });
                        drop(ingest_permit);
                        result
                    })
                    .await
                }
                ValidatedNativeAppend::Borrowed {
                    topic_partition,
                    item_count,
                    envelope_range,
                    transient_range,
                    ..
                } => {
                    let encoded_envelope = wire.slice(envelope_range);
                    let transient_context = transient_range.map(|range| wire.slice(range));
                    tokio::task::spawn_blocking(move || {
                        let result = if retryable {
                            store
                                .append_validated_native_metadata_with_retry_id_and_encoded_envelope(
                                    topic_partition,
                                    item_count,
                                    encoded_envelope,
                                    transient_context,
                                    wait_for_index,
                                    retry_id,
                                    payload_digest.expect("retryable native append has a digest"),
                                )
                        } else {
                            store.append_validated_native_metadata_with_encoded_envelope(
                                topic_partition,
                                item_count,
                                encoded_envelope,
                                transient_context,
                                wait_for_index,
                            )
                        }
                            .and_then(|ack| {
                                ack.encode()
                                    .map(|encoded| (encoded, item_count as usize))
                                    .map_err(|error| LokiApiError::internal(error.to_string()))
                            });
                        drop(ingest_permit);
                        result
                    })
                    .await
                }
                ValidatedNativeAppend::BorrowedMany { partitions } => {
                    let records = partitions
                        .iter()
                        .map(|partition| partition.item_count as usize)
                        .sum::<usize>();
                    tokio::task::spawn_blocking(move || {
                        let result = store
                            .append_validated_native_metadata_with_encoded_envelopes(
                                &partitions,
                                wire,
                                wait_for_index,
                            )
                            .and_then(|ack| {
                                ack.encode()
                                    .map(|encoded| (encoded, records))
                                    .map_err(|error| LokiApiError::internal(error.to_string()))
                            });
                        drop(ingest_permit);
                        result
                    })
                    .await
                }
            };
            match append_result {
                Ok(Ok((ack, records))) => {
                    if let Some(runtime) = &config.production {
                        runtime.record_ingest(source_bytes, records);
                    }
                    ok_frame(header, ack)
                }
                Ok(Err(error)) => store_error_frame(header, error),
                Err(error) => error_frame(
                    header,
                    NativeStatus::Internal,
                    &format!("native append worker failed: {error}"),
                ),
            }
        }
        NativeOpcode::Query => {
            let query_permit = match query_permit(header, config, read) {
                Ok(permit) => permit,
                Err(frame) => return frame,
            };
            let query = match decode_native_query(&payload) {
                Ok(query) => query,
                Err(error) => {
                    return error_frame(header, NativeStatus::BadRequest, &error.to_string());
                }
            };
            if config
                .production
                .as_ref()
                .is_some_and(|runtime| query.tenant != runtime.tenant())
            {
                return error_frame(
                    header,
                    NativeStatus::Unauthorized,
                    "native query tenant does not match the authenticated tenant",
                );
            }
            drop(payload);
            let tenant = query.tenant.clone();
            let maximum = read.map(BudgetedNativeRead::response_payload_limit);
            let work = move || {
                let projected = store
                    .query_native_projected(&query)
                    .map_err(|error| store_error_frame(header, error))?;
                let encoded = match (projected, maximum) {
                    (Some(matches), Some(maximum)) => {
                        encode_native_log_query_matches_with_limit(&tenant, matches, Some(maximum))
                    }
                    (Some(matches), None) => {
                        encode_native_log_query_matches(&tenant, matches).map_err(Into::into)
                    }
                    (None, maximum) => {
                        let entries = store
                            .query_native(&query)
                            .map_err(|error| store_error_frame(header, error))?;
                        encode_native_log_query_result_with_limit(&tenant, entries, maximum)
                    }
                };
                encoded.map_err(|error| encoding_error_frame(header, error))
            };
            let limits = QueryWorkerMessages {
                timeout: "native query deadline exceeded",
                worker: "native query",
            };
            match execute_query_worker(header, config, read, query_permit, limits, work).await {
                Ok(encoded) => query_ok_frame(header, encoded, config),
                Err(frame) => frame,
            }
        }
        NativeOpcode::QueryLogsPage => {
            let query_permit = match query_permit(header, config, read) {
                Ok(permit) => permit,
                Err(frame) => return frame,
            };
            let query = match crate::decode_native_log_page_query(&payload) {
                Ok(query) => query,
                Err(error) => {
                    return error_frame(header, NativeStatus::BadRequest, &error.to_string());
                }
            };
            if config
                .production
                .as_ref()
                .is_some_and(|runtime| query.query.tenant != runtime.tenant())
            {
                return error_frame(
                    header,
                    NativeStatus::Unauthorized,
                    "native query tenant does not match the authenticated tenant",
                );
            }
            drop(payload);
            let maximum = read.map(BudgetedNativeRead::response_payload_limit);
            if maximum.is_some_and(|maximum| query.max_bytes as usize > maximum) {
                return error_frame(
                    header,
                    NativeStatus::TooManyRequests,
                    "native page exceeds the admitted response byte limit",
                );
            }
            let work = move || {
                let page = store
                    .query_native_page(&query)
                    .map_err(|error| store_error_frame(header, error))?;
                let encoded = match maximum {
                    Some(maximum) => {
                        crate::native_log_page::encode_native_log_query_page_with_limit(
                            &page, maximum,
                        )
                    }
                    None => crate::encode_native_log_query_page(page).map_err(Into::into),
                };
                encoded.map_err(|error| encoding_error_frame(header, error))
            };
            let limits = QueryWorkerMessages {
                timeout: "native query deadline exceeded",
                worker: "native query",
            };
            match execute_query_worker(header, config, read, query_permit, limits, work).await {
                Ok(encoded) => query_ok_frame(header, encoded, config),
                Err(frame) => frame,
            }
        }
        NativeOpcode::QueryMetrics => {
            let query_permit = match query_permit(header, config, read) {
                Ok(permit) => permit,
                Err(frame) => return frame,
            };
            let query = match decode_native_metric_query(&payload) {
                Ok(query) => query,
                Err(error) => {
                    return error_frame(header, NativeStatus::BadRequest, &error.to_string());
                }
            };
            if config
                .production
                .as_ref()
                .is_some_and(|runtime| query.tenant.as_ref() != runtime.tenant())
            {
                return error_frame(
                    header,
                    NativeStatus::Unauthorized,
                    "native metric query tenant does not match the authenticated tenant",
                );
            }
            drop(payload);
            let work = move || {
                store
                    .query_metrics(&query)
                    .map_err(|error| store_error_frame(header, error))
            };
            let limits = QueryWorkerMessages {
                timeout: "native metric query deadline exceeded",
                worker: "native metric query",
            };
            match execute_query_worker(header, config, read, query_permit, limits, work).await {
                Ok(points) => {
                    let encoded = match read {
                        Some(read) => encode_native_metric_query_result_with_limit(
                            &points,
                            read.response_payload_limit(),
                        ),
                        None => encode_native_metric_query_result(&points).map_err(Into::into),
                    };
                    encoded_query_frame(header, config, encoded)
                }
                Err(frame) => frame,
            }
        }
        NativeOpcode::QueryTraces => {
            let query_permit = match query_permit(header, config, read) {
                Ok(permit) => permit,
                Err(frame) => return frame,
            };
            let query = match decode_native_trace_query(&payload) {
                Ok(query) => query,
                Err(error) => {
                    return error_frame(header, NativeStatus::BadRequest, &error.to_string());
                }
            };
            if config
                .production
                .as_ref()
                .is_some_and(|runtime| query.tenant.as_ref() != runtime.tenant())
            {
                return error_frame(
                    header,
                    NativeStatus::Unauthorized,
                    "native trace query tenant does not match the authenticated tenant",
                );
            }
            drop(payload);
            let work = move || {
                store
                    .query_traces(&query)
                    .map_err(|error| store_error_frame(header, error))
            };
            let limits = QueryWorkerMessages {
                timeout: "native trace query deadline exceeded",
                worker: "native trace query",
            };
            match execute_query_worker(header, config, read, query_permit, limits, work).await {
                Ok(spans) => {
                    let encoded = match read {
                        Some(read) => encode_native_trace_query_result_with_limit(
                            &spans,
                            read.response_payload_limit(),
                        ),
                        None => encode_native_trace_query_result(&spans).map_err(Into::into),
                    };
                    encoded_query_frame(header, config, encoded)
                }
                Err(frame) => frame,
            }
        }
    }
}

pub(super) fn is_native_query(opcode: NativeOpcode) -> bool {
    matches!(
        opcode,
        NativeOpcode::Query
            | NativeOpcode::QueryLogsPage
            | NativeOpcode::QueryMetrics
            | NativeOpcode::QueryTraces
            | NativeOpcode::ProviderStatus
    )
}

pub(super) fn query_refusal_status(runtime: &ProductionRuntime) -> NativeStatus {
    if matches!(
        runtime.lifecycle().state(),
        ServiceState::Starting | ServiceState::Stopping | ServiceState::Failed
    ) {
        NativeStatus::Unavailable
    } else {
        NativeStatus::TooManyRequests
    }
}

pub(super) fn query_permit(
    header: NativeFrameHeader,
    config: &NativeServerConfig,
    read: Option<&BudgetedNativeRead>,
) -> Result<Option<OwnedSemaphorePermit>, NativeFrame> {
    let Some(runtime) = &config.production else {
        return Ok(None);
    };
    if read.is_some() {
        runtime.record_query();
        return Ok(None);
    }
    if let Some(permit) = runtime.try_query() {
        runtime.record_query();
        return Ok(Some(permit));
    }
    let status = query_refusal_status(runtime);
    let message = if status == NativeStatus::Unavailable {
        if header.opcode == NativeOpcode::ProviderStatus {
            "native status service is unavailable"
        } else {
            "native query service is unavailable"
        }
    } else {
        "native query concurrency limit exceeded"
    };
    Err(error_frame(header, status, message))
}

pub(super) struct QueryWorkerMessages {
    pub(super) timeout: &'static str,
    pub(super) worker: &'static str,
}

pub(super) async fn execute_query_worker<T: Send + 'static>(
    header: NativeFrameHeader,
    config: &NativeServerConfig,
    read: Option<&BudgetedNativeRead>,
    legacy_permit: Option<OwnedSemaphorePermit>,
    messages: QueryWorkerMessages,
    work: impl FnOnce() -> Result<T, NativeFrame> + Send + 'static,
) -> Result<T, NativeFrame> {
    let result = if let Some(read) = read {
        if std::time::Instant::now() >= read.admission.deadline() {
            Err(ReadExecutionError::Deadline)
        } else {
            ReadAdmission::spawn_blocking(Some(&read.admission), work).await
        }
    } else {
        let worker = tokio::task::spawn_blocking(move || {
            let _permit = legacy_permit;
            work()
        });
        match &config.production {
            Some(runtime) => match tokio::time::timeout(runtime.query_timeout(), worker).await {
                Ok(result) => result.map_err(ReadExecutionError::Worker),
                Err(_) => Err(ReadExecutionError::Deadline),
            },
            None => worker.await.map_err(ReadExecutionError::Worker),
        }
    };
    match result {
        Ok(response) => response,
        Err(ReadExecutionError::Deadline) => {
            Err(error_frame(header, NativeStatus::Timeout, messages.timeout))
        }
        Err(ReadExecutionError::Worker(error)) => Err(error_frame(
            header,
            NativeStatus::Internal,
            &format!("{} worker failed: {error}", messages.worker),
        )),
    }
}

fn encoded_query_frame(
    header: NativeFrameHeader,
    config: &NativeServerConfig,
    encoded: Result<Vec<u8>, NativeResponseEncodingError>,
) -> NativeFrame {
    match encoded {
        Ok(payload) => query_ok_frame(header, payload, config),
        Err(error) => encoding_error_frame(header, error),
    }
}

pub(super) fn encoding_error_frame(
    header: NativeFrameHeader,
    error: NativeResponseEncodingError,
) -> NativeFrame {
    let status = match &error {
        NativeResponseEncodingError::Capacity => NativeStatus::TooManyRequests,
        NativeResponseEncodingError::Protocol(_) => NativeStatus::Internal,
    };
    error_frame(header, status, &error.into_protocol().to_string())
}

// All callers supply a successfully encoded query-bearing response. Keep the
// original product gate and check it again only after actual execution/encoding.
pub(super) fn query_ok_frame(
    header: NativeFrameHeader,
    payload: Vec<u8>,
    config: &NativeServerConfig,
) -> NativeFrame {
    #[cfg(test)]
    super::response_qualification::encoded_response(header.opcode, &payload);
    if let Some(gate) = &config.request_gate
        && let Err(error) = gate.check_query()
    {
        return error_frame(header, NativeStatus::Unavailable, &error);
    }
    ok_frame(header, payload)
}

pub(super) fn ok_frame(header: NativeFrameHeader, payload: Vec<u8>) -> NativeFrame {
    NativeFrame::response(header.opcode, header.request_id, NativeStatus::Ok, payload)
        .expect("bounded request produced a bounded response")
}

pub(super) fn store_error_frame(header: NativeFrameHeader, error: LokiApiError) -> NativeFrame {
    let status = match error.status() {
        axum::http::StatusCode::BAD_REQUEST => NativeStatus::BadRequest,
        axum::http::StatusCode::UNAUTHORIZED | axum::http::StatusCode::FORBIDDEN => {
            NativeStatus::Unauthorized
        }
        axum::http::StatusCode::SERVICE_UNAVAILABLE => NativeStatus::Unavailable,
        axum::http::StatusCode::TOO_MANY_REQUESTS => NativeStatus::TooManyRequests,
        axum::http::StatusCode::REQUEST_TIMEOUT | axum::http::StatusCode::GATEWAY_TIMEOUT => {
            NativeStatus::Timeout
        }
        _ => NativeStatus::Internal,
    };
    error_frame(header, status, &error.to_string())
}

pub(super) fn error_frame(
    header: NativeFrameHeader,
    status: NativeStatus,
    message: &str,
) -> NativeFrame {
    let mut payload = message.as_bytes();
    if payload.len() > 4_096 {
        payload = &payload[..4_096];
    }
    NativeFrame::response(header.opcode, header.request_id, status, payload.to_vec())
        .expect("error payload is bounded")
}

pub(super) fn invalid_data(error: impl std::fmt::Display) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, error.to_string())
}
