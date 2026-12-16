use super::*;

mod ordered_rows;
mod pages;
mod ranked;
mod scan_readers;
use ordered_rows::OrderedLogRows;
use pages::Page;
pub(super) use scan_readers::ScanReaders;

/// Build a residual projection once per join. The scan already checked the
/// normalized fields. A typed predicate can still disagree with them, and
/// evaluating it needs neither a JSON body nor attribute fingerprints.
fn trace_filter_columns(request: &AnalyticsScanRequest) -> Vec<crate::AnalyticsColumn> {
    use crate::AnalyticsColumn as Column;

    let fields = analytics_predicate_needs_structural_fields(&request.predicate);
    if !fields
        && request.attributes.is_empty()
        && request.resource_attributes.is_empty()
        && request.scope_attributes.is_empty()
        && request.series_id.is_none()
        && request.name.is_none()
    {
        return Vec::new();
    }
    let mut columns = Vec::with_capacity(10);
    columns.push(Column::Message);
    for (column, needed) in [
        (Column::TraceId, request.trace_id.is_some()),
        (Column::SpanId, request.span_id.is_some()),
        (Column::SeverityNumber, fields),
        (Column::SeverityText, fields),
        (Column::Labels, fields || !request.labels.is_empty()),
        (Column::Metadata, fields || !request.metadata.is_empty()),
        (Column::Attributes, fields || !request.attributes.is_empty()),
        (
            Column::ResourceAttributes,
            fields || !request.resource_attributes.is_empty(),
        ),
        (
            Column::ScopeAttributes,
            fields || !request.scope_attributes.is_empty(),
        ),
    ] {
        if needed {
            columns.push(column);
        }
    }
    columns
}

impl DurableTelemetryStore {
    fn query_loki_range(
        &self,
        tenant: &str,
        selector: &crate::loki_api::LogSelector,
        start_timestamp_unix_nanos: i64,
        end_timestamp_unix_nanos: i64,
        limit: usize,
        newest_first: bool,
    ) -> Result<LokiQueryResult, LokiApiError> {
        if limit == 0 || end_timestamp_unix_nanos < 0 {
            return Ok(LokiQueryResult::default());
        }
        let start = u64::try_from(start_timestamp_unix_nanos).unwrap_or_default();
        // Loki range bounds are inclusive. The native log query uses an
        // exclusive upper bound, so widen the converted end by one tick.
        let end = u64::try_from(end_timestamp_unix_nanos)
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        let start = self.retained_query_start(Some(start));
        let partitions = self.log_partitions_in(tenant, start, Some(end))?;
        if partitions.is_empty() {
            return Ok(LokiQueryResult::default());
        }
        let delete_requests = self.deletes.list(tenant)?;
        let exact_selector = selector.is_exact_label_only();
        let bounded_candidates = exact_selector && delete_requests.is_empty();
        let indexed_line_predicate = selector.indexed_line_predicate();
        let mut per_partition_limit = limit.div_ceil(partitions.len()).max(1);
        let mut lines_processed = 0usize;
        let mut bytes_processed = 0usize;
        loop {
            let queries = partitions
                .iter()
                .copied()
                .map(|partition| {
                    let mut query = LogQuery::new(partition)
                        .sort_by_timestamp()
                        .with_field(TENANT_FIELD, tenant);
                    if bounded_candidates {
                        query = query.with_limit(per_partition_limit);
                    }
                    query.start_timestamp_unix_nanos = start;
                    query.end_timestamp_unix_nanos = Some(end);
                    if newest_first {
                        query = query.newest_first();
                    }
                    for (key, value) in selector.exact_label_matchers() {
                        query = query.with_field(format!("{LABEL_PREFIX}{key}"), value);
                    }
                    if let Some(predicate) = &indexed_line_predicate {
                        query = query.with_predicate(predicate.clone());
                    }
                    query
                })
                .collect::<Vec<_>>();
            let partition_matches = self
                .service
                .query_partitions_projected_each_with_fields(&queries, false, true)
                .map_err(|error| LokiApiError::internal(error.to_string()))?;
            let saturated = bounded_candidates
                && partition_matches
                    .iter()
                    .any(|matches| matches.len() >= per_partition_limit);
            let matches = partition_matches.into_iter().flatten().inspect(|matched| {
                lines_processed = lines_processed.saturating_add(1);
                bytes_processed = bytes_processed.saturating_add(matched.record.message.len());
            });
            let mut entries = matches
                .map(log_match_to_entry)
                .collect::<Result<Vec<_>, _>>()?;
            if !delete_requests.is_empty() {
                apply_logical_deletes(&mut entries, &delete_requests)?;
            }
            let mut entries = if exact_selector {
                entries
            } else {
                entries
                    .into_iter()
                    .filter_map(|entry| selector.process(entry))
                    .collect::<Vec<_>>()
            };
            entries.sort_unstable_by_key(|entry| entry.timestamp_unix_nanos);
            if newest_first {
                entries.reverse();
            }
            entries.truncate(limit);
            if entries.len() >= limit || !saturated {
                return Ok(LokiQueryResult {
                    entries,
                    lines_processed,
                    bytes_processed,
                });
            }
            let next_limit = per_partition_limit.saturating_mul(2);
            if next_limit == per_partition_limit {
                return Ok(LokiQueryResult {
                    entries,
                    lines_processed,
                    bytes_processed,
                });
            }
            per_partition_limit = next_limit;
        }
    }
}

impl LokiStore for DurableTelemetryStore {
    fn maximum_ingest_request_bytes(&self) -> Option<usize> {
        self.bounded_ingest_bytes()
    }

    fn push(&self, tenant: &str, entries: Vec<LokiEntry>) -> Result<(), LokiApiError> {
        self.require_writable_source()?;
        if entries.is_empty() {
            return Ok(());
        }
        let record_count = u32::try_from(entries.len())
            .map_err(|_| LokiApiError::bad_request("push contains more than u32 entries"))?;
        let routing_request = self.next_request_id.fetch_add(1, Ordering::Relaxed);
        let topic_partition = self.write_partition(tenant, routing_request);
        let (envelope, transient_context) =
            crate::signal_ingest::prepare_loki_log_envelope_with_context(tenant, entries)
                .map_err(|error| LokiApiError::bad_request(error.to_string()))?;
        let acknowledgement = self.append_telemetry_partition(
            &crate::NativePartitionAppend {
                topic_partition,
                envelope,
                transient_context: Some(transient_context),
            },
            true,
        )?;
        debug_assert_eq!(
            acknowledgement
                .last_offset
                .saturating_sub(acknowledgement.first_offset)
                .saturating_add(1),
            u64::from(record_count)
        );
        Ok(())
    }

    fn entries(&self, tenant: &str) -> Result<Vec<LokiEntry>, LokiApiError> {
        let cutoff = self.retention_cutoff();
        let queries = self
            .log_partitions_in(tenant, cutoff, None)?
            .into_iter()
            .map(|partition| {
                let mut query = LogQuery::new(partition)
                    .sort_by_timestamp()
                    .with_field(TENANT_FIELD, tenant);
                query.start_timestamp_unix_nanos = cutoff;
                query
            })
            .collect::<Vec<_>>();
        let matches = self
            .service
            // Loki listings only need the message, timestamp, and structural
            // fields used to reconstruct labels and structured metadata.
            // Avoid cloning typed OTLP bodies and signal context for every
            // result in an unbounded listing.
            .query_partitions_projected_with_fields(&queries, false, true)
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let mut entries = matches
            .into_iter()
            .map(log_match_to_entry)
            .collect::<Result<Vec<_>, _>>()?;
        apply_logical_deletes(&mut entries, &self.deletes.list(tenant)?)?;
        entries.sort_unstable_by_key(|entry| entry.timestamp_unix_nanos);
        Ok(entries)
    }

    fn query_range(
        &self,
        tenant: &str,
        expression: &str,
        start_timestamp_unix_nanos: i64,
        end_timestamp_unix_nanos: i64,
        limit: usize,
        newest_first: bool,
    ) -> Result<LokiQueryResult, LokiApiError> {
        let selector = crate::loki_api::parse_log_query(expression)?;
        self.query_loki_range(
            tenant,
            &selector,
            start_timestamp_unix_nanos,
            end_timestamp_unix_nanos,
            limit,
            newest_first,
        )
    }

    fn scan_analytics_arrow(
        &self,
        request: &AnalyticsScanRequest,
        schema: &SchemaRef,
        emit: &mut dyn FnMut(&RecordBatch) -> Result<(), LokiApiError>,
    ) -> Result<bool, LokiApiError> {
        request.validate()?;
        let Some(limit) = request
            .limit
            .filter(|limit| *limit <= crate::analytics::DEFAULT_SCAN_BATCH_ROWS)
        else {
            return Ok(false);
        };
        if limit == 0 {
            return Ok(true);
        }
        match request.relation {
            AnalyticsRelation::MetricPoints
                if request.series_id.is_some()
                    && request.trace_id.is_none()
                    && request.span_id.is_none()
                    && request.metadata.is_empty()
                    && request.attributes.is_empty()
                    && request.resource_attributes.is_empty()
                    && request.scope_attributes.is_empty()
                    && crate::analytics::can_direct_metric_projection(&request.columns) =>
            {
                let query = crate::MetricQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition: None,
                    start_offset: None,
                    series: request.series_id,
                    name: request.name.as_ref().map(Arc::clone),
                    exact_labels: Arc::new(
                        request
                            .labels
                            .iter()
                            .map(|field| (Arc::clone(&field.key), Arc::clone(&field.value)))
                            .collect(),
                    ),
                    start_time_unix_nanos: request.start_timestamp_unix_nanos,
                    end_time_unix_nanos: request
                        .end_timestamp_unix_nanos
                        .and_then(|end| end.checked_sub(1)),
                    limit,
                };
                let points = self.query_metrics(&query)?;
                if !points.is_empty() {
                    let batch = crate::analytics::direct_metric_record_batch(
                        &points,
                        &request.columns,
                        Arc::clone(schema),
                    )?
                    .expect("direct metric projection was checked");
                    emit(&batch)?;
                }
                Ok(true)
            }
            AnalyticsRelation::Spans
                if (request.trace_id.is_some() || !request.resource_attributes.is_empty())
                    && request.labels.is_empty()
                    && request.metadata.is_empty()
                    && crate::analytics::can_direct_span_projection(&request.columns) =>
            {
                let pairs = |fields: &[crate::MetadataField]| {
                    Arc::new(
                        fields
                            .iter()
                            .map(|field| (Arc::clone(&field.key), Arc::clone(&field.value)))
                            .collect::<Vec<_>>(),
                    )
                };
                let query = crate::TraceQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition: None,
                    start_offset: None,
                    trace_id: request.trace_id,
                    span_id: request.span_id,
                    name: request.name.as_ref().map(Arc::clone),
                    exact_attributes: pairs(&request.attributes),
                    exact_resource_attributes: pairs(&request.resource_attributes),
                    exact_scope_attributes: pairs(&request.scope_attributes),
                    start_time_unix_nanos: request.start_timestamp_unix_nanos,
                    end_time_unix_nanos: request.end_timestamp_unix_nanos,
                    min_duration_nanos: None,
                    limit,
                };
                let spans = if request.order.is_none() && request.trace_id.is_none() {
                    self.query_traces_unordered(&query)?
                } else {
                    self.query_traces(&query)?
                };
                if !spans.is_empty() {
                    let batch = crate::analytics::direct_span_record_batch(
                        &spans,
                        &request.columns,
                        Arc::clone(schema),
                    )?
                    .expect("direct span projection was checked");
                    emit(&batch)?;
                }
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    fn scan_analytics_rowbinary(
        &self,
        request: &AnalyticsScanRequest,
        writer: &mut dyn std::io::Write,
    ) -> Result<bool, LokiApiError> {
        request.validate()?;
        let Some(limit) = request
            .limit
            .filter(|limit| *limit <= crate::analytics::DEFAULT_SCAN_BATCH_ROWS)
        else {
            return Ok(false);
        };
        if limit == 0 {
            return Ok(true);
        }
        match request.relation {
            AnalyticsRelation::MetricPoints
                if request.series_id.is_some()
                    && request.trace_id.is_none()
                    && request.span_id.is_none()
                    && request.metadata.is_empty()
                    && request.attributes.is_empty()
                    && request.resource_attributes.is_empty()
                    && request.scope_attributes.is_empty()
                    && crate::analytics::can_direct_metric_projection(&request.columns) =>
            {
                let query = crate::MetricQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition: None,
                    start_offset: None,
                    series: request.series_id,
                    name: request.name.as_ref().map(Arc::clone),
                    exact_labels: Arc::new(
                        request
                            .labels
                            .iter()
                            .map(|field| (Arc::clone(&field.key), Arc::clone(&field.value)))
                            .collect(),
                    ),
                    start_time_unix_nanos: request.start_timestamp_unix_nanos,
                    end_time_unix_nanos: request
                        .end_timestamp_unix_nanos
                        .and_then(|end| end.checked_sub(1)),
                    limit,
                };
                let points = self.query_metrics(&query)?;
                crate::analytics::write_direct_metric_rowbinary(&points, &request.columns, writer)
            }
            AnalyticsRelation::Spans
                if (request.trace_id.is_some() || !request.resource_attributes.is_empty())
                    && request.labels.is_empty()
                    && request.metadata.is_empty()
                    && crate::analytics::can_direct_span_projection(&request.columns) =>
            {
                let pairs = |fields: &[crate::MetadataField]| {
                    Arc::new(
                        fields
                            .iter()
                            .map(|field| (Arc::clone(&field.key), Arc::clone(&field.value)))
                            .collect::<Vec<_>>(),
                    )
                };
                let query = crate::TraceQuery {
                    tenant: Arc::clone(&request.tenant),
                    partition: None,
                    start_offset: None,
                    trace_id: request.trace_id,
                    span_id: request.span_id,
                    name: request.name.as_ref().map(Arc::clone),
                    exact_attributes: pairs(&request.attributes),
                    exact_resource_attributes: pairs(&request.resource_attributes),
                    exact_scope_attributes: pairs(&request.scope_attributes),
                    start_time_unix_nanos: request.start_timestamp_unix_nanos,
                    end_time_unix_nanos: request.end_timestamp_unix_nanos,
                    min_duration_nanos: None,
                    limit,
                };
                let spans = if request.order.is_none() {
                    self.query_traces_unordered(&query)?
                } else {
                    self.query_traces(&query)?
                };
                crate::analytics::write_direct_span_rowbinary(&spans, &request.columns, writer)
            }
            _ => Ok(false),
        }
    }

    fn scan_analytics(
        &self,
        request: &AnalyticsScanRequest,
        emit: &mut dyn FnMut(&[AnalyticsRow]) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        request.validate()?;
        let request = &self.retained_analytics_request(request);
        match request.relation {
            AnalyticsRelation::Logs => {}
            AnalyticsRelation::Spans
            | AnalyticsRelation::SpanEvents
            | AnalyticsRelation::SpanLinks => {
                return self.scan_trace_analytics(request, emit);
            }
            AnalyticsRelation::MetricPoints | AnalyticsRelation::MetricExemplars => {
                return self.scan_metric_analytics(request, emit);
            }
        }
        if request.order == Some(AnalyticsScanOrder::RelevanceDescending) {
            return self.scan_analytics_relevance(request, emit);
        }
        let limit = request.limit.unwrap_or(usize::MAX);
        if limit == 0 {
            return Ok(());
        }
        let include_typed_metadata =
            crate::analytics::log_columns_need_typed_metadata(&request.columns)
                || !request.attributes.is_empty();
        let include_fields = crate::analytics::log_columns_need_structural_fields(&request.columns)
            || analytics_predicate_needs_structural_fields(&request.predicate)
            || (!request.attributes.is_empty()
                && (!request.labels.is_empty() || !request.metadata.is_empty()))
            || request.series_id.is_some()
            || request.name.is_some();
        let delete_filter = LogicalDeleteFilter::compile(&self.deletes.list(&request.tenant)?)?;
        let index_complete_log_scan = delete_filter.is_empty()
            && request.attributes.is_empty()
            && request.resource_attributes.is_empty()
            && request.scope_attributes.is_empty()
            && request.series_id.is_none()
            && request.name.is_none()
            && (request.order.is_some() || request.trace_id.is_some() || request.limit.is_some());
        let page = Page::for_request(request);
        let partitions = if let Some(trace_id) = request.trace_id {
            let router = crate::TelemetryRouter::new(
                NonZeroU16::new(u16::try_from(self.tenant_partitions).map_err(|_| {
                    LokiApiError::internal("tenant partition count exceeds the routing space")
                })?)
                .ok_or_else(|| LokiApiError::internal("tenant partition count is zero"))?,
            );
            vec![router.log(&request.tenant, Some(trace_id), &[])]
        } else {
            self.log_partitions_in(
                &request.tenant,
                request.start_timestamp_unix_nanos,
                request.end_timestamp_unix_nanos,
            )?
        };
        if index_complete_log_scan && page.is_none() {
            let queries = partitions
                .into_iter()
                .map(|partition| {
                    let mut query =
                        LogQuery::new(partition).with_field(TENANT_FIELD, request.tenant.as_ref());
                    if request.order.is_some() {
                        query = query.sort_by_timestamp();
                    }
                    if let Some(limit) = request.limit {
                        query = query.with_limit(limit);
                    }
                    query.start_timestamp_unix_nanos = request.start_timestamp_unix_nanos;
                    query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
                    apply_analytics_log_filters(query, request)
                })
                .collect::<Vec<_>>();
            let matches = if request.trace_id.is_some() {
                let partition = queries
                    .first()
                    .expect("trace-routed log scan always builds one query")
                    .topic_partition;
                if let Some(shard_count) = self.physical_shard_count {
                    self.service
                        .query_partition_projected_on_shard_with_fields(
                            ShardId::new(partition.partition_id.get() % shard_count),
                            &queries[0],
                            include_typed_metadata,
                            include_fields,
                        )
                        .map_err(|error| LokiApiError::internal(error.to_string()))?
                } else {
                    self.service
                        .query_partitions_projected_each_with_fields(
                            &queries,
                            include_typed_metadata,
                            include_fields,
                        )
                        .map_err(|error| LokiApiError::internal(error.to_string()))?
                        .into_iter()
                        .flatten()
                        .collect()
                }
            } else {
                self.service
                    .query_partitions_projected_with_fields(
                        &queries,
                        include_typed_metadata,
                        include_fields,
                    )
                    .map_err(|error| LokiApiError::internal(error.to_string()))?
            };
            let rows = matches
                .into_iter()
                .map(|matched| {
                    crate::analytics::projected_log_row(
                        &request.tenant,
                        &matched.record,
                        &request.columns,
                    )
                })
                .collect::<Result<Vec<_>, _>>()?;
            if !rows.is_empty() {
                emit(&rows)?;
            }
            return Ok(());
        }

        // Retain all lanes used by residual filters before accepting a row
        // into the page. Index-complete scans can project directly.
        let post_filter_include_typed_metadata = include_typed_metadata
            || request.trace_id.is_some()
            || request.span_id.is_some()
            || request.series_id.is_some()
            || request.name.is_some()
            || !request.attributes.is_empty()
            || !request.resource_attributes.is_empty()
            || !request.scope_attributes.is_empty()
            || analytics_predicate_needs_structural_fields(&request.predicate);
        let post_filter_include_fields =
            include_fields || !request.labels.is_empty() || !request.metadata.is_empty();
        // Freeze all partition frontiers before emitting a row. No stripe
        // worker waits for Arrow serialization or downstream backpressure.
        let project_only = index_complete_log_scan
            || (delete_filter.is_empty()
                && request.trace_id.is_none()
                && request.span_id.is_none()
                && request.series_id.is_none()
                && request.name.is_none()
                && request.labels.is_empty()
                && request.metadata.is_empty()
                && request.attributes.is_empty()
                && request.resource_attributes.is_empty()
                && request.scope_attributes.is_empty()
                && request.terms.is_empty()
                && request.message_tokens.is_empty()
                && request.case_insensitive_message_tokens.is_empty()
                && request.predicate == LogPredicate::MatchAll);
        self.service
            .admit_log_snapshots(partitions.len())
            .map_err(|error| LokiApiError::too_many_requests(error.to_string()))?;
        let mut scans = partitions
            .into_iter()
            .map(|partition| {
                self.service
                    .log_scan(partition)
                    .map(|scan| (partition, scan))
                    .map_err(|e| LokiApiError::internal(e.to_string()))
            })
            .collect::<Result<Vec<_>, _>>()?;
        if project_only
            && request.limit.is_none()
            && request.order.is_none()
            && scans.len() > 1
            && scans.iter().any(|(_, scan)| scan.published())
            && let Some(readers) = &self.scan_readers
            && let Some(permit) = readers.admit(scans.len())?
        {
            return scan_readers::project(
                permit,
                scans,
                request,
                post_filter_include_typed_metadata,
                post_filter_include_fields,
                emit,
            );
        }
        let mut ordered_rows = request.order.map(|order| {
            let rows = OrderedLogRows::new(order == AnalyticsScanOrder::TimestampDescending, limit);
            if matches!(page, Some(Page::Newest(_)))
                && let Some((_, scan)) = scans.first()
            {
                rows.with_limits(scan.batch_limits())
            } else {
                rows
            }
        });
        if matches!(page, Some(Page::Newest(_))) {
            scans.sort_by_cached_key(|(partition, scan)| {
                std::cmp::Reverse((scan.newest_bound(), *partition))
            });
        }
        let mut output = scan_readers::Output::new(
            limit,
            if project_only {
                include_typed_metadata
            } else {
                post_filter_include_typed_metadata
            },
            post_filter_include_fields || !delete_filter.is_empty(),
        );
        for (partition, scan) in scans {
            let mut query =
                LogQuery::new(partition).with_field(TENANT_FIELD, request.tenant.as_ref());
            query.start_timestamp_unix_nanos = request.start_timestamp_unix_nanos;
            query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
            query = apply_analytics_log_filters(query, request);
            // The consumer enforces the global limit after residual filtering.
            // Pass its presence through so a short scan avoids dense lookahead.
            query.limit = request.limit;
            let project = |matched: LogMatch| {
                // A matching frame can contain many older rows. Avoid
                // allocating projected maps and JSON for proven losers.
                if let Some(page) = &page
                    && !page.competitive(
                        matched.record.timestamp_unix_nanos,
                        matched.record.record_ref.offset.get(),
                        partition.partition_id.get(),
                    )
                {
                    return Ok(None);
                }
                let row = if project_only {
                    crate::analytics::projected_log_row(
                        &request.tenant,
                        &matched.record,
                        &request.columns,
                    )?
                } else if delete_filter.is_empty() {
                    analytics_row_from_match(&request.tenant, &matched)?
                } else {
                    let (row, entry) = analytics_row_and_entry(&request.tenant, &matched)?;
                    if delete_filter.matches(&entry) {
                        return Ok(None);
                    }
                    row
                };
                if !project_only
                    && !crate::analytics::row_matches_with_log(&row, request, Some(&matched.record))
                {
                    return Ok(None);
                }
                if let Some(ordered_rows) = &mut ordered_rows {
                    ordered_rows.offer(row)?;
                    if let Some(Page::Newest(cutoff)) = &page {
                        cutoff.set(ordered_rows.newest_cutoff());
                    }
                    return Ok(None);
                }
                Ok(Some(row))
            };
            if !output.visit(scan, &query, page.as_ref(), project, |rows| {
                emit(rows)?;
                rows.clear();
                Ok(())
            })? {
                break;
            }
        }
        if let Some(ordered_rows) = ordered_rows {
            ordered_rows.emit(emit)?;
        }
        Ok(())
    }

    fn scan_analytics_relevance(
        &self,
        request: &AnalyticsScanRequest,
        emit: &mut dyn FnMut(&[AnalyticsRow]) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        let limit = request
            .limit
            .ok_or_else(|| LokiApiError::bad_request("relevance order requires a limit"))?;
        if limit == 0 {
            return Ok(());
        }
        let delete_filter = LogicalDeleteFilter::compile(&self.deletes.list(&request.tenant)?)?;
        let start = self.retained_query_start(request.start_timestamp_unix_nanos);
        let queries = self
            .log_partitions_in(&request.tenant, start, request.end_timestamp_unix_nanos)?
            .into_iter()
            .map(|partition| {
                let mut query =
                    LogQuery::new(partition).with_field(TENANT_FIELD, request.tenant.as_ref());
                query.start_timestamp_unix_nanos = start;
                query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
                apply_analytics_log_filters(query, request)
            })
            .collect::<Vec<_>>();
        let include_typed_metadata =
            crate::analytics::log_columns_need_typed_metadata(&request.columns)
                || !request.attributes.is_empty()
                || !request.resource_attributes.is_empty()
                || !request.scope_attributes.is_empty()
                || request.trace_id.is_some()
                || request.span_id.is_some();
        let include_fields = crate::analytics::log_columns_need_structural_fields(&request.columns)
            || analytics_predicate_needs_structural_fields(&request.predicate)
            || !request.attributes.is_empty()
            || !request.resource_attributes.is_empty()
            || !request.scope_attributes.is_empty()
            || request.series_id.is_some()
            || request.name.is_some();
        let needs_post_filter = !delete_filter.is_empty()
            || !request.attributes.is_empty()
            || !request.resource_attributes.is_empty()
            || !request.scope_attributes.is_empty()
            || request.series_id.is_some()
            || request.name.is_some();
        let message_only = !needs_post_filter
            && request.trace_id.is_none()
            && request.span_id.is_none()
            && request.columns.iter().all(|column| {
                matches!(
                    column,
                    crate::AnalyticsColumn::Timestamp
                        | crate::AnalyticsColumn::Message
                        | crate::AnalyticsColumn::Score
                )
            })
            && relevance_message_predicate_only(&request.predicate);
        let relevance_scorer = crate::analytics::RelevanceScorer::from_request(request);
        if !message_only {
            // Pin each partition once. Only bounded snapshot handoffs run on
            // ingestion workers, and a single heap serves the entire request.
            self.service
                .admit_log_snapshots(queries.len())
                .map_err(|e| LokiApiError::too_many_requests(e.to_string()))?;
            let scans = queries
                .iter()
                .map(|q| self.service.log_scan(q.topic_partition))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| LokiApiError::internal(e.to_string()))?;
            if scans.is_empty() {
                return Ok(());
            }
            let top = ranked::Ranking {
                request,
                scorer: &relevance_scorer,
                deletes: &delete_filter,
                post_filter: needs_post_filter,
                typed: include_typed_metadata,
                fields: include_fields || !delete_filter.is_empty(),
                limit,
            }
            .collect(scans, &queries, self.scan_readers.as_ref())?;
            return top.emit(emit);
        }

        let mut top =
            BinaryHeap::with_capacity(limit.min(crate::analytics::DEFAULT_SCAN_BATCH_ROWS));
        let matches = self
            .service
            .query_partitions_messages_top_k_unordered(&queries, &relevance_scorer, limit)
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let mut visit = |matched: &crate::stripe::LogMessageMatch,
                         score: f64|
         -> Result<(), LokiApiError> {
            let timestamp_unix_nanos = i64::try_from(matched.timestamp_unix_nanos)
                .map_err(|_| LokiApiError::internal("timestamp exceeds ClickHouse i64 range"))?;
            let offset = matched.record_ref.offset.get();
            let partition = matched.record_ref.topic_partition.partition_id.get();
            let belongs_in_top = top.len() < limit
                || top
                    .peek()
                    .is_some_and(|Reverse(worst): &Reverse<MessageRelevanceHeapItem>| {
                        score
                            .total_cmp(&worst.score)
                            .then_with(|| timestamp_unix_nanos.cmp(&worst.timestamp_unix_nanos))
                            .then_with(|| offset.cmp(&worst.offset))
                            == CmpOrdering::Greater
                    });
            if belongs_in_top {
                let item = MessageRelevanceHeapItem {
                    score,
                    timestamp_unix_nanos,
                    offset,
                    partition,
                    message: matched.message_arc(),
                };
                if top.len() == limit {
                    top.pop();
                }
                top.push(Reverse(item));
            }
            Ok(())
        };
        crate::stripe::for_each_message_match_score(&matches, &relevance_scorer, &mut visit)?;
        let mut rows = top
            .into_iter()
            .map(|Reverse(item)| {
                let mut row = AnalyticsRow::empty(
                    Arc::clone(&request.tenant),
                    "logs",
                    u64::try_from(item.timestamp_unix_nanos)
                        .expect("validated message timestamp is non-negative"),
                    item.partition,
                    item.offset,
                )?;
                row.message = Some(item.message);
                row.score = Some(item.score);
                Ok(row)
            })
            .collect::<Result<Vec<_>, LokiApiError>>()?;
        rows.sort_unstable_by(|left, right| {
            right
                .score
                .unwrap_or_default()
                .partial_cmp(&left.score.unwrap_or_default())
                .unwrap_or(CmpOrdering::Equal)
                .then_with(|| right.timestamp_unix_nanos.cmp(&left.timestamp_unix_nanos))
                .then_with(|| right.offset.cmp(&left.offset))
        });
        rows.truncate(limit);
        for batch in rows.chunks(crate::analytics::DEFAULT_SCAN_BATCH_ROWS) {
            emit(batch)?;
        }
        Ok(())
    }

    fn scan_analytics_distinct_trace_cardinality(
        &self,
        request: &AnalyticsScanRequest,
        emit: &mut dyn FnMut(u64) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        request.validate()?;
        let delete_filter = LogicalDeleteFilter::compile(&self.deletes.list(&request.tenant)?)?;
        let can_use_projected_ids = delete_filter.is_empty()
            && request.attributes.is_empty()
            && request.resource_attributes.is_empty()
            && request.scope_attributes.is_empty()
            && request.series_id.is_none()
            && request.name.is_none();
        if !can_use_projected_ids && request.trace_join_service.is_none() {
            return crate::loki_api::scan_distinct_trace_cardinality_by_rows(self, request, emit);
        }

        let start = self.retained_query_start(request.start_timestamp_unix_nanos);
        let partitions =
            self.log_partitions_in(&request.tenant, start, request.end_timestamp_unix_nanos)?;
        let Some(&first) = partitions.first() else {
            return emit(0);
        };
        let mut scope = LogQuery::new(first).with_field(TENANT_FIELD, request.tenant.as_ref());
        scope.start_timestamp_unix_nanos = start;
        scope.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
        let outer = apply_analytics_log_filters(scope.clone(), request);
        if let Some(service) = &request.trace_join_service {
            // The service is independent of all outer filters. Freeze the
            // partition set, retention cutoff and log frontiers only once.
            let inner = scope.with_predicate(LogPredicate::or(vec![
                LogPredicate::field_equals("resource.loki.label.service_name", Arc::clone(service)),
                LogPredicate::field_equals("resource.service.name", Arc::clone(service)),
            ]));
            self.service
                .admit_log_snapshots(partitions.len())
                .map_err(|e| LokiApiError::too_many_requests(e.to_string()))?;
            let scans = partitions
                .into_iter()
                .map(|partition| self.service.log_scan(partition))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| LokiApiError::internal(e.to_string()))?;
            // Check any row-level residual before admitting the ID. A delete
            // on a service row must also prevent it consuming a pending ID.
            let invalid_row = |error: LokiApiError| {
                crate::TelemetryError::InvalidNativePayload(error.to_string())
            };
            let visible = |matched| {
                Ok(delete_filter.is_empty()
                    || !delete_filter.matches(&log_match_to_entry(matched).map_err(invalid_row)?))
            };
            let columns = trace_filter_columns(request);
            let count = crate::stripe::LogScan::count_trace_id_intersection(
                scans,
                outer,
                inner,
                |matched| {
                    if !columns.is_empty() {
                        let row = crate::analytics::projected_log_row(
                            &request.tenant,
                            &matched.record,
                            &columns,
                        )
                        .map_err(invalid_row)?;
                        if !crate::analytics::row_matches_with_log(
                            &row,
                            request,
                            Some(&matched.record),
                        ) {
                            return Ok(false);
                        }
                    }
                    visible(matched)
                },
                |matched| {
                    if !crate::analytics::matches_trace_service(&matched.record, service) {
                        return Ok(false);
                    }
                    visible(matched)
                },
            )
            .map_err(|e| match e {
                crate::TelemetryError::InvalidQuery(_) => {
                    LokiApiError::too_many_requests(e.to_string())
                }
                _ => LokiApiError::internal(e.to_string()),
            })?;
            return emit(count);
        }
        let queries = partitions
            .into_iter()
            .map(|topic_partition| LogQuery {
                topic_partition,
                ..outer.clone()
            })
            .collect::<Vec<_>>();
        let trace_ids = self
            .service
            .query_partitions_trace_ids_unordered(&queries)
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let distinct = trace_ids.into_iter().collect::<HashSet<_>>();
        emit(u64::try_from(distinct.len()).unwrap_or(u64::MAX))
    }

    fn scan_analytics_cardinality(
        &self,
        request: &AnalyticsScanRequest,
        emit: &mut dyn FnMut(u64) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        request.validate()?;
        if request.trace_join_service.is_some() || request.distinct_trace_id {
            return self.scan_analytics_distinct_trace_cardinality(request, emit);
        }
        let unfiltered_log_count = request.relation == AnalyticsRelation::Logs
            && request.start_timestamp_unix_nanos.is_none()
            && request.end_timestamp_unix_nanos.is_none()
            && request.terms.is_empty()
            && request.message_tokens.is_empty()
            && request.case_insensitive_message_tokens.is_empty()
            && request.predicate == LogPredicate::MatchAll
            && request.labels.is_empty()
            && request.metadata.is_empty()
            && request.attributes.is_empty()
            && request.resource_attributes.is_empty()
            && request.scope_attributes.is_empty()
            && request.trace_id.is_none()
            && request.span_id.is_none()
            && request.series_id.is_none()
            && request.name.is_none()
            && self.retention.is_none()
            && self.deletes.list(&request.tenant)?.is_empty();
        if unfiltered_log_count {
            let partitions = self.tenant_partitions(&request.tenant)?;
            let mut count = self
                .service
                .count_log_records(Arc::clone(&request.tenant), partitions)
                .map_err(|error| LokiApiError::internal(error.to_string()))?;
            if let Some(limit) = request.limit {
                count = count.min(u64::try_from(limit).unwrap_or(u64::MAX));
            }
            if count > 0 {
                emit(count)?;
            }
            return Ok(());
        }

        // Retention is a time bound for message-only aggregates. Keep
        // projections with post-filters on their existing row path.
        let retained_messages = request.labels.is_empty()
            && request.metadata.is_empty()
            && request.trace_id.is_none()
            && request.span_id.is_none()
            && !analytics_predicate_needs_structural_fields(&request.predicate);
        let indexed_filtered_log_count = request.relation == AnalyticsRelation::Logs
            && request.limit.is_none()
            && request.order.is_none()
            && request.attributes.is_empty()
            && request.resource_attributes.is_empty()
            && request.scope_attributes.is_empty()
            && request.series_id.is_none()
            && request.name.is_none()
            && (self.retention.is_none()
                || (retained_messages && self.service.bounded_log_queries()))
            && self.deletes.list(&request.tenant)?.is_empty();
        if indexed_filtered_log_count {
            let start = self.retained_query_start(request.start_timestamp_unix_nanos);
            let queries = self
                .log_partitions_in(&request.tenant, start, request.end_timestamp_unix_nanos)?
                .into_iter()
                .map(|partition| {
                    let mut query =
                        LogQuery::new(partition).with_field(TENANT_FIELD, request.tenant.as_ref());
                    query.start_timestamp_unix_nanos = start;
                    query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
                    apply_analytics_log_filters(query, request)
                })
                .collect::<Vec<_>>();
            let count = self
                .service
                .count_queries(&queries)
                .map_err(|error| LokiApiError::internal(error.to_string()))?;
            if count > 0 {
                emit(count)?;
            }
            return Ok(());
        }

        self.scan_analytics(request, &mut |rows| {
            emit(u64::try_from(rows.len()).unwrap_or(u64::MAX))
        })
    }

    fn scan_analytics_grouped(
        &self,
        request: &AnalyticsScanRequest,
        emit: &mut dyn FnMut(&[AnalyticsGroupRow]) -> Result<(), LokiApiError>,
    ) -> Result<(), LokiApiError> {
        request.validate()?;
        let fast_path = request.relation == AnalyticsRelation::Logs
            && request.limit.is_none()
            && request.order.is_none()
            && request.attributes.is_empty()
            && request.resource_attributes.is_empty()
            && request.scope_attributes.is_empty()
            && request.trace_id.is_none()
            && request.span_id.is_none()
            && request.series_id.is_none()
            && request.name.is_none()
            && (self.retention.is_none()
                || (self.service.bounded_log_queries()
                    && request
                        .group_by
                        .iter()
                        .all(|k| *k == crate::AnalyticsGroupKey::Minute)
                    && request.labels.is_empty()
                    && request.metadata.is_empty()
                    && !analytics_predicate_needs_structural_fields(&request.predicate)))
            && self.deletes.list(&request.tenant)?.is_empty();
        if !fast_path {
            return crate::analytics::group_analytics_rows(self, request, emit);
        }
        let start = self.retained_query_start(request.start_timestamp_unix_nanos);
        let partitions =
            self.log_partitions_in(&request.tenant, start, request.end_timestamp_unix_nanos)?;
        let queries = partitions
            .into_iter()
            .map(|partition| {
                let mut query =
                    LogQuery::new(partition).with_field(TENANT_FIELD, request.tenant.as_ref());
                query.start_timestamp_unix_nanos = start;
                query.end_timestamp_unix_nanos = request.end_timestamp_unix_nanos;
                apply_analytics_log_filters(query, request)
            })
            .collect::<Vec<_>>();
        let groups = self
            .service
            .group_queries(&queries, &request.group_by)
            .map_err(|error| LokiApiError::internal(error.to_string()))?;
        let mut grouped = groups
            .into_iter()
            .map(|(keys, count)| AnalyticsGroupRow { keys, count })
            .collect::<Vec<_>>();
        if request.group_order == AnalyticsGroupOrder::CountDescending {
            grouped.sort_unstable_by(|left, right| {
                right
                    .count
                    .cmp(&left.count)
                    .then_with(|| left.keys.cmp(&right.keys))
            });
        }
        if let Some(limit) = request.group_limit {
            grouped.truncate(limit);
        }
        if !grouped.is_empty() {
            emit(&grouped)?;
        }
        Ok(())
    }

    fn health(&self) -> Result<StoreHealth, LokiApiError> {
        let stats = self.engine.durable_sink_stats();
        if stats.dirty_partitions > 0 {
            return Ok(StoreHealth {
                ready: false,
                detail: Arc::from(format!(
                    "{} durable sink partitions require recovery",
                    stats.dirty_partitions
                )),
            });
        }
        let maximum_age = self
            .indexed_ack_timeout
            .as_millis()
            .min(u128::from(u64::MAX)) as u64;
        if stats.pending_items > 0 && stats.checkpoint_age_ms > maximum_age {
            return Ok(StoreHealth {
                ready: false,
                detail: Arc::from(format!(
                    "oldest pending index checkpoint is {} ms old",
                    stats.checkpoint_age_ms
                )),
            });
        }
        Ok(StoreHealth::default())
    }

    fn flush(&self, timeout: Duration) -> Result<(), LokiApiError> {
        if self.is_read_only() {
            // No admitted writes. Closing a reader must not publish or reclaim.
            return Ok(());
        }
        self.engine.sync().map_err(engine_error)?;
        let deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| LokiApiError::internal("flush deadline overflow"))?;
        loop {
            let stats = self.engine.durable_sink_stats();
            if stats.dirty_partitions > 0 {
                return Err(LokiApiError::internal(format!(
                    "flush stopped with {} dirty partitions",
                    stats.dirty_partitions
                )));
            }
            if stats.pending_items == 0 && stats.pending_bytes == 0 {
                self.checkpoint_lifetime_rollups()?;
                self.service.flush_object_tier().map_err(|error| {
                    if matches!(error, crate::TelemetryError::ObjectStoreUnavailable(_)) {
                        LokiApiError::backend_unavailable(error.to_string())
                    } else {
                        LokiApiError::internal(error.to_string())
                    }
                })?;
                if self.object_tier_enabled {
                    self.reclaim_source_packs()?;
                }
                self.engine.sync().map_err(engine_error)?;
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(LokiApiError::unavailable(format!(
                    "flush timed out with {} pending items and {} pending bytes",
                    stats.pending_items, stats.pending_bytes
                )));
            }
            std::thread::sleep(Duration::from_millis(1));
        }
    }

    fn source_reclaim_deferrals(&self) -> u64 {
        self.source_reclaim_deferrals.load(Ordering::Relaxed)
    }

    fn operational_metrics(&self) -> StoreMetrics {
        let stats = self.engine.durable_sink_stats();
        StoreMetrics {
            pending_items: stats.pending_items,
            pending_bytes: stats.pending_bytes,
            checkpoint_age_ms: stats.checkpoint_age_ms,
            applied_appends: stats.applied_appends,
            retry_attempts: stats.retry_attempts,
            failed_attempts: stats.failed_attempts,
            dirty_partitions: stats.dirty_partitions,
            retained_payload_bytes: self.service.retained_payload_bytes().ok(),
            retention_runs: self.retention_runs.load(Ordering::Relaxed),
            retention_advanced_offsets: self.retention_advanced_offsets.load(Ordering::Relaxed),
            retention_failures: self.retention_failures.load(Ordering::Relaxed),
            object_store: self.service.object_store_stats(),
            source_reclaimed_offsets: self.source_reclaimed_offsets.load(Ordering::Relaxed),
            retired_object_groups: self.retired_object_groups.load(Ordering::Relaxed),
            retired_object_payload_bytes: self.retired_object_payload_bytes.load(Ordering::Relaxed),
            retired_object_keys: self.retired_object_keys.load(Ordering::Relaxed),
        }
    }

    fn create_delete(
        &self,
        tenant: &str,
        start_time: i64,
        end_time: i64,
        query: String,
        created_at: i64,
    ) -> Result<String, LokiApiError> {
        self.require_writable_source()?;
        self.deletes
            .create(tenant, start_time, end_time, query, created_at)
    }

    fn delete_requests(&self, tenant: &str) -> Result<Vec<DeleteRequest>, LokiApiError> {
        self.deletes.list(tenant)
    }

    fn cancel_delete(&self, tenant: &str, request_id: &str) -> Result<bool, LokiApiError> {
        self.require_writable_source()?;
        self.deletes.cancel(tenant, request_id)
    }
}
