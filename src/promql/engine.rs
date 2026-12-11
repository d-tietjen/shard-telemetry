use std::cell::Cell;
use std::collections::btree_map::Entry;
use std::mem::size_of;

use crate::production::ReadAdmission;
use crate::query_work::QueryWorkBudget;

use super::*;

#[derive(Debug)]
pub(super) struct PromqlWork {
    limit: Option<usize>,
    used: Cell<usize>,
}

impl PromqlWork {
    fn current() -> Self {
        Self {
            // Keep the accumulator allowance disjoint from active scans and
            // the response adapter's wire buffer within the read reservation.
            limit: ReadAdmission::current().map(|read| read.reserved_bytes() / 4),
            used: Cell::new(0),
        }
    }
}

struct WorkReservation<'a> {
    work: &'a PromqlWork,
    bytes: usize,
}

impl WorkReservation<'_> {
    fn remaining(&self) -> usize {
        self.work.limit.unwrap_or(usize::MAX) - self.work.used.get()
    }

    fn reserve(&mut self, bytes: usize) -> Result<(), PromqlError> {
        if bytes > self.remaining() {
            return Err(accumulator_capacity_error());
        }
        self.work.used.set(self.work.used.get() + bytes);
        self.bytes += bytes;
        Ok(())
    }

    fn release(&mut self, bytes: usize) {
        self.work.used.set(self.work.used.get() - bytes);
        self.bytes -= bytes;
    }
}

impl Drop for WorkReservation<'_> {
    fn drop(&mut self) {
        self.release(self.bytes);
    }
}

type Labels = BTreeMap<String, String>;
type Samples = Vec<(i64, f64)>;

struct SeriesAccumulator<'a> {
    series: BTreeMap<Labels, Samples>,
    reservation: WorkReservation<'a>,
    max_series: usize,
}

impl<'a> SeriesAccumulator<'a> {
    fn new(work: &'a PromqlWork, max_series: usize) -> Self {
        Self {
            series: BTreeMap::new(),
            reservation: WorkReservation { work, bytes: 0 },
            max_series,
        }
    }

    fn len(&self) -> usize {
        self.series.len()
    }

    fn push(&mut self, labels: Labels, sample: (i64, f64)) -> Result<(), PromqlError> {
        if self.reservation.work.limit.is_none() {
            self.series.entry(labels).or_default().push(sample);
            return Ok(());
        }
        let series_count = self.series.len();
        let samples = match self.series.entry(labels) {
            Entry::Occupied(series) => series.into_mut(),
            Entry::Vacant(series) => {
                if series_count >= self.max_series {
                    return Err(PromqlError::new("PromQL series limit exceeded"));
                }
                // Include the ordered map entry and the final output slot.
                let labels_bytes = series.key().iter().fold(0usize, |bytes, (key, value)| {
                    bytes
                        .saturating_add(2 * size_of::<(String, String)>())
                        .saturating_add(key.capacity())
                        .saturating_add(value.capacity())
                });
                self.reservation.reserve(
                    labels_bytes
                        .saturating_add(2 * size_of::<PromqlSeries>() + 4 * size_of::<usize>()),
                )?;
                let mut samples = Vec::new();
                Self::reserve_sample(&mut self.reservation, &mut samples)?;
                series.insert(samples)
            }
        };
        Self::reserve_sample(&mut self.reservation, samples)?;
        samples.push(sample);
        Ok(())
    }

    fn reserve_sample(
        reservation: &mut WorkReservation<'_>,
        samples: &mut Samples,
    ) -> Result<(), PromqlError> {
        let capacity = samples.capacity();
        if samples.len() < capacity {
            return Ok(());
        }
        let row_bytes = size_of::<(i64, f64)>();
        let new_capacity = capacity
            .saturating_mul(2)
            .max(1)
            .min(reservation.remaining() / row_bytes);
        if new_capacity <= capacity {
            return Err(accumulator_capacity_error());
        }
        // During reallocation both the old and new buffers may coexist.
        reservation.reserve(new_capacity * row_bytes)?;
        samples
            .try_reserve_exact(new_capacity - capacity)
            .map_err(|_| accumulator_capacity_error())?;
        reservation.release(capacity * row_bytes);
        let extra = samples.capacity().saturating_sub(new_capacity);
        reservation.reserve(extra.saturating_mul(row_bytes))?;
        Ok(())
    }

    fn finish(mut self, sort_samples: bool) -> Result<Vec<PromqlSeries>, PromqlError> {
        let mut result = Vec::new();
        if self.reservation.work.limit.is_some() {
            result
                .try_reserve_exact(self.series.len())
                .map_err(|_| accumulator_capacity_error())?;
            let extra = result.capacity().saturating_sub(self.series.len());
            self.reservation
                .reserve(extra.saturating_mul(size_of::<PromqlSeries>()))?;
        }
        result.extend(self.series.into_iter().map(|(labels, mut samples)| {
            if sort_samples {
                samples.sort_unstable_by_key(|(timestamp, _)| *timestamp);
            }
            PromqlSeries { labels, samples }
        }));
        Ok(result)
    }
}

fn accumulator_capacity_error() -> PromqlError {
    PromqlError::new("PromQL cumulative materialization exceeds the read allowance")
}

fn charge_point(
    budget: &mut QueryWorkBudget,
    previous: Option<&DurableMetricPoint>,
    incoming: &DurableMetricPoint,
    key_bytes: usize,
) -> Result<(), PromqlError> {
    budget
        .replace(previous, incoming, key_bytes)
        .map_err(|_| accumulator_capacity_error())
}

impl PromqlEngine {
    /// Creates a bounded single-tenant evaluator.
    #[must_use]
    pub fn new(store: Arc<DurableTelemetryStore>, tenant: Arc<str>, limits: PromqlLimits) -> Self {
        Self {
            store,
            tenant,
            limits,
        }
    }

    /// Evaluates one PromQL expression at one instant.
    pub fn query(&self, expression: &str, time_ms: i64) -> Result<PromqlValue, PromqlError> {
        let expr = parse(expression).map_err(PromqlError::new)?;
        let work = PromqlWork::current();
        let context = EvalContext {
            eval_ms: time_ms,
            start_ms: time_ms,
            end_ms: time_ms,
            lookback: self.limits.lookback,
            work: &work,
        };
        self.eval(&expr, &context)
    }

    /// Evaluates one PromQL expression over an inclusive stepped range.
    pub fn query_range(
        &self,
        expression: &str,
        start_ms: i64,
        end_ms: i64,
        step_ms: i64,
    ) -> Result<PromqlValue, PromqlError> {
        if step_ms <= 0 || start_ms > end_ms {
            return Err(PromqlError::new("invalid PromQL query range"));
        }
        let steps = ((end_ms - start_ms) / step_ms) as usize + 1;
        if steps > self.limits.max_steps {
            return Err(PromqlError::new("PromQL range exceeds the step limit"));
        }
        let expr = parse(expression).map_err(PromqlError::new)?;
        let work = PromqlWork::current();
        let mut series = SeriesAccumulator::new(&work, self.limits.max_series);
        for ordinal in 0..steps {
            let eval_ms = start_ms + i64::try_from(ordinal).unwrap_or(i64::MAX) * step_ms;
            let value = self.eval(
                &expr,
                &EvalContext {
                    eval_ms,
                    start_ms,
                    end_ms,
                    lookback: self.limits.lookback,
                    work: &work,
                },
            )?;
            match value {
                PromqlValue::Scalar { value, .. } => {
                    series.push(BTreeMap::new(), (eval_ms, value))?;
                }
                PromqlValue::Vector(samples) => {
                    for sample in samples {
                        series.push(sample.labels, (eval_ms, sample.value))?;
                    }
                }
                PromqlValue::Matrix(_) | PromqlValue::String { .. } => {
                    return Err(PromqlError::new(
                        "range query expression must return a scalar or instant vector",
                    ));
                }
            }
        }
        series.finish(false).map(PromqlValue::Matrix)
    }

    /// Selects exact raw points for Prometheus discovery, metadata, and exemplar APIs.
    pub(crate) fn raw_points(
        &self,
        selectors: &[String],
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<DurableMetricPoint>, PromqlError> {
        if start_ms > end_ms {
            return Err(PromqlError::new("invalid Prometheus discovery range"));
        }
        let memory = PromqlWork::current();
        let mut work = QueryWorkBudget::new(memory.limit.map(|limit| {
            let mut work = crate::NativeQueryWorkLimits::for_ram_budget(1, 1);
            work.max_winner_bytes = limit;
            work
        }));
        // Charge both the ordered merge key and an output-vector slot alongside
        // the serialized point. The store already limits each individual scan.
        let key_bytes = size_of::<(
            shard_stream_core::TopicPartition,
            shard_stream_core::LogicalOffset,
        )>() + size_of::<DurableMetricPoint>()
            + 2 * size_of::<usize>();
        if selectors.is_empty() {
            let points = self
                .store
                .query_metrics(&MetricQuery {
                    tenant: Arc::clone(&self.tenant),
                    start_time_unix_nanos: Some(millis_to_nanos(start_ms)?),
                    end_time_unix_nanos: Some(millis_to_nanos(end_ms)?),
                    limit: self.limits.max_points,
                    ..MetricQuery::default()
                })
                .map_err(|error| PromqlError::new(error.to_string()))?;
            if memory.limit.is_some() {
                for point in &points {
                    charge_point(&mut work, None, point, key_bytes)?;
                }
            }
            return Ok(points);
        }
        let mut points = BTreeMap::new();
        for expression in selectors {
            let selector = match parse(expression).map_err(PromqlError::new)? {
                Expr::VectorSelector(selector) => selector,
                _ => {
                    return Err(PromqlError::new(
                        "series matchers must be instant vector selectors",
                    ));
                }
            };
            for point in self.scan_selector(&selector, start_ms, end_ms)? {
                let labels = point_labels(&point);
                if selector_matches(&selector, &labels) {
                    let key = (point.record_ref.topic_partition, point.record_ref.offset);
                    if memory.limit.is_some() {
                        let previous = points.get(&key);
                        if previous.is_none() && points.len() >= self.limits.max_points {
                            return Err(PromqlError::new("PromQL discovery point limit exceeded"));
                        }
                        charge_point(&mut work, previous, &point, key_bytes)?;
                    }
                    points.insert(key, point);
                }
            }
        }
        Ok(points.into_values().collect())
    }

    fn eval(&self, expr: &Expr, context: &EvalContext<'_>) -> Result<PromqlValue, PromqlError> {
        match expr {
            Expr::NumberLiteral(value) => Ok(PromqlValue::Scalar {
                timestamp_ms: context.eval_ms,
                value: value.val,
            }),
            Expr::StringLiteral(value) => Ok(PromqlValue::String {
                timestamp_ms: context.eval_ms,
                value: value.val.clone(),
            }),
            Expr::VectorSelector(selector) => self.select_vector(selector, context),
            Expr::MatrixSelector(selector) => self.select_matrix(selector, context),
            Expr::Paren(paren) => self.eval(&paren.expr, context),
            Expr::Unary(unary) => negate(self.eval(&unary.expr, context)?),
            Expr::Aggregate(aggregate) => self.aggregate(aggregate, context),
            Expr::Binary(binary) => self.binary(binary, context),
            Expr::Call(call) => self.call(call, context),
            Expr::Subquery(subquery) => self.eval_subquery(subquery, context),
            Expr::Extension(_) => Err(PromqlError::new("unsupported PromQL extension node")),
        }
    }

    fn select_vector(
        &self,
        selector: &VectorSelector,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let eval_ms = selector_time(selector, context)?;
        let lookback_ms = i64::try_from(context.lookback.as_millis()).unwrap_or(i64::MAX);
        let points = self.scan_selector(selector, eval_ms.saturating_sub(lookback_ms), eval_ms)?;
        let mut latest = BTreeMap::<BTreeMap<String, String>, DurableMetricPoint>::new();
        for point in points {
            let labels = point_labels(&point);
            if !selector_matches(selector, &labels) {
                continue;
            }
            let replace = latest.get(&labels).is_none_or(|prior| {
                (point.timestamp_unix_nanos, point.record_ref.offset)
                    > (prior.timestamp_unix_nanos, prior.record_ref.offset)
            });
            if replace {
                latest.insert(labels, point);
            }
        }
        let mut samples = Vec::with_capacity(latest.len());
        for (labels, point) in latest {
            if let Some(value) = point_float(&point) {
                if value.to_bits() == PROMETHEUS_STALE_NAN_BITS {
                    continue;
                }
                samples.push(PromqlSample {
                    labels,
                    timestamp_ms: eval_ms,
                    value,
                });
            }
        }
        self.bound_vector(samples).map(PromqlValue::Vector)
    }

    fn select_matrix(
        &self,
        selector: &MatrixSelector,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let eval_ms = selector_time(&selector.vs, context)?;
        let range_ms = i64::try_from(selector.range.as_millis()).unwrap_or(i64::MAX);
        let start_ms = eval_ms.saturating_sub(range_ms);
        let points = self.scan_selector(&selector.vs, start_ms, eval_ms)?;
        let mut series = SeriesAccumulator::new(context.work, self.limits.max_series);
        for point in points {
            let labels = point_labels(&point);
            let timestamp_ms = nanos_to_millis(point.timestamp_unix_nanos)?;
            if timestamp_ms <= start_ms || !selector_matches(&selector.vs, &labels) {
                continue;
            }
            if let Some(value) = point_float(&point)
                && value.to_bits() != PROMETHEUS_STALE_NAN_BITS
            {
                series.push(labels, (timestamp_ms, value))?;
            }
        }
        if series.len() > self.limits.max_series {
            return Err(PromqlError::new("PromQL series limit exceeded"));
        }
        series.finish(true).map(PromqlValue::Matrix)
    }

    fn eval_subquery(
        &self,
        subquery: &SubqueryExpr,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let end_ms = subquery_time(subquery, context)?;
        let range_ms = i64::try_from(subquery.range.as_millis()).unwrap_or(i64::MAX);
        let start_ms = end_ms.saturating_sub(range_ms);
        let step = subquery.step.unwrap_or(Duration::from_secs(60));
        let step_ms = i64::try_from(step.as_millis()).unwrap_or(i64::MAX);
        if step_ms <= 0 {
            return Err(PromqlError::new("PromQL subquery step must be positive"));
        }
        let first_ms = start_ms
            .div_euclid(step_ms)
            .saturating_add(1)
            .saturating_mul(step_ms);
        let step_count = if first_ms > end_ms {
            0
        } else {
            usize::try_from((end_ms - first_ms) / step_ms)
                .unwrap_or(usize::MAX)
                .saturating_add(1)
        };
        if step_count > self.limits.max_steps {
            return Err(PromqlError::new("PromQL subquery exceeds the step limit"));
        }

        let mut series = SeriesAccumulator::new(context.work, self.limits.max_series);
        for ordinal in 0..step_count {
            let eval_ms = first_ms.saturating_add(
                i64::try_from(ordinal)
                    .unwrap_or(i64::MAX)
                    .saturating_mul(step_ms),
            );
            match self.eval(
                &subquery.expr,
                &EvalContext {
                    eval_ms,
                    start_ms: context.start_ms,
                    end_ms: context.end_ms,
                    lookback: context.lookback,
                    work: context.work,
                },
            )? {
                PromqlValue::Vector(samples) => {
                    for sample in samples {
                        if sample.value.to_bits() != PROMETHEUS_STALE_NAN_BITS {
                            series.push(sample.labels, (eval_ms, sample.value))?;
                        }
                    }
                }
                PromqlValue::Scalar { value, .. } => {
                    series.push(BTreeMap::new(), (eval_ms, value))?;
                }
                PromqlValue::Matrix(_) | PromqlValue::String { .. } => {
                    return Err(PromqlError::new(
                        "PromQL subquery expression must return an instant vector or scalar",
                    ));
                }
            }
            if series.len() > self.limits.max_series {
                return Err(PromqlError::new("PromQL series limit exceeded"));
            }
        }
        series.finish(false).map(PromqlValue::Matrix)
    }

    fn scan_selector(
        &self,
        selector: &VectorSelector,
        start_ms: i64,
        end_ms: i64,
    ) -> Result<Vec<DurableMetricPoint>, PromqlError> {
        if start_ms < 0 || end_ms < 0 {
            return Err(PromqlError::new(
                "pre-epoch metric timestamps are outside the current storage epoch",
            ));
        }
        let name = selector_name(selector);
        let exact_labels = selector
            .matchers
            .matchers
            .iter()
            .filter_map(|matcher| match matcher.op {
                MatchOp::Equal if matcher.name != "__name__" => Some((
                    Arc::<str>::from(matcher.name.as_str()),
                    Arc::<str>::from(matcher.value.as_str()),
                )),
                _ => None,
            })
            .collect::<Vec<_>>();
        self.store
            .query_metrics(&MetricQuery {
                tenant: Arc::clone(&self.tenant),
                partition: None,
                start_offset: None,
                series: None,
                name: name.map(Arc::from),
                exact_labels: Arc::new(exact_labels),
                start_time_unix_nanos: Some(millis_to_nanos(start_ms)?),
                end_time_unix_nanos: Some(millis_to_nanos(end_ms)?),
                limit: self.limits.max_points,
            })
            .map_err(|error| PromqlError::new(error.to_string()))
    }

    fn aggregate(
        &self,
        aggregate: &AggregateExpr,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let PromqlValue::Vector(samples) = self.eval(&aggregate.expr, context)? else {
            return Err(PromqlError::new("aggregation requires an instant vector"));
        };
        let mut groups = BTreeMap::<BTreeMap<String, String>, Vec<f64>>::new();
        for sample in samples {
            let labels = grouped_labels(sample.labels, aggregate.modifier.as_ref());
            groups.entry(labels).or_default().push(sample.value);
        }
        let operation = aggregate.op.to_string();
        let mut output = Vec::with_capacity(groups.len());
        for (labels, values) in groups {
            let value = match operation.as_str() {
                "sum" => values.iter().sum(),
                "avg" => values.iter().sum::<f64>() / values.len() as f64,
                "count" => values.len() as f64,
                "group" => 1.0,
                "min" => values.iter().copied().reduce(f64::min).unwrap_or(f64::NAN),
                "max" => values.iter().copied().reduce(f64::max).unwrap_or(f64::NAN),
                "stddev" => variance(&values).sqrt(),
                "stdvar" => variance(&values),
                _ => {
                    return Err(PromqlError::new(format!(
                        "PromQL aggregator {operation} is not enabled"
                    )));
                }
            };
            output.push(PromqlSample {
                labels,
                timestamp_ms: context.eval_ms,
                value,
            });
        }
        self.bound_vector(output).map(PromqlValue::Vector)
    }

    fn binary(
        &self,
        binary: &BinaryExpr,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let left = self.eval(&binary.lhs, context)?;
        let right = self.eval(&binary.rhs, context)?;
        let op = binary.op.to_string();
        match (left, right) {
            (
                PromqlValue::Scalar {
                    timestamp_ms,
                    value: left,
                },
                PromqlValue::Scalar { value: right, .. },
            ) => Ok(PromqlValue::Scalar {
                timestamp_ms,
                value: binary_float(&op, left, right, binary.return_bool())?.unwrap_or(f64::NAN),
            }),
            (PromqlValue::Vector(samples), PromqlValue::Scalar { value, .. }) => self
                .bound_vector(binary_vector_scalar(
                    samples,
                    value,
                    &op,
                    false,
                    binary.return_bool(),
                )?)
                .map(PromqlValue::Vector),
            (PromqlValue::Scalar { value, .. }, PromqlValue::Vector(samples)) => self
                .bound_vector(binary_vector_scalar(
                    samples,
                    value,
                    &op,
                    true,
                    binary.return_bool(),
                )?)
                .map(PromqlValue::Vector),
            (PromqlValue::Vector(left), PromqlValue::Vector(right)) => self
                .bound_vector(binary_vectors(left, right, binary, &op)?)
                .map(PromqlValue::Vector),
            _ => Err(PromqlError::new("unsupported PromQL binary operand types")),
        }
    }

    fn call(&self, call: &Call, context: &EvalContext<'_>) -> Result<PromqlValue, PromqlError> {
        match call.func.name {
            "time" => Ok(PromqlValue::Scalar {
                timestamp_ms: context.eval_ms,
                value: context.eval_ms as f64 / 1_000.0,
            }),
            "vector" => {
                let value = self.eval(call_arg(call, 0)?, context)?;
                let PromqlValue::Scalar { value, .. } = value else {
                    return Err(PromqlError::new("vector() requires a scalar"));
                };
                Ok(PromqlValue::Vector(vec![PromqlSample {
                    labels: BTreeMap::new(),
                    timestamp_ms: context.eval_ms,
                    value,
                }]))
            }
            "scalar" => {
                let value = self.eval(call_arg(call, 0)?, context)?;
                let PromqlValue::Vector(samples) = value else {
                    return Err(PromqlError::new("scalar() requires an instant vector"));
                };
                Ok(PromqlValue::Scalar {
                    timestamp_ms: context.eval_ms,
                    value: if samples.len() == 1 {
                        samples[0].value
                    } else {
                        f64::NAN
                    },
                })
            }
            "rate" | "irate" | "increase" | "delta" | "idelta" | "changes" | "resets"
            | "sum_over_time" | "avg_over_time" | "min_over_time" | "max_over_time"
            | "count_over_time" | "last_over_time" | "present_over_time" => {
                let value = self.eval(call_arg(call, 0)?, context)?;
                let PromqlValue::Matrix(series) = value else {
                    return Err(PromqlError::new(format!(
                        "{}() requires a range vector",
                        call.func.name
                    )));
                };
                self.range_function(call.func.name, series, context)
            }
            name if is_unary_math(name) => {
                let value = self.eval(call_arg(call, 0)?, context)?;
                map_vector(value, context.eval_ms, |value| unary_math(name, value))
            }
            name => Err(PromqlError::new(format!(
                "PromQL function {name} is not enabled"
            ))),
        }
    }

    fn range_function(
        &self,
        function: &str,
        series: Vec<PromqlSeries>,
        context: &EvalContext<'_>,
    ) -> Result<PromqlValue, PromqlError> {
        let mut output = Vec::new();
        for series in series {
            let values = series.samples.iter().map(|(_, value)| *value);
            let value = match function {
                "sum_over_time" => values.sum(),
                "avg_over_time" => values.sum::<f64>() / series.samples.len() as f64,
                "min_over_time" => values.reduce(f64::min).unwrap_or(f64::NAN),
                "max_over_time" => values.reduce(f64::max).unwrap_or(f64::NAN),
                "count_over_time" => values.len() as f64,
                "last_over_time" => series.samples.last().map_or(f64::NAN, |(_, value)| *value),
                "present_over_time" => f64::from(!series.samples.is_empty()),
                "changes" => series
                    .samples
                    .windows(2)
                    .filter(|pair| pair[0].1 != pair[1].1)
                    .count() as f64,
                "resets" => series
                    .samples
                    .windows(2)
                    .filter(|pair| pair[1].1 < pair[0].1)
                    .count() as f64,
                "delta" => delta(&series.samples, false),
                "idelta" => delta(&series.samples, true),
                "rate" => counter_rate(&series.samples, false),
                "irate" => counter_rate(&series.samples, true),
                "increase" => {
                    let duration = series
                        .samples
                        .last()
                        .zip(series.samples.first())
                        .map_or(0.0, |(last, first)| (last.0 - first.0) as f64 / 1_000.0);
                    counter_rate(&series.samples, false) * duration
                }
                _ => unreachable!("range function was matched by caller"),
            };
            output.push(PromqlSample {
                labels: series.labels,
                timestamp_ms: context.eval_ms,
                value,
            });
        }
        self.bound_vector(output).map(PromqlValue::Vector)
    }

    fn bound_vector(&self, samples: Vec<PromqlSample>) -> Result<Vec<PromqlSample>, PromqlError> {
        if samples.len() > self.limits.max_series {
            Err(PromqlError::new("PromQL series limit exceeded"))
        } else {
            Ok(samples)
        }
    }
}
