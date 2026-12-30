//! Construct expected answers independently of the store's token and group
//! indexes. The caller also verifies all predicate inputs by full scan.
use super::{Case, Result, Server, Store, TENANT, Trial, fixture::log};
use arrow_array::{Array, StringArray, TimestampNanosecondArray, UInt64Array};
use arrow_ipc::reader::StreamReader;
use shard_telemetry::{AnalyticsColumn as Col, AnalyticsGroupKey, AnalyticsScanRequest, LokiStore};
use std::{collections::BTreeMap, io::Cursor};

pub(super) struct Query {
    pub uri: String,
    scan: AnalyticsScanRequest,
    expected: Vec<(i64, String)>,
    groups: BTreeMap<String, u64>,
}

impl Query {
    pub fn new(case: Case, n: usize) -> Self {
        let (token, first) = match case {
            Case::Sparse => ("needle", 0),
            Case::Window => ("completed", n * 7 / 8),
            Case::Count => ("payment", 0),
            _ => ("completed", 0),
        };
        let start = log(first).timestamp_unix_nanos;
        let end = log(n - 1).timestamp_unix_nanos + 1;
        let mut scan = AnalyticsScanRequest::new(TENANT);
        scan.start_timestamp_unix_nanos = Some(start);
        scan.end_timestamp_unix_nanos = Some(end);
        scan.case_insensitive_message_tokens.push(token.into());
        let projection = match case {
            Case::Count => {
                scan.columns = vec![Col::Offset];
                scan.cardinality_only = true;
                "cardinality_only=1&columns=offset"
            }
            Case::Group => {
                scan.group_by = vec![AnalyticsGroupKey::SeverityText];
                scan.wire_format = shard_telemetry::AnalyticsWireFormat::JsonLines;
                "wire=json&group_by=severity_text"
            }
            _ => {
                scan.columns = vec![Col::Timestamp, Col::Message];
                "columns=timestamp,message"
            }
        };
        let uri = format!(
            "/shardtelemetry/api/v1/clickhouse/scan?{projection}&message_token_ci={token}&start_ns={start}&end_ns={end}"
        );
        let mut expected = Vec::new();
        let mut groups = BTreeMap::new();
        for e in (first..n).map(log) {
            if e.message
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|s| s == token)
            {
                expected.push((e.timestamp_unix_nanos as i64, e.message.to_string()));
                *groups.entry(e.severity_text.to_string()).or_default() += 1;
            }
        }
        Self {
            uri,
            scan,
            expected,
            groups,
        }
    }

    pub fn matches(&self) -> usize {
        self.expected.len()
    }

    // Reject trailing bytes, extra columns, unexpected nulls, missing or
    // duplicate rows. Unordered queries compare the complete sorted multiset.
    pub fn verify(&self, bytes: &[u8]) -> Result<()> {
        if !self.scan.group_by.is_empty() {
            let mut groups = BTreeMap::new();
            for line in std::str::from_utf8(bytes)?.lines() {
                #[derive(serde::Deserialize)]
                #[serde(deny_unknown_fields)]
                struct Row {
                    keys: [String; 1],
                    count: u64,
                }
                let Row { keys: [key], count } = serde_json::from_str(line)?;
                if groups.insert(key, count).is_some() {
                    return Err("repeated aggregate".into());
                }
            }
            return self.check_groups(groups);
        }
        let mut input = Cursor::new(bytes);
        let mut actual = Vec::new();
        let mut count = 0;
        let reader = StreamReader::try_new(&mut input, None)?;
        for batch in reader {
            let b = batch?;
            if b.schema().fields().len() != self.scan.columns.len()
                || b.schema()
                    .fields()
                    .iter()
                    .zip(&self.scan.columns)
                    .any(|(a, c)| a.name() != c.name())
                || b.columns().iter().any(|a| a.null_count() > 0)
            {
                return Err("invalid projected columns".into());
            }
            if self.scan.cardinality_only {
                let values = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<UInt64Array>()
                    .ok_or("wrong cardinality type")?;
                if values.values().iter().any(|&v| v != 0) {
                    return Err("unexpected cardinality data".into());
                }
                count += b.num_rows();
            } else {
                let times = b
                    .column(0)
                    .as_any()
                    .downcast_ref::<TimestampNanosecondArray>()
                    .ok_or("invalid timestamp")?;
                let messages = b
                    .column(1)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or("invalid message")?;
                actual.extend(
                    (0..b.num_rows()).map(|i| (times.value(i), messages.value(i).to_owned())),
                );
            }
        }
        if input.position() != bytes.len() as u64
            || !bytes.ends_with(&[255, 255, 255, 255, 0, 0, 0, 0])
        {
            return Err("trailing or incomplete Arrow stream".into());
        }
        if self.scan.cardinality_only {
            self.check_count(count)
        } else {
            self.check_rows(actual)
        }
    }

    fn check_groups(&self, actual: BTreeMap<String, u64>) -> Result<()> {
        if actual != self.groups {
            return Err(format!("group totals differ: {actual:?}").into());
        }
        Ok(())
    }
    fn check_rows(&self, mut actual: Vec<(i64, String)>) -> Result<()> {
        actual.sort_unstable();
        if actual != self.expected {
            return Err(format!(
                "expected {} matching rows, received {}",
                self.matches(),
                actual.len()
            )
            .into());
        }
        Ok(())
    }
    fn check_count(&self, actual: usize) -> Result<()> {
        if actual != self.matches() {
            return Err("incorrect cardinality".into());
        }
        Ok(())
    }

    // Repeat directly on the calling thread to include its allocations. This
    // excludes the router and delivery, and may use a different projection path.
    pub fn direct(&self, trial: &mut Trial, server: &Server, store: &Store) -> Result<()> {
        let q = &self.scan;
        if !q.group_by.is_empty() {
            let mut result = Vec::new();
            trial.measure(server, "group-direct", self.matches(), || {
                store.scan_analytics_grouped(q, &mut |rows| {
                    result.extend_from_slice(rows);
                    Ok(())
                })?;
                Ok(())
            })?;
            let mut groups = BTreeMap::new();
            for row in result {
                let [Some(key)] = row.keys.as_slice() else {
                    return Err("invalid key".into());
                };
                if groups.insert(key.to_string(), row.count).is_some() {
                    return Err("duplicate group".into());
                }
            }
            self.check_groups(groups)
        } else if q.cardinality_only {
            let mut total = 0;
            trial.measure(server, "count-direct", self.matches(), || {
                store.scan_analytics_cardinality(q, &mut |n| {
                    total += n;
                    Ok(())
                })?;
                Ok(())
            })?;
            self.check_count(usize::try_from(total)?)
        } else {
            let mut result = Vec::with_capacity(self.matches());
            trial.measure(server, "filter-direct", self.matches(), || {
                store.scan_analytics(q, &mut |rows| {
                    result.extend(
                        rows.iter()
                            .map(|r| (r.timestamp_unix_nanos, r.message.clone())),
                    );
                    Ok(())
                })?;
                Ok(())
            })?;
            self.check_rows(
                result
                    .into_iter()
                    .map(|(t, b)| (t, b.unwrap_or_default().to_string()))
                    .collect(),
            )
        }
    }
}
