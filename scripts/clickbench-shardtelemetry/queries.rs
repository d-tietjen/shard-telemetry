//! Only native projection operations. Final result shaping is inside each trial.
use super::*;
use shard_telemetry::{ProjectionAggregate, ProjectionBucket, ProjectionOrder, ViewColumn as Col};

fn order(name: &str, descending: bool) -> ProjectionOrder {
    ProjectionOrder {
        column: name.into(),
        descending,
        nulls_first: false,
    }
}

fn filter(name: &str, op: ProjectionOp, value: Cell) -> ProjectionFilter {
    ProjectionFilter {
        column: name.into(),
        op,
        value,
    }
}

fn scalar(value: &Cell) -> Result<Value> {
    Ok(match value {
        Cell::Int32(n) => json!(n),
        Cell::Int64(n) => json!(n),
        Cell::UInt64(n) => json!(n),
        Cell::String(s) => json!(s),
        _ => return Err("unexpected query result type".into()),
    })
}

fn count(snapshot: &ProjectionSnapshot<'_>, filters: Vec<ProjectionFilter>) -> Result<u64> {
    let result = snapshot.aggregate(&ProjectionAggregate {
        columns: vec![Col::key(ALL), Col::count("n")],
        filters,
        ..Default::default()
    })?;
    match result.rows.as_slice() {
        [] => Ok(0),
        [row] => match row.as_slice() {
            [Cell::UInt32(1), Cell::UInt64(n)] => Ok(*n),
            _ => Err("invalid count group".into()),
        },
        _ => Err("unexpected count groups".into()),
    }
}

pub(super) fn execute(snapshot: &ProjectionSnapshot<'_>, number: u8) -> Result<Vec<Vec<Value>>> {
    use ProjectionOp::{Eq, Ge, Le, Ne};
    let ad = || filter("AdvEngineID", Ne, Cell::Int32(0));
    let nonempty = |field| filter(field, Ne, Cell::String(String::new()));
    let mut grouped = ProjectionAggregate::default();
    let mut offset: usize = 0;
    let keys: &[&str] = match number {
        1 => return Ok(vec![vec![json!(count(snapshot, vec![])?)]]),
        2 => return Ok(vec![vec![json!(count(snapshot, vec![ad()])?)]]),
        5 | 6 => {
            let key = if number == 5 {
                "UserID"
            } else {
                "SearchPhrase"
            };
            // No LIMIT: the native group budget must hold the complete distinct set.
            let distinct = snapshot.aggregate(&ProjectionAggregate {
                columns: vec![Col::key(key), Col::count("n")],
                ..Default::default()
            })?;
            return Ok(vec![vec![json!(distinct.rows.len())]]);
        }
        3 => {
            let result = snapshot.aggregate(&ProjectionAggregate {
                columns: vec![
                    Col::key(ALL),
                    Col::sum("AdvEngineID", "total"),
                    Col::count("n"),
                    Col::sum("ResolutionWidth", "width"),
                ],
                ..Default::default()
            })?;
            if let [row] = result.rows.as_slice()
                && let [
                    Cell::UInt32(1),
                    Cell::Int64(sum),
                    Cell::UInt64(n),
                    Cell::Int64(width),
                ] = row.as_slice()
                && *n > 0
            {
                return Ok(vec![vec![
                    json!(sum),
                    json!(n),
                    json!(*width as f64 / *n as f64),
                ]]);
            }
            return Err("invalid totals".into());
        }
        7 => {
            let mut range = Vec::new();
            for descending in [false, true] {
                let result = snapshot.select(&ProjectionQuery {
                    columns: vec!["EventDate".into()],
                    order_by: vec![order("EventDate", descending)],
                    limit: 1,
                    ..Default::default()
                })?;
                range.push(scalar(
                    result
                        .rows
                        .first()
                        .and_then(|r| r.first())
                        .ok_or("empty date range")?,
                )?);
            }
            return Ok(vec![range]);
        }
        8 => {
            grouped.filters.push(ad());
            &["AdvEngineID"]
        }
        13 | 15 => {
            grouped.filters.push(nonempty("SearchPhrase"));
            if number == 13 {
                &["SearchPhrase"]
            } else {
                &["SearchEngineID", "SearchPhrase"]
            }
        }
        16 => &["UserID"],
        17 | 18 => &["UserID", "SearchPhrase"],
        20 | 25..=27 => {
            let (name, filters, order_by, limit) = if number == 20 {
                let filters = vec![filter("UserID", Eq, Cell::Int64(435090932899640449))];
                let n = usize::try_from(count(snapshot, filters.clone())?)?;
                ("UserID", filters, vec![], n)
            } else {
                let mut by = Vec::new();
                if number != 26 {
                    by.push(order("EventTime", false));
                }
                if number != 25 {
                    by.push(order("SearchPhrase", false));
                }
                ("SearchPhrase", vec![nonempty("SearchPhrase")], by, 10)
            };
            let result = snapshot.select(&ProjectionQuery {
                columns: vec![name.into()],
                filters,
                order_by,
                limit,
            })?;
            if number == 20 && result.rows.len() != limit {
                return Err("incomplete user selection".into());
            }
            return result
                .rows
                .iter()
                .map(|row| Ok(vec![scalar(&row[0])?]))
                .collect();
        }
        30 => {
            let result = snapshot.aggregate(&ProjectionAggregate {
                columns: vec![
                    Col::key(ALL),
                    Col::sum("ResolutionWidth", "total"),
                    Col::count("n"),
                ],
                ..Default::default()
            })?;
            let [row] = result.rows.as_slice() else {
                return Err("missing width totals".into());
            };
            let [Cell::UInt32(1), Cell::Int64(width), Cell::UInt64(n)] = row.as_slice() else {
                return Err("invalid width totals".into());
            };
            let mut totals = Vec::with_capacity(90);
            for addend in 0..90_i64 {
                let extra = i64::try_from(*n)?
                    .checked_mul(addend)
                    .ok_or("width product overflow")?;
                totals.push(json!(width.checked_add(extra).ok_or("width sum overflow")?));
            }
            return Ok(vec![totals]);
        }
        31..=33 => {
            if number != 33 {
                grouped.filters.push(nonempty("SearchPhrase"));
            }
            if number == 31 {
                &["SearchEngineID", "ClientIP"]
            } else {
                &["WatchID", "ClientIP"]
            }
        }
        34 | 35 => &["URL"],
        36 => &["ClientIP"],
        37..=39 | 42 | 43 => {
            let days = |day| -> Result<Cell> {
                let date = chrono::NaiveDate::from_ymd_opt(2013, 7, day).ok_or("invalid date")?;
                Ok(Cell::Int32(
                    date.signed_duration_since(
                        chrono::NaiveDate::from_ymd_opt(1970, 1, 1).ok_or("invalid epoch")?,
                    )
                    .num_days()
                    .try_into()?,
                ))
            };
            let (start, end) = if number == 43 { (14, 15) } else { (1, 31) };
            grouped.filters.extend([
                filter("CounterID", Eq, Cell::Int32(62)),
                filter("EventDate", Ge, days(start)?),
                filter("EventDate", Le, days(end)?),
                filter("IsRefresh", Eq, Cell::Int32(0)),
            ]);
            if number != 39 {
                grouped
                    .filters
                    .push(filter("DontCountHits", Eq, Cell::Int32(0)));
            }
            match number {
                37 | 38 => {
                    let key = if number == 37 { "URL" } else { "Title" };
                    grouped.filters.push(nonempty(key));
                    if number == 37 { &["URL"] } else { &["Title"] }
                }
                39 => {
                    offset = 1000;
                    grouped.filters.extend([
                        filter("IsLink", Ne, Cell::Int32(0)),
                        filter("IsDownload", Eq, Cell::Int32(0)),
                    ]);
                    &["URL"]
                }
                42 => {
                    offset = 10000;
                    grouped
                        .filters
                        .push(filter("URLHash", Eq, Cell::Int64(2868770270353813622)));
                    &["WindowClientWidth", "WindowClientHeight"]
                }
                _ => {
                    offset = 1000;
                    grouped.columns.push(Col::bucket(
                        ProjectionBucket::Minute,
                        "EventTime",
                        "minute",
                    ));
                    &[]
                }
            }
        }
        _ => return Err("unsupported query number".into()),
    };
    grouped.columns.extend(keys.iter().map(|key| Col::key(key)));
    grouped.columns.push(Col::count("n"));
    if matches!(number, 31..=33) {
        grouped.columns.extend([
            Col::sum("IsRefresh", "refreshes"),
            Col::sum("ResolutionWidth", "width"),
        ]);
    }
    if number != 18 {
        grouped.order_by.push(if number == 43 {
            order("minute", false)
        } else {
            order("n", true)
        });
    }
    if number != 8 {
        grouped.limit = Some(offset + 10);
    }
    let result = snapshot.aggregate(&grouped)?;
    let mut answer = Vec::new();
    for row in result.rows.into_iter().skip(offset) {
        let mut values = row.iter().map(scalar).collect::<Result<Vec<_>>>()?;
        if number == 35 {
            values.insert(0, json!(1));
        }
        if number == 36 {
            let Cell::Int32(ip) = &row[0] else {
                return Err("expected signed IP".into());
            };
            for delta in 1..=3 {
                values.insert(
                    delta as usize,
                    json!(ip.checked_sub(delta).ok_or("ClientIP underflow")?),
                );
            }
        }
        if matches!(number, 31..=33) {
            let n = values[2]
                .as_u64()
                .filter(|n| *n != 0)
                .ok_or("invalid group count")?;
            let width = values[4].as_i64().ok_or("invalid width sum")?;
            values[4] = json!(width as f64 / n as f64);
        }
        answer.push(values);
    }
    Ok(answer)
}
