//! Static application declarations shared by both logger destinations.
//! Match separators exactly. Keep unmatched fragments as borrowed UTF-8.
use super::AUDIENCE;
use eden_logger::LogLevel;
use eden_logger::declared::{Kind, Parameter, Render, Template, Value};

const fn field(name: &'static str, kind: Kind) -> Parameter {
    Parameter {
        name,
        kind,
        unit: None,
        missing: None,
        render: Render::Display,
    }
}

// A level is part of a declared identity. Each static definition is registered
// once with the sending pool. No corpus text becomes a registry key.
macro_rules! levels {
    ($shape:literal, $literals:expr, $fields:expr) => {{
        const fn template(id: &'static str, level: LogLevel) -> Template {
            const LITERALS: &[&str] = $literals;
            const FIELDS: &[Parameter] = $fields;
            Template {
                id,
                level,
                audience: AUDIENCE,
                literals: LITERALS,
                parameters: FIELDS,
            }
        }
        [
            template(
                concat!("searchbench.", $shape, ".v1.trace"),
                LogLevel::Trace,
            ),
            template(
                concat!("searchbench.", $shape, ".v1.debug"),
                LogLevel::Debug,
            ),
            template(concat!("searchbench.", $shape, ".v1.info"), LogLevel::Info),
            template(concat!("searchbench.", $shape, ".v1.warn"), LogLevel::Warn),
            template(
                concat!("searchbench.", $shape, ".v1.error"),
                LogLevel::Error,
            ),
        ]
    }};
}

const NAMED: &[Parameter] = &[
    field("prefix", Kind::Text),
    field("key", Kind::Text),
    field("value", Kind::U64),
    field("tail", Kind::Text),
];

const LEVELS: usize = 5;
pub(super) static FORMS: [[Template; LEVELS]; 5] = [
    levels!(
        "access",
        &["", " [", "] \"", " ", " HTTP/", "\" ", " ", "", ""],
        &[
            field("origin", Kind::Text),
            field("date", Kind::Text),
            field("method", Kind::Text),
            field("target", Kind::Text),
            field("version", Kind::Text),
            field("status", Kind::U64),
            field("bytes", Kind::U64),
            field("tail", Kind::Text),
        ]
    ),
    levels!("json-uint", &["", "\"", "\":", "", ""], NAMED),
    levels!("json-spaced-uint", &["", "\"", "\": ", "", ""], NAMED),
    levels!("kv-uint", &["", "", "=", "", ""], NAMED),
    levels!(
        "words-uint",
        &["", " ", " ", ""],
        &[
            field("prefix", Kind::Text),
            field("value", Kind::U64),
            field("tail", Kind::Text),
        ]
    ),
];
pub(super) const COUNT: usize = FORMS.len() * LEVELS;

enum Shape {
    Access,
    Json,
    SpacedJson,
    Pair,
    Words,
}

type Slots<'a> = [Value<'a>; 8];

// Restrict Display to tokens that it reproduces byte for byte, including zero.
fn decimal(token: &str) -> Option<u64> {
    if token.len() > 20
        || !token.as_bytes().first()?.is_ascii_digit()
        || (token.len() > 1 && token.starts_with('0'))
    {
        return None;
    }
    token.parse().ok()
}

fn leading_number(text: &str) -> Option<(u64, &str)> {
    let end = text.bytes().take(21).take_while(u8::is_ascii_digit).count();
    let (token, tail) = text.split_at(end);
    Some((decimal(token)?, tail))
}

fn key_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-')
}

fn named<'a>(line: &'a str, json: bool, args: &mut Slots<'a>) -> Option<Shape> {
    let separator = if json { "\":" } else { "=" };
    for (at, _) in line.match_indices(separator) {
        let before = &line[..at];
        let after = &line[at + separator.len()..];
        let (prefix, key, shape, after) = if json {
            let Some((prefix, key)) = before.rsplit_once('"') else {
                continue;
            };
            if !prefix.trim_end().ends_with(['{', ',']) || !key.chars().all(key_char) {
                continue;
            }
            if let Some(rest) = after.strip_prefix(' ') {
                (prefix, key, Shape::SpacedJson, rest)
            } else {
                (prefix, key, Shape::Json, after)
            }
        } else {
            let prefix = before.trim_end_matches(key_char);
            if !prefix.is_empty() && !prefix.ends_with(char::is_whitespace) {
                continue;
            }
            (prefix, &before[prefix.len()..], Shape::Pair, after)
        };
        if key.is_empty() {
            continue;
        }
        let Some((number, tail)) = leading_number(after) else {
            continue;
        };
        if json {
            if !tail.trim_start().starts_with([',', '}']) {
                continue;
            }
        } else if !tail.is_empty() && !tail.starts_with(char::is_whitespace) {
            continue;
        }
        args[..4].copy_from_slice(&[
            Value::Text(prefix),
            Value::Text(key),
            Value::U64(number),
            Value::Text(tail),
        ]);
        return Some(shape);
    }
    None
}

fn extract<'a>(line: &'a str, args: &mut Slots<'a>) -> Option<Shape> {
    if line.trim_start().starts_with('{') {
        return named(line, true, args);
    }
    if let Some((origin, rest)) = line.split_once(" [")
        && let Some((date, request)) = rest.split_once("] \"")
    {
        let (method, request) = request.split_once(' ')?;
        let (target, response) = request.split_once(" HTTP/")?;
        let (version, response) = response.split_once("\" ")?;
        let (status, rest) = response.split_once(' ')?;
        let status = decimal(status)?;
        let (bytes, tail) = leading_number(rest)?;
        if origin.is_empty()
            || date.is_empty()
            || method.is_empty()
            || target.is_empty()
            || version.is_empty()
            || !method.bytes().all(|b| b.is_ascii_uppercase())
            || !(100..=999).contains(&status)
            || !(tail.is_empty() || tail.starts_with(char::is_whitespace))
        {
            return None;
        }
        *args = [
            Value::Text(origin),
            Value::Text(date),
            Value::Text(method),
            Value::Text(target),
            Value::Text(version),
            Value::U64(status),
            Value::U64(bytes),
            Value::Text(tail),
        ];
        return Some(Shape::Access);
    }
    if line.contains('=') {
        return named(line, false, args);
    }
    for (at, _) in line.match_indices(' ') {
        let prefix = &line[..at];
        let (token, tail) = line[at + 1..].split_once(' ')?;
        if !prefix.is_empty()
            && !tail.is_empty()
            && let Some(number) = decimal(token)
        {
            args[..3].copy_from_slice(&[
                Value::Text(prefix),
                Value::U64(number),
                Value::Text(tail),
            ]);
            return Some(Shape::Words);
        }
    }
    None
}

pub(super) fn index<'a>(level: LogLevel, body: &'a str, args: &mut Slots<'a>) -> Option<usize> {
    let shape = extract(body, args)?;
    let slot = match level {
        LogLevel::Trace => 0,
        LogLevel::Debug => 1,
        LogLevel::Info => 2,
        LogLevel::Warn => 3,
        LogLevel::Error => 4,
    };
    Some(shape as usize * LEVELS + slot)
}
