//! An optional count directory for mixed frames without a dimension table.
//! A word can span adjacent variable fields. Scan the original byte order
//! across fragments, without constructing the message or a token vector.
use super::*;
use crate::query::clickhouse_token_separator;
use crate::{CaseSensitivity, LogPredicate};

pub(super) const TAG: u8 = 0x80;
const WIDTH: usize = 12;
const LIMIT: usize = 16;
const BUCKETS: usize = 256;
const MAP: usize = BUCKETS / 8;

fn bucket(word: &[u8]) -> u8 {
    // Fold in the high bytes. Truncating FNV to the low byte would
    // make each output bit depend on only the lowest input bits.
    let h = hash_bytes(word.iter().map(u8::to_ascii_lowercase));
    let h = h ^ (h >> 32);
    let h = h ^ (h >> 16);
    (h ^ (h >> 8)) as u8
}

#[derive(Clone, Copy, Default)]
struct Entry {
    word: [u8; WIDTH],
    last: u16,
    rows: u16,
}

impl Entry {
    fn word(&self) -> &[u8] {
        let n = self.word.iter().position(|&b| b == 0).unwrap_or(WIDTH);
        &self.word[..n]
    }
}

#[derive(Default)]
struct Token {
    bytes: [u8; WIDTH],
    len: usize,
}

impl Token {
    fn push(&mut self, fragment: &[u8], row: u16, table: &mut [Entry; BUCKETS]) {
        for &byte in fragment {
            if clickhouse_token_separator(byte) {
                self.finish(row, table);
            } else if self.len < WIDTH && byte.is_ascii_alphabetic() {
                self.bytes[self.len] = byte.to_ascii_lowercase();
                self.len += 1;
            } else {
                // Ignore the whole token, including any suffix after a slot.
                self.len = WIDTH + 1;
            }
        }
    }

    fn finish(&mut self, row: u16, table: &mut [Entry; BUCKETS]) {
        let n = std::mem::take(&mut self.len);
        if !(1..=WIDTH).contains(&n) {
            return;
        }
        let entry = &mut table[usize::from(bucket(&self.bytes[..n]))];
        // Never replace the first word. A collision leaves the bit set
        // and cannot give a late arrival an incomplete positive count.
        if entry.rows == 0 {
            entry.word[..n].copy_from_slice(&self.bytes[..n]);
        }
        if entry.last != row
            && entry.word[..n] == self.bytes[..n]
            && entry.word.get(n).is_none_or(|&b| b == 0)
        {
            entry.last = row;
            entry.rows += 1;
        }
    }
}

pub(super) fn write(
    out: &mut Output<'_>,
    index: &EmbeddedFrameIndex,
    shapes: &[Shape<'_>],
    bodies: &[u8],
) -> TelemetryResult<()> {
    const { assert!(MAX_ROWS < u16::MAX as usize) };
    if out.bytes.len().saturating_sub(out.cursor) < 1 + MAP {
        return out.append(&[0]);
    }
    let mut table = [Entry::default(); BUCKETS];
    let mut cursor = 0;
    for ordinal in 0..index.record_count {
        let row = ordinal as u16 + 1;
        let mut token = Token::default();
        if let Some(layout) = body_template_id(index, ordinal as usize, shapes.len())? {
            let literals = shapes[layout].literals;
            let mut pos = 0;
            let n = read_usize(literals, &mut pos)?;
            for i in 0..n {
                if i > 0 {
                    token.push(read_bytes(bodies, &mut cursor)?, row, &mut table);
                }
                token.push(read_bytes(literals, &mut pos)?, row, &mut table);
            }
        } else {
            token.push(read_bytes(bodies, &mut cursor)?, row, &mut table);
        }
        token.finish(row, &mut table);
    }
    require_consumed(bodies, cursor)?;
    encode(out, &table)
}

fn encode(out: &mut Output<'_>, table: &[Entry; BUCKETS]) -> TelemetryResult<()> {
    let mut occupied = [0u8; MAP];
    let mut top = [0u8; LIMIT];
    let mut len = 0;
    for (id, entry) in table.iter().enumerate() {
        if entry.rows == 0 {
            continue;
        }
        occupied[id / 8] |= 1 << (id % 8);
        if entry.rows < 2 {
            continue;
        }
        let at = top[..len].partition_point(|&i| table[usize::from(i)].rows >= entry.rows);
        if at < LIMIT {
            len = (len + 1).min(LIMIT);
            top.copy_within(at..len - 1, at + 1);
            top[at] = id as u8;
        }
    }
    let header = out.cursor;
    out.append(&[TAG])?;
    out.append(&occupied)?;
    // Spend the remaining bytes on the most frequent words first.
    let mut room = out.bytes.len() - out.cursor;
    let mut kept = 0;
    for i in 0..len {
        let cost = table[usize::from(top[i])].word().len() + 3;
        if cost <= room {
            room -= cost;
            top[kept] = top[i];
            kept += 1;
        }
    }
    // Canonical bucket order also lets a reader reject duplicates in one pass.
    top[..kept].sort_unstable();
    for &id in &top[..kept] {
        let entry = &table[usize::from(id)];
        let word = entry.word();
        out.append(&[word.len() as u8])?;
        out.append(word)?;
        out.append(&entry.rows.to_le_bytes())?;
    }
    out.bytes[header] |= kept as u8;
    Ok(())
}

pub(super) fn needle(query: &LogQuery) -> Option<&[u8]> {
    let LogPredicate::MessageToken {
        value,
        case_sensitivity: CaseSensitivity::Insensitive,
    } = &query.predicate
    else {
        return None;
    };
    (query.terms.is_empty()
        && query
            .exact_fields
            .iter()
            .all(|f| f.key.as_ref() == "resource.loki.tenant")
        && (1..=WIDTH).contains(&value.len())
        && value.as_bytes().iter().all(u8::is_ascii_alphabetic))
    .then_some(value.as_bytes())
}

pub(super) fn read(
    data: &[u8],
    at: &mut usize,
    n: usize,
    rows: u32,
    needle: Option<&[u8]>,
) -> TelemetryResult<Option<u32>> {
    if n > LIMIT {
        return Err(invalid());
    }
    let end = *at + MAP;
    let map = data.get(*at..end).ok_or_else(invalid)?;
    *at = end;
    let present = |id: u8| map[usize::from(id / 8)] & (1 << (id % 8)) != 0;
    let mut answer = needle.filter(|word| !present(bucket(word))).map(|_| 0);
    let mut last = None;
    for _ in 0..n {
        let len = usize::from(read_byte(data, at)?);
        let end = *at + len;
        let word = data.get(*at..end).ok_or_else(invalid)?;
        *at = end;
        if !(1..=WIDTH).contains(&len) || !word.iter().all(u8::is_ascii_lowercase) {
            return Err(invalid());
        }
        let id = bucket(word);
        let hits = u32::from(u16::from_le_bytes([
            read_byte(data, at)?,
            read_byte(data, at)?,
        ]));
        if last.is_some_and(|i| id <= i) || !present(id) || !(2..=rows).contains(&hits) {
            return Err(invalid());
        }
        last = Some(id);
        if needle.is_some_and(|v| v.eq_ignore_ascii_case(word)) {
            answer = Some(hits);
        }
    }
    Ok(answer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tight_directory_keeps_the_top_word_and_rejects_noncanonical_lengths() {
        let mut table = [Entry::default(); BUCKETS];
        let (mut cold, mut hot) = (b"cool", b"warm");
        if bucket(cold) > bucket(hot) {
            std::mem::swap(&mut cold, &mut hot);
        }
        assert!(bucket(cold) < bucket(hot));
        for row in 1..=9 {
            let mut token = Token::default();
            token.push(if row < 3 { cold } else { hot }, row, &mut table);
            token.finish(row, &mut table);
        }
        let mut data = [0; 1 + MAP + 7];
        encode(
            &mut Output {
                bytes: &mut data,
                cursor: 0,
            },
            &table,
        )
        .expect("one word");
        assert_eq!(data[0], TAG | 1);
        let lookup = |d: &[u8], key: &[u8]| read(d, &mut 1, 1, 9, Some(key));
        assert_eq!(lookup(&data, hot).expect("present"), Some(7));
        assert_eq!(lookup(&data, cold).expect("unlisted"), None);
        let mut malformed = data.to_vec();
        malformed[1 + MAP] |= 0x80;
        malformed.insert(2 + MAP, 0);
        assert!(lookup(&malformed, hot).is_err());
        let mut duplicate = data.to_vec();
        duplicate.extend_from_slice(&data[1 + MAP..]);
        assert!(read(&duplicate, &mut 1, 2, 9, Some(hot)).is_err());
    }

    #[test]
    fn split_tokens_and_collisions_preserve_exact_row_counts() {
        const { assert!(size_of::<[Entry; BUCKETS]>() + size_of::<Token>() + LIMIT + MAP < 5 << 10) };
        let message = "ERROR! error; err0r; x_error; éerror; Errors; ABCDEFGHIJKL; abcdefghijklm";
        let mut table = [Entry::default(); BUCKETS];
        for (i, _) in message.char_indices() {
            let mut token = Token::default();
            let (a, b) = message.as_bytes().split_at(i);
            for part in [a, &[][..], b] {
                token.push(part, i as u16 + 1, &mut table);
            }
            token.finish(i as u16 + 1, &mut table);
        }
        let mut data = [0; 256];
        let mut out = Output {
            bytes: &mut data,
            cursor: 0,
        };
        encode(&mut out, &table).expect("counts");
        let n = out.cursor;
        let rows = message.chars().count() as u32;
        let count = |word: &[u8]| {
            let mut at = 1;
            let hits = read(
                &data[..n],
                &mut at,
                usize::from(data[0] & !TAG),
                rows,
                Some(word),
            )
            .expect("lookup");
            assert_eq!(at, n);
            hits
        };
        assert_eq!(count(b"error"), Some(rows));
        assert_eq!(count(b"ERROR"), Some(rows));
        assert_eq!(count(b"abcdefghijkl"), Some(rows));
        let collision = (b'a'..=b'z')
            .flat_map(|a| (b'a'..=b'z').flat_map(move |b| (b'a'..=b'z').map(move |c| [a, b, c])))
            .find(|s| bucket(s) == bucket(b"error"))
            .expect("collision");
        assert_eq!(count(&collision), None);
        assert_eq!(count(b"unrelated"), Some(0));
        let mut other = Token::default();
        other.push(&collision, 200, &mut table);
        other.finish(200, &mut table);
        assert_eq!(u32::from(table[usize::from(bucket(b"error"))].rows), rows);
    }
}
