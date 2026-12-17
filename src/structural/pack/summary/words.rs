//! Negative evidence for whole ASCII words in raw messages and variable
//! slots. A set bit can only increase how many rows the reader verifies.
use super::*;
use crate::query::scan_clickhouse_tokens;

const BYTES: usize = 128;
const MIN: usize = 16;

fn bits(word: &str) -> Option<[usize; 2]> {
    // Keep identifiers containing digits out of this small filter. Match
    // the exact token scanner's boundaries and ASCII case folding.
    if word.is_empty() || !word.bytes().all(|b| b.is_ascii_alphabetic()) {
        return None;
    }
    let h = hash_bytes(word.bytes().map(|b| b.to_ascii_lowercase()));
    Some([h as usize, (h >> 32) as usize])
}

pub(super) fn excludes(filter: &[u8], word: &str) -> bool {
    !filter.is_empty()
        && bits(word).is_some_and(|indices| {
            indices
                .into_iter()
                .any(|i| filter[(i / 8) & (filter.len() - 1)] & (1 << (i % 8)) == 0)
        })
}

pub(super) fn read<'a>(bytes: &'a [u8], at: &mut usize) -> TelemetryResult<&'a [u8]> {
    let n = usize::from(read_byte(bytes, at)?);
    if n != 0 && (!(MIN..=BYTES).contains(&n) || !n.is_power_of_two()) {
        return Err(invalid());
    }
    let end = *at + n;
    let data = bytes.get(*at..end).ok_or_else(invalid)?;
    *at = end;
    Ok(data)
}

pub(super) struct Words([u8; BYTES]);

impl Words {
    pub(super) fn new() -> Self {
        Self([0; BYTES])
    }

    pub(super) fn add(&mut self, raw: &[u8]) -> TelemetryResult<()> {
        scan_clickhouse_tokens(std::str::from_utf8(raw).map_err(|_| invalid())?, |token| {
            if let Some(indices) = bits(token) {
                for i in indices {
                    self.0[(i / 8) & (BYTES - 1)] |= 1 << (i % 8);
                }
            }
        });
        Ok(())
    }

    pub(super) fn write(mut self, out: &mut Output<'_>) -> TelemetryResult<()> {
        // Reserve the length and cell count. Fold complete buckets so no
        // set bit disappears even at the smallest admitted power of two.
        let room = out.bytes.len().saturating_sub(out.cursor + 2);
        let set: usize = self.0.iter().map(|b| b.count_ones() as usize).sum();
        let mut n = BYTES;
        while n >= MIN && (n > room || (n > MIN && set <= n)) {
            n /= 2;
            for i in 0..n {
                self.0[i] |= self.0[n + i];
            }
        }
        if n < MIN {
            n = 0;
        }
        out.append(&[n as u8])?;
        out.append(&self.0[..n])
    }
}
