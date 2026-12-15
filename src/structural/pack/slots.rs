//! The local template's ordered slots, followed by its typed column values.
//! The existing packed layout IDs determine presence, including raw fallback.

use super::*;

#[derive(Clone, Copy, Default, Debug, PartialEq, Eq)]
#[repr(u8)]
enum Kind {
    #[default]
    Unsigned = 0,
    Delta = 1,
    Signed = 2,
    Bytes = 3,
}

pub(super) fn zigzag(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

pub(super) fn unzigzag(n: u64) -> i64 {
    ((n >> 1) as i64) ^ -((n & 1) as i64)
}

// A numeric lane may never change the original lexical representation.
pub(super) fn number(raw: &[u8]) -> Option<(u64, bool)> {
    let negative = raw.first() == Some(&b'-');
    let digits = &raw[usize::from(negative)..];
    if digits.is_empty()
        || digits.len() > 20
        || (digits[0] == b'0' && (negative || digits.len() != 1))
    {
        return None;
    }
    // Nineteen decimal digits always fit. Only the last digit of a
    // twenty-digit value needs checked arithmetic.
    let mut value = 0_u64;
    for &b in &digits[..digits.len().min(19)] {
        if !b.is_ascii_digit() {
            return None;
        }
        value = value * 10 + u64::from(b - b'0');
    }
    if digits.len() == 20 {
        let b = digits[19];
        if !b.is_ascii_digit() {
            return None;
        }
        value = value.checked_mul(10)?.checked_add(u64::from(b - b'0'))?;
    }
    if negative {
        (value <= 1 << 63).then_some((value.wrapping_neg(), true))
    } else {
        Some((value, false))
    }
}

#[derive(Default, Clone, Copy)]
pub(super) struct Column {
    kind: Kind,
    raw: usize,
    unsigned: usize,
    signed: usize,
    delta: usize,
    large: bool,
    last: u64,
    cursor: usize,
    end: usize,
}

impl Column {
    fn measure(&mut self, value: &[u8]) {
        self.raw += varint_length(value.len() as u64) + value.len();
        if self.kind == Kind::Bytes {
            return;
        }
        let Some((n, negative)) = number(value) else {
            self.kind = Kind::Bytes;
            return;
        };
        if negative {
            self.kind = Kind::Signed;
        } else if n > i64::MAX as u64 {
            self.large = true;
        }
        self.unsigned += varint_length(n);
        self.signed += varint_length(zigzag(n as i64));
        self.delta += varint_length(zigzag(n.wrapping_sub(self.last) as i64));
        self.last = n;
    }

    fn select(&mut self) -> usize {
        self.last = 0;
        if self.kind == Kind::Signed && self.large {
            self.kind = Kind::Bytes;
        }
        if self.kind == Kind::Unsigned && self.delta < self.unsigned {
            self.kind = Kind::Delta;
        }
        let length = match self.kind {
            Kind::Unsigned => self.unsigned,
            Kind::Signed => self.signed,
            Kind::Delta => self.delta,
            Kind::Bytes => self.raw,
        };
        if length >= self.raw {
            self.kind = Kind::Bytes;
        }
        self.end = length.min(self.raw);
        self.end
    }

    fn write(&mut self, payload: &[u8], input: &mut usize, out: &mut [u8]) -> TelemetryResult<()> {
        let start = *input;
        let raw = read_bytes(payload, input)?;
        let mut output = Output {
            bytes: &mut out[..self.end],
            cursor: self.cursor,
        };
        if self.kind == Kind::Bytes {
            output.append(&payload[start..*input])?;
        } else {
            let (n, _) = number(raw).ok_or_else(invalid)?;
            let word = match self.kind {
                Kind::Delta => zigzag(n.wrapping_sub(self.last) as i64),
                Kind::Signed => zigzag(n as i64),
                _ => n,
            };
            self.last = n;
            output.varint(word)?;
        }
        self.cursor = output.cursor;
        Ok(())
    }

    fn read(&mut self, bytes: &[u8], out: &mut Output<'_>) -> TelemetryResult<()> {
        let input = &bytes[..self.end];
        if self.kind == Kind::Bytes {
            let start = self.cursor;
            read_bytes(input, &mut self.cursor)?;
            return out.append(&bytes[start..self.cursor]);
        }
        let word = read_varint(input, &mut self.cursor)?;
        let (mut value, negative) = match self.kind {
            Kind::Delta => {
                self.last = self.last.wrapping_add_signed(unzigzag(word));
                (self.last, false)
            }
            Kind::Signed => {
                let n = unzigzag(word);
                (n.unsigned_abs(), n < 0)
            }
            _ => (word, false),
        };
        // 20 decimal digits or a sign and 19 digits, plus the length byte.
        let mut buffer = [0u8; 21];
        let mut at = buffer.len();
        loop {
            at -= 1;
            buffer[at] = b'0' + (value % 10) as u8;
            value /= 10;
            if value == 0 {
                break;
            }
        }
        if negative {
            at -= 1;
            buffer[at] = b'-';
        }
        buffer[at - 1] = (buffer.len() - at) as u8;
        out.append(&buffer[at - 1..])
    }
}

pub(super) struct Plan {
    starts: [usize; MAX_LOCAL + 1],
    layouts: usize,
    cols: [Column; MAX_SLOTS + 1],
    bytes: usize,
}

impl Default for Plan {
    fn default() -> Self {
        let mut plan = Self {
            starts: [0; MAX_LOCAL + 1],
            layouts: 0,
            cols: [Column::default(); MAX_SLOTS + 1],
            bytes: 0,
        };
        // Column zero always contains the exact raw fallback.
        plan.cols[0].kind = Kind::Bytes;
        plan.starts[0] = 1;
        plan
    }
}

impl Plan {
    pub(super) fn add(&mut self, slots: usize) -> bool {
        let next = self.starts[self.layouts] + slots;
        if next > self.cols.len() {
            return false;
        }
        self.layouts += 1;
        self.starts[self.layouts] = next;
        true
    }

    fn columns(&mut self) -> &mut [Column] {
        &mut self.cols[..self.starts[self.layouts]]
    }

    fn row(
        &mut self,
        index: &EmbeddedFrameIndex,
        ordinal: usize,
    ) -> TelemetryResult<&mut [Column]> {
        Ok(match body_template_id(index, ordinal, self.layouts)? {
            None => &mut self.cols[..1],
            Some(i) => &mut self.cols[self.starts[i]..self.starts[i + 1]],
        })
    }

    pub(super) fn measure(
        &mut self,
        payload: &[u8],
        directory: &[u8],
        index: &EmbeddedFrameIndex,
    ) -> TelemetryResult<bool> {
        let rows = index.record_count as usize;
        let mut pos = 0;
        if read_usize(directory, &mut pos)? != SEEK_CHECKPOINT_INTERVAL {
            return Ok(false);
        }
        if read_usize(directory, &mut pos)? != rows.div_ceil(SEEK_CHECKPOINT_INTERVAL) {
            return Err(invalid());
        }
        let mut at = 0;
        let mut previous = 0;
        for ordinal in 0..rows {
            if ordinal.is_multiple_of(SEEK_CHECKPOINT_INTERVAL) {
                if read_usize(directory, &mut pos)? != at - previous {
                    return Err(invalid());
                }
                previous = at;
            }
            for col in self.row(index, ordinal)? {
                col.measure(read_bytes(payload, &mut at)?);
            }
        }
        require_consumed(directory, pos)?;
        require_consumed(payload, at)?;
        self.bytes = self
            .columns()
            .iter_mut()
            .map(|col| {
                let length = col.select();
                1 + varint_length(length as u64) + length
            })
            .sum();
        Ok(true)
    }

    pub(super) fn storage_bytes(&self) -> usize {
        self.bytes
    }

    pub(super) fn write(
        &mut self,
        payload: &[u8],
        index: &EmbeddedFrameIndex,
        out: &mut Vec<u8>,
    ) -> TelemetryResult<()> {
        for col in self.columns() {
            out.push(col.kind as u8);
            let len = col.end;
            write_varint(len as u64, out);
            col.cursor = out.len();
            col.end = out.len() + len;
            out.resize(col.end, 0);
        }
        let mut at = 0;
        for ordinal in 0..index.record_count as usize {
            for col in self.row(index, ordinal)? {
                col.write(payload, &mut at, out)?;
            }
        }
        self.finish()
    }

    pub(super) fn restore(
        &mut self,
        packed: &[u8],
        at: &mut usize,
        index: &EmbeddedFrameIndex,
        out: &mut Output<'_>,
    ) -> TelemetryResult<()> {
        for (i, col) in self.columns().iter_mut().enumerate() {
            col.kind = match read_byte(packed, at)? {
                0 if i != 0 => Kind::Unsigned,
                1 if i != 0 => Kind::Delta,
                2 if i != 0 => Kind::Signed,
                3 => Kind::Bytes,
                _ => return Err(invalid()),
            };
            let len = read_bytes(packed, at)?.len();
            col.cursor = *at - len;
            col.end = *at;
        }
        let start = out.cursor;
        let mut checkpoints = [0; MAX_ROWS.div_ceil(SEEK_CHECKPOINT_INTERVAL)];
        let rows = index.record_count as usize;
        for ordinal in 0..rows {
            if ordinal.is_multiple_of(SEEK_CHECKPOINT_INTERVAL) {
                checkpoints[ordinal / SEEK_CHECKPOINT_INTERVAL] = out.cursor - start;
            }
            for col in self.row(index, ordinal)? {
                col.read(packed, out)?;
            }
        }
        self.finish()?;
        let points = &checkpoints[..rows.div_ceil(SEEK_CHECKPOINT_INTERVAL)];
        let tail = seekable_directory(out.cursor - start, points, |word| out.varint(word))?;
        out.append(&tail)
    }

    fn finish(&mut self) -> TelemetryResult<()> {
        if self.columns().iter().all(|col| col.cursor == col.end) {
            Ok(())
        } else {
            Err(invalid())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::number;

    #[test]
    fn decimal_limits_preserve_spelling_and_reject_overflow() {
        assert_eq!(number(b"18446744073709551615"), Some((u64::MAX, false)));
        assert_eq!(number(b"-9223372036854775808"), Some((1 << 63, true)));
        for text in [
            "18446744073709551616",
            "-9223372036854775809",
            "1844674407370955161a",
            "184467440737095516150",
            "0.0",
            "01",
            "-0",
            "-",
            "",
        ] {
            assert_eq!(number(text.as_bytes()), None);
        }
    }
}
