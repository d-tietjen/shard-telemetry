//! Frames individual values before Serde can allocate from streamed catalog JSON.

use std::io::{self, BufRead};

use serde::de::DeserializeOwned;

use crate::{TelemetryError, TelemetryResult};

use super::decode_json;

pub(super) struct LegacyJson<R> {
    reader: R,
    raw: Vec<u8>,
    max_value_bytes: usize,
}

impl<R: BufRead> LegacyJson<R> {
    pub(super) fn new(reader: R, max_value_bytes: usize) -> Self {
        Self {
            reader,
            raw: Vec::new(),
            max_value_bytes,
        }
    }

    pub(super) fn object(
        &mut self,
        mut member: impl FnMut(&str, &mut Self) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        self.collection(b'{', b'}', |input| {
            let field: String = input.value()?;
            input.expect(b':')?;
            member(&field, input)
        })
    }

    pub(super) fn array(
        &mut self,
        value: impl FnMut(&mut Self) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        self.collection(b'[', b']', value)
    }

    pub(super) fn finish(&mut self) -> TelemetryResult<()> {
        if self.nonspace()?.is_some() {
            return Err(malformed());
        }
        Ok(())
    }

    pub(super) fn value_once<T: DeserializeOwned>(
        &mut self,
        output: &mut Option<T>,
    ) -> TelemetryResult<()> {
        if output.is_some() {
            return Err(malformed());
        }
        *output = Some(self.value()?);
        Ok(())
    }

    pub(super) fn value<T: DeserializeOwned>(&mut self) -> TelemetryResult<T> {
        let first = self.nonspace()?.ok_or_else(malformed)?;
        let compound = matches!(first, b'{' | b'[');
        let quoted = first == b'"';
        let mut depth = 0_usize;
        let mut within_string = false;
        let mut escaped = false;
        self.raw.clear();
        while let Some(byte) = self.peek()? {
            if !compound && !quoted && (matches!(byte, b',' | b']' | b'}') || whitespace(byte)) {
                break;
            }
            self.push(byte)?;
            self.reader.consume(1);
            if within_string {
                if escaped {
                    escaped = false;
                } else if byte == b'\\' {
                    escaped = true;
                } else if byte == b'"' {
                    within_string = false;
                    if quoted {
                        break;
                    }
                }
            } else {
                match byte {
                    b'"' => within_string = true,
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth = depth.checked_sub(1).ok_or_else(malformed)?;
                        if depth == 0 {
                            break;
                        }
                    }
                    _ => {}
                }
            }
        }
        decode_json(&self.raw, "legacy control value")
    }

    fn collection(
        &mut self,
        begin: u8,
        end: u8,
        mut element: impl FnMut(&mut Self) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        self.expect(begin)?;
        if self.nonspace()? == Some(end) {
            self.reader.consume(1);
            return Ok(());
        }
        loop {
            element(self)?;
            match self.nonspace()? {
                Some(byte) if byte == end => {
                    self.reader.consume(1);
                    return Ok(());
                }
                Some(b',') => self.reader.consume(1),
                _ => return Err(malformed()),
            }
        }
    }

    fn push(&mut self, byte: u8) -> TelemetryResult<()> {
        if self.raw.len() == self.max_value_bytes {
            return Err(value_limit());
        }
        if self.raw.len() == self.raw.capacity() {
            let desired = self
                .raw
                .capacity()
                .saturating_mul(2)
                .max(128)
                .min(self.max_value_bytes);
            self.raw
                .try_reserve_exact(desired - self.raw.len())
                .map_err(|_| value_limit())?;
        }
        self.raw.push(byte);
        Ok(())
    }

    fn expect(&mut self, byte: u8) -> TelemetryResult<()> {
        if self.nonspace()? != Some(byte) {
            return Err(malformed());
        }
        self.reader.consume(1);
        Ok(())
    }

    fn nonspace(&mut self) -> TelemetryResult<Option<u8>> {
        while let Some(byte) = self.peek()? {
            if !whitespace(byte) {
                return Ok(Some(byte));
            }
            self.reader.consume(1);
        }
        Ok(None)
    }

    fn peek(&mut self) -> TelemetryResult<Option<u8>> {
        self.reader
            .fill_buf()
            .map(|bytes| bytes.first().copied())
            .map_err(reader_error)
    }
}

fn whitespace(byte: u8) -> bool {
    matches!(byte, b' ' | b'\t' | b'\r' | b'\n')
}

fn reader_error(error: io::Error) -> TelemetryError {
    let message = error.to_string();
    error
        .into_inner()
        .and_then(|inner| inner.downcast::<TelemetryError>().ok())
        .map_or_else(|| TelemetryError::StorageIo(message), |inner| *inner)
}

fn malformed() -> TelemetryError {
    TelemetryError::CorruptTier("invalid legacy control JSON structure".into())
}

fn value_limit() -> TelemetryError {
    TelemetryError::InvalidQuery("native query capacity exceeded for a legacy control entry".into())
}
