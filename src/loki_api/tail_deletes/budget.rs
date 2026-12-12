use std::io::{self, Write};
use std::mem::size_of;

use super::*;

impl ApiState {
    pub(in crate::loki_api) fn publish_live_push(&self, tenant: String, entries: Vec<LokiEntry>) {
        let notification = if let Some(runtime) = self
            .production
            .as_ref()
            .filter(|runtime| runtime.has_read_memory_budget())
        {
            if entries.is_empty() || self.live.receiver_count() == 0 {
                return;
            }
            let retained_bytes = entries.iter().fold(
                size_of::<BoundedLivePush>()
                    .saturating_add(2 * size_of::<usize>())
                    .saturating_add(tenant.capacity())
                    .saturating_add(entries.capacity().saturating_mul(size_of::<LokiEntry>())),
                |bytes, entry| bytes.saturating_add(entry_heap_bytes(entry)),
            );
            match runtime.try_tail_bytes(retained_bytes) {
                Some(memory) => LivePush::Bounded(Arc::new(BoundedLivePush {
                    tenant,
                    entries,
                    retained_bytes,
                    _memory: memory,
                })),
                None => LivePush::Lagged(entries.len() as u64),
            }
        } else {
            LivePush::Legacy { tenant, entries }
        };
        let _ = self.live.send(notification);
    }
}

pub(super) fn entry_heap_bytes(entry: &LokiEntry) -> usize {
    entry
        .line
        .capacity()
        .saturating_add(map_bytes(&entry.labels))
        .saturating_add(map_bytes(&entry.structured_metadata))
}

fn map_bytes(map: &BTreeMap<String, String>) -> usize {
    if map.is_empty() {
        return 0;
    }
    // Charge room for the root node, spare node slots, and individual string allocations.
    const ROOT_BYTES: usize = 12 * size_of::<(String, String)>() + 16 * size_of::<usize>();
    const PAIR_BYTES: usize = 3 * size_of::<(String, String)>() + 4 * size_of::<usize>();
    map.iter().fold(ROOT_BYTES, |bytes, (key, value)| {
        bytes
            .saturating_add(PAIR_BYTES)
            .saturating_add(key.capacity())
            .saturating_add(value.capacity())
    })
}

pub(super) fn bounded_message(payload: &Value, maximum: usize) -> Option<Message> {
    let mut writer = TailJson {
        bytes: Vec::with_capacity(maximum),
        maximum,
    };
    serde_json::to_writer(&mut writer, payload).ok()?;
    let bytes = String::from_utf8(writer.bytes).ok()?;
    Some(Message::Text(bytes.into()))
}

struct TailJson {
    bytes: Vec<u8>,
    maximum: usize,
}

impl Write for TailJson {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > self.maximum - self.bytes.len() {
            return Err(io::ErrorKind::WriteZero.into());
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
