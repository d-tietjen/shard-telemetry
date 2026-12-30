//! Stage each frame once. If the next retained allocation cannot fit, spill
//! the prefix only for a writer that explicitly supplied a spool path.

use super::*;
use crate::ingest_pack::IndexedIngestFrame;
use crate::tier::{PackPlan, SealedPack};
use std::io::BufWriter;

pub(super) struct Output<'a> {
    path: Option<&'a Path>,
    buffer: usize,
    pack: Option<SealedPack>,
    file: Option<BufWriter<File>>,
}

impl<'a> Output<'a> {
    pub(super) fn new(
        path: Option<&'a Path>,
        buffer: usize,
        blocks: usize,
        plan: Option<PackPlan<'_>>,
    ) -> Self {
        Self {
            path,
            buffer,
            pack: plan.and_then(|plan| plan.begin(blocks)),
            file: None,
        }
    }

    pub(super) fn write(
        &mut self,
        frame: &IndexedIngestFrame,
        mut compact: Option<&mut Vec<u8>>,
        regrouped: bool,
    ) -> TelemetryResult<()> {
        if let Some(pack) = &mut self.pack {
            let retained = match compact.as_deref_mut() {
                Some(body) => {
                    let capacity = body.capacity();
                    // Take the winning encoder allocation. The next frame can
                    // use the ordinary encoder scratch once we pay its capacity.
                    pack.retain(capacity, || std::mem::take(body).into())
                }
                None => {
                    // A regrouped frame was just produced by zstd::bulk.
                    // Original frames remain charged to the resident stripe.
                    let extra = if regrouped {
                        zstd::zstd_safe::compress_bound(frame.structural_bytes)
                    } else {
                        0
                    };
                    pack.retain(extra, || frame.compressed.clone())
                }
            };
            if retained {
                return Ok(());
            }
        }
        let file = match &mut self.file {
            Some(file) => file,
            None => {
                let file = self.file.insert(BufWriter::with_capacity(
                    self.buffer,
                    open_truncated(
                        self.path.ok_or(TelemetryError::RecordTooLarge)?,
                        "create ingest payload pack",
                    )?,
                ));
                if let Some(pack) = self.pack.take() {
                    for chunk in pack.into_chunks() {
                        file.write_all(&chunk)
                            .map_err(|error| storage_io("spill ingest payload pack", error))?;
                    }
                }
                file
            }
        };
        let bytes = compact.map_or(&frame.compressed[..], |body| body.as_slice());
        file.write_all(bytes)
            .map_err(|error| storage_io("write ingest payload pack", error))
    }

    pub(super) fn finish(self) -> TelemetryResult<Option<SealedPack>> {
        if let Some(mut file) = self.file {
            file.flush()
                .map_err(|error| storage_io("flush ingest payload pack", error))?;
            file.get_ref()
                .sync_data()
                .map_err(|error| storage_io("sync ingest payload pack", error))?;
        }
        Ok(self.pack)
    }
}
