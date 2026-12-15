//! A refresh publishes from a short-lived target handle. A failed CAS
//! readback must survive that handle without retaining a root or a batch.

use super::*;

#[derive(Clone, Copy, Debug)]
pub(crate) struct RefreshReceipt {
    previous: Option<blake3::Hash>,
    candidate: blake3::Hash,
    // Recovery can also lose its reply after conditionally replacing CURRENT.
    fence: Option<blake3::Hash>,
}

impl RefreshReceipt {
    /// Repeated recovery against the same token must dispatch identical bytes.
    /// Either delayed compare may win before the next owner poll.
    pub(super) fn fence_nonce(&self, version: &str) -> String {
        let mut hash = blake3::Hasher::new_derive_key("shard-telemetry refresh fence v1");
        hash.update(self.candidate.as_bytes());
        hash.update(version.as_bytes());
        hash.finalize().to_hex()[..32].to_owned()
    }

    pub(super) fn remember_fence(&mut self, bytes: &[u8]) {
        self.fence = Some(blake3::hash(bytes));
    }
}

pub(super) type BeforeSelect<'a> = &'a dyn Fn(RefreshReceipt) -> TelemetryResult<()>;

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// A synthetic first fence has a CURRENT token but no selected root.
    pub(crate) fn has_selected_root(&self) -> bool {
        self.current_root_key.is_some()
    }

    fn current_token_hash(&self) -> Option<blake3::Hash> {
        self.current_version
            .as_ref()
            .map(|v| blake3::hash(v.as_bytes()))
    }

    pub(super) fn refresh_receipt(&self, candidate: &[u8]) -> RefreshReceipt {
        RefreshReceipt {
            previous: self.current_token_hash(),
            candidate: blake3::hash(candidate),
            fence: None,
        }
    }

    /// Confirm the exact pointer, including the transaction-specific root
    /// and positions. An unchanged generation is not evidence either way.
    pub(crate) fn confirm_refresh(
        &mut self,
        receipt: &mut RefreshReceipt,
        opened: Option<blake3::Hash>,
    ) -> TelemetryResult<bool> {
        // Recovery may have fenced an absent CURRENT and lost its own
        // acknowledgement. A real zero-row selection still has a root key.
        let fenced_first = receipt.previous.is_none()
            && self.root.generation == 0
            && self.current_root_key.is_none()
            && self.view_positions.is_none();
        let current = self.current_token_hash();
        let own_fence = opened.is_some() && opened == receipt.fence;
        if current == receipt.previous || fenced_first || own_fence {
            // A fence preserves the selected root and cursor. Only the exact
            // bytes dispatched by this owner can replace an existing token.
            receipt.previous = current;
            let _ = self.recover_pending_with_receipt(Some(receipt))?;
            self.verify_current_pointer()?;
            return Ok(false);
        }
        if opened != Some(receipt.candidate) {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "refresh target changed outside its owner, reopen the writer".into(),
            ));
        }
        self.verify_current_pointer()?;
        Ok(true)
    }

    /// The sole scheduler has exclusive publication rights for this target.
    /// Retire previously selected keys before taking the shared staging slot.
    pub(crate) fn reclaim_refresh(&mut self) -> TelemetryResult<()> {
        // A restarted owner can have an unfinished first create but no
        // receipt and no published root. Fence it before staging new work.
        if self.current_root_key.is_none() {
            let _ = self.recover_pending_transaction()?;
        }
        self.reclaim_retired_objects()
    }
}
