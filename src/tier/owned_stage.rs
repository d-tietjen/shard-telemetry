//! The object-only writer has no local source to replay. A failed PUT can
//! still arrive after its caller returns, even after a successful HEAD miss.
//! Keep the exact keys under a non-expiring PENDING until uploads finish.
//! Only then may the ordinary timed selection and its CURRENT fence take over.
use super::*;

// A delayed compare can select a root long after it was serialized.
// Keep the new deadlines at MAX on disk, even for older readers. Every
// owner starts the persisted grace on confirmation or verified adoption.
// The next generation carries those absolute deadlines without resetting
// them, so continued appends cannot prevent eventual reclamation.
impl CatalogRoot {
    pub(super) fn encode_candidate(&self, grace_millis: Option<u64>) -> TelemetryResult<Vec<u8>> {
        #[derive(Serialize)]
        struct Candidate<'a> {
            #[serde(flatten)]
            root: &'a CatalogRoot,
            owned_retirement_grace_millis: u64,
        }
        match grace_millis {
            None => encode_json(self, "catalog root"),
            Some(owned_retirement_grace_millis) => encode_json(
                &Candidate {
                    root: self,
                    owned_retirement_grace_millis,
                },
                "catalog root",
            ),
        }
    }

    pub(super) fn confirm_owned_retirements(&mut self, bytes: &[u8]) -> TelemetryResult<()> {
        #[derive(Deserialize)]
        struct Timing {
            owned_retirement_grace_millis: Option<u64>,
        }
        if self
            .retired_objects
            .iter()
            .any(|r| r.delete_after_unix_millis == u64::MAX)
        {
            let timing: Timing = decode_json(bytes, "catalog retirement grace")?;
            if let Some(grace) = timing.owned_retirement_grace_millis {
                self.start_retirement_grace(grace);
            }
        }
        Ok(())
    }

    pub(super) fn start_retirement_grace(&mut self, grace_millis: u64) {
        // Round the observed selection time up for a nonzero grace.
        let after = unix_time_millis()
            .saturating_add(u64::from(grace_millis != 0))
            .saturating_add(grace_millis);
        for item in &mut self.retired_objects {
            if item.delete_after_unix_millis == u64::MAX {
                item.delete_after_unix_millis = after;
            }
        }
    }
}

// One preselection receipt per signal. The writer reserves this amount even
// when all three signals on an owner have a failed stage at the same time.
pub(crate) const OWNED_STAGE_BYTES: usize = 4 * 1024;

#[derive(Debug)]
pub(super) struct OwnedStage {
    transaction: CatalogTransaction,
    prior: Option<blake3::Hash>,
    uploads_started: bool,
    uploads: Uploads,
    protected: bool,
    journal_uncertain: bool,
}

#[derive(Clone, Copy, Debug)]
pub(super) struct Single {
    pub(super) ordinal: usize,
    pub(super) bytes: u64,
    pub(super) digest: blake3::Hash,
}

#[derive(Clone, Copy, Debug)]
pub(super) enum Uploads {
    Settled,
    Single(Single),
    Ambiguous,
}

impl Uploads {
    pub(super) fn put(
        &mut self,
        owned: bool,
        ordinal: usize,
        expected: &ObjectMetadata,
        put: impl FnOnce() -> TelemetryResult<ObjectMetadata>,
    ) -> TelemetryResult<ObjectMetadata> {
        if !owned {
            return put();
        }
        let (result, outstanding, committed) = crate::s3_object_store::measure_upload(put);
        if outstanding > 0 {
            *self = if matches!(self, Self::Settled)
                && outstanding == 1
                && !committed
                && result.is_err()
                && let Ok(digest) = blake3::Hash::from_hex(&expected.content_digest)
            {
                Self::Single(Single {
                    ordinal,
                    bytes: expected.bytes,
                    digest,
                })
            } else {
                Self::Ambiguous
            };
        }
        result
    }
}

// A journal can be removed only if its own create and every other upload
// were acknowledged. One unresolved create at a unique transaction key
// can be settled by reading back that request's entire expected contents.
#[derive(Debug)]
pub(super) struct Delayed {
    id: [u8; 32],
    journal: blake3::Hash,
    single: Single,
    arrived: bool,
    deleted: bool,
}

pub(crate) fn delayed_bytes(max_retired_objects: usize) -> usize {
    (max_retired_objects / 5).saturating_mul(size_of::<Delayed>())
}

fn version(token: Option<&str>) -> Option<blake3::Hash> {
    token.map(|value| blake3::hash(value.as_bytes()))
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    // A pinned or released marker can survive a crash before the first
    // selection. Never reset this writer's handoff budget on such a prefix.
    #[cfg(test)]
    pub(crate) fn has_writer_marker(&self) -> TelemetryResult<bool> {
        Ok(self.current_version.is_some() || self.store.head(&self.pending_key())?.is_some())
    }

    // Reserve room for a handoff before sending the first PUT. Use the same
    // per-partition catalog control allowance as the writer's other metadata.
    pub(crate) fn unsettled_limit(&self) -> u64 {
        (self.config.max_control_object_bytes / OWNED_STAGE_BYTES as u64)
            .min((self.config.max_retired_objects / 5) as u64)
    }

    pub(crate) fn unsettled_limit_reached(&self) -> bool {
        self.unsettled_stages >= self.unsettled_limit()
    }

    // Only the fixed five-key in-memory group enters this path. Its marker
    // remains charged even if an outage outlives the producer's receipt.
    pub(super) fn remember_claim(
        &mut self,
        transaction: &CatalogTransaction,
        prior: Option<&str>,
    ) -> TelemetryResult<()> {
        let keys = &transaction.owned_objects;
        let bytes = size_of::<OwnedStage>()
            + transaction.transaction_id.len()
            + transaction.target_root_key.len()
            + keys.len() * size_of::<String>()
            + keys.iter().map(String::len).sum::<usize>();
        if keys.len() != 5 || bytes > OWNED_STAGE_BYTES {
            return Err(TelemetryError::RecordTooLarge);
        }
        self.owned_stage = Some(Box::new(OwnedStage {
            transaction: transaction.clone(),
            prior: version(prior),
            uploads_started: false,
            uploads: Uploads::Settled,
            protected: false,
            journal_uncertain: false,
        }));
        Ok(())
    }

    pub(super) fn start_uploads(&mut self) {
        if let Some(stage) = &mut self.owned_stage {
            stage.uploads_started = true;
            stage.uploads = Uploads::Ambiguous;
        }
    }

    pub(super) fn finish_uploads(
        &mut self,
        transaction: &mut CatalogTransaction,
        uploads: Uploads,
        success: bool,
    ) -> TelemetryResult<()> {
        let Some(stage) = &mut self.owned_stage else {
            return Ok(());
        };
        stage.uploads = uploads;
        if success {
            if matches!(uploads, Uploads::Settled) {
                transaction.owned_uploads = false;
                transaction.owned_settled = true;
            } else {
                // A retried page/root may outlive ordinary catalog retirement.
                // Make its ownership durable before permitting selection.
                self.protect_owned_uploads()?;
            }
        }
        Ok(())
    }

    fn protect_owned_uploads(&mut self) -> TelemetryResult<()> {
        let stage = self.owned_stage.as_mut().expect("owned transaction");
        if stage.protected {
            return Ok(());
        }
        let transaction = stage.transaction.clone();
        let recoverable = if let Uploads::Single(single) = stage.uploads
            && !stage.journal_uncertain
        {
            let id = transaction
                .transaction_id
                .as_bytes()
                .try_into()
                .map_err(|_| TelemetryError::CorruptTier("invalid transaction id".into()))?;
            let journal = blake3::hash(&encode_json(&transaction, "unsettled uploads")?);
            self.delayed_uploads
                .try_reserve_exact(1)
                .map_err(|_| TelemetryError::RecordTooLarge)?;
            Some(Delayed {
                id,
                journal,
                single,
                arrived: false,
                deleted: false,
            })
        } else {
            None
        };
        let (result, outstanding, _) =
            crate::s3_object_store::measure_upload(|| self.preserve_uploads(&transaction));
        // A later successful handoff cannot settle an earlier journal PUT.
        // Admission failures and definite rejections leave no such request.
        let stage = self.owned_stage.as_mut().expect("owned transaction");
        stage.journal_uncertain |= outstanding != 0;
        result?;
        if let Some(receipt) = recoverable
            && !stage.journal_uncertain
        {
            self.delayed_uploads.push_back(receipt);
        }
        stage.protected = true;
        self.unsettled_stages += 1;
        Ok(())
    }

    // Bound recovery work to one transaction per new seal. A failed proof
    // stays charged, rotating behind other pending uploads for fairness.
    pub(super) fn reap_one_upload(&mut self) {
        let Some(mut receipt) = self.delayed_uploads.pop_front() else {
            return;
        };
        if self.reap_upload(&mut receipt).unwrap_or(false) {
            self.unsettled_stages -= 1;
        } else {
            self.delayed_uploads.push_back(receipt);
        }
    }

    fn reap_upload(&self, receipt: &mut Delayed) -> TelemetryResult<bool> {
        let id = std::str::from_utf8(&receipt.id).expect("transaction id");
        let key = format!("{}/transactions/{id}/UNSETTLED", self.namespace);
        if !receipt.deleted {
            let marker = self.store.get(&key, OWNED_STAGE_BYTES as u64)?;
            if blake3::hash(&marker) != receipt.journal {
                return Ok(false);
            }
            let transaction: CatalogTransaction = decode_json(&marker, "unsettled uploads")?;
            transaction.validate(&self.namespace, self.max_transaction_objects())?;
            if !receipt.arrived {
                let single = receipt.single;
                let Some(object) = transaction.owned_objects.get(single.ordinal) else {
                    return Ok(false);
                };
                if self
                    .store
                    .head(object)?
                    .is_none_or(|m| m.bytes != single.bytes)
                {
                    return Ok(false);
                }
                let mut hash = blake3::Hasher::new();
                let mut offset = 0;
                while offset < single.bytes {
                    let end = single.bytes.min(offset.saturating_add(64 << 10));
                    let chunk = self.store.get_range(object, offset..end)?;
                    if chunk.len() as u64 != end - offset {
                        return Ok(false);
                    }
                    hash.update(&chunk);
                    offset = end;
                }
                if hash.finalize() != single.digest {
                    return Ok(false);
                }
                receipt.arrived = true;
            }
            for object in &transaction.owned_objects {
                self.store.delete(object)?;
            }
            receipt.deleted = true;
        }
        self.store.delete(&key)?;
        Ok(true)
    }

    /// Replace only our staging marker. No CURRENT has been dispatched if
    /// this compare loses its reply, whichever marker we observe next time.
    pub(super) fn arm_selection(
        &self,
        transaction: &CatalogTransaction,
        marker: String,
    ) -> TelemetryResult<String> {
        if self.owned_stage.is_none() {
            return Ok(marker);
        }
        let bytes = encode_json(transaction, "staged catalog PENDING")?;
        let ready = self
            .store
            .compare_and_swap(&self.pending_key(), Some(&marker), &bytes)?;
        verify_bytes_metadata(&bytes, &ready, "staged catalog PENDING")?;
        if ready.version_token.is_empty() || ready.version_token == marker {
            return Err(TelemetryError::ObjectStoreUnavailable(
                "staged PENDING did not advance its version".into(),
            ));
        }
        Ok(ready.version_token)
    }

    // A CURRENT fence cannot cancel an immutable PUT. Retain exact ownership
    // before PENDING moves, including when an earlier provider retry might
    // arrive after a later attempt has succeeded. Normalize the lease so a
    // delayed handoff and a recovery opener always write identical bytes.
    pub(super) fn preserve_uploads(&self, transaction: &CatalogTransaction) -> TelemetryResult<()> {
        let key = format!(
            "{}/transactions/{}/UNSETTLED",
            self.namespace, transaction.transaction_id
        );
        let mut pinned = transaction.clone();
        pinned.reclaim_after_unix_millis = u64::MAX;
        let bytes = encode_json(&pinned, "unsettled uploads")?;
        ensure_control_size(bytes.len(), OWNED_STAGE_BYTES as u64, "unsettled uploads")?;
        let stored = self.store.put_bytes_if_absent(&key, &bytes)?;
        verify_bytes_metadata(&bytes, &stored, "unsettled uploads")
    }

    /// Only the live owner can prove that it never dispatched CURRENT. A
    /// different process must leave a pinned stage alone, regardless of age.
    pub(super) fn reconcile_owned_stage(&mut self) -> TelemetryResult<()> {
        let Some(stage) = &self.owned_stage else {
            return Ok(());
        };
        let key = self.pending_key();
        let observed = self.store.head(&key)?;
        let token = observed.as_ref().map(|m| m.version_token.as_str());
        let transaction = &stage.transaction;
        let changed = || {
            TelemetryError::ObjectStoreUnavailable(
                "object writer no longer owns its staging marker".into(),
            )
        };
        let mut released = false;
        if version(token) == stage.prior {
            // A delayed claim could still win against that old version.
            // Advance it conditionally even when PENDING is still absent.
            if stage.uploads_started {
                return Err(changed());
            }
        } else {
            let metadata = observed.as_ref().ok_or_else(changed)?;
            self.validate_pending_metadata(metadata)?;
            let active = self.read_transaction(&key, metadata, None)?;
            if self.store.head(&key)?.as_ref() != Some(metadata) {
                return Err(changed());
            }
            if active.transaction_id != transaction.transaction_id {
                // The new version displaced our claim (or an unacknowledged
                // release). Never release or overwrite the successor. Ordinary
                // CURRENT and PENDING reconciliation still runs before append.
                released = true;
            } else if active.target_root_key != transaction.target_root_key
                || active.target_generation != transaction.target_generation
                || (!active.released && active.owned_objects != transaction.owned_objects)
            {
                return Err(changed());
            } else {
                released = active.released;
            }
        }
        if stage.uploads_started {
            if matches!(stage.uploads, Uploads::Settled) {
                // No CURRENT was sent, or its actual fence is now durable.
                // Idempotent cleanup can resume after a lost DELETE reply.
                for object in &transaction.owned_objects {
                    self.store.delete(object)?;
                }
            } else if !stage.protected {
                self.protect_owned_uploads()?;
            }
        }
        if !released {
            let stage = self.owned_stage.as_ref().expect("reconciled transaction");
            self.release_marker(&stage.transaction, token)?;
        }
        self.owned_stage = None;
        if let Some(reservation) = &mut self.recovery_reservation {
            reservation.settle(false)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn confirmed_grace_preserves_unconfirmed_writer_keys_across_appends() {
        let topic = TopicPartition::new(
            TelemetrySignal::Logs.topic_id(),
            shard_stream_core::LogicalPartitionId::new(0),
        );
        let shard = ShardId::new(0);
        let namespace = catalog_namespace(shard, topic);
        let mut root = CatalogRoot::empty(shard, topic);
        root.retired_objects = vec![
            RetiredObject {
                object_key: format!("{namespace}/late-upload"),
                delete_after_unix_millis: UNCONFIRMED_RETIREMENT,
            },
            RetiredObject {
                object_key: format!("{namespace}/old-root"),
                delete_after_unix_millis: u64::MAX,
            },
        ];
        let candidate = root.encode_candidate(Some(500)).expect("candidate");
        let mut reopened: CatalogRoot = decode_json(&candidate, "catalog root").expect("root");
        let before = unix_time_millis();
        reopened
            .confirm_owned_retirements(&candidate)
            .expect("confirmed grace");
        reopened.validate(shard, topic).expect("selected root");
        let deadline = reopened.retired_objects[1].delete_after_unix_millis;
        assert_eq!(
            reopened.retired_objects[0].delete_after_unix_millis,
            UNCONFIRMED_RETIREMENT
        );
        assert!(deadline >= before + 501 && deadline < UNCONFIRMED_RETIREMENT);

        reopened.retired_objects.push(RetiredObject {
            object_key: format!("{namespace}/next-root"),
            delete_after_unix_millis: u64::MAX,
        });
        reopened.start_retirement_grace(500);
        assert_eq!(
            reopened.retired_objects[0].delete_after_unix_millis,
            UNCONFIRMED_RETIREMENT
        );
        assert_eq!(
            reopened.retired_objects[1].delete_after_unix_millis,
            deadline
        );
        assert!(reopened.retired_objects[2].delete_after_unix_millis >= before + 501);
    }
}
