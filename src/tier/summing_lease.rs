//! A summing target may have many transactions per page. Its readers already
//! hold the root, which identifies every page and the contiguous group range.
//! Use the already decoded tail to distinguish identical view definitions
//! on unrelated stores, without opening a page or manifest to register a pin.

use super::*;
use std::sync::{LazyLock, RwLock};

// The numeric components of catalog_namespace, followed by the root identity.
// A weak reference keeps that address unique until its registration is removed.
type Namespace = (u128, u32, u32);
type Pin = (Namespace, usize);
type Readers = BTreeMap<Pin, Reader>;
static READERS: LazyLock<RwLock<Readers>> = LazyLock::new(|| RwLock::new(BTreeMap::new()));

struct Reader {
    root: Weak<CatalogRoot>,
    tail: Arc<CatalogPage>,
    count: usize,
    // A refresh owns exactly one transaction, including the selected root.
    // Other consolidations can share groups across many transactions.
    refresh_root: Option<blake3::Hash>,
}

pub(crate) struct SummingLease(Pin);

impl SummingLease {
    // Cover a sparsely occupied map node including its child pointers.
    pub(crate) const BYTES: usize = 12 * size_of::<(Pin, Reader, usize)>();

    pub(crate) fn charge(&self) -> usize {
        Self::BYTES
    }
}

impl Drop for SummingLease {
    fn drop(&mut self) {
        let mut readers = READERS
            .write()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(reader) = readers.get_mut(&self.0) {
            reader.count -= 1;
            if reader.count == 0 {
                readers.remove(&self.0);
            }
        }
    }
}

enum Object {
    Page(u64),
    Group(u64),
}

impl Object {
    fn parse(namespace: &str, key: &str) -> Option<Self> {
        let suffix = key
            .strip_prefix(namespace)?
            .strip_prefix("/transactions/")?;
        let (id, path) = suffix.split_once('/')?;
        if id.len() != 32 || !id.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        if let Some(group) = path.strip_prefix("groups/") {
            let (sequence, _) = group.split_once('/')?;
            return Some(Self::Group(sequence.parse().ok()?));
        }
        let (page, _) = path.strip_prefix("pages/page-")?.split_once('-')?;
        Some(Self::Page(page.parse().ok()?))
    }
}

pub(super) struct SummingPins {
    namespace: Namespace,
    // All snapshots between two rewrites start at the same group. Each
    // disjoint range here requires its own manifest in the bounded list.
    groups: BTreeMap<u64, u64>,
}

impl SummingPins {
    pub(super) fn protects(&self, namespace: &str, key: &str) -> bool {
        match Object::parse(namespace, key) {
            Some(Object::Page(sequence)) => READERS
                .read()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .range((self.namespace, 0)..=(self.namespace, usize::MAX))
                .any(|(_, reader)| {
                    reader.root.upgrade().is_some_and(|root| {
                        root.pages
                            .binary_search_by_key(&sequence, |page| page.page_sequence)
                            .is_ok_and(|index| root.pages[index].page_key == key)
                    })
                }),
            Some(Object::Group(sequence)) => self
                .groups
                .range(..=sequence)
                .next_back()
                .is_some_and(|(_, &last)| sequence <= last),
            None if key.contains("/roots/") => {
                let digest = blake3::hash(key.as_bytes());
                READERS
                    .read()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .range((self.namespace, 0)..=(self.namespace, usize::MAX))
                    .any(|(_, reader)| reader.refresh_root == Some(digest))
            }
            None => false,
        }
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    fn summing_namespace(&self) -> Namespace {
        (
            self.partition.topic_id.get(),
            self.partition.partition_id.get(),
            self.shard_id.get(),
        )
    }

    /// Register before confirming CURRENT. If retirement raced discovery,
    /// drop the tentative pin and let the caller retry the selected root.
    pub(crate) fn pin_summing(
        &self,
        tail: Option<&Arc<CatalogPage>>,
    ) -> TelemetryResult<Option<SummingLease>> {
        self.pin_replacement(tail, None)
    }

    pub(crate) fn pin_refresh(
        &self,
        tail: Option<&Arc<CatalogPage>>,
    ) -> TelemetryResult<Option<SummingLease>> {
        if self.root.pages.is_empty() {
            return Ok(None);
        }
        let [page] = self.root.pages.as_slice() else {
            return Err(bad());
        };
        let [group] = tail.ok_or_else(bad)?.groups.as_slice() else {
            return Err(bad());
        };
        let root = self.current_root_key.as_deref().ok_or_else(bad)?;
        let (transaction, _) = root.rsplit_once("/roots/").ok_or_else(bad)?;
        let (page_tx, _) = page.page_key.rsplit_once("/pages/").ok_or_else(bad)?;
        let (group_tx, _) = group.manifest_key.rsplit_once("/groups/").ok_or_else(bad)?;
        if transaction != page_tx || transaction != group_tx {
            return Err(bad());
        }
        self.pin_replacement(tail, Some(blake3::hash(root.as_bytes())))
    }

    fn pin_replacement(
        &self,
        tail: Option<&Arc<CatalogPage>>,
        refresh_root: Option<blake3::Hash>,
    ) -> TelemetryResult<Option<SummingLease>> {
        let Some(page) = self.root.pages.last() else {
            return Ok(None);
        };
        let tail = tail
            .filter(|tail| tail.page_sequence == page.page_sequence)
            .ok_or_else(bad)?;
        let last = tail.groups.last().ok_or_else(bad)?;
        if last.group_sequence != self.root.generation {
            return Err(bad());
        }
        group_path(&self.namespace, last)?;
        let pin = (self.summing_namespace(), Arc::as_ptr(&self.root).addr());
        {
            let mut readers = READERS
                .write()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            readers
                .entry(pin)
                .or_insert_with(|| Reader {
                    root: Arc::downgrade(&self.root),
                    tail: Arc::clone(tail),
                    count: 0,
                    refresh_root,
                })
                .count += 1;
        }
        let lease = SummingLease(pin);
        self.verify_current_pointer()?;
        Ok(Some(lease))
    }

    /// Resolve the exact tail manifests before any delete or in-place filter.
    /// Each witness is itself in the protected range, so it survives retries,
    /// restarts and further consolidations until the last reader leaves.
    pub(super) fn summing_pins(
        &self,
        retired: &[RetiredObject],
    ) -> TelemetryResult<Option<SummingPins>> {
        // Ordinary appends can only replace a tail already decoded in the
        // snapshot. Groups and full pages first retire at consolidation.
        let Some(base) = self.view_base_generation else {
            return Ok(None);
        };
        let namespace = self.summing_namespace();
        let readers = READERS
            .read()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut readers = readers
            .range((namespace, 0)..=(namespace, usize::MAX))
            .peekable();
        if readers.peek().is_none() {
            return Ok(None);
        }
        if !retired.is_sorted_by(|a, b| a.object_key < b.object_key) {
            return Err(bad());
        }
        let mut groups = BTreeMap::<u64, u64>::new();
        for (_, reader) in readers {
            let Some(root) = reader.root.upgrade() else {
                continue;
            };
            if root.generation > base {
                continue;
            }
            let witness = &reader.tail.groups.last().ok_or_else(bad)?.manifest_key;
            if retired
                .binary_search_by(|item| item.object_key.cmp(witness))
                .is_ok()
            {
                let first = root.pages.first().ok_or_else(bad)?.first_group_sequence;
                let last = groups.entry(first).or_default();
                *last = (*last).max(root.generation);
            }
        }
        Ok(Some(SummingPins { namespace, groups }))
    }

    /// Projection parts own a manifest, a column pack and an index. Reserve
    /// an additional slot for the root supplied by the common publisher.
    pub(crate) fn summing_retirements(&self) -> TelemetryResult<SummingRetirements<'_>> {
        let count = self.root.pages.iter().fold(1usize, |n, page| {
            n.saturating_add(1)
                .saturating_add((page.group_count as usize).saturating_mul(3))
        });
        let limit = usize::try_from(self.config.max_control_object_bytes).unwrap_or(usize::MAX);
        if count > self.config.max_retired_objects || count > limit / size_of::<String>() {
            return Err(capacity());
        }
        let mut keys = Vec::new();
        keys.try_reserve_exact(count).map_err(|_| capacity())?;
        let mut retired = SummingRetirements {
            namespace: &self.namespace,
            remaining: limit
                .checked_sub(keys.capacity() * size_of::<String>())
                .ok_or_else(capacity)?,
            expected: count - 1,
            keys,
        };
        for page in &self.root.pages {
            if !matches!(Object::parse(&self.namespace, &page.page_key), Some(Object::Page(n)) if n == page.page_sequence)
            {
                return Err(bad());
            }
            retired.push(&page.page_key)?;
        }
        Ok(retired)
    }
}

fn capacity() -> TelemetryError {
    TelemetryError::ObjectStore(
        "consolidation exceeds the exact retired-object ownership bound".into(),
    )
}

fn bad() -> TelemetryError {
    TelemetryError::CorruptTier("invalid summing retirement set".into())
}

fn group_path<'a>(namespace: &str, entry: &'a CatalogGroupEntry) -> TelemetryResult<&'a str> {
    let key = &entry.manifest_key;
    let (group, leaf) = key.rsplit_once('/').ok_or_else(bad)?;
    let digest = leaf.strip_prefix("manifest-").and_then(|name| {
        name.strip_suffix(".bin")
            .or_else(|| name.strip_suffix(".json"))
    });
    if digest != Some(entry.manifest_checksum.as_str())
        || !matches!(Object::parse(namespace, key), Some(Object::Group(n)) if n == entry.group_sequence)
    {
        return Err(bad());
    }
    Ok(group)
}

pub(crate) struct SummingRetirements<'a> {
    namespace: &'a str,
    remaining: usize,
    expected: usize,
    keys: Vec<String>,
}

impl SummingRetirements<'_> {
    fn push(&mut self, key: &str) -> TelemetryResult<()> {
        if self.keys.len() >= self.expected {
            return Err(bad());
        }
        self.remaining = self.remaining.checked_sub(key.len()).ok_or_else(capacity)?;
        self.keys.push(key.to_owned());
        Ok(())
    }

    /// Called once per verified manifest during the full aggregation scan.
    /// A page can refer to a different transaction for each group.
    pub(crate) fn group(
        &mut self,
        entry: &CatalogGroupEntry,
        manifest: &TierGroupManifest,
    ) -> TelemetryResult<()> {
        let group = group_path(self.namespace, entry)?;
        if manifest.group_sequence != entry.group_sequence || manifest.artifacts.len() != 2 {
            return Err(bad());
        }
        self.push(&entry.manifest_key)?;
        for artifact in &manifest.artifacts {
            let (parent, name) = artifact.object_key.rsplit_once('/').ok_or_else(bad)?;
            if parent != group || !name.starts_with(artifact.kind.key_name()) {
                return Err(bad());
            }
            self.push(&artifact.object_key)?;
        }
        Ok(())
    }

    pub(crate) fn finish(self) -> TelemetryResult<Vec<String>> {
        if self.keys.len() != self.expected {
            return Err(bad());
        }
        Ok(self.keys)
    }
}
