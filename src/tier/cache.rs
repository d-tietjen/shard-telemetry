use super::*;

mod ranges;
mod warming;
pub(crate) use ranges::{Payloads, Prefetched};

pub(super) enum Fill {
    Demand,
    Import,
    Warm,
}

// Ordered bounds support both containment and the next resident interval.
// Reopening with another chunk size can never reinterpret an old offset.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub(super) struct CacheKey {
    object: [u8; 32],
    start: u64,
    end: u64,
}

fn object_id(key: &str, version: &str) -> [u8; 32] {
    let mut hash = blake3::Hasher::new();
    hash.update(b"range-v2");
    hash.update(&(key.len() as u64).to_le_bytes());
    hash.update(key.as_bytes());
    hash.update(version.as_bytes());
    *hash.finalize().as_bytes()
}

impl CacheKey {
    fn new(object: [u8; 32], range: &Range<u64>) -> Self {
        Self {
            object,
            start: range.start,
            end: range.end,
        }
    }

    pub(super) fn filename(self) -> String {
        let hash = blake3::Hash::from(self.object).to_hex();
        if self.end == 0 {
            format!("{hash}.chunk")
        } else {
            format!("{hash}{:016x}{:016x}.chunk", self.start, self.end)
        }
    }

    fn parse(name: &str) -> Option<Self> {
        let name = name.strip_suffix(".chunk")?;
        if !matches!(name.len(), 64 | 96)
            || !name
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        {
            return None;
        }
        let object = *blake3::Hash::from_hex(&name[..64]).ok()?.as_bytes();
        // Keep the previous cache generation charged until eviction. An
        // empty interval cannot satisfy reads of a different layout.
        if name.len() == 64 {
            return Some(Self {
                object,
                start: 0,
                end: 0,
            });
        }
        let start = u64::from_str_radix(&name[64..80], 16).ok()?;
        let end = u64::from_str_radix(&name[80..], 16).ok()?;
        (start < end).then_some(Self { object, start, end })
    }

    pub(super) fn checksum(self, bytes: &[u8]) -> blake3::Hash {
        let mut hash = blake3::Hasher::new();
        hash.update(&self.object);
        hash.update(&self.start.to_le_bytes());
        hash.update(&self.end.to_le_bytes());
        hash.update(bytes);
        hash.finalize()
    }
}

impl SsdCacheConfig {
    pub(super) fn directory_limit(self) -> usize {
        // Small partials may never fill the disk. Bound their in-memory
        // index independently, including when re-opening an existing cache.
        (self.memory_bytes / 2048).clamp(64, 262_144) as usize
    }
}

impl SsdObjectCache {
    /// Opens an SSD cache and reconstructs its bounded local directory.
    pub fn open(root: impl AsRef<Path>, config: SsdCacheConfig) -> TelemetryResult<Self> {
        config.validate()?;
        let root = root.as_ref().to_path_buf();
        fs::create_dir_all(&root).map_err(|error| storage_io("create SSD cache", error))?;
        let mut state = CacheState::default();
        let entries = fs::read_dir(&root).map_err(|error| storage_io("scan SSD cache", error))?;
        for entry in entries {
            let entry = entry.map_err(|error| storage_io("read SSD cache entry", error))?;
            let path = entry.path();
            let Some(key) = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(CacheKey::parse)
            else {
                continue;
            };
            let metadata = entry
                .metadata()
                .map_err(|error| storage_io("inspect SSD cache entry", error))?;
            if !metadata.is_file() {
                continue;
            }
            let bytes = metadata.len();
            if state.entries.len() >= config.directory_limit()
                || bytes > config.max_bytes.saturating_sub(state.used_bytes)
            {
                remove_cache_file(&path)?;
                continue;
            }
            state.used_bytes += bytes;
            state.entries.insert(key, CacheEntry { bytes, stamp: 0 });
        }
        Ok(Self {
            root,
            config,
            state: Mutex::new(state),
        })
    }

    /// Returns currently occupied cache bytes.
    #[must_use]
    pub fn used_bytes(&self) -> u64 {
        self.state.lock().map(|state| state.used_bytes).unwrap_or(0)
    }

    /// Returns bounded cache occupancy and read-amplification counters.
    #[must_use]
    pub fn stats(&self) -> SsdCacheStats {
        self.state.lock().map_or_else(
            |_| SsdCacheStats::default(),
            |state| SsdCacheStats {
                entries: state.entries.len(),
                used_bytes: state.used_bytes,
                hits: state.hits,
                memory_hits: state.memory_hits,
                parsed_hits: state.parsed_hits,
                memory_entries: state
                    .memory_entries
                    .len()
                    .saturating_add(state.parsed_entries.len()),
                memory_used_bytes: state
                    .memory_used_bytes
                    .saturating_add(state.parsed_used_bytes),
                parsed_entries: state.parsed_entries.len(),
                parsed_used_bytes: state.parsed_used_bytes,
                misses: state.misses,
                source_bytes: state.source_bytes,
            },
        )
    }

    /// Returns the largest object extent accepted by one cache operation.
    #[must_use]
    pub const fn max_read_bytes(&self) -> u64 {
        self.config.max_read_bytes
    }

    /// Reads an object range, filling and reusing fixed immutable SSD chunks.
    pub fn read_range<S: TelemetryObjectStore>(
        &self,
        store: &S,
        object_key: &str,
        range: Range<u64>,
    ) -> TelemetryResult<Vec<u8>> {
        if range.start > range.end || range.end - range.start > self.config.max_read_bytes {
            return Err(TelemetryError::ObjectStore(
                "SSD cache read range is invalid or exceeds its limit".into(),
            ));
        }
        let metadata = store.head(object_key)?.ok_or_else(|| {
            TelemetryError::ObjectStore(format!("object {object_key} does not exist"))
        })?;
        self.read_range_with_metadata(store, object_key, &metadata, range)
    }

    pub(super) fn memory_cache_hit(
        &self,
        cache_key: &CacheKey,
    ) -> TelemetryResult<Option<bytes::Bytes>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        let bytes = state.memory_entries.get_mut(cache_key).map(|entry| {
            entry.stamp = stamp;
            entry.bytes.clone()
        });
        if bytes.is_some() {
            state.hits = state.hits.saturating_add(1);
            state.memory_hits = state.memory_hits.saturating_add(1);
        }
        Ok(bytes)
    }

    pub(super) fn parsed_page_hit(
        &self,
        cache_key: &str,
    ) -> TelemetryResult<Option<Arc<CatalogPage>>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        let page = state
            .parsed_entries
            .get_mut(cache_key)
            .and_then(|entry| match &entry.object {
                ParsedControlObject::CatalogPage(page) => {
                    entry.stamp = stamp;
                    Some(Arc::clone(page))
                }
                _ => None,
            });
        if page.is_some() {
            state.hits = state.hits.saturating_add(1);
            state.parsed_hits = state.parsed_hits.saturating_add(1);
        }
        Ok(page)
    }

    pub(super) fn parsed_manifest_hit<S>(
        &self,
        group: &CatalogGroupEntry,
        tier: &TelemetryObjectTier<S>,
    ) -> TelemetryResult<Option<Arc<TierGroupManifest>>> {
        self.parsed_group_hit(group, |object| match object {
            ParsedControlObject::GroupManifest(manifest, binding)
                if binding
                    .as_ref()
                    .is_none_or(|b| b.matches(group, tier, manifest)) =>
            {
                Some(Arc::clone(manifest))
            }
            _ => None,
        })
    }

    pub(super) fn compact_layout_hit<'a, S>(
        &self,
        group: &CatalogGroupEntry,
        tier: &TelemetryObjectTier<S>,
        limit: usize,
    ) -> TelemetryResult<Option<QueryGroupLayout<'a, S>>> {
        self.parsed_group_hit(group, |object| match object {
            // A full read or a publisher may already have warmed this object.
            // Borrow the existing immutable vector in place, without replacing
            // it with a second representation on every alternating query.
            ParsedControlObject::GroupManifest(manifest, Some(binding))
                if binding.scan_work <= limit && binding.matches(group, tier, manifest) =>
            {
                Some(QueryGroupLayout::Cached(Arc::clone(manifest)))
            }
            ParsedControlObject::Prepared(prepared) if prepared.matches(group, tier, limit) => {
                Some(QueryGroupLayout::Prepared(Arc::clone(prepared)))
            }
            _ => None,
        })
    }

    fn parsed_group_hit<T>(
        &self,
        group: &CatalogGroupEntry,
        select: impl FnOnce(&ParsedControlObject) -> Option<T>,
    ) -> TelemetryResult<Option<T>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        let manifest = state
            .parsed_entries
            .get_mut(&group.manifest_key)
            .and_then(|entry| {
                let result = select(&entry.object)?;
                entry.stamp = stamp;
                Some(result)
            });
        if manifest.is_some() {
            state.hits = state.hits.saturating_add(1);
            state.parsed_hits = state.parsed_hits.saturating_add(1);
        }
        Ok(manifest)
    }

    pub(crate) fn parsed_tier_ingest_hit(
        &self,
        cache_key: &str,
    ) -> TelemetryResult<Option<Arc<[DecodedTierIngestAppend]>>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        let appends =
            state
                .parsed_entries
                .get_mut(cache_key)
                .and_then(|entry| match &entry.object {
                    ParsedControlObject::TierIngestGroup(appends) => {
                        entry.stamp = stamp;
                        Some(Arc::clone(appends))
                    }
                    _ => None,
                });
        if appends.is_some() {
            state.hits = state.hits.saturating_add(1);
            state.parsed_hits = state.parsed_hits.saturating_add(1);
        }
        Ok(appends)
    }

    pub(crate) fn admit_parsed_tier_ingest(
        &self,
        cache_key: String,
        appends: Arc<[DecodedTierIngestAppend]>,
        source_bytes: u64,
    ) -> TelemetryResult<()> {
        self.admit_parsed_control(
            cache_key,
            ParsedControlObject::TierIngestGroup(appends),
            source_bytes,
        )
    }

    pub(super) fn admit_parsed_control(
        &self,
        cache_key: String,
        object: ParsedControlObject,
        source_bytes: u64,
    ) -> TelemetryResult<()> {
        // JSON control objects expand into strings and vectors. Four times the
        // immutable source length is a conservative charge that keeps parsed
        // state under the same hard RAM budget as verified raw chunks.
        // Frames in one parsed group share one dictionary allocation.
        let templates = match &object {
            ParsedControlObject::TierIngestGroup(appends) => appends
                .iter()
                .flat_map(|a| &a.frames)
                .find_map(|f| f.templates.as_ref())
                .map_or(0, |d| d.retained_bytes()),
            _ => 0,
        };
        let accounted_bytes = match &object {
            ParsedControlObject::Prepared(prepared) => prepared.charge(),
            ParsedControlObject::GroupManifest(group, binding) => {
                // The binary wire image can be much smaller than its owned
                // expansion. Charge the actual capacities of every retained lane.
                let mut bytes = size_of::<TierGroupManifest>()
                    + 2 * size_of::<usize>()
                    + group.topic_id.capacity();
                if let Some(binding) = binding {
                    bytes = bytes.saturating_add(
                        size_of::<compact_manifest::Binding>()
                            + binding.entry.manifest_key.capacity()
                            + binding.entry.manifest_checksum.capacity(),
                    );
                }
                bytes = bytes.saturating_add(
                    group
                        .blocks
                        .capacity()
                        .saturating_mul(size_of::<TierBlockEntry>()),
                );
                bytes = bytes.saturating_add(
                    group
                        .artifacts
                        .capacity()
                        .saturating_mul(size_of::<TierArtifact>()),
                );
                for b in &group.blocks {
                    bytes = bytes.saturating_add(
                        b.compression_codec.capacity()
                            + b.payload_checksum.capacity()
                            + b.dictionary_id.as_ref().map_or(0, String::capacity),
                    );
                }
                for a in &group.artifacts {
                    bytes = bytes.saturating_add(
                        a.name.capacity()
                            + a.object_key.capacity()
                            + a.checksum_algorithm.capacity()
                            + a.checksum.capacity(),
                    );
                }
                (bytes as u64).saturating_add(cache_key.capacity() as u64)
            }
            _ => source_bytes
                .saturating_mul(4)
                .saturating_add(templates as u64),
        };
        if self.config.parsed_memory_bytes == 0 || accounted_bytes > self.config.parsed_memory_bytes
        {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        if let Some(previous) = state.parsed_entries.insert(
            cache_key,
            ParsedControlEntry {
                object,
                accounted_bytes,
                stamp,
            },
        ) {
            state.parsed_used_bytes = state
                .parsed_used_bytes
                .saturating_sub(previous.accounted_bytes);
        }
        state.parsed_used_bytes = state.parsed_used_bytes.saturating_add(accounted_bytes);
        evict_memory_to_budgets(
            &mut state,
            self.config.memory_bytes,
            self.config.parsed_memory_bytes,
        );
        Ok(())
    }

    pub(super) fn admit_memory_chunk(
        &self,
        cache_key: CacheKey,
        bytes: bytes::Bytes,
    ) -> TelemetryResult<()> {
        let bytes_len = (bytes.len() as u64).max((self.config.memory_bytes / 64).min(256));
        if self.config.memory_bytes == 0 || bytes_len > self.config.memory_bytes {
            return Ok(());
        }
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        if let Some(previous) = state.memory_entries.insert(
            cache_key,
            MemoryCacheEntry {
                bytes,
                charge: bytes_len,
                stamp,
            },
        ) {
            state.memory_used_bytes = state.memory_used_bytes.saturating_sub(previous.charge);
        }
        state.memory_used_bytes = state.memory_used_bytes.saturating_add(bytes_len);
        evict_memory_to_budgets(
            &mut state,
            self.config.memory_bytes,
            self.config.parsed_memory_bytes,
        );
        Ok(())
    }

    pub(super) fn record_cache_hit(&self) -> TelemetryResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.hits = state.hits.saturating_add(1);
        Ok(())
    }

    pub(super) fn record_cache_miss(&self, bytes: u64) -> TelemetryResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.misses = state.misses.saturating_add(1);
        state.source_bytes = state.source_bytes.saturating_add(bytes);
        Ok(())
    }

    pub(super) fn cache_hit(&self, cache_key: &CacheKey) -> TelemetryResult<Option<PathBuf>> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        Ok(state.entries.get_mut(cache_key).map(|entry| {
            entry.stamp = stamp;
            self.root.join(cache_key.filename())
        }))
    }

    fn install_chunk(&self, cache_key: &CacheKey, bytes: &[u8], fill: Fill) -> TelemetryResult<()> {
        let framed_bytes = u64::try_from(bytes.len())
            .unwrap_or(u64::MAX)
            .saturating_add(CACHE_HEADER_BYTES as u64);
        if framed_bytes > self.config.max_bytes {
            return Ok(());
        }
        let optional = matches!(fill, Fill::Warm);
        if optional && !self.has_space(framed_bytes) {
            return Ok(());
        }
        let path = self.root.join(cache_key.filename());
        write_cache_chunk_atomically(&path, *cache_key, bytes, fill)?;
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        // Demand admissions may have taken the remaining room during I/O.
        // A write-through must never evict a reader's working set.
        if optional {
            if state.entries.contains_key(cache_key) {
                return Ok(());
            }
            if state.entries.len() >= self.config.directory_limit()
                || framed_bytes > self.config.max_bytes.saturating_sub(state.used_bytes)
            {
                return remove_cache_file(&path);
            }
        }
        state.clock = state.clock.wrapping_add(1);
        let stamp = state.clock;
        if let Some(previous) = state.entries.insert(
            *cache_key,
            CacheEntry {
                bytes: framed_bytes,
                stamp,
            },
        ) {
            state.used_bytes = state.used_bytes.saturating_sub(previous.bytes);
        }
        state.used_bytes = state.used_bytes.saturating_add(framed_bytes);
        evict_locked(&mut state, &self.root, self.config)
    }

    pub(super) fn remove_entry(&self, cache_key: &CacheKey) -> TelemetryResult<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| TelemetryError::StorageIo("SSD cache state is poisoned".into()))?;
        if let Some(entry) = state.entries.remove(cache_key) {
            state.used_bytes = state.used_bytes.saturating_sub(entry.bytes);
            remove_cache_file(&self.root.join(cache_key.filename()))?;
        }
        Ok(())
    }
}
