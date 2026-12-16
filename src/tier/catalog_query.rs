use std::io::BufRead;
use std::time::Instant;

use crate::production::ReadAdmission;

use super::compact_manifest::{Body, CompactGroup};
use super::legacy_catalog::LegacyQueryManifest;
use super::legacy_control::{LegacyControlLimits, VerifiedLegacyControl};
use super::*;

/// Coarse catalog tests run before opening either a page or a group manifest.
#[derive(Clone, Copy)]
pub(crate) enum GroupFilter<'a> {
    Correlation(&'a CorrelationQuery, TelemetrySignal),
    Newest(&'a dyn Fn(u64, u64) -> bool),
}

impl GroupFilter<'_> {
    fn accepts(
        self,
        max_timestamp: u64,
        last_offset: u64,
        filter: Option<&CorrelationBlockFilter>,
        min_identity: Option<u128>,
        max_identity: Option<u128>,
    ) -> bool {
        match self {
            Self::Correlation(query, signal) => {
                catalog_correlation_may_match(filter, min_identity, max_identity, query, signal)
            }
            Self::Newest(competitive) => competitive(max_timestamp, last_offset),
        }
    }
}

pub(crate) enum QueryGroupLayout<'a, S> {
    Cached(Arc<TierGroupManifest>),
    Prepared(Arc<compact_manifest::Prepared>),
    Legacy(LegacyQueryManifest<'a, S>),
    Compact(CompactGroup<'a, S>),
}

impl<S: TelemetryObjectStore> QueryGroupLayout<'_, S> {
    pub(crate) fn artifacts(&self) -> &[TierArtifact] {
        match self {
            Self::Cached(manifest) => &manifest.artifacts,
            Self::Legacy(manifest) => &manifest.artifacts,
            Self::Compact(group) => group.artifacts(),
            Self::Prepared(group) => group.artifacts(),
        }
    }

    pub(crate) fn visit_blocks(
        &mut self,
        mut visit: impl FnMut(&[TierArtifact], &TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        match self {
            Self::Cached(manifest) => manifest
                .blocks
                .iter()
                .try_for_each(|block| visit(&manifest.artifacts, block)),
            Self::Legacy(manifest) => manifest.visit_blocks(visit),
            Self::Compact(group) => group.visit(visit),
            Self::Prepared(group) => group.visit(visit),
        }
    }
}

impl<S: TelemetryObjectStore> TelemetryObjectTier<S> {
    /// Visits one authenticated group descriptor and its artifact bindings at a time.
    pub(crate) fn for_each_query_group_block_cached(
        &self,
        range: TierQueryRange,
        cache: &SsdObjectCache,
        correlation: Option<(&CorrelationQuery, TelemetrySignal)>,
        work: Option<crate::NativeQueryWorkLimits>,
        visit: impl FnMut(&CatalogGroupEntry, &[TierArtifact], &TierBlockEntry) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let deadline = ReadAdmission::current()
            .as_deref()
            .map(ReadAdmission::deadline);
        self.for_each_query_group_block_cached_until(
            range,
            cache,
            correlation,
            work,
            deadline,
            visit,
        )
    }

    pub(super) fn for_each_query_group_block_cached_until(
        &self,
        range: TierQueryRange,
        cache: &SsdObjectCache,
        correlation: Option<(&CorrelationQuery, TelemetrySignal)>,
        work: Option<crate::NativeQueryWorkLimits>,
        deadline: Option<Instant>,
        mut visit: impl FnMut(
            &CatalogGroupEntry,
            &[TierArtifact],
            &TierBlockEntry,
        ) -> TelemetryResult<()>,
    ) -> TelemetryResult<()> {
        let filter = correlation.map(|(query, signal)| GroupFilter::Correlation(query, signal));
        self.for_each_query_group_cached_until(range, cache, filter, work, deadline, |group| {
            self.query_group_layout(group, cache, work, deadline, None)?
                .visit_blocks(|artifacts, block| visit(group, artifacts, block))?;
            Ok(true)
        })
    }

    pub(crate) fn query_group_layout<'a>(
        &'a self,
        group: &'a CatalogGroupEntry,
        cache: &SsdObjectCache,
        work: Option<crate::NativeQueryWorkLimits>,
        deadline: Option<Instant>,
        legacy_control_bytes: Option<usize>,
    ) -> TelemetryResult<QueryGroupLayout<'a, S>> {
        if let (Some(mut work), Some(deadline)) = (work, deadline)
            && (work.control(group.manifest_bytes).is_err()
                || group.manifest_bytes > self.config.max_control_object_bytes)
        {
            if let Some(bytes) = legacy_control_bytes {
                work.max_control_object_bytes = work.max_control_object_bytes.min(bytes);
            }
            return self.open_large_query_manifest(group, work, deadline);
        }
        if let Some(work) = work {
            work.control(group.manifest_bytes)?;
        }
        if group.has_compact_manifest() {
            group.validate()?;
            let limit = usize::try_from(self.config.max_control_object_bytes).unwrap_or(usize::MAX);
            let limit = work.map_or(limit, |w| limit.min(w.max_control_object_bytes));
            if group.manifest_bytes > limit as u64 {
                return Err(TelemetryError::InvalidQuery(
                    "compact group exceeds control limit".into(),
                ));
            }
            if cache.config.parsed_memory_bytes > 0
                && let Some(layout) = cache.compact_layout_hit(group, self, limit)?
            {
                return Ok(layout);
            }
            let (body, reused) = if group.manifest_bytes > cache.max_read_bytes() {
                (
                    Body::Owned(self.store.get(&group.manifest_key, group.manifest_bytes)?),
                    false,
                )
            } else {
                self.manifest_range(group, cache)?
            };
            // Only a repeat scan of a RAM-resident manifest may promote it.
            // Neither a streaming scan nor an SSD miss should pollute this cache.
            if reused
                && cache.config.parsed_memory_bytes > 0
                && let Some(prepared) = compact_manifest::Prepared::build(
                    self,
                    group,
                    body.local()?,
                    limit,
                    cache.config.parsed_memory_bytes,
                )?
            {
                cache.admit_parsed_control(
                    group.manifest_key.clone(),
                    ParsedControlObject::Prepared(Arc::clone(&prepared)),
                    group.manifest_bytes,
                )?;
                return Ok(QueryGroupLayout::Prepared(prepared));
            }
            return CompactGroup::open(self, group, body, limit).map(QueryGroupLayout::Compact);
        }
        self.load_group_cached(group, cache)
            .map(QueryGroupLayout::Cached)
    }

    pub(crate) fn read_verified_artifact<T>(
        &self,
        artifact: &TierArtifact,
        encoded_limit: u64,
        range_work_bytes: usize,
        deadline: Instant,
        read: impl FnOnce(&mut dyn BufRead) -> TelemetryResult<T>,
    ) -> TelemetryResult<T> {
        validate_artifact(artifact)?;
        let mut verified = VerifiedLegacyControl::verify(
            &self.store,
            &artifact.object_key,
            artifact.bytes,
            &artifact.checksum,
            LegacyControlLimits {
                max_object_bytes: encoded_limit,
                max_chunk_bytes: (range_work_bytes / 8).min(256 * 1024),
                max_work_bytes: range_work_bytes,
                deadline,
            },
        )?;
        let mut reader = verified.reader();
        let result = read(&mut reader);
        match reader.take_failure() {
            Some(error) => Err(error),
            None => result,
        }
    }

    /// Visits the same candidates with an explicit cutoff for legacy control reads.
    /// Return false after a verified group to stop before the next manifest or page.
    pub(crate) fn for_each_query_group_cached_until(
        &self,
        range: TierQueryRange,
        cache: &SsdObjectCache,
        filter: Option<GroupFilter<'_>>,
        work: Option<crate::NativeQueryWorkLimits>,
        deadline: Option<Instant>,
        mut visit: impl FnMut(&CatalogGroupEntry) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        range.validate()?;
        // Reverse append order is a useful starting point, never proof of
        // time order. Check every remaining bound, including any late data.
        let newest = matches!(filter, Some(GroupFilter::Newest(_)));
        let mut pages = self.root.pages.iter();
        while let Some(page_ref) = if newest {
            pages.next_back()
        } else {
            pages.next()
        } {
            if !range.overlaps(
                page_ref.first_offset,
                page_ref.last_offset,
                page_ref.min_timestamp_unix_nanos,
                page_ref.max_timestamp_unix_nanos,
                page_ref.min_signal_identity,
                page_ref.max_signal_identity,
            ) || filter.is_some_and(|filter| {
                !filter.accepts(
                    page_ref.max_timestamp_unix_nanos,
                    page_ref.last_offset,
                    page_ref.correlation_filter.as_ref(),
                    page_ref.min_signal_identity,
                    page_ref.max_signal_identity,
                )
            }) {
                continue;
            }
            let mut more = true;
            let matching = |group: &CatalogGroupEntry| {
                if !more
                    || !range.overlaps(
                        group.first_offset,
                        group.last_offset,
                        group.min_timestamp_unix_nanos,
                        group.max_timestamp_unix_nanos,
                        group.min_signal_identity,
                        group.max_signal_identity,
                    )
                    || filter.is_some_and(|filter| {
                        !filter.accepts(
                            group.max_timestamp_unix_nanos,
                            group.last_offset,
                            group.correlation_filter.as_ref(),
                            group.min_signal_identity,
                            group.max_signal_identity,
                        )
                    })
                {
                    return Ok(());
                }
                more = visit(group)?;
                Ok(())
            };
            if let (Some(work), Some(deadline)) = (work, deadline)
                && (work.control(page_ref.page_bytes).is_err()
                    || page_ref.page_bytes > self.config.max_control_object_bytes)
            {
                self.for_each_legacy_page_group(page_ref, work, deadline, matching)?;
            } else {
                if let Some(work) = work {
                    work.control(page_ref.page_bytes)?;
                }
                let page = self.load_page_cached(page_ref, cache)?;
                if newest {
                    page.groups.iter().rev().try_for_each(matching)?;
                } else {
                    page.groups.iter().try_for_each(matching)?;
                }
            }
            if !more {
                break;
            }
        }
        Ok(())
    }

    /// Returns group entries whose coarse bounds overlap the query.
    ///
    /// Only overlapping catalog pages are loaded. This never lists objects.
    pub fn candidate_groups(
        &self,
        range: TierQueryRange,
    ) -> TelemetryResult<Vec<CatalogGroupEntry>> {
        let mut groups = Vec::new();
        self.for_each_candidate_group(range, |group| {
            groups.push(group.clone());
            Ok(true)
        })?;
        Ok(groups)
    }

    /// Returns overlapping groups while serving immutable catalog pages from
    /// the integrity-checked SSD cache when they fit its read bound.
    pub fn candidate_groups_cached(
        &self,
        range: TierQueryRange,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Vec<CatalogGroupEntry>> {
        let mut groups = Vec::new();
        self.for_each_candidate_group_with(
            range,
            |reference| self.load_page_cached(reference, cache),
            |group| {
                groups.push(group.clone());
                Ok(true)
            },
        )?;
        Ok(groups)
    }

    /// Returns correlation candidates after pruning immutable catalog pages
    /// and groups, before any group manifest or payload is loaded.
    pub fn candidate_groups_cached_for_correlation(
        &self,
        range: TierQueryRange,
        cache: &SsdObjectCache,
        query: &CorrelationQuery,
        signal: TelemetrySignal,
    ) -> TelemetryResult<Vec<CatalogGroupEntry>> {
        range.validate()?;
        let mut groups = Vec::new();
        for page_ref in &self.root.pages {
            if !range.overlaps(
                page_ref.first_offset,
                page_ref.last_offset,
                page_ref.min_timestamp_unix_nanos,
                page_ref.max_timestamp_unix_nanos,
                page_ref.min_signal_identity,
                page_ref.max_signal_identity,
            ) || !catalog_correlation_may_match(
                page_ref.correlation_filter.as_ref(),
                page_ref.min_signal_identity,
                page_ref.max_signal_identity,
                query,
                signal,
            ) {
                continue;
            }
            let page = self.load_page_cached(page_ref, cache)?;
            for group in &page.groups {
                if range.overlaps(
                    group.first_offset,
                    group.last_offset,
                    group.min_timestamp_unix_nanos,
                    group.max_timestamp_unix_nanos,
                    group.min_signal_identity,
                    group.max_signal_identity,
                ) && catalog_correlation_may_match(
                    group.correlation_filter.as_ref(),
                    group.min_signal_identity,
                    group.max_signal_identity,
                    query,
                    signal,
                ) {
                    groups.push(group.clone());
                }
            }
        }
        Ok(groups)
    }

    /// Loads only the final catalog page and returns its newest group entry.
    pub fn latest_group(&self) -> TelemetryResult<Option<CatalogGroupEntry>> {
        let Some(reference) = self.root.pages.last() else {
            return Ok(None);
        };
        Ok(self.load_page(reference)?.groups.last().cloned())
    }

    /// Loads the newest group through the bounded catalog-page cache.
    pub fn latest_group_cached(
        &self,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Option<CatalogGroupEntry>> {
        let Some(reference) = self.root.pages.last() else {
            return Ok(None);
        };
        Ok(self
            .load_page_cached(reference, cache)?
            .groups
            .last()
            .cloned())
    }

    /// Visits overlapping groups one at a time without materializing a
    /// corpus-sized candidate vector.
    ///
    /// Returning `false` from `visit` stops traversal successfully. Catalog
    /// pages are loaded and verified lazily, and object storage is never
    /// listed.
    pub fn for_each_candidate_group(
        &self,
        range: TierQueryRange,
        visit: impl FnMut(&CatalogGroupEntry) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        self.for_each_candidate_group_with(
            range,
            |reference| self.load_page(reference).map(Arc::new),
            visit,
        )
    }

    pub(super) fn for_each_candidate_group_with(
        &self,
        range: TierQueryRange,
        mut load_page: impl FnMut(&CatalogPageRef) -> TelemetryResult<Arc<CatalogPage>>,
        mut visit: impl FnMut(&CatalogGroupEntry) -> TelemetryResult<bool>,
    ) -> TelemetryResult<()> {
        range.validate()?;
        for page_ref in &self.root.pages {
            if !range.overlaps(
                page_ref.first_offset,
                page_ref.last_offset,
                page_ref.min_timestamp_unix_nanos,
                page_ref.max_timestamp_unix_nanos,
                page_ref.min_signal_identity,
                page_ref.max_signal_identity,
            ) {
                continue;
            }
            let page = load_page(page_ref)?;
            for group in &page.groups {
                if range.overlaps(
                    group.first_offset,
                    group.last_offset,
                    group.min_timestamp_unix_nanos,
                    group.max_timestamp_unix_nanos,
                    group.min_signal_identity,
                    group.max_signal_identity,
                ) && !visit(group)?
                {
                    return Ok(());
                }
            }
        }
        Ok(())
    }

    /// Loads and validates one group manifest selected from a catalog page.
    pub fn load_group(&self, entry: &CatalogGroupEntry) -> TelemetryResult<TierGroupManifest> {
        entry.validate()?;
        let bytes = self
            .store
            .get(&entry.manifest_key, self.config.max_control_object_bytes)?;
        self.decode_group(entry, &bytes)
    }

    /// Loads and validates a group manifest through the immutable SSD cache.
    pub fn load_group_cached(
        &self,
        entry: &CatalogGroupEntry,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Arc<TierGroupManifest>> {
        entry.validate()?;
        if entry.manifest_bytes > self.config.max_control_object_bytes {
            return Err(TelemetryError::InvalidQuery(
                "manifest exceeds tier control allowance".into(),
            ));
        }
        if entry.manifest_bytes > cache.max_read_bytes() {
            return self.load_group(entry).map(Arc::new);
        }
        if let Some(manifest) = cache.parsed_manifest_hit(entry, self)? {
            return Ok(manifest);
        }
        let (bytes, _) = self.manifest_range(entry, cache)?;
        let manifest = Arc::new(self.decode_group(entry, bytes.local()?)?);
        if cache.config.parsed_memory_bytes > 0 {
            let binding = if entry.has_compact_manifest() {
                Some(Box::new(compact_manifest::Binding::checked(
                    entry,
                    bytes.local()?,
                )?))
            } else {
                None
            };
            cache.admit_parsed_control(
                entry.manifest_key.clone(),
                ParsedControlObject::GroupManifest(Arc::clone(&manifest), binding),
                entry.manifest_bytes,
            )?;
        }
        Ok(manifest)
    }

    fn manifest_range(
        &self,
        entry: &CatalogGroupEntry,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<(Body<'_, S>, bool)> {
        let metadata = ObjectMetadata {
            bytes: entry.manifest_bytes,
            version_token: entry.manifest_checksum.clone(),
            content_digest: entry.manifest_checksum.clone(),
        };
        let range = 0..entry.manifest_bytes;
        if entry.manifest_bytes <= cache.config.chunk_bytes {
            let (bytes, reused) =
                cache.shared_chunk_status(&self.store, &entry.manifest_key, &metadata, range)?;
            return Ok((Body::Cached(bytes), reused));
        }
        cache
            .read_range_with_metadata(&self.store, &entry.manifest_key, &metadata, range)
            .map(|bytes| (Body::Owned(bytes), false))
    }

    /// Reads and verifies a complete immutable artifact on demand.
    pub fn read_artifact(
        &self,
        artifact: &TierArtifact,
        max_bytes: u64,
    ) -> TelemetryResult<Vec<u8>> {
        validate_artifact(artifact)?;
        if artifact.bytes > max_bytes {
            return Err(TelemetryError::ObjectStore(format!(
                "artifact {} exceeds read limit {max_bytes}",
                artifact.name
            )));
        }
        let bytes = self.store.get(&artifact.object_key, max_bytes)?;
        verify_expected_object(&bytes, artifact.bytes, &artifact.checksum, "group artifact")?;
        Ok(bytes)
    }

    /// Reads a complete immutable artifact through the bounded SSD cache.
    pub fn read_artifact_cached(
        &self,
        artifact: &TierArtifact,
        max_bytes: u64,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Vec<u8>> {
        validate_artifact(artifact)?;
        if artifact.bytes > max_bytes {
            return Err(TelemetryError::ObjectStore(format!(
                "artifact {} exceeds read limit {max_bytes}",
                artifact.name
            )));
        }
        if artifact.bytes > cache.max_read_bytes() {
            return self.read_artifact(artifact, max_bytes);
        }
        let metadata = ObjectMetadata {
            bytes: artifact.bytes,
            version_token: artifact.checksum.clone(),
            content_digest: artifact.checksum.clone(),
        };
        let bytes = cache.read_range_with_metadata(
            &self.store,
            &artifact.object_key,
            &metadata,
            0..artifact.bytes,
        )?;
        verify_expected_object(&bytes, artifact.bytes, &artifact.checksum, "group artifact")?;
        Ok(bytes)
    }

    pub(super) fn load_page(&self, reference: &CatalogPageRef) -> TelemetryResult<CatalogPage> {
        reference.validate()?;
        let bytes = self
            .store
            .get(&reference.page_key, self.config.max_control_object_bytes)?;
        self.decode_page(reference, &bytes)
    }

    pub(crate) fn load_page_cached(
        &self,
        reference: &CatalogPageRef,
        cache: &SsdObjectCache,
    ) -> TelemetryResult<Arc<CatalogPage>> {
        reference.validate()?;
        if reference.page_bytes > cache.max_read_bytes() {
            return self.load_page(reference).map(Arc::new);
        }
        if let Some(page) = cache.parsed_page_hit(&reference.page_key)? {
            return Ok(page);
        }
        let metadata = ObjectMetadata {
            bytes: reference.page_bytes,
            version_token: reference.page_checksum.clone(),
            content_digest: reference.page_checksum.clone(),
        };
        let bytes = cache.read_range_with_metadata(
            &self.store,
            &reference.page_key,
            &metadata,
            0..reference.page_bytes,
        )?;
        let page = Arc::new(self.decode_page(reference, &bytes)?);
        cache.admit_parsed_control(
            reference.page_key.clone(),
            ParsedControlObject::CatalogPage(Arc::clone(&page)),
            reference.page_bytes,
        )?;
        Ok(page)
    }

    pub(super) fn decode_page(
        &self,
        reference: &CatalogPageRef,
        bytes: &[u8],
    ) -> TelemetryResult<CatalogPage> {
        verify_expected_object(
            bytes,
            reference.page_bytes,
            &reference.page_checksum,
            "catalog page",
        )?;
        let page: CatalogPage = decode_json(bytes, "catalog page")?;
        page.validate(self.shard_id, self.partition, self.config.groups_per_page)?;
        if page.page_sequence != reference.page_sequence {
            return Err(TelemetryError::CorruptTier(
                "catalog root and page sequences disagree".into(),
            ));
        }
        Ok(page)
    }

    pub(super) fn decode_group(
        &self,
        entry: &CatalogGroupEntry,
        bytes: &[u8],
    ) -> TelemetryResult<TierGroupManifest> {
        verify_expected_object(
            bytes,
            entry.manifest_bytes,
            &entry.manifest_checksum,
            "group manifest",
        )?;
        if entry.has_compact_manifest() {
            return compact_manifest::load(self, entry, bytes, true);
        }
        let manifest: TierGroupManifest = decode_json(bytes, "group manifest")?;
        manifest.validate(
            self.shard_id,
            self.partition,
            self.config.max_blocks_per_group,
            self.config.max_group_payload_bytes,
        )?;
        if manifest.group_sequence != entry.group_sequence {
            return Err(TelemetryError::CorruptTier(
                "catalog group and manifest sequences disagree".into(),
            ));
        }
        Ok(manifest)
    }
}
