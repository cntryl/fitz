use super::payload_read_ahead::{PayloadReadAhead, Plane, ReadRoom};
use super::read_support::{
    begin_read_tx, bounded_fragment_rows, bounded_posting_rows, broad_scope_fragment_rows,
    hydrate_realm_locator, load_global_locator_header, locator_is_dropped, validate_fragment_range,
    GlobalFragmentCache,
};
use super::{
    bounded_max_bytes, charge_wire_budget, decode_realm_offset_from_key,
    encode_compact_global_page_key, encode_compressed_compact_realm_page_key,
    encode_global_area_posting_key, encode_global_area_resource_posting_key,
    encode_global_resource_posting_key, encode_realm_resource_posting_key, read_limit_to_usize,
    record_is_expired, stream_read_item_wire_bytes, stream_response_byte_ceiling, stream_route_len,
    Bytes, CompactGlobalPageValue, CompressedCompactRealmPageValue, PostingPageValue,
    ReadGlobalPostingParams, ReadRealmPostingParams, StreamFilteredReason, StreamReadItem,
    StreamRecord, StreamStore, WireBudgetDecision, GLOBAL_PAGE_RECORD_LIMIT,
};
use crate::domain::prepared_filter::ReadPredicate;
use crate::domain::protocol::ReadCursor;
#[cfg(any(test, feature = "test-support"))]
use crate::domain::StreamFilterSet;

type CachedRealmPostingPage = Option<(u64, CompressedCompactRealmPageValue)>;

fn realm_posting_route(
    realm: &str,
    record: &super::CompactRealmPageRecord,
) -> fitz_core::runtime::routing::Route {
    fitz_core::runtime::routing::Route::new(format!(
        "stream://{}/{}/{}",
        realm, record.area, record.resource
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PostingScope {
    Realm,
    Global,
}

/// `covered_through` is `None` when no offset precedes the caller's position,
/// which is distinct from covering offset 0 - the caller must resume where it
/// asked rather than one past it.
fn posting_cursor(
    scope: PostingScope,
    covered_through: Option<u64>,
    watermark: u64,
    has_more: bool,
) -> ReadCursor {
    ReadCursor {
        last_resource_offset: 0,
        last_area_offset: None,
        last_realm_offset: (scope == PostingScope::Realm)
            .then_some(covered_through)
            .flatten(),
        last_global_offset: (scope == PostingScope::Global)
            .then_some(covered_through)
            .flatten(),
        has_more,
        cursor_fingerprint: None,
        captured_watermark: Some(watermark),
    }
}

fn global_posting_cursor(
    last_examined: u64,
    watermark: u64,
    has_more: bool,
    fragments_exhausted: bool,
) -> ReadCursor {
    let has_more = has_more || fragments_exhausted;
    let covered_through = if has_more {
        last_examined
    } else {
        last_examined.max(watermark.saturating_sub(1))
    };
    posting_cursor(
        PostingScope::Global,
        Some(covered_through),
        watermark,
        has_more,
    )
}

fn realm_posting_record(
    txn: &cntryl_midge::Transaction,
    realm: &str,
    entry: &super::PostingEntry,
    cache: &mut CachedRealmPostingPage,
    global_cache: &mut GlobalFragmentCache,
    cutoffs: &mut super::drop_scope::ReadCutoffCache,
) -> Result<Option<super::CompactRealmPageRecord>, String> {
    if cache.as_ref().map(|(start, _)| *start) != Some(entry.parent_fragment_start) {
        let key = encode_compressed_compact_realm_page_key(realm, entry.parent_fragment_start);
        let direct = txn
            .get(&key)
            .map_err(|error| format!("read realm fragment failed: {error:?}"))?;
        *cache = if let Some(value) = direct {
            Some((
                entry.parent_fragment_start,
                CompressedCompactRealmPageValue::try_decode(&value)?,
            ))
        } else {
            let bucket_start = entry.offset / GLOBAL_PAGE_RECORD_LIMIT * GLOBAL_PAGE_RECORD_LIMIT;
            let rows = txn
                .scan(
                    &cntryl_midge::Query::new()
                        .start_key(Bytes::from(encode_compressed_compact_realm_page_key(
                            realm,
                            bucket_start,
                        )))
                        .prefix(Bytes::from(
                            StreamStore::build_compressed_compact_realm_page_prefix(realm),
                        ))
                        .limit(65),
                )
                .map_err(|error| format!("scan realm parent fragments failed: {error:?}"))?;
            let mut found = None;
            for row in rows {
                let (key, value) =
                    row.map_err(|error| format!("read realm parent candidate failed: {error:?}"))?;
                let first = decode_realm_offset_from_key(&key)?;
                let page = CompressedCompactRealmPageValue::try_decode(&value)?;
                let end = first.saturating_add(page.records.len() as u64);
                if first <= entry.offset && entry.offset < end {
                    found = Some((first, page));
                    break;
                }
            }
            found
        };
    }
    let actual_start = cache
        .as_ref()
        .map(|(start, _)| *start)
        .ok_or_else(|| "ERR_STREAM_CORRUPT_LOCATOR: missing realm parent fragment".to_string())?;
    let index = usize::try_from(entry.offset.saturating_sub(actual_start)).unwrap_or(usize::MAX);
    let (_, page) = cache
        .as_ref()
        .ok_or_else(|| "ERR_STREAM_CORRUPT_LOCATOR: missing realm parent fragment".to_string())?;
    let mut record = page.records.get(index).cloned().ok_or_else(|| {
        "ERR_STREAM_CORRUPT_LOCATOR: realm posting points outside parent fragment".to_string()
    })?;
    if locator_is_dropped(
        txn,
        realm,
        &record.area,
        &record.resource,
        &record.body,
        cutoffs,
    )? {
        return Ok(None);
    }
    hydrate_realm_locator(txn, realm, &mut record, global_cache)?;
    Ok(Some(record))
}

fn global_posting_record(
    txn: &cntryl_midge::Transaction,
    entry: &super::PostingEntry,
    cache: &mut GlobalFragmentCache,
    cutoffs: &mut super::drop_scope::ReadCutoffCache,
) -> Result<Option<super::CompactGlobalPageRecord>, String> {
    let mut record =
        load_global_locator_header(txn, entry.offset, entry.parent_fragment_start, cache)?;
    if super::record_is_dropped(
        txn,
        &record.realm,
        &record.area,
        &record.resource,
        entry.offset,
        cutoffs,
    )? {
        return Ok(None);
    }
    cache
        .payloads
        .resolve(txn, &mut record.body, &mut record.metadata)?;
    Ok(Some(record))
}

fn global_posting_keys(
    area: Option<&str>,
    resource: Option<&str>,
    from_offset: u64,
    end: u64,
) -> Option<(Vec<u8>, Vec<u8>)> {
    let page_start = from_offset / GLOBAL_PAGE_RECORD_LIMIT * GLOBAL_PAGE_RECORD_LIMIT;
    let encode = |offset| match (area, resource) {
        (Some(area), Some(resource)) => Some(encode_global_area_resource_posting_key(
            area, resource, offset,
        )),
        (Some(area), None) => Some(encode_global_area_posting_key(area, offset)),
        (None, Some(resource)) => Some(encode_global_resource_posting_key(resource, offset)),
        (None, None) => None,
    };
    Some((encode(page_start)?, encode(end)?))
}

impl StreamStore {
    /// Reads one resource name across a realm through its sparse posting.
    ///
    /// # Errors
    ///
    /// Returns an error when activation, posting/page reads, decoding, or
    /// discriminator loading fails.
    #[allow(clippy::too_many_lines)]
    #[cfg(test)]
    pub(crate) fn read_realm_resource_posting(
        &self,
        params: &ReadRealmPostingParams<'_>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_realm_resource_posting_with_predicate(params, filter.map(ReadPredicate::Inline))
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn read_realm_resource_posting_with_predicate(
        &self,
        params: &ReadRealmPostingParams<'_>,
        filter: Option<ReadPredicate<'_>>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        let ReadRealmPostingParams {
            family,
            realm,
            resource,
            from_offset,
            limit,
            max_bytes,
        } = *params;
        self.ensure_layout_activation_for_family(family)?;
        let visible_end = self.realm_visible_end(family, realm)?;
        let posting_page_start = from_offset / super::REALM_PAGE_RECORD_LIMIT as u64
            * super::REALM_PAGE_RECORD_LIMIT as u64;
        let start_key = encode_realm_resource_posting_key(realm, resource, posting_page_start);
        let end_key = encode_realm_resource_posting_key(realm, resource, visible_end);
        let txn = begin_read_tx(self, family, "realm posting")?;
        let (rows, fragments_exhausted) =
            bounded_posting_rows(&txn, start_key, end_key, "realm-resource")?;
        let item_limit = read_limit_to_usize(limit);
        let byte_limit = bounded_max_bytes(max_bytes, self.response_payload_limit);
        let mut items = Vec::with_capacity(item_limit.min(1_000));
        let mut bytes_read = 0usize;
        // Until an entry is examined, the page covers what the caller has.
        let mut covered_through = from_offset.checked_sub(1);
        let mut has_more = false;
        let mut examined = 0usize;
        let mut cached_parent = None;
        let mut global_cache = GlobalFragmentCache::new();
        let now_epoch_ms = self.now_epoch_ms();
        let mut cutoffs = super::drop_scope::ReadCutoffCache::default();
        'pages: for (_, value) in rows {
            for entry in PostingPageValue::try_decode(&value)?.entries {
                let offset = entry.offset;
                if offset < from_offset || offset >= visible_end {
                    continue;
                }
                if items.len() >= item_limit {
                    has_more = true;
                    break 'pages;
                }
                if examined >= crate::domain::MAX_POSTING_ENTRIES_EXAMINED
                    || global_cache.payloads.exhausted(self.response_payload_limit)
                {
                    has_more = true;
                    break 'pages;
                }
                examined += 1;
                if record_is_expired(entry.expires_at, now_epoch_ms) {
                    covered_through = Some(offset);
                    continue;
                }
                let Some(record) = realm_posting_record(
                    &txn,
                    realm,
                    &entry,
                    &mut cached_parent,
                    &mut global_cache,
                    &mut cutoffs,
                )?
                else {
                    covered_through = Some(offset);
                    continue;
                };
                let route = realm_posting_route(realm, &record);
                let discriminator = Self::load_filtered_discriminator(&txn, filter, || {
                    crate::domain::storage::encode_realm_discriminator_key(realm, offset)
                })?;
                // Charge the cost of the item this record actually becomes:
                // a filter-excluded record is only ever a cheap `Filtered`
                // marker, never its full Event encoding.
                let matches_filter = Self::record_matches_filter(filter, discriminator.as_deref());
                let record_bytes = stream_read_item_wire_bytes(
                    matches_filter,
                    route.as_str().len(),
                    record.body.len(),
                    record.metadata.as_ref().map_or(0, Bytes::len),
                );
                match charge_wire_budget(
                    offset,
                    record_bytes,
                    bytes_read,
                    byte_limit,
                    stream_response_byte_ceiling(self.response_payload_limit),
                )? {
                    WireBudgetDecision::Stop => {
                        has_more = true;
                        break 'pages;
                    }
                    WireBudgetDecision::Include => {}
                }
                covered_through = Some(offset);
                bytes_read = bytes_read.saturating_add(record_bytes);
                if !matches_filter {
                    items.push(StreamReadItem::Filtered {
                        route,
                        offset,
                        reason: Some(StreamFilteredReason::ServerFilter),
                    });
                    continue;
                }
                items.push(StreamReadItem::Event(StreamRecord {
                    route,
                    resource_offset: record.resource_offset,
                    area_offset: Some(record.area_offset),
                    realm_offset: Some(offset),
                    global_offset: None,
                    body: record.body,
                    metadata: record.metadata,
                    created_at: record.created_at,
                }));
            }
        }
        if fragments_exhausted {
            has_more = true;
        } else if !has_more {
            // Caught up: claim the whole visible frontier so the caller skips
            // the realm offsets that belong to other resources instead of
            // re-requesting them. `checked_sub` is what keeps that claim
            // honest on an empty realm - there is no offset 0 to have covered
            // yet, and naming one would make the caller resume at 1 and miss
            // the realm's first event for good. A zero limit examines nothing,
            // so it keeps the caller's position.
            let frontier = if limit > 0 && from_offset < visible_end {
                visible_end.checked_sub(1)
            } else {
                from_offset.checked_sub(1)
            };
            covered_through = covered_through.max(frontier);
        }
        Ok((
            items,
            posting_cursor(PostingScope::Realm, covered_through, visible_end, has_more),
        ))
    }

    /// Reads a sparse family-global route-filter posting in global order.
    ///
    /// # Errors
    ///
    /// Returns an error when activation, posting/page reads, decoding, or
    /// discriminator loading fails.
    #[allow(clippy::too_many_lines)]
    #[cfg(test)]
    pub(crate) fn read_global_posting(
        &self,
        params: &ReadGlobalPostingParams<'_>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_global_posting_with_predicate(params, filter.map(ReadPredicate::Inline), None)
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn read_global_posting_with_predicate(
        &self,
        params: &ReadGlobalPostingParams<'_>,
        filter: Option<ReadPredicate<'_>>,
        snapshot: Option<u64>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        let ReadGlobalPostingParams {
            family,
            from_offset,
            limit,
            max_bytes,
            area,
            resource,
        } = *params;
        self.ensure_layout_activation_for_family(family)?;
        let watermark = match snapshot {
            Some(end) => end,
            None => self.get_global_watermark(family)?,
        };
        let Some((start_key, end_key)) =
            global_posting_keys(area, resource, from_offset, watermark)
        else {
            return self.read_global_with_predicate(
                family,
                from_offset,
                limit,
                max_bytes,
                filter,
                Some(watermark),
            );
        };
        let txn = begin_read_tx(self, family, "global posting")?;
        let (rows, fragments_exhausted) = bounded_posting_rows(&txn, start_key, end_key, "global")?;
        let item_limit = read_limit_to_usize(limit);
        let byte_limit = bounded_max_bytes(max_bytes, self.response_payload_limit);
        let mut items = Vec::with_capacity(item_limit.min(1_000));
        let mut bytes_read = 0usize;
        let mut last_examined = from_offset;
        let mut has_more = false;
        let mut examined = 0usize;
        let mut cached_parent = GlobalFragmentCache::new();
        let now_epoch_ms = self.now_epoch_ms();
        let mut cutoffs = super::drop_scope::ReadCutoffCache::default();
        'pages: for (_, value) in rows {
            for entry in PostingPageValue::try_decode(&value)?.entries {
                let offset = entry.offset;
                if offset < from_offset || offset >= watermark {
                    continue;
                }
                if items.len() >= item_limit {
                    has_more = true;
                    break 'pages;
                }
                if examined >= crate::domain::MAX_POSTING_ENTRIES_EXAMINED
                    || cached_parent
                        .payloads
                        .exhausted(self.response_payload_limit)
                {
                    has_more = true;
                    break 'pages;
                }
                examined += 1;
                if record_is_expired(entry.expires_at, now_epoch_ms) {
                    last_examined = offset;
                    continue;
                }
                let Some(record) =
                    global_posting_record(&txn, &entry, &mut cached_parent, &mut cutoffs)?
                else {
                    last_examined = offset;
                    continue;
                };
                let route = fitz_core::runtime::routing::Route::new(format!(
                    "stream://{}/{}/{}",
                    record.realm, record.area, record.resource
                ));
                let discriminator = Self::load_filtered_discriminator(&txn, filter, || {
                    super::encode_global_discriminator_key(offset)
                })?;
                let matches_filter = Self::record_matches_filter(filter, discriminator.as_deref());
                let record_bytes = stream_read_item_wire_bytes(
                    matches_filter,
                    route.as_str().len(),
                    record.body.len(),
                    record.metadata.as_ref().map_or(0, Bytes::len),
                );
                match charge_wire_budget(
                    offset,
                    record_bytes,
                    bytes_read,
                    byte_limit,
                    stream_response_byte_ceiling(self.response_payload_limit),
                )? {
                    WireBudgetDecision::Stop => {
                        has_more = true;
                        break 'pages;
                    }
                    WireBudgetDecision::Include => {}
                }
                last_examined = offset;
                bytes_read = bytes_read.saturating_add(record_bytes);
                if !matches_filter {
                    items.push(StreamReadItem::Filtered {
                        route,
                        offset,
                        reason: Some(StreamFilteredReason::ServerFilter),
                    });
                    continue;
                }
                items.push(StreamReadItem::Event(StreamRecord {
                    route,
                    resource_offset: record.resource_offset,
                    area_offset: Some(record.area_offset),
                    realm_offset: Some(record.realm_offset),
                    global_offset: Some(offset),
                    body: record.body,
                    metadata: record.metadata,
                    created_at: record.created_at,
                }));
            }
        }
        let cursor = global_posting_cursor(last_examined, watermark, has_more, fragments_exhausted);
        Ok((items, cursor))
    }

    /// Reads a family-global snapshot in global-offset order.
    ///
    /// # Errors
    ///
    /// Returns an error if activation, watermark loading, storage scanning,
    /// page decoding, discriminator loading, or route construction fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn read_global(
        &self,
        family: u64,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_global_with_predicate(
            family,
            from_offset,
            limit,
            max_bytes,
            filter.map(ReadPredicate::Inline),
            None,
        )
    }

    #[allow(clippy::too_many_lines)]
    fn read_global_with_predicate(
        &self,
        family: u64,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<ReadPredicate<'_>>,
        snapshot: Option<u64>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.ensure_layout_activation_for_family(family)?;
        let watermark = match snapshot {
            Some(end) => end,
            None => self.get_global_watermark(family)?,
        };
        let page_start = from_offset / GLOBAL_PAGE_RECORD_LIMIT * GLOBAL_PAGE_RECORD_LIMIT;
        let txn = begin_read_tx(self, family, "global")?;
        let (rows, fragments_exhausted) = bounded_fragment_rows(
            &txn,
            encode_compact_global_page_key(page_start),
            super::read_support::ScanEnd::Exclusive(encode_compact_global_page_key(watermark)),
            "global",
            broad_scope_fragment_rows(from_offset, limit),
        )?;
        let item_limit = read_limit_to_usize(limit);
        let byte_limit = bounded_max_bytes(max_bytes, self.response_payload_limit);
        let mut items = Vec::with_capacity(item_limit.min(1_000));
        let mut bytes_read = 0usize;
        let mut last_examined = from_offset;
        let mut has_more = false;
        let mut previous_fragment_end = None;
        let now_epoch_ms = self.now_epoch_ms();
        let mut cutoffs = super::drop_scope::ReadCutoffCache::default();
        let mut payloads = PayloadReadAhead::new(Plane::Global, now_epoch_ms, &rows);
        'pages: for (key, value) in rows {
            let first = decode_realm_offset_from_key(&key)?;
            let page = CompactGlobalPageValue::try_decode(&value)?;
            validate_fragment_range(
                "global",
                first,
                page.records.len(),
                &mut previous_fragment_end,
            )?;
            for (index, mut record) in page.records.into_iter().enumerate() {
                let offset = first.saturating_add(index as u64);
                if offset < from_offset {
                    continue;
                }
                if offset >= watermark {
                    break 'pages;
                }
                if record_is_expired(record.expires_at, now_epoch_ms)
                    || super::record_is_dropped(
                        &txn,
                        &record.realm,
                        &record.area,
                        &record.resource,
                        offset,
                        &mut cutoffs,
                    )?
                {
                    last_examined = offset;
                    continue;
                }
                if items.len() >= item_limit || payloads.exhausted(self.response_payload_limit) {
                    has_more = true;
                    break 'pages;
                }
                payloads.room = ReadRoom {
                    items: item_limit - items.len(),
                    bytes: byte_limit.saturating_sub(bytes_read),
                };
                payloads.resolve(&txn, &mut record.body, &mut record.metadata)?;
                let route = fitz_core::runtime::routing::Route::new(format!(
                    "stream://{}/{}/{}",
                    record.realm, record.area, record.resource
                ));
                let discriminator = Self::load_filtered_discriminator(&txn, filter, || {
                    super::encode_global_discriminator_key(offset)
                })?;
                let matches_filter = Self::record_matches_filter(filter, discriminator.as_deref());
                let record_bytes = stream_read_item_wire_bytes(
                    matches_filter,
                    stream_route_len(&record.realm, &record.area, &record.resource),
                    record.body.len(),
                    record.metadata.as_ref().map_or(0, Bytes::len),
                );
                match charge_wire_budget(
                    offset,
                    record_bytes,
                    bytes_read,
                    byte_limit,
                    stream_response_byte_ceiling(self.response_payload_limit),
                )? {
                    WireBudgetDecision::Stop => {
                        has_more = true;
                        break 'pages;
                    }
                    WireBudgetDecision::Include => {}
                }
                last_examined = offset;
                bytes_read = bytes_read.saturating_add(record_bytes);
                if !matches_filter {
                    items.push(StreamReadItem::Filtered {
                        route,
                        offset,
                        reason: Some(StreamFilteredReason::ServerFilter),
                    });
                    continue;
                }
                items.push(StreamReadItem::Event(StreamRecord {
                    route,
                    resource_offset: record.resource_offset,
                    area_offset: Some(record.area_offset),
                    realm_offset: Some(record.realm_offset),
                    global_offset: Some(offset),
                    body: record.body,
                    metadata: record.metadata,
                    created_at: record.created_at,
                }));
            }
        }
        if fragments_exhausted {
            has_more = true;
        }
        Ok((
            items,
            ReadCursor {
                last_resource_offset: 0,
                last_area_offset: None,
                last_realm_offset: None,
                last_global_offset: Some(last_examined),
                has_more,
                cursor_fingerprint: None,
                captured_watermark: Some(watermark),
            },
        ))
    }
}
