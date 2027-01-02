use super::payload_read_ahead::{PayloadReadAhead, Plane};
use super::read_support::{
    begin_read_tx, bounded_fragment_rows, broad_scope_fragment_rows, hydrate_area_locator,
    hydrate_realm_locator, locator_is_dropped, page_slot_offset, validate_fragment_range,
    GlobalFragmentCache,
};
use super::{
    bounded_max_bytes, collect_filtered_read_page_items, decode_area_offset_from_key,
    decode_realm_offset_from_key, decode_resource_offset_from_key, encode_compact_area_page_key,
    encode_compact_resource_page_key, encode_compressed_compact_realm_page_key,
    read_limit_to_usize, record_is_expired, stream_read_item_wire_bytes, stream_route_len,
    update_area_cursor, update_realm_cursor, update_resource_cursor, Bytes, CompactAreaPageValue,
    CompactResourcePageValue, CompressedCompactRealmPageValue, ReadAreaParams, ReadCursorState,
    ReadPageState, ReadResourceParams, StreamFilterSet, StreamFilteredReason, StreamReadItem,
    StreamRecord, StreamStore,
};
use crate::domain::prepared_filter::ReadPredicate;
use crate::domain::protocol::ReadCursor;

fn stream_route(realm: &str, area: &str, resource: &str) -> fitz_core::runtime::routing::Route {
    fitz_core::runtime::routing::Route::new(format!("stream://{realm}/{area}/{resource}"))
}

/// Cursor of a resource read that has examined no offset yet. The client reads
/// next from "last examined plus one", so a page that found nothing must name
/// the offset before the requested one. Offset 0 has none before it and the
/// field is not optional on the wire: there the absent area offset, which every
/// examined record sets, says that nothing was examined.
pub(super) fn unread_resource(from_offset: u64) -> ReadCursorState {
    ReadCursorState {
        last_resource_offset: from_offset.saturating_sub(1),
        last_area_offset: None,
        last_realm_offset: None,
        last_global_offset: None,
    }
}

/// Like [`unread_resource`]; the area axis is absent when nothing precedes it.
fn unread_area(from_offset: u64) -> ReadCursorState {
    ReadCursorState {
        last_resource_offset: 0,
        last_area_offset: from_offset.checked_sub(1),
        last_realm_offset: None,
        last_global_offset: None,
    }
}

/// Like [`unread_area`] on the realm axis.
fn unread_realm(from_offset: u64) -> ReadCursorState {
    ReadCursorState {
        last_resource_offset: 0,
        last_area_offset: None,
        last_realm_offset: from_offset.checked_sub(1),
        last_global_offset: None,
    }
}

impl StreamStore {
    /// The answer to a resource read that found nothing at `from_offset`.
    pub(in crate::domain) fn unread_resource_cursor(from_offset: u64) -> ReadCursor {
        unread_resource(from_offset).into_cursor(false)
    }

    /// Read resource stream records
    ///
    /// **NO WATERMARK GATING**: Resource reads are strictly ordered by `StreamActor`.
    /// Each resource offset is durably committed before being visible.
    /// Watermark is only relevant for area/realm dimensions.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage transaction creation,
    /// page scanning, or page decoding fails.
    pub fn read_resource(
        &self,
        params: &ReadResourceParams,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_resource_with_filter(params, None)
    }

    /// Read resource stream records with an optional server-side discriminator filter.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage transaction creation,
    /// page scanning, page decoding, or discriminator loading fails.
    pub fn read_resource_with_filter(
        &self,
        params: &ReadResourceParams,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_resource_with_predicate(params, filter.map(ReadPredicate::Inline))
    }

    pub(crate) fn read_resource_with_predicate(
        &self,
        params: &ReadResourceParams,
        filter: Option<ReadPredicate<'_>>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.ensure_layout_activation_for_family(params.family)?;
        let txn = begin_read_tx(self, params.family, "resource")?;
        self.read_resource_from_snapshot(&txn, params, filter, self.now_epoch_ms())
    }

    #[allow(clippy::too_many_lines)]
    pub(super) fn read_resource_from_snapshot(
        &self,
        txn: &cntryl_midge::Transaction,
        params: &ReadResourceParams<'_>,
        filter: Option<ReadPredicate<'_>>,
        now_epoch_ms: u64,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        if params.limit == 0 {
            return Ok((
                Vec::new(),
                unread_resource(params.from_offset).into_cursor(false),
            ));
        }
        let route = stream_route(params.realm, params.area, params.resource);

        let (results, fragments_exhausted) = bounded_fragment_rows(
            txn,
            encode_compact_resource_page_key(
                params.realm,
                params.area,
                params.resource,
                Self::page_start_offset(params.from_offset),
            ),
            super::read_support::ScanEnd::Prefix(Self::build_compact_resource_page_prefix(
                params.realm,
                params.area,
                params.resource,
            )),
            "resource",
            broad_scope_fragment_rows(params.from_offset, params.limit),
        )?;

        let limit = read_limit_to_usize(params.limit);
        let mut items = Vec::with_capacity(limit.min(1000));
        let mut total_bytes = 0usize;
        let mut cursor = unread_resource(params.from_offset);
        let max_bytes_limit = bounded_max_bytes(params.max_bytes, self.response_payload_limit);
        let mut has_more = false;
        let mut previous_fragment_end = None;
        let mut payloads = PayloadReadAhead::new(Plane::Resource, now_epoch_ms, &results);

        'page_scan: for (key_bytes, value_bytes) in results {
            let page_start = decode_resource_offset_from_key(&key_bytes)?;
            let page = CompactResourcePageValue::try_decode(&value_bytes).map_err(|error| {
                Self::invalid_compact_resource_page_error(
                    params.realm,
                    params.area,
                    params.resource,
                    page_start,
                    &error,
                )
            })?;
            validate_fragment_range(
                "resource",
                page_start,
                page.records.len(),
                &mut previous_fragment_end,
            )?;
            let page_records = page
                .records
                .into_iter()
                .enumerate()
                .map(|(slot, record)| (page_slot_offset(page_start, slot), record));

            let mut state = ReadPageState {
                from_offset: params.from_offset,
                limit,
                max_bytes_limit,
                response_payload_limit: self.response_payload_limit,
                watermark: None,
                filter,
                cursor: &mut cursor,
                total_bytes: &mut total_bytes,
                items: &mut items,
                has_more: &mut has_more,
            };
            let stop_scan = collect_filtered_read_page_items(
                page_records,
                &mut state,
                |_, record| Ok(record_is_expired(record.expires_at, now_epoch_ms)),
                |resource_offset, _page_record| {
                    Self::load_optional_discriminator(
                        txn,
                        &crate::domain::storage::encode_resource_discriminator_key(
                            params.realm,
                            params.area,
                            params.resource,
                            resource_offset,
                        ),
                    )
                },
                |page_record, matches_filter, room| {
                    if payloads.exhausted(self.response_payload_limit) {
                        return Ok(None);
                    }
                    payloads.room = room;
                    payloads.resolve(txn, &mut page_record.body, &mut page_record.metadata)?;
                    Ok(Some(stream_read_item_wire_bytes(
                        matches_filter,
                        route.as_str().len(),
                        page_record.body.len(),
                        page_record.metadata.as_ref().map_or(0, Bytes::len),
                    )))
                },
                update_resource_cursor,
                |offset, _page_record| StreamReadItem::Filtered {
                    route: route.clone(),
                    offset,
                    reason: Some(StreamFilteredReason::ServerFilter),
                },
                |resource_offset, page_record| {
                    StreamReadItem::Event(StreamRecord {
                        route: route.clone(),
                        resource_offset,
                        area_offset: Some(page_record.area_offset),
                        realm_offset: Some(page_record.realm_offset),
                        global_offset: None,
                        body: page_record.body,
                        metadata: page_record.metadata,
                        created_at: page_record.created_at,
                    })
                },
            )?;

            if stop_scan {
                break 'page_scan;
            }
        }

        if fragments_exhausted {
            has_more = true;
        }

        Ok((items, cursor.into_cursor(has_more)))
    }

    /// Read area stream records up to the current area watermark.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, watermark loading, storage
    /// transaction creation, page scanning, or page decoding fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn read_area(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        let params = ReadAreaParams {
            family,
            realm,
            area,
            from_offset,
            limit,
            max_bytes,
        };
        self.read_area_with_predicate(&params, None)
    }

    #[cfg(test)]
    pub(crate) fn read_area_with_filter(
        &self,
        params: &ReadAreaParams<'_>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_area_with_predicate(params, filter.map(ReadPredicate::Inline))
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn read_area_with_predicate(
        &self,
        params: &ReadAreaParams<'_>,
        filter: Option<ReadPredicate<'_>>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.ensure_layout_activation_for_family(params.family)?;
        let visible_end = if params.limit == 0 {
            0
        } else {
            self.area_visible_end(params.family, params.realm, params.area)?
        };
        if params.from_offset >= visible_end {
            return Ok((
                Vec::new(),
                unread_area(params.from_offset).into_cursor(false),
            ));
        }
        let watermark = visible_end - 1;
        let txn = begin_read_tx(self, params.family, "area")?;
        let (results, fragments_exhausted) = bounded_fragment_rows(
            &txn,
            encode_compact_area_page_key(
                params.realm,
                params.area,
                Self::page_start_offset(params.from_offset),
            ),
            super::read_support::ScanEnd::Exclusive(encode_compact_area_page_key(
                params.realm,
                params.area,
                visible_end,
            )),
            "area",
            broad_scope_fragment_rows(params.from_offset, params.limit),
        )?;

        let limit = read_limit_to_usize(params.limit);
        let mut items = Vec::with_capacity(limit.min(1000));
        let mut total_bytes = 0usize;
        let mut cursor = unread_area(params.from_offset);
        let max_bytes_limit = bounded_max_bytes(params.max_bytes, self.response_payload_limit);
        let mut has_more = false;
        let mut previous_fragment_end = None;
        let mut cutoffs = super::drop_scope::ReadCutoffCache::default();
        let now_epoch_ms = self.now_epoch_ms();
        let mut global_cache = GlobalFragmentCache::with_payloads(PayloadReadAhead::new(
            Plane::Area {
                realm: params.realm.to_string(),
                area: params.area.to_string(),
            },
            now_epoch_ms,
            &results,
        ));

        'page_scan: for (key_bytes, value_bytes) in results {
            let page_start = decode_area_offset_from_key(&key_bytes)?;
            let page = CompactAreaPageValue::try_decode(&value_bytes).map_err(|error| {
                Self::invalid_compact_area_page_error(params.realm, params.area, page_start, &error)
            })?;
            validate_fragment_range(
                "area",
                page_start,
                page.records.len(),
                &mut previous_fragment_end,
            )?;
            let page_records = page
                .records
                .into_iter()
                .enumerate()
                .map(|(slot, record)| (page_slot_offset(page_start, slot), record));

            let mut state = ReadPageState {
                from_offset: params.from_offset,
                limit,
                max_bytes_limit,
                response_payload_limit: self.response_payload_limit,
                watermark: Some(watermark),
                filter,
                cursor: &mut cursor,
                total_bytes: &mut total_bytes,
                items: &mut items,
                has_more: &mut has_more,
            };
            let stop_scan = collect_filtered_read_page_items(
                page_records,
                &mut state,
                |_, record| {
                    if record_is_expired(record.expires_at, now_epoch_ms) {
                        Ok(true)
                    } else {
                        locator_is_dropped(
                            &txn,
                            params.realm,
                            params.area,
                            &record.resource,
                            &record.body,
                            &mut cutoffs,
                        )
                    }
                },
                |area_offset, _page_record| {
                    Self::load_optional_discriminator(
                        &txn,
                        &crate::domain::storage::encode_area_discriminator_key(
                            params.realm,
                            params.area,
                            area_offset,
                        ),
                    )
                },
                |page_record, matches_filter, room| {
                    if global_cache.payloads.exhausted(self.response_payload_limit) {
                        return Ok(None);
                    }
                    global_cache.payloads.room = room;
                    hydrate_area_locator(
                        &txn,
                        params.realm,
                        params.area,
                        page_record,
                        &mut global_cache,
                    )?;
                    Ok(Some(stream_read_item_wire_bytes(
                        matches_filter,
                        stream_route_len(params.realm, params.area, &page_record.resource),
                        page_record.body.len(),
                        page_record.metadata.as_ref().map_or(0, Bytes::len),
                    )))
                },
                update_area_cursor,
                |offset, page_record| StreamReadItem::Filtered {
                    route: stream_route(params.realm, params.area, &page_record.resource),
                    offset,
                    reason: Some(StreamFilteredReason::ServerFilter),
                },
                |area_offset, page_record| {
                    StreamReadItem::Event(StreamRecord {
                        route: stream_route(params.realm, params.area, &page_record.resource),
                        resource_offset: page_record.resource_offset,
                        area_offset: Some(area_offset),
                        realm_offset: None,
                        global_offset: None,
                        body: page_record.body,
                        metadata: page_record.metadata,
                        created_at: page_record.created_at,
                    })
                },
            )?;

            if stop_scan {
                break 'page_scan;
            }
        }

        if fragments_exhausted {
            has_more = true;
        }

        Ok((items, cursor.into_cursor(has_more)))
    }

    /// Read realm stream records up to the current realm watermark.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, realm watermark loading,
    /// storage transaction creation, page scanning, or page decoding fails.
    #[cfg(any(test, feature = "test-support", feature = "benchkit"))]
    pub fn read_realm(
        &self,
        family: u64,
        realm: &str,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_realm_with_filter(family, realm, from_offset, limit, max_bytes, None)
    }

    /// Read realm stream records with an optional server-side discriminator filter.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, realm watermark loading,
    /// storage transaction creation, page scanning, page decoding, or
    /// discriminator loading fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn read_realm_with_filter(
        &self,
        family: u64,
        realm: &str,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<&StreamFilterSet>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.read_realm_with_predicate(
            family,
            realm,
            from_offset,
            limit,
            max_bytes,
            filter.map(ReadPredicate::Inline),
        )
    }

    #[allow(clippy::too_many_lines)]
    pub(crate) fn read_realm_with_predicate(
        &self,
        family: u64,
        realm: &str,
        from_offset: u64,
        limit: u64,
        max_bytes: Option<usize>,
        filter: Option<ReadPredicate<'_>>,
    ) -> Result<(Vec<StreamReadItem>, ReadCursor), String> {
        self.ensure_layout_activation_for_family(family)?;
        let visible_end = if limit == 0 {
            0
        } else {
            self.realm_visible_end(family, realm)?
        };
        if from_offset >= visible_end {
            return Ok((Vec::new(), unread_realm(from_offset).into_cursor(false)));
        }
        let realm_watermark = visible_end - 1;
        let txn = begin_read_tx(self, family, "realm")?;
        let (results, fragments_exhausted) = bounded_fragment_rows(
            &txn,
            encode_compressed_compact_realm_page_key(realm, Self::page_start_offset(from_offset)),
            super::read_support::ScanEnd::Exclusive(encode_compressed_compact_realm_page_key(
                realm,
                visible_end,
            )),
            "realm",
            broad_scope_fragment_rows(from_offset, limit),
        )?;

        let limit = read_limit_to_usize(limit);
        let mut items = Vec::with_capacity(limit.min(1000));
        let mut total_bytes = 0usize;
        let mut cursor = unread_realm(from_offset);
        let max_bytes_limit = bounded_max_bytes(max_bytes, self.response_payload_limit);
        let mut has_more = false;
        let mut previous_fragment_end = None;
        let mut cutoffs = super::drop_scope::ReadCutoffCache::default();
        let now_epoch_ms = self.now_epoch_ms();
        let mut global_cache = GlobalFragmentCache::with_payloads(PayloadReadAhead::new(
            Plane::Realm {
                realm: realm.to_string(),
            },
            now_epoch_ms,
            &results,
        ));

        'page_scan: for (key_bytes, value_bytes) in results {
            let page_start = decode_realm_offset_from_key(&key_bytes)?;
            let page = CompressedCompactRealmPageValue::try_decode(&value_bytes)
                .map_err(|error| Self::invalid_compact_realm_page_error(page_start, &error))?
                .into_compact_realm_page();
            validate_fragment_range(
                "realm",
                page_start,
                page.records.len(),
                &mut previous_fragment_end,
            )?;
            let page_records = page
                .records
                .into_iter()
                .enumerate()
                .map(|(slot, record)| (page_slot_offset(page_start, slot), record));

            let mut state = ReadPageState {
                from_offset,
                limit,
                max_bytes_limit,
                response_payload_limit: self.response_payload_limit,
                watermark: Some(realm_watermark),
                filter,
                cursor: &mut cursor,
                total_bytes: &mut total_bytes,
                items: &mut items,
                has_more: &mut has_more,
            };
            let stop_scan = collect_filtered_read_page_items(
                page_records,
                &mut state,
                |_, record| {
                    if record_is_expired(record.expires_at, now_epoch_ms) {
                        Ok(true)
                    } else {
                        locator_is_dropped(
                            &txn,
                            realm,
                            &record.area,
                            &record.resource,
                            &record.body,
                            &mut cutoffs,
                        )
                    }
                },
                |realm_offset, _page_record| {
                    Self::load_optional_discriminator(
                        &txn,
                        &crate::domain::storage::encode_realm_discriminator_key(
                            realm,
                            realm_offset,
                        ),
                    )
                },
                |page_record, matches_filter, room| {
                    if global_cache.payloads.exhausted(self.response_payload_limit) {
                        return Ok(None);
                    }
                    global_cache.payloads.room = room;
                    hydrate_realm_locator(&txn, realm, page_record, &mut global_cache)?;
                    Ok(Some(stream_read_item_wire_bytes(
                        matches_filter,
                        stream_route_len(realm, &page_record.area, &page_record.resource),
                        page_record.body.len(),
                        page_record.metadata.as_ref().map_or(0, Bytes::len),
                    )))
                },
                update_realm_cursor,
                |offset, page_record| StreamReadItem::Filtered {
                    route: fitz_core::runtime::routing::Route::new(format!(
                        "stream://{}/{}/{}",
                        realm, page_record.area, page_record.resource
                    )),
                    offset,
                    reason: Some(StreamFilteredReason::ServerFilter),
                },
                |realm_offset, page_record| {
                    StreamReadItem::Event(StreamRecord {
                        route: fitz_core::runtime::routing::Route::new(format!(
                            "stream://{}/{}/{}",
                            realm, page_record.area, page_record.resource
                        )),
                        resource_offset: page_record.resource_offset,
                        area_offset: Some(page_record.area_offset),
                        realm_offset: Some(realm_offset),
                        global_offset: None,
                        body: page_record.body,
                        metadata: page_record.metadata,
                        created_at: page_record.created_at,
                    })
                },
            )?;

            if stop_scan {
                break 'page_scan;
            }
        }

        if fragments_exhausted {
            has_more = true;
        }

        Ok((items, cursor.into_cursor(has_more)))
    }
}
