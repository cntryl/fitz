use super::{
    encode_area_counter_key, encode_global_watermark_key, encode_realm_counter_key,
    encode_watermark_key, family_to_storage_partition, AreaCounterValue, RealmCounterValue,
    StreamStore, WatermarkValue,
};
use cntryl_midge::Direction;

#[cfg(test)]
use super::{
    FAIL_NEXT_AREA_WATERMARK_PERSIST, FAIL_NEXT_GLOBAL_WATERMARK_PERSIST,
    FAIL_NEXT_REALM_WATERMARK_PERSIST,
};

impl StreamStore {
    /// Persist an advisory area frontier against its current reset boundary.
    ///
    /// # Errors
    /// Returns an error on a concurrent reset or storage failure.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_watermark(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        watermark: u64,
    ) -> Result<(), String> {
        let cutoff = self.area_drop_cutoff(family, realm, area)?;
        self.set_watermark_fenced(family, realm, area, watermark, cutoff)
    }

    /// Persist an advisory realm frontier against its current reset boundary.
    ///
    /// # Errors
    /// Returns an error on a concurrent reset or storage failure.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_realm_watermark(
        &self,
        family: u64,
        realm: &str,
        watermark: u64,
    ) -> Result<(), String> {
        let cutoff = self.realm_drop_cutoff(family, realm)?;
        self.set_realm_watermark_fenced(family, realm, watermark, cutoff)
    }

    fn checkpoint_write_options(&self) -> cntryl_midge::WriteOptions {
        if self.strict_local() {
            self.buffered_write_options
        } else {
            self.sync_write_options
        }
    }

    fn load_persisted_global_watermark(&self, family: u64) -> Result<u64, String> {
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin global watermark read failed: {error:?}"))?;
        txn.get(&encode_global_watermark_key())
            .map_err(|error| format!("read global watermark failed: {error:?}"))?
            .map_or(Ok(0), |bytes| {
                WatermarkValue::decode(&bytes).map(|value| value.watermark)
            })
    }

    fn remember_resolved_global_range(&self, family: u64, first: u64, end_exclusive: u64) {
        self.global_completion_state(family)
            .lock()
            .resolved
            .insert(first, end_exclusive);
    }

    fn flush_resolved_global_ranges(&self, family: u64) -> Result<u64, String> {
        let persisted_watermark = self.load_persisted_global_watermark(family)?;
        let handle = self.global_completion_state(family);
        let mut state = handle.lock();
        let previous_watermark = state
            .watermark
            .unwrap_or(persisted_watermark)
            .max(persisted_watermark);
        state.watermark = Some(previous_watermark);
        state.resolved.retain(|_, end| *end > previous_watermark);
        let mut watermark = previous_watermark;
        let mut consumed = Vec::new();
        while let Some(end) = state.resolved.get(&watermark).copied() {
            consumed.push(watermark);
            watermark = end;
        }
        if watermark != previous_watermark {
            // Recovery reconstructs this checkpoint from the durable head and pages.
            self.persist_global_watermark(family, watermark, self.checkpoint_write_options())?;
            for first in consumed {
                state.resolved.remove(&first);
            }
            state.watermark = Some(watermark);
        }
        Ok(watermark)
    }

    /// Loads an explicitly persisted area watermark without applying the
    /// read-side counter fallback used by [`Self::get_watermark`].
    pub(crate) fn get_persisted_area_watermark(
        &self,
        family: u64,
        realm: &str,
        area: &str,
    ) -> Result<Option<u64>, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin persisted area watermark read failed: {error:?}"))?;
        Self::load_existing_area_watermark_for_guard(&txn, &encode_watermark_key(realm, area))
    }

    /// Loads an explicitly persisted realm watermark without applying the
    /// read-side counter fallback used by [`Self::get_realm_watermark`].
    pub(crate) fn get_persisted_realm_watermark(
        &self,
        family: u64,
        realm: &str,
    ) -> Result<Option<u64>, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin persisted realm watermark read failed: {error:?}"))?;
        Self::load_existing_realm_watermark_for_guard(
            &txn,
            &crate::domain::storage::encode_realm_watermark_key(realm),
        )
    }

    /// Returns the exclusive family-global visibility frontier.
    ///
    /// # Errors
    ///
    /// Returns an error if activation, storage access, or decoding fails.
    pub fn get_global_watermark(&self, family: u64) -> Result<u64, String> {
        self.ensure_layout_activation_for_family(family)?;
        if let Some(ends) = self.visibility.lock().get(&family) {
            return Ok(ends.global);
        }
        self.flush_resolved_global_ranges(family)
    }

    pub(super) fn resolve_global_range(
        &self,
        family: u64,
        first: u64,
        end_exclusive: u64,
    ) -> Result<(), String> {
        self.ensure_layout_activation_for_family(family)?;
        self.remember_resolved_global_range(family, first, end_exclusive);
        self.flush_resolved_global_ranges(family).map(|_| ())
    }

    /// Settle a range as stored or skipped. If the frontier cannot be stored now,
    /// later reads and commits try again.
    pub(super) fn settle_global_range(&self, family: u64, first: u64, end_exclusive: u64) {
        self.remember_resolved_global_range(family, first, end_exclusive);
        if let Err(error) = self.flush_resolved_global_ranges(family) {
            tracing::warn!(
                domain = "stream",
                route_family = family,
                first_global_offset = first,
                end_global_offset = end_exclusive,
                error = %error,
                "A settled Stream range is awaiting global watermark persistence retry"
            );
        }
    }

    /// Advances the exclusive family-global visibility frontier.
    ///
    /// # Errors
    ///
    /// Returns an error if activation or the durable metadata transaction fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn set_global_watermark(&self, family: u64, watermark: u64) -> Result<(), String> {
        self.ensure_layout_activation_for_family(family)?;
        self.persist_global_watermark(family, watermark, self.sync_write_options)
    }

    fn persist_global_watermark(
        &self,
        family: u64,
        watermark: u64,
        options: cntryl_midge::WriteOptions,
    ) -> Result<(), String> {
        let admission = super::write_admission::StreamWriteAdmission::new(family);
        loop {
            let key = encode_global_watermark_key();
            let mut txn = self
                .db
                .begin_tx(
                    family_to_storage_partition(family),
                    cntryl_midge::TransactionMode::ReadWrite,
                )
                .map_err(|error| format!("begin global watermark write failed: {error:?}"))?;
            txn.set_conflict_policy(cntryl_midge::ConflictPolicy::AbortOnWriteConflict);
            if let Some(bytes) = txn
                .get(&key)
                .map_err(|error| format!("read global watermark guard failed: {error:?}"))?
            {
                if watermark <= WatermarkValue::decode(&bytes)?.watermark {
                    return Ok(());
                }
            }
            txn.put(key, WatermarkValue { watermark }.encode(), None)
                .map_err(|error| format!("write global watermark failed: {error:?}"))?;
            #[cfg(test)]
            {
                let should_fail = FAIL_NEXT_GLOBAL_WATERMARK_PERSIST.with(|cell| {
                    let should_fail = cell.get();
                    if should_fail {
                        cell.set(false);
                    }
                    should_fail
                });

                if should_fail {
                    return Err("Injected global watermark persistence failure".to_string());
                }
            }
            match Self::commit_storage_transaction(txn, admission.limit(options)) {
                Ok(()) => return Ok(()),
                Err(cntryl_midge::MidgeError::WriteConflict(_)) => {}
                Err(error) => {
                    if let Some(refusal) = admission.refusal(&error) {
                        return Err(refusal);
                    }
                    let prefix = if matches!(&error, cntryl_midge::MidgeError::Timeout(_)) {
                        crate::domain::protocol::ERR_STREAM_TIMEOUT
                    } else {
                        ""
                    };
                    return Err(format!("{prefix}commit global watermark failed: {error:?}"));
                }
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn fail_next_global_watermark_persist_for_tests() {
        FAIL_NEXT_GLOBAL_WATERMARK_PERSIST.with(|cell| cell.set(true));
    }

    /// Get the current area watermark, as the highest visible area offset.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads, or counter decoding fails.
    pub fn get_watermark(&self, family: u64, realm: &str, area: &str) -> Result<u64, String> {
        self.area_visible_end(family, realm, area)
            .map(|visible_end| visible_end.saturating_sub(1))
    }

    /// Returns the *exclusive* area visibility frontier: the first area
    /// offset that is not yet visible, and so `0` for an area holding nothing.
    /// [`Self::get_watermark`] is the same frontier stated inclusively.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads, or counter decoding fails.
    pub(crate) fn area_visible_end(
        &self,
        family: u64,
        realm: &str,
        area: &str,
    ) -> Result<u64, String> {
        self.ensure_layout_activation_for_family(family)?;

        if let Some(end) = self
            .visibility
            .lock()
            .get(&family)
            .and_then(|ends| ends.area(realm, area))
        {
            return Ok(end);
        }
        let txn = super::read_support::begin_read_tx(self, family, "Stream area watermark")?;
        Self::area_visible_end_in(&txn, realm, area)
    }

    pub(super) fn area_visible_end_in(
        txn: &cntryl_midge::Transaction,
        realm: &str,
        area: &str,
    ) -> Result<u64, String> {
        let key = encode_watermark_key(realm, area);
        let counter_key = encode_area_counter_key(realm, area);
        // The advisory row stores an inclusive offset; the counter stores the
        // exclusive next offset and commits atomically with the records. An
        // absent counter in this layout contributes no committed offset.
        let persisted_end = txn
            .get(&key)
            .map_err(|e| format!("midge get error: {e:?}"))?
            .map(|bytes| {
                WatermarkValue::decode(&bytes).map(|value| value.watermark.saturating_add(1))
            })
            .transpose()?
            .unwrap_or(0);
        let committed_end = txn
            .get(&counter_key)
            .map_err(|e| format!("midge get error: {e:?}"))?
            .map(|bytes| AreaCounterValue::decode(&bytes).map(|value| value.next_offset))
            .transpose()?
            .unwrap_or(0);
        Ok(persisted_end.max(committed_end))
    }

    /// Advance the current area watermark.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads or writes,
    /// watermark encoding, or transaction commit fails.
    pub(crate) fn set_watermark_fenced(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        watermark: u64,
        expected_drop_cutoff: u64,
    ) -> Result<(), String> {
        self.ensure_layout_activation_for_family(family)?;

        let key = encode_watermark_key(realm, area);

        let mut txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|e| format!("failed to begin tx: {e:?}"))?;

        let cutoff = super::drop_scope::cutoff_snapshot(&txn, realm, Some(area), None)?;
        if cutoff.maximum != expected_drop_cutoff {
            return Err(super::StreamStoreError::Dropped.store_code().to_string());
        }
        cutoff.assert_unchanged(&mut txn)?;

        // This row is the coordinator's advisory persisted frontier and must
        // not regress relative to an earlier advisory value. The area counter
        // commits atomically with records and remains the authoritative
        // read-side floor in `get_watermark`, so a stale advisory row cannot
        // hide committed data.
        if let Some(current) = Self::load_existing_area_watermark_for_guard(&txn, &key)? {
            if watermark <= current {
                return Ok(());
            }
        }

        let value = WatermarkValue { watermark };
        txn.put(key, value.encode(), None)
            .map_err(|e| format!("txn put failed: {e:?}"))?;
        #[cfg(test)]
        self.area_checkpoint_writes
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        #[cfg(test)]
        {
            let should_fail = FAIL_NEXT_AREA_WATERMARK_PERSIST.with(|cell| {
                let should_fail = cell.get();
                if should_fail {
                    cell.set(false);
                }
                should_fail
            });

            if should_fail {
                return Err("Injected area watermark persistence failure".to_string());
            }
        }
        txn.commit(self.checkpoint_write_options())
            .map(drop)
            .map_err(|e| format!("midge commit error: {e:?}"))
    }

    /// Get the current realm watermark, as the highest visible realm offset.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads, or counter decoding fails.
    pub fn get_realm_watermark(&self, family: u64, realm: &str) -> Result<u64, String> {
        self.realm_visible_end(family, realm)
            .map(|visible_end| visible_end.saturating_sub(1))
    }

    /// Returns the *exclusive* realm visibility frontier: the first realm
    /// offset that is not yet visible, and so `0` for a realm holding nothing.
    ///
    /// [`Self::get_realm_watermark`] is the same frontier stated inclusively,
    /// which cannot express "empty" - it floors at zero, and zero is also a
    /// real committed offset. Anything that must tell those apart, such as a
    /// caught-up read cursor deciding how much history it may claim to have
    /// covered, has to ask in this form.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads, or counter decoding fails.
    pub(crate) fn realm_visible_end(&self, family: u64, realm: &str) -> Result<u64, String> {
        self.ensure_layout_activation_for_family(family)?;

        if let Some(end) = self
            .visibility
            .lock()
            .get(&family)
            .and_then(|ends| ends.realms.get(realm).copied())
        {
            return Ok(end);
        }
        let txn = super::read_support::begin_read_tx(self, family, "Stream realm watermark")?;
        Self::realm_visible_end_in(&txn, realm)
    }

    pub(super) fn realm_visible_end_in(
        txn: &cntryl_midge::Transaction,
        realm: &str,
    ) -> Result<u64, String> {
        let key = crate::domain::storage::encode_realm_watermark_key(realm);
        let counter_key = encode_realm_counter_key(realm);
        // The advisory row stores an inclusive offset; the counter already
        // stores the exclusive next offset, and commits it atomically with the
        // records. An absent counter in this layout contributes no committed
        // offset.
        let persisted_end = txn
            .get(&key)
            .map_err(|e| format!("midge get error: {e:?}"))?
            .map(|bytes| {
                WatermarkValue::decode(&bytes).map(|value| value.watermark.saturating_add(1))
            })
            .transpose()?
            .unwrap_or(0);
        let committed_end = txn
            .get(&counter_key)
            .map_err(|e| format!("midge get error: {e:?}"))?
            .map(|bytes| RealmCounterValue::decode(&bytes).map(|value| value.next_offset))
            .transpose()?
            .unwrap_or(0);
        Ok(persisted_end.max(committed_end))
    }

    /// Advance the current realm watermark.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage reads or writes,
    /// watermark encoding, or transaction commit fails.
    pub(crate) fn set_realm_watermark_fenced(
        &self,
        family: u64,
        realm: &str,
        watermark: u64,
        expected_drop_cutoff: u64,
    ) -> Result<(), String> {
        self.ensure_layout_activation_for_family(family)?;

        let key = crate::domain::storage::encode_realm_watermark_key(realm);

        let mut txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadWrite,
            )
            .map_err(|e| format!("failed to begin tx: {e:?}"))?;

        let cutoff = super::drop_scope::cutoff_snapshot(&txn, realm, None, None)?;
        if cutoff.maximum != expected_drop_cutoff {
            return Err(super::StreamStoreError::Dropped.store_code().to_string());
        }
        cutoff.assert_unchanged(&mut txn)?;

        // This row is the coordinator's advisory persisted frontier and must
        // not regress relative to an earlier advisory value. The realm
        // counter commits atomically with records and remains the
        // authoritative read-side floor in `get_realm_watermark`, so a stale
        // advisory row cannot hide committed data.
        if let Some(current) = Self::load_existing_realm_watermark_for_guard(&txn, &key)? {
            if watermark <= current {
                return Ok(());
            }
        }

        let value = WatermarkValue { watermark };
        txn.put(key, value.encode(), None)
            .map_err(|e| format!("txn put failed: {e:?}"))?;
        #[cfg(test)]
        self.realm_checkpoint_writes
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        #[cfg(test)]
        {
            let should_fail = FAIL_NEXT_REALM_WATERMARK_PERSIST.with(|cell| {
                let should_fail = cell.get();
                if should_fail {
                    cell.set(false);
                }
                should_fail
            });

            if should_fail {
                return Err("Injected realm watermark persistence failure".to_string());
            }
        }
        txn.commit(self.checkpoint_write_options())
            .map(drop)
            .map_err(|e| format!("midge commit error: {e:?}"))
    }

    /// Get stream metadata (limits, TTL, offsets, watermarks)
    ///
    /// Used for `describe_stream` / introspection API.
    ///
    /// # Errors
    ///
    /// Returns an error if offset, area watermark, or realm watermark loading
    /// fails.
    pub fn get_metadata(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<crate::domain::protocol::StreamMetadata, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "Stream metadata")?;
        let first_resource_offset =
            Self::scan_resource_offset(&txn, realm, area, resource, Direction::Forward)?;
        let last_resource_offset = if first_resource_offset.is_some() {
            Self::scan_resource_offset(&txn, realm, area, resource, Direction::Reverse)?
        } else {
            None
        };
        let area_watermark = Self::area_visible_end_in(&txn, realm, area)?.saturating_sub(1);
        let realm_watermark = Self::realm_visible_end_in(&txn, realm)?.saturating_sub(1);
        let (area_watermark, realm_watermark) =
            self.visibility
                .lock()
                .get(&family)
                .map_or((area_watermark, realm_watermark), |ends| {
                    (
                        ends.area(realm, area)
                            .map_or(area_watermark, |end| end.saturating_sub(1)),
                        ends.realms
                            .get(realm)
                            .map_or(realm_watermark, |end| end.saturating_sub(1)),
                    )
                });
        let resource_count = match (first_resource_offset, last_resource_offset) {
            (Some(first_offset), Some(last_offset)) if last_offset >= first_offset => {
                last_offset.saturating_sub(first_offset).saturating_add(1)
            }
            _ => 0,
        };

        Ok(crate::domain::protocol::StreamMetadata {
            max_batch_events: self.limits.max_batch_events,
            max_batch_bytes: self.limits.max_batch_bytes,
            ttl_seconds: self.ttl.ttl_seconds,
            first_resource_offset,
            last_resource_offset,
            resource_count,
            area_watermark,
            realm_watermark,
        })
    }

    /// Area checkpoint write transactions submitted so far.
    #[cfg(test)]
    pub(crate) fn area_checkpoint_writes_for_tests(&self) -> u64 {
        self.area_checkpoint_writes
            .load(std::sync::atomic::Ordering::Acquire)
    }

    /// Realm checkpoint write transactions submitted so far.
    #[cfg(test)]
    pub(crate) fn realm_checkpoint_writes_for_tests(&self) -> u64 {
        self.realm_checkpoint_writes
            .load(std::sync::atomic::Ordering::Acquire)
    }

    #[cfg(test)]
    pub(crate) fn fail_next_area_watermark_persist_for_tests() {
        FAIL_NEXT_AREA_WATERMARK_PERSIST.with(|cell| cell.set(true));
    }

    #[cfg(test)]
    pub(crate) fn fail_next_realm_watermark_persist_for_tests() {
        FAIL_NEXT_REALM_WATERMARK_PERSIST.with(|cell| cell.set(true));
    }

    /// Get the last committed resource offset for recovery.
    ///
    /// `StreamActor` calls this during initialization to avoid offset reuse.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, transaction creation, page
    /// scanning, or page decoding fails.
    pub fn get_last_resource_offset(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<u64>, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "Stream resource tail")?;
        Self::scan_resource_offset(&txn, realm, area, resource, Direction::Reverse)
    }

    /// Get the first committed resource offset that is still readable.
    ///
    /// This is used by exact-resource metadata surfaces that need to remain
    /// truthful when older resource rows are trimmed from the head.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage transaction creation,
    /// page scanning, or page decoding fails.
    #[cfg(any(test, feature = "test-support"))]
    pub fn get_first_resource_offset(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<Option<u64>, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "Stream resource head")?;
        Self::scan_resource_offset(&txn, realm, area, resource, Direction::Forward)
    }

    /// Get the next resource offset from durable stream metadata.
    ///
    /// Returns 0 if no metadata exists for the resource yet.
    ///
    /// # Errors
    ///
    /// Returns an error if layout activation, storage transaction creation,
    /// metadata decoding, or fallback offset scanning fails.
    pub fn get_next_resource_offset(
        &self,
        family: u64,
        realm: &str,
        area: &str,
        resource: &str,
    ) -> Result<u64, String> {
        self.ensure_layout_activation_for_family(family)?;
        let txn = super::read_support::begin_read_tx(self, family, "Stream resource offset")?;
        Self::load_next_resource_offset_from_txn(&txn, realm, area, resource)
    }
}
