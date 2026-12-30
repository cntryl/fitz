//! Commit several resources' staged batches in one storage transaction.
//!
//! A family actor stages COMMITs that arrive while an earlier commit is in
//! flight. Writing them together costs one durable commit instead of one per
//! batch. Each member keeps the outcome it would get alone: a member that the
//! group cannot carry commits through [`StreamStore::commit_records_fenced`].

use super::{
    encode_family_writer_epoch_key, encode_global_counter_key, encode_global_watermark_key,
    family_to_storage_partition, CommitPromotionFrontierBatchParams, CommitRecordsParams,
    CommitResponse, DropFence, EventTraceContext, GlobalAllocation, GlobalReservation,
    PromotionTransactionFailure, PromotionWriteFailure, RealmCounterValue, StreamStore,
    StreamWriteMode, WatermarkValue,
};
use std::collections::HashMap;

/// One staged COMMIT for [`StreamStore::commit_records_group`].
#[derive(Clone)]
pub(crate) struct GroupCommitItem<'a> {
    pub(crate) params: CommitRecordsParams<'a>,
    pub(crate) trace_contexts: &'a [EventTraceContext],
    pub(crate) drop_fence: DropFence,
}

type GroupMember<'a> = (
    CommitPromotionFrontierBatchParams<'a>,
    super::compact_page_writes::PromotionFrontierBatchWritePlan,
);

enum GroupAttempt {
    Committed(Vec<CommitResponse>),
    /// The member cannot share the transaction; commit it alone.
    Single(usize),
    /// The group cannot be carried; commit every member alone.
    Fallback,
    /// The storage outcome is unknown for every member.
    Ambiguous(String),
    /// Storage admission rejected the write; wait and retry the group.
    Retry,
}

impl StreamStore {
    pub(super) fn strict_cloud(&self) -> bool {
        self.sync_write_options == cntryl_midge::WriteOptions::cloud_strict()
    }

    /// Commit staged batches for distinct resources of one family.
    ///
    /// Results are returned in item order and match what each item would get
    /// from [`StreamStore::commit_records_fenced`] on its own: a member that
    /// conflicts, was dropped or is otherwise ineligible is committed alone and
    /// never changes the outcome of the others.
    pub(crate) fn commit_records_group(
        &self,
        items: &[GroupCommitItem<'_>],
    ) -> Vec<Result<CommitResponse, String>> {
        let Some(first) = items.first() else {
            return Vec::new();
        };
        // One budget for the whole group, however often storage rejects it.
        let admission = super::write_admission::StreamWriteAdmission::new(first.params.family);
        let mut results: Vec<Option<Result<CommitResponse, String>>> =
            (0..items.len()).map(|_| None).collect();
        let mut members: Vec<usize> = (0..items.len()).collect();
        let mut singles = Vec::new();
        while members.len() > 1 || (!members.is_empty() && self.strict_cloud()) {
            match self.try_commit_group(items, &members) {
                GroupAttempt::Committed(responses) => {
                    for (index, response) in members.drain(..).zip(responses) {
                        results[index] = Some(Ok(response));
                    }
                }
                GroupAttempt::Single(index) => {
                    members.retain(|member| *member != index);
                    singles.push(index);
                }
                GroupAttempt::Fallback => singles.append(&mut members),
                GroupAttempt::Ambiguous(error) => {
                    for index in members.drain(..) {
                        results[index] = Some(Err(error.clone()));
                    }
                }
                GroupAttempt::Retry => {
                    if let Err(error) = admission.wait_after_rejection(&self.db) {
                        for index in members.drain(..) {
                            results[index] = Some(Err(error.clone()));
                        }
                    }
                }
            }
        }
        singles.append(&mut members);
        singles.sort_unstable();
        for index in singles {
            let item = &items[index];
            results[index] = Some(self.commit_individual(
                item.params.clone(),
                item.trace_contexts,
                item.drop_fence,
            ));
        }
        results
            .into_iter()
            .map(|result| result.expect("every group member has an outcome"))
            .collect()
    }

    fn try_commit_group(&self, items: &[GroupCommitItem<'_>], members: &[usize]) -> GroupAttempt {
        let family = items[members[0]].params.family;
        if let Err(attempt) = self.check_group_eligible(items, members, family) {
            return attempt;
        }

        let mut guard_order: Vec<usize> = members.to_vec();
        guard_order.sort_by_key(|&index| {
            let params = &items[index].params;
            (params.realm, params.area, params.resource)
        });
        let guards: Vec<_> = guard_order
            .iter()
            .map(|&index| {
                let params = &items[index].params;
                self.resource_sequence_guard(family, params.realm, params.area, params.resource)
            })
            .collect();
        let _locks: Vec<_> = guards.iter().map(|guard| guard.lock()).collect();

        let planned = match self.plan_group(items, members, family) {
            Ok(planned) => planned,
            Err(attempt) => return attempt,
        };
        let group_global = planned[0].0.global;
        let end_global_offset = planned
            .last()
            .map_or(group_global.first_offset, |(_, plan)| {
                plan.last_global_offset + 1
            });
        let mut txn = match self.write_group(family, members, &planned, end_global_offset) {
            Ok(txn) => txn,
            Err(attempt) => return attempt,
        };
        let mut steps = vec![None; planned.len()];
        if self.strict_cloud() {
            let mut areas = std::collections::HashSet::new();
            let mut realms = std::collections::HashSet::new();
            for (index, (member, plan)) in planned.iter().enumerate().rev() {
                let mut step = super::ScopeCheckpoints::default();
                if areas.insert((member.realm, member.area)) {
                    let key = super::encode_watermark_key(member.realm, member.area);
                    let Ok(area) = checkpoint(&mut txn, key, plan.last_area_offset) else {
                        return GroupAttempt::Fallback;
                    };
                    step.area = Some(area);
                }
                if realms.insert(member.realm) {
                    let key = crate::domain::storage::encode_realm_watermark_key(member.realm);
                    let Ok(realm) = checkpoint(&mut txn, key, plan.last_realm_offset) else {
                        return GroupAttempt::Fallback;
                    };
                    step.realm = Some(realm);
                }
                steps[index] = Some(step);
            }
        }
        if let Some(attempt) = self.commit_group_tx(family, txn) {
            return attempt;
        }

        for (member, plan) in &planned {
            self.queue_committed_maintenance_buckets(member, plan);
        }
        self.resolve_durable_global_range(family, group_global.first_offset, end_global_offset);
        GroupAttempt::Committed(
            planned
                .into_iter()
                .zip(steps)
                .map(|((member, plan), checkpoints)| {
                    let mut response =
                        Self::build_promotion_frontier_commit_response(member, &plan);
                    response.checkpoints = checkpoints;
                    response
                })
                .collect(),
        )
    }

    fn check_group_eligible(
        &self,
        items: &[GroupCommitItem<'_>],
        members: &[usize],
        family: u64,
    ) -> Result<(), GroupAttempt> {
        let eligible = (self.sync_write_options.is_sync() || self.strict_cloud())
            && members.iter().all(|&index| {
                let params = &items[index].params;
                params.family == family
                    && params.mode == StreamWriteMode::Sync
                    && !params.events.is_empty()
            });
        if !eligible || self.ensure_layout_activation_for_family(family).is_err() {
            return Err(GroupAttempt::Fallback);
        }
        let pending = self.pending_global_reservations.lock();
        match members.iter().find(|&&index| {
            let params = &items[index].params;
            pending.contains_key(&(
                family,
                params.realm.to_string(),
                params.area.to_string(),
                params.resource.to_string(),
            ))
        }) {
            Some(&index) => Err(GroupAttempt::Single(index)),
            None => Ok(()),
        }
    }

    /// Check each member's resource head and assign contiguous area, realm
    /// and global ranges in member order. Call with every member's resource
    /// guard held.
    fn plan_group<'a>(
        &self,
        items: &[GroupCommitItem<'a>],
        members: &[usize],
        family: u64,
    ) -> Result<Vec<GroupMember<'a>>, GroupAttempt> {
        let mut committed_sizes = Vec::with_capacity(members.len());
        for &index in members {
            let params = &items[index].params;
            match self.load_resource_meta_snapshot(
                family,
                params.realm,
                params.area,
                params.resource,
            ) {
                Ok((meta, _)) if meta.next_offset == params.expected_resource_next_offset => {
                    committed_sizes.push(meta.committed_size_bytes);
                }
                _ => return Err(GroupAttempt::Single(index)),
            }
        }
        let fences: Vec<DropFence> = members
            .iter()
            .map(|&index| items[index].drop_fence)
            .collect();
        let Ok(Some(group_global)) = self.tentative_group_range(family, &fences) else {
            return Err(GroupAttempt::Fallback);
        };

        let mut area_heads: HashMap<(&str, &str), u64> = HashMap::new();
        let mut realm_heads: HashMap<&str, u64> = HashMap::new();
        let mut next_global = group_global.first_offset;
        let mut planned = Vec::with_capacity(members.len());
        for (&index, committed_size_before) in members.iter().zip(committed_sizes) {
            let item = &items[index];
            let params = &item.params;
            let area_head = match area_heads.get(&(params.realm, params.area)) {
                Some(head) => *head,
                None => {
                    self.load_area_next_offset_snapshot(family, params.realm, params.area)
                        .map_err(|_| GroupAttempt::Fallback)?
                        .0
                }
            };
            let realm_head = match realm_heads.get(params.realm) {
                Some(head) => *head,
                None => {
                    self.load_realm_next_offset_snapshot(family, params.realm)
                        .map_err(|_| GroupAttempt::Fallback)?
                        .0
                }
            };
            let member = CommitPromotionFrontierBatchParams {
                family,
                realm: params.realm,
                area: params.area,
                resource: params.resource,
                first_resource_offset: params.expected_resource_next_offset,
                first_area_offset: area_head,
                first_realm_offset: realm_head,
                global: GlobalReservation {
                    first_offset: next_global,
                    ..group_global
                },
                expected_drop_fence: item.drop_fence,
                events: params.events,
                trace_contexts: item.trace_contexts,
                committed_size_before,
                ingest_metadata: params.ingest_metadata.clone(),
                mode: StreamWriteMode::Sync,
            };
            let plan = self
                .derive_promotion_frontier_batch_write_plan(&member)
                .map_err(|_| GroupAttempt::Single(index))?;
            area_heads.insert((params.realm, params.area), plan.last_area_offset + 1);
            realm_heads.insert(params.realm, plan.last_realm_offset + 1);
            next_global = plan.last_global_offset + 1;
            planned.push((member, plan));
        }
        Ok(planned)
    }

    /// Stage every member into one transaction that claims the whole global
    /// range once.
    fn write_group(
        &self,
        family: u64,
        members: &[usize],
        planned: &[GroupMember<'_>],
        end_global_offset: u64,
    ) -> Result<cntryl_midge::Transaction, GroupAttempt> {
        let group_global = planned[0].0.global;
        let mut txn = self
            .begin_promotion_frontier_tx(family)
            .map_err(|_| GroupAttempt::Fallback)?;
        self.assert_promotion_writer_epoch(&mut txn, family, group_global.writer_epoch)
            .map_err(|_| GroupAttempt::Fallback)?;
        group_global
            .claim_with_event(&mut txn, end_global_offset)
            .map_err(|_| GroupAttempt::Fallback)?;
        for ((member, plan), &index) in planned.iter().zip(members) {
            match Self::guard_append_reset(&mut txn, member) {
                Ok(()) => {}
                Err(PromotionWriteFailure::Dropped) => return Err(GroupAttempt::Single(index)),
                Err(_) => return Err(GroupAttempt::Fallback),
            }
            self.write_promotion_frontier_item_rows(&mut txn, member, plan)
                .map_err(|_| GroupAttempt::Fallback)?;
            Self::persist_promotion_frontier_counters_and_metadata(&mut txn, member, plan)
                .map_err(|_| GroupAttempt::Fallback)?;
        }
        Ok(txn)
    }

    /// Commit the group durably. Returns the attempt's outcome when it did not
    /// commit.
    fn commit_group_tx(&self, family: u64, txn: cntryl_midge::Transaction) -> Option<GroupAttempt> {
        match self.commit_promotion_frontier_tx(txn, family, StreamWriteMode::Sync) {
            Ok(()) => None,
            Err(PromotionTransactionFailure::AdmissionRejected) => Some(GroupAttempt::Retry),
            Err(PromotionTransactionFailure::Ambiguous(error)) => Some(GroupAttempt::Ambiguous(
                match self.recover_global_ordering_after_unknown_commit(family) {
                    Ok(()) => error,
                    Err(recovery_error) => {
                        format!("{error}; global ordering recovery failed: {recovery_error}")
                    }
                },
            )),
            Err(
                PromotionTransactionFailure::TooLarge(_)
                | PromotionTransactionFailure::WriteConflict
                | PromotionTransactionFailure::Other(_),
            ) => Some(GroupAttempt::Fallback),
        }
    }

    /// Return a global range the group may claim inside its data transaction,
    /// or `None` when a separate grant is required (an outstanding gap, or a
    /// DROP fence at the current head that must be able to fence a writer).
    fn tentative_group_range(
        &self,
        family: u64,
        fences: &[DropFence],
    ) -> Result<Option<GlobalReservation>, String> {
        let guard = self.family_sequence_guard(family);
        let _sequence_lock = guard.lock();
        let txn = self
            .db
            .begin_tx(
                family_to_storage_partition(family),
                cntryl_midge::TransactionMode::ReadOnly,
            )
            .map_err(|error| format!("begin global allocation read failed: {error:?}"))?;
        let read_counter = |key: Vec<u8>| -> Result<u64, String> {
            txn.get(&key)
                .map_err(|error| format!("read global allocation state failed: {error:?}"))?
                .map_or(Ok(0), |bytes| {
                    RealmCounterValue::decode(&bytes).map(|value| value.next_offset)
                })
        };
        let writer_epoch = read_counter(encode_family_writer_epoch_key())?;
        let head = read_counter(encode_global_counter_key())?;
        let watermark = txn
            .get(&encode_global_watermark_key())
            .map_err(|error| format!("read global watermark failed: {error:?}"))?
            .map_or(Ok(0), |bytes| {
                WatermarkValue::decode(&bytes).map(|value| value.watermark)
            })?;
        if watermark != head || fences.iter().any(|fence| fence.matches_head(head)) {
            return Ok(None);
        }
        Ok(Some(GlobalReservation {
            allocation: GlobalAllocation::WithEvent,
            first_offset: head,
            writer_epoch,
        }))
    }
}

fn checkpoint(
    txn: &mut cntryl_midge::Transaction,
    key: Vec<u8>,
    end: u64,
) -> Result<(u64, u64), String> {
    let previous = txn
        .get(&key)
        .map_err(|error| error.to_string())?
        .map_or(Ok(0), |bytes| {
            WatermarkValue::decode(&bytes).map(|v| v.watermark)
        })?;
    if previous > end {
        return Err("checkpoint ahead of committed counter".into());
    }
    txn.put(key, WatermarkValue { watermark: end }.encode(), None)
        .map_err(|error| error.to_string())?;
    Ok((previous, end))
}
