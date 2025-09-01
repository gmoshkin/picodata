// FIXME: remove this
#![allow(unused_imports)]
use crate::cas;
use crate::catalog::pico_bucket::index_of_bucket_id_column;
use crate::catalog::pico_bucket::BucketRecord;
use crate::catalog::pico_bucket::BucketState;
use crate::catalog::pico_bucket::PicoBucket;
use crate::catalog::pico_bucket::BUCKET_ID_MIN;
use crate::catalog::pico_bucket::SHARDED_TABLE_BUCKET_ID_INDEX;
use crate::column_name;
use crate::error_code::ErrorCode;
use crate::error_or_panic;
use crate::proc_name;
use crate::replicaset::Replicaset;
use crate::rpc::sharding::proc_copy_buckets;
use crate::schema::ADMIN_ID;
use crate::storage::Replicasets;
use crate::storage::SystemTable;
use crate::storage::Tiers;
use crate::storage::ToEntryIter;
use crate::tarantool::box_is_ro;
use crate::tier::Tier;
use crate::tlog;
use crate::topology_cache::TopologyCacheRef;
use crate::traft::error::to_error_other;
use crate::traft::error::Error;
use crate::traft::node;
use crate::traft::op::Dml;
use crate::traft::op::Op;
use crate::traft::RaftIndex;
use crate::util::on_scope_exit;
use crate::util::update_ops;
use crate::util::BoxWritableGuard;
use crate::util::NoYieldsRefCell;
use crate::util::SortedVec;
use crate::vshard::INDEX_NAME_BUCKET_ID;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use futures::future::try_join_all;
use picodata_plugin::util::DisplayAsHexBytesLimitted;
use picodata_plugin::util::RegionGuard;
use smallvec::SmallVec;
use smol_str::SmolStr;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::error::Error as TntError;
use tarantool::error::IntoBoxError;
use tarantool::fiber;
use tarantool::fiber::r#async::timeout::IntoTimeout;
use tarantool::index::IteratorType;
use tarantool::msgpack::ValueIter;
use tarantool::space::Space;
use tarantool::space::SpaceId;
use tarantool::space::SystemSpace;
use tarantool::space::UpdateOps;
use tarantool::time::Instant;
use tarantool::tlua;
use tarantool::transaction::transaction;
use tarantool::tuple::RawBytes;
use tarantool::tuple::TupleBuffer;

type ArrayWriter = tarantool::msgpack::ArrayWriter<std::io::Cursor<Vec<u8>>>;

////////////////////////////////////////////////////////////////////////////////
// BucketsInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug)]
pub struct BucketsInfo {
    pub buckets_info_by_tier_name: HashMap<SmolStr, TierBucketsInfo>,
}

impl BucketsInfo {
    #[inline(always)]
    pub fn get(&self, tier_name: &str) -> Option<&TierBucketsInfo> {
        self.buckets_info_by_tier_name.get(tier_name)
    }

    #[inline(always)]
    pub fn iter(&self) -> impl Iterator<Item = &TierBucketsInfo> {
        self.buckets_info_by_tier_name.values()
    }

    /// Should only be called when updating [`crate::topology_cache::TopologyCache`].
    pub fn set_total_bucket_count(&mut self, tier_name: &str, count: u64) {
        let tier_name = SmolStr::new(tier_name);
        let buckets = self
            .buckets_info_by_tier_name
            .entry(tier_name.clone())
            .or_insert_with(|| TierBucketsInfo::empty(tier_name.clone()));
        buckets.total_count = count;
    }

    /// Should only be called when updating [`crate::topology_cache::TopologyCache`].
    pub fn handle_new_replicaset(&mut self, replicaset: &Replicaset) {
        let tier_name = SmolStr::new(&replicaset.tier);
        let buckets = self
            .buckets_info_by_tier_name
            .entry(tier_name.clone())
            .or_insert_with(|| TierBucketsInfo::empty(tier_name.clone()));
        buckets
            .bucket_count_by_target_replicaset_name
            .insert(SmolStr::new(&replicaset.name), 0);
    }

    /// Should only be called when updating [`crate::topology_cache::TopologyCache`].
    pub fn handle_distribution_change(
        &mut self,
        old: Option<BucketRecord>,
        new: Option<BucketRecord>,
    ) {
        if let Some(new) = new {
            // Create new or update existing bucket record
            if let Some(old) = &old {
                debug_assert_eq!(old.tier_name, new.tier_name, "primary key");
                debug_assert_eq!(old.bucket_id_start, new.bucket_id_start, "primary key");
            }

            let buckets = self
                .buckets_info_by_tier_name
                .entry(new.tier_name.clone())
                .or_insert_with(|| TierBucketsInfo::empty(new.tier_name.clone()));

            if let Some(old) = &old {
                buckets.remove_buckets(old.target_replicaset_name(), old.count())
            }

            buckets.add_buckets(new.target_replicaset_name(), new.count());

            let old_cached = buckets.ranges.insert(new);
            debug_assert_eq!(old_cached, old);
        } else if let Some(old) = old {
            // Delete bucket record
            let Some(buckets) = self.buckets_info_by_tier_name.get_mut(&old.tier_name) else {
                // Weird, but ok
                return;
            };

            buckets.remove_buckets(old.target_replicaset_name(), old.count());

            let old_cached = buckets.ranges.remove_starting_at(old.bucket_id_start);
            debug_assert_eq!(old_cached, Some(old));
        } else {
            unreachable!()
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// TierBucketsInfo
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug)]
pub struct TierBucketsInfo {
    pub tier_name: SmolStr,
    pub total_count: u64,
    pub ranges: BucketRanges,
    pub bucket_count_by_target_replicaset_name: HashMap<SmolStr, u64>,
}

impl TierBucketsInfo {
    #[inline]
    fn empty(tier_name: SmolStr) -> Self {
        Self {
            tier_name,
            ..Default::default()
        }
    }

    fn remove_buckets(&mut self, replicaset_name: &str, to_remove: u64) {
        let Some(curr_count) = self
            .bucket_count_by_target_replicaset_name
            .get_mut(replicaset_name)
        else {
            error_or_panic!("missing bucket count info when trying to remove buckets");
            return;
        };

        if *curr_count < to_remove {
            error_or_panic!("attemp to subtract with overflow: replicaset_name: {replicaset_name}, curr_count: {curr_count}, to_remove: {to_remove}");
            *curr_count = 0;
            return;
        }

        *curr_count -= to_remove;
    }

    fn add_buckets(&mut self, replicaset_name: &str, to_add: u64) {
        if let Some(curr_count) = self
            .bucket_count_by_target_replicaset_name
            .get_mut(replicaset_name)
        {
            *curr_count += to_add;
        } else {
            self.bucket_count_by_target_replicaset_name
                .insert(replicaset_name.into(), to_add);
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// BucketRanges
////////////////////////////////////////////////////////////////////////////////

#[derive(Default, Debug, Clone)]
pub struct BucketRanges {
    /// An array of records ordered by [`BucketRecord::bucket_id_start`].
    inner: Vec<BucketRecord>,
}

impl BucketRanges {
    #[inline(always)]
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    #[inline(always)]
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }

    #[inline(always)]
    pub fn iter(&self) -> std::slice::Iter<BucketRecord> {
        self.inner.iter()
    }

    #[inline]
    pub fn bucket_id_min(&self) -> Option<u64> {
        self.inner.first().map(|r| r.bucket_id_start)
    }

    #[inline]
    pub fn bucket_id_max(&self) -> Option<u64> {
        self.inner.last().map(|r| r.bucket_id_end)
    }

    /// Inserts the new range. Returns `Some(old)` if there was already a range
    /// with the smae `bucket_id_start` value. Otherwise returns `None`.
    pub fn insert(&mut self, new_range: BucketRecord) -> Option<BucketRecord> {
        let res = self
            .inner
            .binary_search_by_key(&new_range.bucket_id_start, |r| r.bucket_id_start);
        match res {
            Ok(found_at) => {
                // A record with the same `bucket_id_start` already exists.
                // Replace it with the new one, return the old one to the
                // caller.
                let mut slot = new_range;
                std::mem::swap(&mut self.inner[found_at], &mut slot);
                return Some(slot);
            }
            Err(insert_at) => {
                // Record with exact `bucket_id_start` match is not present.
                self.inner.insert(insert_at, new_range);
                return None;
            }
        }
    }

    pub fn remove_starting_at(&mut self, bucket_id_start: u64) -> Option<BucketRecord> {
        let Ok(index) = self
            .inner
            .binary_search_by_key(&bucket_id_start, |r| r.bucket_id_start)
        else {
            return None;
        };
        Some(self.inner.remove(index))
    }

    /// Returns index of range which contains the given `bucket_id`.
    /// Returns `None` if `bucket_id` is less than the minimum bucket id.
    pub fn lookup_index(&self, bucket_id: u64) -> Option<usize> {
        let res = self
            .inner
            .binary_search_by_key(&bucket_id, |r| r.bucket_id_start);
        match res {
            Ok(found_at) => Some(found_at),
            Err(insert_at) => insert_at.checked_sub(1),
        }
    }

    #[inline(always)]
    pub fn lookup_range(&self, bucket_id: u64) -> Option<&BucketRecord> {
        let index = self.lookup_index(bucket_id)?;
        self.inner.get(index)
    }

    #[inline(always)]
    pub fn index_by_start(&self, bucket_id_start: u64) -> Option<usize> {
        self.inner
            .binary_search_by_key(&bucket_id_start, |r| r.bucket_id_start)
            .ok()
    }

    /// Take the bucket range at index `donor_index` and make a vacant portion
    /// of given `size` out of it.
    ///
    /// If `left` is `true` the left part will become vacant, otherwise the
    /// right part.
    ///
    /// `changes` is updated with [`Dml`] operations to the `_pico_bucket` system
    /// table.
    ///
    /// Note that changes to vacant ranges aren't persisted, because all the
    /// vacancies will be occupied at the end.
    pub fn make_vacancy(
        &mut self,
        donor_index: usize,
        size: u64,
        left: bool,
        changes: &mut Vec<Dml>,
        affected_replicasets: &mut HashSet<SmolStr>,
    ) -> Result<usize> {
        let vacancy_index;

        let donor_range = &mut self.inner[donor_index];

        affected_replicasets.insert(donor_range.current_replicaset_name.clone());
        if let Some(target_replicaset_name) = &donor_range.target_replicaset_name {
            affected_replicasets.insert(target_replicaset_name.clone());
        }

        let range_size = donor_range.count();
        if range_size == size {
            // The whole range is now vacant
            donor_range.make_vacant();
            vacancy_index = donor_index;
            changes.push(PicoBucket::dml_delete(&donor_range.primary_key()));
        } else {
            // Split the range
            let mut vacant_range = donor_range.clone();
            vacant_range.make_vacant();

            if left {
                changes.push(PicoBucket::dml_delete(&donor_range.primary_key()));

                // The non vacant range is shifted
                donor_range.bucket_id_start += size;
                // Can't use update to change primary key
                changes.push(PicoBucket::dml_insert(donor_range));

                // This donor_range is now vacant
                vacancy_index = donor_index;
                vacant_range.bucket_id_end -= range_size - size;
                self.inner.insert(vacancy_index, vacant_range);
            } else {
                donor_range.bucket_id_end -= size;
                changes.push(PicoBucket::dml_update(
                    &donor_range.primary_key(),
                    update_ops().into_assign(
                        column_name!(BucketRecord, bucket_id_end),
                        donor_range.bucket_id_end,
                    )?,
                ));

                // Insert the vacant range after this one
                vacancy_index = donor_index + 1;
                vacant_range.bucket_id_start += range_size - size;
                self.inner.insert(vacancy_index, vacant_range.clone());
            }
        }

        Ok(vacancy_index)
    }

    /// Take the vacant bucket range at index `vacancy_index` and grow it by
    /// taking a portion of given `size` from donor range at index `donor_index`.
    ///
    /// `changes` is updated with [`Dml`] operations to the `_pico_bucket` system
    /// table.
    ///
    /// Note that changes to vacant ranges aren't persisted, because all the
    /// vacancies will be occupied at the end.
    pub fn grow_vacancy(
        &mut self,
        vacancy_index: usize,
        donor_index: usize,
        size: u64,
        changes: &mut Vec<Dml>,
        affected_replicasets: &mut HashSet<SmolStr>,
    ) -> Result<usize> {
        let donor_range = &mut self.inner[donor_index];

        affected_replicasets.insert(donor_range.current_replicaset_name.clone());
        if let Some(target_replicaset_name) = &donor_range.target_replicaset_name {
            affected_replicasets.insert(target_replicaset_name.clone());
        }

        if size == donor_range.count() {
            changes.push(PicoBucket::dml_delete(&donor_range.primary_key()));

            self.inner.remove(donor_index);
            // If previous range was removed the index shifted
            return Ok(vacancy_index.min(donor_index));
        }

        if donor_index < vacancy_index {
            donor_range.bucket_id_end -= size;
            changes.push(PicoBucket::dml_update(
                &donor_range.primary_key(),
                update_ops().into_assign(
                    column_name!(BucketRecord, bucket_id_end),
                    donor_range.bucket_id_end,
                )?,
            ));

            self.inner[vacancy_index].bucket_id_start -= size;
        } else {
            // Can't use `update` to change primary key
            changes.push(PicoBucket::dml_delete(&donor_range.primary_key()));

            donor_range.bucket_id_start += size;

            changes.push(PicoBucket::dml_insert(donor_range));

            self.inner[vacancy_index].bucket_id_end += size;
        }

        Ok(vacancy_index)
    }

    /// Extend the bucket range at index `occupant_index` by taking a portion
    /// of given `size` from the vacant range at `vacancy_index`.
    ///
    /// `changes` is updated with [`Dml`] operations to the `_pico_bucket` system
    /// table.
    ///
    /// Note that changes to vacant ranges aren't persisted, because all the
    /// vacancies will be occupied at the end.
    pub fn extend_into_vacancy(
        &mut self,
        vacancy_index: usize,
        occupant_index: usize,
        size: u64,
        changes: &mut Vec<Dml>,
        affected_replicasets: &mut HashSet<SmolStr>,
    ) -> Result<usize> {
        let mut next_index;

        let occupant_range = &mut self.inner[occupant_index];

        affected_replicasets.insert(occupant_range.current_replicaset_name.clone());
        if let Some(target_replicaset_name) = &occupant_range.target_replicaset_name {
            affected_replicasets.insert(target_replicaset_name.clone());
        }

        // Extend the matched range
        if occupant_index < vacancy_index {
            occupant_range.bucket_id_end += size;
            changes.push(PicoBucket::dml_update(
                &occupant_range.primary_key(),
                update_ops().into_assign(
                    column_name!(BucketRecord, bucket_id_end),
                    occupant_range.bucket_id_end,
                )?,
            ));
        } else {
            // Can't use `update` to change primary key
            changes.push(PicoBucket::dml_delete(&occupant_range.primary_key()));

            occupant_range.bucket_id_start -= size;

            changes.push(PicoBucket::dml_insert(occupant_range));
        }

        let vacant_range = &mut self.inner[vacancy_index];
        next_index = vacancy_index + 1;

        // Shorten the vacant range
        if size == vacant_range.count() {
            // Remove this vacant range completely
            self.inner.remove(vacancy_index);
            // Continue search from here, because items shifted
            next_index = vacancy_index;
        } else if occupant_index < vacancy_index {
            vacant_range.bucket_id_start += size;
        } else {
            vacant_range.bucket_id_end -= size;
        }

        Ok(next_index)
    }

    /// Take a portion of given `size` from the vacant range at `vacancy_index`
    /// and set the new bucket range's `target_replicaset_name`.
    ///
    /// If `left` is `true` then the left part of the vacant range is occupied.
    ///
    /// `changes` is updated with [`Dml`] operations to the `_pico_bucket` system
    /// table.
    ///
    /// Note that changes to vacant ranges aren't persisted, because all the
    /// vacancies will be occupied at the end.
    pub fn occupy_vacancy(
        &mut self,
        vacancy_index: usize,
        left: bool,
        target_replicaset_name: SmolStr,
        size: u64,
        changes: &mut Vec<Dml>,
        affected_replicasets: &mut HashSet<SmolStr>,
    ) -> Result<usize> {
        let next_index = vacancy_index + 1;

        let range = &mut self.inner[vacancy_index];

        affected_replicasets.insert(range.current_replicaset_name.clone());
        if let Some(target_replicaset_name) = &range.target_replicaset_name {
            affected_replicasets.insert(target_replicaset_name.clone());
        }

        let vacant_range_size = range.count();
        if size == vacant_range_size {
            // The whole vacant range now has a new owner
            range.state = BucketState::Copying;
            range.target_replicaset_name = Some(target_replicaset_name);

            changes.push(PicoBucket::dml_insert(range));
        } else if left {
            let mut new_vacant_range = range.clone();
            new_vacant_range.bucket_id_start += size;

            // This `range` is no longer vacant
            range.state = BucketState::Copying;
            range.target_replicaset_name = Some(target_replicaset_name);
            range.bucket_id_end -= vacant_range_size - size;

            changes.push(PicoBucket::dml_insert(range));

            // Insert a new smaller vacant range after this one
            self.inner.insert(next_index, new_vacant_range);
        } else {
            let vacant_range = range;
            let mut range = vacant_range.clone();
            vacant_range.bucket_id_end -= size;

            // This `range` is no longer vacant
            range.state = BucketState::Copying;
            range.target_replicaset_name = Some(target_replicaset_name);
            range.bucket_id_start += vacant_range_size - size;

            changes.push(PicoBucket::dml_insert(&range));

            // Insert the new occupied range after the vacant one
            self.inner.insert(next_index, range);
        }

        Ok(next_index)
    }

    /*

    cases:

    0. new_state == old_state => no change

    1. [ old    ] => [ new    ]
       [ new    ]     ~~~~~~~~
       - update state & maybe replicaset_name

    2. [same][old      ] => [ new     ][post]
             [new]                -----------
                             ~~~~~~~~~  ++++

        - update `left` (same) -> `new`
        - delete `old` range
        - insert `post`

    3. [other][ old     ] => [other][new][post]
              [new]                  ~~~  ++++
        - update `old` -> `new`
        - insert `post`

    4. [ old    ][same] => [old][ new     ]
            [new]                    ------
                            ~~~  +++++++++
        - update `old`
        - delete `right` (same)
        - insert `new`

    5. [old     ][other] => [old][new][other]
            [new]            ~~~  +++
        - update `old`
        - insert `new`

    6. [     old      ] => [old][new][post]
            [new]           ~~~  +++  ++++
        - update `old`
        - insert `new`
        - insert `post`

     */
    pub fn change_range_state(
        &mut self,
        bucket_id_start: u64,
        bucket_id_end: u64,
        new_state: BucketState,
        changes: &mut Vec<Dml>,
    ) -> Result<()> {
        tlog!(
            Info,
            "change_range_state({bucket_id_start}..{bucket_id_end}, {new_state:?})"
        );
        let index = self
            .lookup_index(bucket_id_start)
            .expect("should always be called with correct arguments");

        let range = &mut self.inner[index];
        if range.state == new_state {
            // XXX: maybe remove this assert
            debug_assert_ne!(range.state, new_state);
            return Ok(());
        }

        debug_assert!(
            range.bucket_id_start <= bucket_id_start,
            "{range} {bucket_id_start}"
        );
        debug_assert!(
            bucket_id_end <= range.bucket_id_end,
            "{range} {bucket_id_end}"
        );
        if new_state == BucketState::Copied {
            debug_assert_eq!(range.state, BucketState::Copying);
            debug_assert_ne!(
                &range.current_replicaset_name,
                range.target_replicaset_name()
            );
        }

        let mut postfix_range = None;
        if bucket_id_end < range.bucket_id_end {
            // New sub-range is not the old ones postfix, need to insert a new
            // postfix sub-range.
            postfix_range = Some(range.clone());
        }
        let postfix_index;

        // TODO:  look at this ugly ass code!!!! Major refactoring needed!!!
        if range.bucket_id_start < bucket_id_start {
            // New sub-range is not the old range's prefix, update the old record
            // with new bucket_id_end and insert a new transferred sub-range.
            let mut new_range = range.clone();
            let prefix_range = range;

            let prefix_end = bucket_id_start - 1;
            changes.push(PicoBucket::dml_update(
                &prefix_range.primary_key(),
                update_ops().into_assign(column_name!(BucketRecord, bucket_id_end), prefix_end)?,
            ));
            prefix_range.bucket_id_end = prefix_end;

            new_range.bucket_id_start = bucket_id_start;
            if new_state == BucketState::Active {
                // State `active` means data is transferred so
                // current_replicaset_name should be updated
                if let Some(target_replicaset_name) = new_range.target_replicaset_name.take() {
                    new_range.current_replicaset_name = target_replicaset_name;
                }
            }
            new_range.state = new_state;
            if bucket_id_end < new_range.bucket_id_end {
                new_range.bucket_id_end = bucket_id_end;
            }
            changes.push(PicoBucket::dml_insert(&new_range));
            self.inner.insert(index + 1, new_range);
            postfix_index = index + 2;
        } else {
            postfix_index = index + 1;
            // New sub-range is the old range's prefix, update the old record
            // with new state, owner info and bucket_id_end if needed.
            // XXX maybe it's better to just delete the old range and insert the
            // neccessary number of new sub-ranges?
            let new_range = range;

            let mut update_ops = UpdateOps::new();

            if new_state == BucketState::Active {
                // State `active` means data is transferred so
                // current_replicaset_name should be updated
                if let Some(target_replicaset_name) = new_range.target_replicaset_name.take() {
                    update_ops.assign(column_name!(BucketRecord, target_replicaset_name), &())?;
                    update_ops.assign(
                        column_name!(BucketRecord, current_replicaset_name),
                        &target_replicaset_name,
                    )?;
                    new_range.current_replicaset_name = target_replicaset_name;
                }
            }
            update_ops.assign(column_name!(BucketRecord, state), &new_state)?;
            new_range.state = BucketState::Active;

            if bucket_id_end < new_range.bucket_id_end {
                update_ops.assign(column_name!(BucketRecord, bucket_id_end), bucket_id_end)?;
                new_range.bucket_id_end = bucket_id_end;
            }

            if let Some(target_replicaset_name) = new_range.target_replicaset_name.take() {
                new_range.current_replicaset_name = target_replicaset_name;
            }
            new_range.state = BucketState::Active;

            changes.push(PicoBucket::dml_update(&new_range.primary_key(), update_ops));
        }

        let Some(mut postfix_range) = postfix_range else {
            return Ok(());
        };

        // Insert a new postfix sub-range after the transferred one

        postfix_range.bucket_id_start = bucket_id_end + 1;
        changes.push(PicoBucket::dml_insert(&postfix_range));

        self.inner.insert(postfix_index, postfix_range);

        Ok(())
    }

    pub fn remove_by_start(&mut self, bucket_id_start: u64) -> Option<BucketRecord> {
        let Ok(index) = self
            .inner
            .binary_search_by_key(&bucket_id_start, |r| r.bucket_id_start)
        else {
            return None;
        };
        Some(self.inner.remove(index))
    }

    /// Returns a range which starts at given `bucket_id_start`. Returns `None`
    /// if no such range exists. Note that even if there's a range which
    /// contains the given `bucket_id_start` but isn't started with it, we still
    /// return `None`.
    pub fn get_by_start(&self, bucket_id_start: u64) -> Option<&BucketRecord> {
        let Ok(index) = self
            .inner
            .binary_search_by_key(&bucket_id_start, |r| r.bucket_id_start)
        else {
            return None;
        };
        Some(&self.inner[index])
    }

    // TODO: should take `old` version of `self` and make sure there's no
    // invalid `current_master_name` & `target_master_name` changes.
    pub fn validate_finished_state(&self, start: u64, end: u64) -> Result<()> {
        let mut curr_start = start;

        for (range, i) in self.inner.iter().zip(0..) {
            let bucket_id_start = range.bucket_id_start;
            let bucket_id_end = range.bucket_id_end;
            if bucket_id_start != curr_start {
                return Err(invalid_bucket_ranges(
                    self,
                    format!("range #{i} start {curr_start} expected, got {bucket_id_start}"),
                )
                .into());
            }

            if range.bucket_id_start > range.bucket_id_end {
                return Err(invalid_bucket_ranges(
                    self,
                    format!("range #{i} start {bucket_id_start} > end {bucket_id_end}"),
                )
                .into());
            }

            match range.state {
                BucketState::Vacant => {
                    // BucketState::Vacant is purely intermidiate, should never be persisted
                    return Err(
                        invalid_bucket_ranges(self, format!("range #{i} illegal state")).into(),
                    );
                }
                BucketState::Active if range.target_replicaset_name.is_some() => {
                    // Active buckets must don't have a target_replicaset_name,
                    // only current_replicaset_name
                    return Err(invalid_bucket_ranges(
                        self,
                        format!("range #{i} state & target replicaset mismatch"),
                    )
                    .into());
                }
                BucketState::Copying | BucketState::Copied | BucketState::AbortingCopy
                    if range.target_replicaset_name() == &range.current_replicaset_name =>
                {
                    // Copying, Copied & AbortingCopy always have
                    // target_replicaset_name != None & != current_replicaset_name,
                    // because the buckets are being transferred
                    return Err(invalid_bucket_ranges(
                        self,
                        format!("range #{i} state & target/current replicaset mismatch"),
                    )
                    .into());
                }
                _ => {}
            }

            curr_start = range.bucket_id_end + 1;
        }

        if curr_start != end + 1 {
            return Err(invalid_bucket_ranges(
                self,
                format!("last range end {end} expected, got {}", curr_start - 1),
            )
            .into());
        }

        Ok(())
    }
}

#[track_caller]
fn invalid_bucket_ranges(ranges: &BucketRanges, message: String) -> BoxError {
    to_error_other(format!(
        "invalid bucket ranges: {message} [ranges: {ranges}]"
    ))
}

impl std::ops::Index<usize> for BucketRanges {
    type Output = BucketRecord;

    #[inline(always)]
    fn index(&self, index: usize) -> &BucketRecord {
        self.inner.index(index)
    }
}

impl std::ops::IndexMut<usize> for BucketRanges {
    #[inline(always)]
    fn index_mut(&mut self, index: usize) -> &mut BucketRecord {
        self.inner.index_mut(index)
    }
}

impl std::fmt::Display for BucketRanges {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "[")?;
        let mut iter = self.inner.iter();
        if let Some(range) = iter.next() {
            write!(f, "{range}")?;
        }
        for range in iter {
            write!(f, ", {range}")?;
        }
        write!(f, "]")?;

        Ok(())
    }
}

////////////////////////////////////////////////////////////////////////////////
// ReshardingLoop
////////////////////////////////////////////////////////////////////////////////
// TODO: move to other file?

pub struct ReshardingLoop {
    #[allow(dead_code)]
    fiber_id: fiber::FiberId,
    requested_status: watch::Sender<(ReshardingStatus, u64)>,
    pub actual_status: watch::Receiver<(ReshardingStatus, u64)>,
    pub state: Rc<NoYieldsRefCell<ReshardingState>>,
}

const RESHARDING_LOOP_SHORT_RETRY: Duration = Duration::from_millis(300);

impl ReshardingLoop {
    pub fn start() -> Self {
        let (requested_status_tx, requested_status_rx) =
            watch::channel((ReshardingStatus::Idle, 0));
        let (actual_status_tx, actual_status_rx) = watch::channel((ReshardingStatus::Idle, 0));
        let state = ReshardingState::default();
        let state = Rc::new(NoYieldsRefCell::new(state));
        let state_tx = state.clone();

        let fiber_id = fiber::Builder::new()
            .name("resharding_loop")
            .func_async(async move {
                let mut requested_status_rx = requested_status_rx;
                let mut actual_status_tx = actual_status_tx;
                loop {
                    let res =
                        resharding_loop(&mut requested_status_rx, &mut actual_status_tx, &state_tx)
                            .await;
                    if let Err(e) = res {
                        tlog!(Warning, "unhandled error: {e}");
                        _ = requested_status_rx
                            .changed()
                            .timeout(RESHARDING_LOOP_SHORT_RETRY)
                            .await;
                    } else {
                        // TODO backoff
                    }
                }
            })
            .defer_non_joinable()
            .expect("starting a fiber shouldn't fail")
            .expect("fiber id is supported");

        Self {
            fiber_id,
            requested_status: requested_status_tx,
            actual_status: actual_status_rx,
            state,
        }
    }

    pub async fn do_resharding(&self, deadline: Instant) -> Result<bool> {
        let version = self.actual_status.get().1;
        let waiting_for_version = version + 1;

        _ = self
            .requested_status
            .send((ReshardingStatus::Resharding, waiting_for_version));

        loop {
            let (status, current_version) = self.actual_status.get();
            tlog!(Debug, "resharding status: {status:?}:{current_version}");
            if current_version >= waiting_for_version && status == ReshardingStatus::Idle {
                break;
            }

            debug_assert!(box_is_ro());

            _ = self
                .actual_status
                .clone()
                .changed()
                .deadline(deadline)
                .await;

            if fiber::clock() > deadline {
                tlog!(Debug, "timed out waiting for resharding to complete");
                return Err(Error::timeout());
            }
        }

        tlog!(Debug, "resharding completed");
        Ok(true)
    }

    /// A dummy instance of this struct to be used in tests which don't care
    /// about the real behaviour.
    pub fn for_tests() -> Self {
        let (requested_status, _) = watch::channel((ReshardingStatus::Idle, 0));
        let (_, actual_status) = watch::channel((ReshardingStatus::Idle, 0));

        Self {
            fiber_id: 0,
            requested_status,
            actual_status,
            state: Default::default(),
        }
    }
}

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ReshardingStatus {
    #[default]
    Idle,
    Resharding,
    CleaningUp,
}

impl ReshardingStatus {
    #[inline(always)]
    pub fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
}

#[derive(Default, Debug)]
pub struct ReshardingState {
    pub copying: Vec<((u64, u64), SmolStr)>,

    pub detailed_status: &'static str,

    /// ?
    pub last_error: Option<BoxError>,
}

////////////////////////////////////////////////////////////////////////////////
// resharding_loop
////////////////////////////////////////////////////////////////////////////////

async fn resharding_loop(
    requested_status: &mut watch::Receiver<(ReshardingStatus, u64)>,
    actual_status: &mut watch::Sender<(ReshardingStatus, u64)>,
    state: &Rc<NoYieldsRefCell<ReshardingState>>,
) -> Result<()> {
    let (curr_status, curr_version) = actual_status.get();
    let (want_status, next_version) = requested_status.get();
    tlog!(Debug, "requested status: {want_status:?} {next_version}");
    // FIXME: this is wrong!!!
    if want_status == ReshardingStatus::Idle || next_version == curr_version {
        _ = requested_status.changed().await;
        return Ok(());
    }

    debug_assert!(box_is_ro());

    // TODO: check if we're still the replicaset master

    // TODO take storage_ref or whatever vshard uses to mark the current storage as
    // being not availabe for writes.

    debug_assert_eq!(want_status, ReshardingStatus::Resharding);

    let node = node::global()?;
    // XXX Maybe let's have a sepparate parameter for resharding timeouts?
    // But than again maybe let's not...
    let v: f64 = node
        .storage
        .db_config
        .governor_common_rpc_timeout()
        .expect("storage should never ever fail");
    let timeout = Duration::from_secs_f64(v);

    let applied = node.get_index();

    let action = plan_a_sharding_action(state)?;

    type Action = ReshardingAction;
    match action {
        Action::TransferEmptyBuckets(TransferEmptyBuckets { state_updates }) => {
            _ = actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            tlog!(Info, "resharding_loop_status = 'TransferEmptyBuckets'");
            do_cas_requests(applied, state_updates, timeout)?;
        }
        Action::CopyShardedData(CopyShardedData {
            table_data_by_target,
            state_updates,
        }) => {
            _ = actual_status.send_modify(|(status, _)| *status = ReshardingStatus::Resharding);
            tlog!(Info, "resharding_loop_status = 'CopyShardedData'");
            send_buckets_data_via_rpc(table_data_by_target, timeout).await?;
            do_cas_requests(applied, state_updates, timeout)?;
        }
        Action::RemoveCopiedBuckets(RemoveCopiedBuckets {
            tables_keys,
            state_updates,
        }) => {
            _ = actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            tlog!(Info, "resharding_loop_status = 'RemoveCopiedBuckets'");
            remove_buckets_data(&tables_keys)?;
            do_cas_requests(applied, state_updates, timeout)?;
        }
        Action::ActualizeDistributionVersion(ActualizeDistributionVersion { version_bump }) => {
            _ = actual_status.send_modify(|(status, _)| *status = ReshardingStatus::CleaningUp);
            tlog!(
                Info,
                "resharding_loop_status = 'ActualizeDistributionVersion'"
            );
            do_cas_requests(applied, version_bump.into_iter().collect(), timeout)?;
        }
        Action::GoIdle => {
            tlog!(Info, "resharding_loop_status = 'GoIdle'");
            // No updates needed, resharding done
            _ = actual_status.send((ReshardingStatus::Idle, next_version));
            state.borrow_mut().copying = vec![];
            return Ok(());
        }
    }

    tlog!(Info, "done action");

    // TODO:
    // - send CAS requests to update status in _pico_bucket
    //    - batch updates based on some criteria:
    //        - either amount of time spent copying data
    //        - or number of tuples copied
    //    - block until CAS request succeeded, so that other fibers can work
    //      during that time
    // - once all updates are done send CAS request to update
    //   current_bucket_distribution_version in _pico_replicaset0
    // - actual_status.send(Idle);

    Ok(())
}

type TableDataTransfers = HashMap<SmolStr, Vec<TableData>>;

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, PartialEq, Eq)]
pub struct TableData {
    table_id: SpaceId,
    /// Msgpack encoded array of tuples from the given table
    #[serde(with = "serde_bytes")]
    tuples: TupleBuffer,
}
impl ::tarantool::tuple::Encode for TableData {}

enum ReshardingAction {
    TransferEmptyBuckets(TransferEmptyBuckets),
    CopyShardedData(CopyShardedData),
    RemoveCopiedBuckets(RemoveCopiedBuckets),
    ActualizeDistributionVersion(ActualizeDistributionVersion),
    GoIdle,
}

struct TransferEmptyBuckets {
    pub state_updates: Vec<Dml>,
}

struct CopyShardedData {
    pub table_data_by_target: HashMap<SmolStr, Vec<TableData>>,
    pub state_updates: Vec<Dml>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct TableKeys {
    table_id: SpaceId,
    /// Msgpack encoded array of keys from the given table
    keys: TupleBuffer,
}

struct RemoveCopiedBuckets {
    pub tables_keys: Vec<TableKeys>,
    pub state_updates: Vec<Dml>,
}

struct ActualizeDistributionVersion {
    pub version_bump: SmallVec<[Dml; 2]>,
}

fn plan_a_sharding_action(state: &NoYieldsRefCell<ReshardingState>) -> Result<ReshardingAction> {
    let node = node::global()?;
    let my_tier_name = node.topology_cache.my_tier_name();
    let my_tier_name = SmolStr::new(my_tier_name);
    let my_replicaset_name = node.topology_cache.my_replicaset_name();
    let my_replicaset_name = SmolStr::new(my_replicaset_name);
    let topology_ref = node.topology_cache.get();
    let target_bucket_distribution_version = topology_ref
        .this_replicaset()
        .target_bucket_distribution_version;
    let current_bucket_distribution_version = topology_ref
        .this_replicaset()
        .current_bucket_distribution_version;
    let target_config_version = topology_ref.this_replicaset().target_config_version;
    let target_vshard_config_version = topology_ref.this_tier().target_vshard_config_version;

    //
    // check if bucket distribution version
    //

    if target_bucket_distribution_version == current_bucket_distribution_version {
        // Version is already actualized which means no action is needed
        return Ok(ReshardingAction::GoIdle);
    }

    //
    // check if there any bucket ranges which need to be copied in _pico_bucket
    //

    let mut ranges_to_copy = SmallVec::<[_; 16]>::new();
    let mut ranges_to_clear = SmallVec::<[_; 16]>::new();

    let bucket_ranges = &topology_ref.buckets_info(&my_tier_name)?.ranges;
    for (range, range_index) in bucket_ranges.iter().zip(0..) {
        if range.current_replicaset_name != my_replicaset_name {
            continue;
        }
        let target_replicaset_name = range.target_replicaset_name();

        if range.is_copying() {
            debug_assert_ne!(target_replicaset_name, &range.current_replicaset_name);

            tlog!(Debug, "copying range {range}");
            ranges_to_copy.push(range_index);
        } else if range.is_copied() {
            debug_assert_ne!(target_replicaset_name, &range.current_replicaset_name);

            tlog!(Debug, "clearing range {range}");
            ranges_to_clear.push(range_index);
        }
    }

    if ranges_to_copy.is_empty() && ranges_to_clear.is_empty() {
        let mut dmls = SmallVec::new();

        // Bucket states are already up to date, just need to actualize the
        // distribution version
        let dml = Replicasets::dml_update(
            &[my_replicaset_name],
            update_ops()
                .into_assign(
                    column_name!(Replicaset, current_bucket_distribution_version),
                    target_bucket_distribution_version,
                )?
                .into_assign(
                    column_name!(Replicaset, target_config_version),
                    target_config_version + 1,
                )?,
        );
        dmls.push(dml);

        let dml = Tiers::dml_update(
            &[my_tier_name],
            update_ops().into_assign(
                column_name!(Tier, target_vshard_config_version),
                target_vshard_config_version + 1,
            )?,
        );
        dmls.push(dml);

        return Ok(ReshardingAction::ActualizeDistributionVersion(
            ActualizeDistributionVersion { version_bump: dmls },
        ));
    }

    // TODO: do that vvvv
    // state.borrow_mut().copying = ranges_to_copy.iter().cloned().collect();

    //
    // collect info about tables
    //
    // TODO: this info can be stored in TopologyCache and just updated each time
    // an update to `_pico_table` arrives to raft_main_loop.
    let mut sharded_tables = SmallVec::<[_; 16]>::new();

    let tables = node.storage.pico_table.iter()?;
    for table_def in tables {
        let _table_name = &table_def.name;
        let Some(tier_name) = table_def.distribution.tier_name() else {
            continue;
        };

        if tier_name != my_tier_name {
            continue;
        }

        let table = space_from_id(table_def.id);
        if let Some(_index_bucket_id) = table.index(INDEX_NAME_BUCKET_ID) {
            // This table is managed by vshard
            continue;
        }

        // 0 is always the primary key
        let index_id = 0;
        let primary_index = node
            .storage
            .indexes
            .get(table_def.id, index_id)?
            .expect("every table has a corresponding primary index");
        let column_index = index_of_bucket_id_column(&primary_index, &table_def.format);
        sharded_tables.push((table_def.id, column_index));
    }

    // let mut tuples_by_target_and_table = HashMap::new();

    if !ranges_to_copy.is_empty() {
        let res = lookup_sharded_data_to_transfer(
            bucket_ranges,
            &ranges_to_copy,
            &sharded_tables,
            true,
            &my_replicaset_name,
        )?;
        if let Some((data_transfers, dmls)) = res {
            // No data transfers, because first we look for empty ranges.
            debug_assert_eq!(data_transfers, None);
            // First we update the bucket ranges which don't contain no data.
            return Ok(ReshardingAction::TransferEmptyBuckets(
                TransferEmptyBuckets {
                    state_updates: dmls,
                },
            ));
        }

        let res = lookup_sharded_data_to_transfer(
            bucket_ranges,
            &ranges_to_copy,
            &sharded_tables,
            false,
            &my_replicaset_name,
        )?;
        let (data_transfers, dmls) =
            res.expect("ranges_to_copy is not empty so something should be here");
        let data_transfers =
            data_transfers.expect("if there was not data to transfer we wouldn't've gotten here");

        return Ok(ReshardingAction::CopyShardedData(CopyShardedData {
            table_data_by_target: data_transfers,
            state_updates: dmls,
        }));
    }

    if !ranges_to_clear.is_empty() {
        let (data_to_delete, dmls) = lookup_sharded_data_to_delete(
            bucket_ranges,
            &ranges_to_clear,
            &sharded_tables,
            &my_replicaset_name,
        )?;

        return Ok(ReshardingAction::RemoveCopiedBuckets(RemoveCopiedBuckets {
            tables_keys: data_to_delete,
            state_updates: dmls,
        }));
    }

    unreachable!()
}

fn lookup_sharded_data_to_transfer(
    all_bucket_ranges: &BucketRanges,
    ranges_to_copy: &[usize],
    sharded_tables: &[(SpaceId, u32)],
    only_find_empty_ranges: bool,
    my_replicaset_name: &str,
) -> Result<Option<(Option<TableDataTransfers>, Vec<Dml>)>> {
    let mut data_by_target_and_table = HashMap::new();
    let mut tuples_count = 0;

    let mut first_pass_results = Vec::new();
    let mut have_buckets_with_data = false;
    let mut have_buckets_without_data = false;

    let t0 = Instant::now_accurate();

    //
    // collect data from sharded tables
    //

    // TODO: batching
    // FIXME: instead of doing `for table in all_tables { for bucket in all_buckets {} }`
    //  should do `for bucket in all_buckets { for table in all_tables {} }`
    //  because that way we can split up the updates based on bucket ranges and
    //  update bucket states quicker. Otherwise if the sending master crashes
    //  during resharding it will have to resend all the data again...
    //  You get what I'm saying?
    //
    //  Although there'll still be a problem of huge tables, we will still need
    //  to send the whole buckets during one master's life. And if there's
    //  connectivity problems we should pray to god that governor doesn't start
    //  switching over the master!!! Just have to make sure to yield often I guess...
    // TODO simplify this code, make it more similar to `make_distribution_changes`
    for range_index in ranges_to_copy {
        let range = &all_bucket_ranges[*range_index];

        let mut seen_bucket_ids = SortedVec::new();

        for (table_id, bucket_id_column) in sharded_tables {
            let index_by_bucket_id = index_from_ids(*table_id, SHARDED_TABLE_BUCKET_ID_INDEX);

            let mut iter = index_by_bucket_id
                .select(IteratorType::GE, &[range.bucket_id_start])?
                .peekable();

            let Some(first_tuple) = iter.peek() else {
                // No data in bucket `range`
                continue;
            };

            let bucket_id: u64 = first_tuple
                .field(*bucket_id_column)?
                .expect("sharded tables always have bucket_id column");
            if bucket_id > range.bucket_id_end {
                // No data in bucket `range`
                continue;
            }

            let mut array_writer = None;
            if !only_find_empty_ranges {
                array_writer = Some(
                    data_by_target_and_table
                        .entry((range.target_replicaset_name().clone(), *table_id))
                        .or_insert_with(|| ArrayWriter::from_vec(vec![])),
                );
            }

            for tuple in iter {
                let bucket_id: u64 = tuple
                    .field(*bucket_id_column)?
                    .expect("sharded tables always have bucket_id");
                if bucket_id > range.bucket_id_end {
                    break;
                }

                // TODO check if threshold is reached and break out of the loop
                seen_bucket_ids.insert(bucket_id);
                if let Some(array_writer) = &mut array_writer {
                    array_writer.push_raw(tuple.data())?;
                    tuples_count += 1;
                }
            }
        }

        if !seen_bucket_ids.is_empty() {
            have_buckets_with_data = true;
        }

        if range.count() as usize != seen_bucket_ids.len() {
            have_buckets_without_data = true;
            if only_find_empty_ranges {
                // Some of the buckets weren't seen which means they don't
                // contain any data and we can "transfer" them for free
                first_pass_results.push((range, seen_bucket_ids));
            }
        }
    }

    let mut new_bucket_ranges = all_bucket_ranges.clone();
    let mut changes_owned = vec![];

    tlog!(Debug, "bucket ranges before: {new_bucket_ranges}");

    if only_find_empty_ranges {
        if first_pass_results.is_empty() {
            return Ok(None);
        }

        //
        // updates for _pico_bucket
        //
        let changes = &mut changes_owned;
        for (range, seen_bucket_ids) in first_pass_results {
            debug_assert_ne!(range.count() as usize, seen_bucket_ids.len());
            let Some(&first_seen_bid) = seen_bucket_ids.first() else {
                // No table data in this bucket range, transfer the whole range
                new_bucket_ranges.change_range_state(
                    range.bucket_id_start,
                    range.bucket_id_end,
                    BucketState::Active,
                    changes,
                )?;
                continue;
            };

            if first_seen_bid > range.bucket_id_start {
                // No table data in this sub-range, transfer the sub-range
                new_bucket_ranges.change_range_state(
                    range.bucket_id_start,
                    first_seen_bid - 1,
                    BucketState::Active,
                    changes,
                )?;
                continue;
            }

            tlog!(Debug, "seen_bucket_ids: {seen_bucket_ids:?}");
            for index in 1..seen_bucket_ids.len() {
                let prev_seen_bid = seen_bucket_ids[index - 1];
                let seen_bid = seen_bucket_ids[index];
                if seen_bid == prev_seen_bid + 1 {
                    // Consecutive bucket_id are in the same range
                    continue;
                }

                // No table data in this sub-range, transfer the sub-range
                new_bucket_ranges.change_range_state(
                    prev_seen_bid + 1,
                    seen_bid - 1,
                    BucketState::Active,
                    changes,
                )?;
            }

            let &last_seen_bid = seen_bucket_ids.last().expect("already checked not empty");
            if last_seen_bid < range.bucket_id_end {
                new_bucket_ranges.change_range_state(
                    last_seen_bid + 1,
                    range.bucket_id_end,
                    BucketState::Active,
                    changes,
                )?;
            }
        }

        // Already checked that `first_pass_results` is not empty
        debug_assert!(!changes.is_empty());

        tlog!(Debug, "bucket ranges after: {new_bucket_ranges}");
        let res = new_bucket_ranges.validate_finished_state(
            all_bucket_ranges
                .bucket_id_min()
                .expect("cannot be empty here"),
            all_bucket_ranges
                .bucket_id_max()
                .expect("cannot be empty here"),
        );
        if let Err(e) = res {
            error_or_panic!("BucketRanges::validate_finished_state failed: {e}");
            return Err(e);
        }

        return Ok(Some((None, changes_owned)));
    }

    debug_assert!(!have_buckets_without_data);
    debug_assert!(first_pass_results.is_empty());

    //
    // updates for _pico_bucket
    //
    let changes = &mut changes_owned;
    // FIXME: this doesn't work if we're batching updates
    for range_index in ranges_to_copy {
        let range = &all_bucket_ranges[*range_index];
        new_bucket_ranges.change_range_state(
            range.bucket_id_start,
            range.bucket_id_end,
            BucketState::Copied,
            changes,
        )?;
    }
    debug_assert!(!changes.is_empty());

    tlog!(Debug, "bucket ranges after: {new_bucket_ranges}");
    let res = new_bucket_ranges.validate_finished_state(
        all_bucket_ranges
            .bucket_id_min()
            .expect("cannot be empty here"),
        all_bucket_ranges
            .bucket_id_max()
            .expect("cannot be empty here"),
    );
    if cfg!(debug_assertions) {
        res.unwrap();
    } else {
        res?;
    }

    //
    // sharded data transfers
    //
    let mut table_data_by_target = HashMap::new();
    let mut affected_tables = HashSet::new();
    for ((target_replicaset_name, table_id), array_writer) in data_by_target_and_table {
        debug_assert_ne!(array_writer.len(), 0);

        affected_tables.insert(table_id);

        let tuples = array_writer_into_tuple_buffer(array_writer)?;

        let table_dumps = table_data_by_target
            .entry(target_replicaset_name.clone())
            .or_insert_with(Vec::new);
        table_dumps.push(TableData { table_id, tuples });
    }

    let table_count = affected_tables.len();
    let elapsed = t0.elapsed();
    tlog!(Debug, "prepared sharding data for tranfser, elapsed {elapsed:?} [{table_count} tables {tuples_count} tuples]");

    Ok(Some((Some(table_data_by_target), changes_owned)))
}

fn lookup_sharded_data_to_delete(
    all_bucket_ranges: &BucketRanges,
    ranges_to_clear: &[usize],
    sharded_tables: &[(SpaceId, u32)],
    my_replicaset_name: &str,
) -> Result<(Vec<TableKeys>, Vec<Dml>)> {
    let mut data_by_table = HashMap::new();
    let mut tuples_count = 0;

    let t0 = Instant::now_accurate();

    //
    // collect tuple keys from sharded tables
    //

    // TODO: batching
    // TODO: maybe can invert this loop, going over tables first should be faster
    for range_index in ranges_to_clear {
        let range = &all_bucket_ranges[*range_index];

        let mut seen_bucket_ids = SortedVec::new();

        for (table_id, bucket_id_column) in sharded_tables {
            let index_by_bucket_id = index_from_ids(*table_id, SHARDED_TABLE_BUCKET_ID_INDEX);

            let mut iter = index_by_bucket_id
                .select(IteratorType::GE, &[range.bucket_id_start])?
                .peekable();

            let Some(first_tuple) = iter.peek() else {
                // No data in bucket `range`
                continue;
            };

            let bucket_id: u64 = first_tuple
                .field(*bucket_id_column)?
                .expect("sharded tables always have bucket_id column");
            if bucket_id > range.bucket_id_end {
                // No data in bucket `range`
                continue;
            }

            // Always 0
            let index_id_primary = 0;
            let index_primary_key = index_from_ids(*table_id, index_id_primary);
            let index_primary_key_meta = index_primary_key.meta()?;
            let primary_key_def = index_primary_key_meta.to_key_def();

            let array_writer = data_by_table
                .entry(*table_id)
                .or_insert_with(|| ArrayWriter::from_vec(vec![]));

            for tuple in iter {
                let bucket_id: u64 = tuple
                    .field(*bucket_id_column)?
                    .expect("sharded tables always have bucket_id");
                if bucket_id > range.bucket_id_end {
                    break;
                }

                #[cfg(debug_assertions)]
                primary_key_def
                    .validate_tuple(&tuple)
                    .expect("came from the same space");

                // `KeyDef::extract_key_raw` bellow allocates data on the region
                // allocator, so we must clean it up afterwards
                let _guard = RegionGuard::new();

                // SAFETY: both key def and tuple came from the same space
                let key_data = unsafe { primary_key_def.extract_key_raw(&tuple, -1)? };

                // TODO check if threshold is reached and break out of the loop
                seen_bucket_ids.insert(bucket_id);
                array_writer.push_raw(key_data)?;
                tuples_count += 1;
            }
        }
    }

    // Already checked that there's data that needs to be deleted
    debug_assert!(!data_by_table.is_empty());

    let mut new_bucket_ranges = all_bucket_ranges.clone();
    let mut changes_owned = vec![];

    tlog!(Debug, "bucket ranges before: {new_bucket_ranges}");

    //
    // updates for _pico_bucket
    //
    let changes = &mut changes_owned;
    // FIXME: this doesn't work if we're batching updates
    for range_index in ranges_to_clear {
        let range = &all_bucket_ranges[*range_index];
        new_bucket_ranges.change_range_state(
            range.bucket_id_start,
            range.bucket_id_end,
            BucketState::Active,
            changes,
        )?;
    }

    // Already checked twice that there's data that needs to be deleted
    debug_assert!(!changes.is_empty());

    tlog!(Debug, "bucket ranges after: {new_bucket_ranges}");
    let res = new_bucket_ranges.validate_finished_state(
        all_bucket_ranges
            .bucket_id_min()
            .expect("cannot be empty here"),
        all_bucket_ranges
            .bucket_id_max()
            .expect("cannot be empty here"),
    );
    if cfg!(debug_assertions) {
        res.unwrap();
    } else {
        res?;
    }

    //
    // sharded data deletes
    //
    let table_count = data_by_table.len();
    let mut tables_keys = Vec::with_capacity(table_count);
    for (table_id, array_writer) in data_by_table {
        // If table has no data to remove we don't add it to the hash map
        debug_assert_ne!(array_writer.len(), 0);
        let keys = array_writer_into_tuple_buffer(array_writer)?;
        tables_keys.push(TableKeys { table_id, keys });
    }

    let elapsed = t0.elapsed();
    tlog!(Debug, "prepared sharding data for tranfser, elapsed {elapsed:?} [{table_count} tables {tuples_count} tuples]");

    Ok((tables_keys, changes_owned))
}

fn do_cas_requests(applied: RaftIndex, dmls: Vec<Dml>, timeout: Duration) -> Result<()> {
    tlog!(Debug, "sending cas request: {dmls:?}");
    let op = Op::single_dml_or_batch(dmls);
    let predicate = cas::Predicate::new(applied, []);
    let request = cas::Request::new(op, predicate, ADMIN_ID)?;
    let deadline = fiber::clock().saturating_add(timeout);
    let res = cas::compare_and_swap_and_wait(&request, deadline)?;
    // If a retriable error happens we just go to the next loop iteration and
    // try again
    res.no_retries()?;

    Ok(())
}

pub async fn send_buckets_data_via_rpc(
    table_dumps_by_target: HashMap<SmolStr, Vec<TableData>>,
    timeout: Duration,
) -> Result<()> {
    let node = node::global()?;
    let topology_ref = node.topology_cache.get();

    // TODO: handle master switchover
    let mut replicaset_infos = HashMap::new();

    for (target_replicaset_name, _) in &table_dumps_by_target {
        let replicaset = topology_ref.replicaset_by_name(&target_replicaset_name)?;
        let master_name = &replicaset.current_master_name;
        let target_version = replicaset.target_bucket_distribution_version;
        replicaset_infos.insert(
            target_replicaset_name.clone(),
            (master_name.clone(), target_version),
        );
    }

    // Must be dropped before yielding
    drop(topology_ref);

    let t0 = Instant::now_accurate();
    let mut fs = vec![];

    // TODO: better batching
    for (target_replicaset_name, table_dumps) in table_dumps_by_target {
        let (master_name, version) = &replicaset_infos
            .get(&target_replicaset_name)
            .expect("just inserted");
        let rpc = crate::rpc::sharding::CopyBucketsRequest {
            target_bucket_distribution_version: *version,
            replicaset_name: target_replicaset_name.clone(),
            table_dumps,
            timeout,
        };
        let f = node.plugin_manager.pool.call(
            master_name,
            proc_name!(proc_copy_buckets),
            &rpc,
            timeout,
        )?;
        fs.push(async move {
            let resp = f.await;
            match resp {
                Ok(_) => Ok(()),
                Err(e) => {
                    let e = e.into_box_error();
                    let loc = picodata_plugin::util::DisplayErrorLocation(&e);
                    tlog!(Warning, "failed RPC proc_copy_buckets to {master_name} (replicaset {target_replicaset_name}): {loc}{e}");
                    Err(e)
                }
            }
        });
    }

    let elapsed = t0.elapsed();
    tlog!(Debug, "sending bucket data took {elapsed:?}");

    try_join_all(fs).await?;

    Ok(())
}

fn remove_buckets_data(tables_keys: &[TableKeys]) -> Result<()> {
    let mut tuples_count = 0;
    let mut tables_count = 0;
    let t0 = std::time::Instant::now();
    transaction(|| -> Result<_> {
        // Make instance temporarily writable. This is needed because master
        // becomes read-only while resharding is in progress. During this period
        // we only allow writes made as part of the resharding.
        //
        // NOTE This is safe because we can't yield inside transactions and this
        // guard ensures that read-onlyness is restored in case of early exits.
        let guard = BoxWritableGuard::new()?;

        for table_keys in tables_keys {
            tables_count += 1;

            let space = space_from_id(table_keys.table_id);

            let keys = table_keys.keys.as_ref();
            let keys = ValueIter::from_array(keys).map_err(TntError::from)?;
            tuples_count += keys.len().expect("ValueIter::from_array sets the length");

            for key in keys {
                if let Err(e) = space.delete(RawBytes::new(key)) {
                    error_or_panic!(
                        "failed deleting from table #{} key {}: {e}",
                        table_keys.table_id,
                        DisplayAsHexBytesLimitted(key)
                    );
                }
            }
        }

        guard.reset()?;

        Ok(())
    })?;
    tlog!(
        Debug,
        "deleting transferred buckets took {:?} [{tables_count} tables, {tuples_count} tuples]",
        t0.elapsed(),
    );

    Ok(())
}

////////////////////////////////////////////////////////////////////////////////
// resharding receiver
////////////////////////////////////////////////////////////////////////////////

pub fn copy_buckets_receiver_side(
    tables_data: &[TableData],
    target_version_expected: u64,
    timeout: Duration,
) -> Result<()> {
    let node = node::global()?;

    // XXX must check version after each yield
    wait_for_bucket_distribution_version(node, target_version_expected, timeout)?;

    // TODO: batching
    let mut tuples_count = 0;
    let mut tables_count = 0;
    let t0 = std::time::Instant::now();
    transaction(|| -> Result<_> {
        // Make instance temporarily writable. This is needed because master
        // becomes read-only while resharding is in progress. During this period
        // we only allow writes made as part of the resharding.
        //
        // NOTE This is safe because we can't yield inside transactions and this
        // guard ensures that read-onlyness is restored in case of early exits.
        let guard = BoxWritableGuard::new()?;

        for table_data in tables_data {
            tables_count += 1;

            let space = space_from_id(table_data.table_id);

            let tuples = table_data.tuples.as_ref();
            let tuples = ValueIter::from_array(tuples).map_err(TntError::from)?;
            tuples_count += tuples.len().expect("ValueIter::from_array sets the length");

            for tuple in tuples {
                if let Err(e) = space.replace(RawBytes::new(tuple)) {
                    error_or_panic!(
                        "failed inserting into table #{} tuple {}: {e}",
                        table_data.table_id,
                        DisplayAsHexBytesLimitted(tuple)
                    );
                }
            }
        }

        guard.reset()?;

        Ok(())
    })?;
    tlog!(
        Debug,
        "restoring buckets took {:?} [{tables_count} tables, {tuples_count} tuples]",
        t0.elapsed(),
    );

    Ok(())
}

pub fn wait_for_bucket_distribution_version(
    node: &node::Node,
    target_version_expected: u64,
    timeout: Duration,
) -> Result<()> {
    let deadline = fiber::clock().saturating_add(timeout);
    loop {
        let target_version_actual = node
            .topology_cache
            .get()
            .this_replicaset()
            .target_bucket_distribution_version;
        if target_version_actual > target_version_expected {
            return Err(
                BoxError::new(ErrorCode::BucketDistributionWrongVersion, format!("bucket distribution changed while processing the request: requested version {target_version_expected}, actual version {target_version_actual}")).into(),
            );
        }

        if target_version_actual == target_version_expected {
            return Ok(());
        }

        let timeout = deadline.duration_since(fiber::clock());
        node.wait_index(node.get_index() + 1, timeout)?;
    }
}

////////////////////////////////////////////////////////////////////////////////
// vshard adaptors
////////////////////////////////////////////////////////////////////////////////

/// See vshard/vshard/error.lua
const VSHARD_WRONG_BUCKET: u32 = 1;
const VSHARD_NON_MASTER: u32 = 2;
const VSHARD_TRANSFER_IS_IN_PROGRESS: u32 = 7;

#[inline]
pub fn bucket_check_state(bucket_id: u64, mode: &str) -> Result<()> {
    debug_assert!(matches!(mode, "read" | "write"), "{mode}");
    let node = node::global()?;

    let my_instance_name = node.topology_cache.my_instance_name();
    let my_replicaset_name = node.topology_cache.my_replicaset_name();
    let my_tier_name = node.topology_cache.my_tier_name();

    let topology_ref = node.topology_cache.get();
    let this_replicaset = topology_ref.this_replicaset();
    let tier_buckets = topology_ref.buckets_info(my_tier_name)?;

    let Some(range) = tier_buckets.ranges.lookup_range(bucket_id) else {
        return Err(wrong_bucket(bucket_id, "Not found").into());
    };

    if mode == "read" {
        if range.can_read_on(my_replicaset_name) {
            return Ok(());
        } else {
            return Err(wrong_bucket(bucket_id, "read is prohibited").into());
        }
    } else if !range.can_write_on(my_replicaset_name) {
        if range.is_transfering_to_or_from(my_replicaset_name) {
            return Err(transfer_is_in_progress(bucket_id, range.target_replicaset_name()).into());
        } else {
            return Err(wrong_bucket(bucket_id, "write is prohibited").into());
        }
    } else {
        let am_master =
            this_replicaset.effective_master_name().map(AsRef::as_ref) == Some(my_instance_name);
        if am_master {
            return Ok(());
        } else {
            return Err(non_master(my_instance_name, my_replicaset_name).into());
        }
    }
}

#[track_caller]
fn wrong_bucket(bucket_id: u64, reason: &str) -> BoxError {
    BoxError::new(
        VSHARD_WRONG_BUCKET,
        format!("Cannot perform action with bucket {bucket_id}, reason: {reason}"),
    )
}

#[track_caller]
fn non_master(instance_name: &str, replicaset_name: &str) -> BoxError {
    BoxError::new(
        VSHARD_NON_MASTER,
        format!("Replica {instance_name} is not a master for replicaset {replicaset_name} anymore"),
    )
}

#[track_caller]
fn transfer_is_in_progress(bucket_id: u64, replicaset_name: &str) -> BoxError {
    BoxError::new(
        VSHARD_TRANSFER_IS_IN_PROGRESS,
        format!("Bucket {bucket_id} is transferring to replicaset {replicaset_name}"),
    )
}

////////////////////////////////////////////////////////////////////////////////
// miscellaneous
////////////////////////////////////////////////////////////////////////////////

#[inline(always)]
fn space_from_id(space_id: SpaceId) -> Space {
    // SAFETY this is always safe actually
    unsafe { Space::from_id_unchecked(space_id) }
}

#[inline(always)]
fn index_from_ids(
    space_id: SpaceId,
    index_id: tarantool::index::IndexId,
) -> tarantool::index::Index {
    // SAFETY: this is always safe actually
    unsafe { tarantool::index::Index::from_ids_unchecked(space_id, index_id) }
}

fn array_writer_into_tuple_buffer(writer: ArrayWriter) -> Result<TupleBuffer> {
    let tuples = writer.finish()?.into_inner();
    // SAFETY: ArrayWriter guarantees the result is a valid msgpack array
    Ok(unsafe { TupleBuffer::from_vec_unchecked(tuples) })
}
