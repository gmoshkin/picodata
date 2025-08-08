use crate::catalog::buckets::BucketRecord;
use crate::catalog::buckets::Buckets;
use crate::column_name;
use crate::replicaset::Replicaset;
use crate::schema::ADMIN_ID;
use crate::storage::SystemTable;
use crate::tlog;
use crate::traft::error::to_error_other;
use crate::traft::error::Error;
use crate::traft::node;
use crate::traft::op::Dml;
use crate::util::update_ops;
use crate::util::NoYieldsRefCell;
use crate::Result;
use ::tarantool::fiber::r#async::watch;
use smol_str::SmolStr;
use std::collections::HashMap;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Duration;
use tarantool::error::BoxError;
use tarantool::fiber;
use tarantool::fiber::r#async::timeout::IntoTimeout;
use tarantool::time::Instant;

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
            crate::warn_or_panic!("missing bucket count info when trying to remove buckets");
            return;
        };

        if *curr_count < to_remove {
            crate::warn_or_panic!("attemp to subtract with overflow: replicaset_name: {replicaset_name}, curr_count: {curr_count}, to_remove: {to_remove}");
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

    pub fn lookup(&self, bucket_id: u64) -> Option<(&BucketRecord, usize, bool)> {
        let res = self
            .inner
            .binary_search_by_key(&bucket_id, |r| r.bucket_id_start);
        match res {
            Ok(found_at) => {
                let range = &self.inner[found_at];
                debug_assert!(
                    bucket_id <= range.bucket_id_end,
                    "{bucket_id} <= {}",
                    range.bucket_id_end
                );
                Some((range, found_at, true))
            }
            Err(insert_at) => {
                if insert_at == 0 {
                    return None;
                }
                let index = insert_at - 1;
                let range = &self.inner[index];
                if range.bucket_id_end < bucket_id {
                    return None;
                }
                Some((range, index, false))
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

    /// Returns a range which starts at given `bucket_id_start`. Returns `None`
    /// if no such range exists. Note that even if there's a range which
    /// contains the given `bucket_id_start` but isn't started with it, we still
    /// return `None`.
    pub fn get_starting_at(&self, bucket_id_start: u64) -> Option<&BucketRecord> {
        let Ok(index) = self
            .inner
            .binary_search_by_key(&bucket_id_start, |r| r.bucket_id_start)
        else {
            return None;
        };
        Some(&self.inner[index])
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
            changes.push(Dml::delete(
                Buckets::TABLE_ID,
                &donor_range.primary_key(),
                ADMIN_ID,
            )?);
        } else {
            // Split the range
            let mut vacant_range = donor_range.clone();
            vacant_range.make_vacant();

            if left {
                changes.push(Dml::delete(
                    Buckets::TABLE_ID,
                    &donor_range.primary_key(),
                    ADMIN_ID,
                )?);

                // The non vacant range is shifted
                donor_range.bucket_id_start += size;
                // Can't use update to change primary key
                changes.push(Dml::insert(Buckets::TABLE_ID, donor_range, ADMIN_ID)?);

                // This donor_range is now vacant
                vacancy_index = donor_index;
                vacant_range.bucket_id_end -= range_size - size;
                self.inner.insert(vacancy_index, vacant_range);
            } else {
                donor_range.bucket_id_end -= size;
                changes.push(Dml::update(
                    Buckets::TABLE_ID,
                    &donor_range.primary_key(),
                    update_ops().into_assign(
                        column_name!(BucketRecord, bucket_id_end),
                        donor_range.bucket_id_end,
                    )?,
                    ADMIN_ID,
                )?);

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
            changes.push(Dml::delete(
                Buckets::TABLE_ID,
                &donor_range.primary_key(),
                ADMIN_ID,
            )?);

            self.inner.remove(donor_index);
            // If previous range was removed the index shifted
            return Ok(vacancy_index.min(donor_index));
        }

        if donor_index < vacancy_index {
            donor_range.bucket_id_end -= size;
            changes.push(Dml::update(
                Buckets::TABLE_ID,
                &donor_range.primary_key(),
                update_ops().into_assign(
                    column_name!(BucketRecord, bucket_id_end),
                    donor_range.bucket_id_end,
                )?,
                ADMIN_ID,
            )?);

            self.inner[vacancy_index].bucket_id_start -= size;
        } else {
            // Can't use `update` to change primary key
            changes.push(Dml::delete(
                Buckets::TABLE_ID,
                &donor_range.primary_key(),
                ADMIN_ID,
            )?);

            donor_range.bucket_id_start += size;

            changes.push(Dml::insert(Buckets::TABLE_ID, donor_range, ADMIN_ID)?);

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
            changes.push(Dml::update(
                Buckets::TABLE_ID,
                &occupant_range.primary_key(),
                update_ops().into_assign(
                    column_name!(BucketRecord, bucket_id_end),
                    occupant_range.bucket_id_end,
                )?,
                ADMIN_ID,
            )?);
        } else {
            // Can't use `update` to change primary key
            changes.push(Dml::delete(
                Buckets::TABLE_ID,
                &occupant_range.primary_key(),
                ADMIN_ID,
            )?);

            occupant_range.bucket_id_start -= size;

            changes.push(Dml::insert(Buckets::TABLE_ID, occupant_range, ADMIN_ID)?);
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

    /// Taking a portion of given `size` from the vacant range at `vacancy_index`
    /// and set the new bucket range's `target_replicaset_name`.
    ///
    /// `changes` is updated with [`Dml`] operations to the `_pico_bucket` system
    /// table.
    ///
    /// Note that changes to vacant ranges aren't persisted, because all the
    /// vacancies will be occupied at the end.
    pub fn occupy_vacancy(
        &mut self,
        vacancy_index: usize,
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

        if size == range.count() {
            // The whole vacant range now has a new owner
            range.make_non_vacant();
            range.target_replicaset_name = Some(target_replicaset_name);

            changes.push(Dml::insert(Buckets::TABLE_ID, range, ADMIN_ID)?);
        } else {
            let mut new_vacant_range = range.clone();
            new_vacant_range.bucket_id_start += size;

            // This `range` is no longer vacant
            range.make_non_vacant();
            range.target_replicaset_name = Some(target_replicaset_name);
            range.bucket_id_end -= range.count() - size;

            changes.push(Dml::insert(Buckets::TABLE_ID, range, ADMIN_ID)?);

            // Insert a new smaller vacant range after this one
            self.inner.insert(next_index, new_vacant_range);
        }

        Ok(next_index)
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

            if range.is_vacant() {
                return Err(
                    invalid_bucket_ranges(self, format!("range #{i} is still vacant")).into(),
                );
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
    to_error_other(format!("invalid bucket ranges {ranges}: {message}"))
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
// RebalanceApplierLoop
////////////////////////////////////////////////////////////////////////////////
// TODO: move to other file?

pub struct RebalanceApplierLoop {
    #[allow(dead_code)]
    fiber_id: fiber::FiberId,
    requested_status: watch::Sender<(RebalanceApplierStatus, u64)>,
    pub actual_status: watch::Receiver<(RebalanceApplierStatus, u64)>,
    pub state: Rc<NoYieldsRefCell<RebalanceApplierState>>,
}

const REBALANCE_APPLIER_SHORT_RETRY: Duration = Duration::from_millis(300);

impl RebalanceApplierLoop {
    pub fn start() -> Self {
        let (requested_status_tx, requested_status_rx) =
            watch::channel((RebalanceApplierStatus::Idle, 0));
        let (actual_status_tx, actual_status_rx) =
            watch::channel((RebalanceApplierStatus::Idle, 0));
        let state = RebalanceApplierState::default();
        let state = Rc::new(NoYieldsRefCell::new(state));
        let state_tx = state.clone();

        let fiber_id = fiber::Builder::new()
            .name("rebalancer_applier_loop")
            .func_async(async move {
                let mut requested_status_rx = requested_status_rx;
                let mut actual_status_tx = actual_status_tx;
                loop {
                    let res = rebalancer_applier_loop(
                        &mut requested_status_rx,
                        &mut actual_status_tx,
                        &state_tx,
                    )
                    .await;
                    if let Err(e) = res {
                        tlog!(Warning, "unhandled error: {e}");
                        _ = requested_status_rx
                            .changed()
                            .timeout(REBALANCE_APPLIER_SHORT_RETRY)
                            .await;
                    } else {
                        _ = requested_status_rx.changed().await;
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

    pub async fn do_rebalancing(&self, deadline: Instant) -> Result<bool> {
        let version = self.actual_status.get().1;
        let waiting_for_version = version + 1;

        _ = self
            .requested_status
            .send((RebalanceApplierStatus::Rebalancing, waiting_for_version));

        loop {
            let (status, current_version) = self.actual_status.get();
            if current_version >= waiting_for_version && status == RebalanceApplierStatus::Idle {
                break;
            }

            _ = self
                .actual_status
                .clone()
                .changed()
                .deadline(deadline)
                .await;

            if fiber::clock() > deadline {
                return Err(Error::timeout());
            }
        }

        Ok(true)
    }

    /// A dummy instance of this struct to be used in tests which don't care
    /// about the real behaviour.
    pub fn for_tests() -> Self {
        let (requested_status, _) = watch::channel((RebalanceApplierStatus::Idle, 0));
        let (_, actual_status) = watch::channel((RebalanceApplierStatus::Idle, 0));

        Self {
            fiber_id: 0,
            requested_status,
            actual_status,
            state: Default::default(),
        }
    }
}

async fn rebalancer_applier_loop(
    requested_status: &mut watch::Receiver<(RebalanceApplierStatus, u64)>,
    actual_status: &mut watch::Sender<(RebalanceApplierStatus, u64)>,
    state: &Rc<NoYieldsRefCell<RebalanceApplierState>>,
) -> Result<()> {
    let (want_status, next_version) = requested_status.get();
    if want_status == RebalanceApplierStatus::Idle {
        _ = requested_status.changed().await;
        return Ok(());
    }

    debug_assert_eq!(want_status, RebalanceApplierStatus::Rebalancing);

    let node = node::global()?;
    let my_tier_name = node.topology_cache.my_tier_name();
    let my_replicaset_name = node.topology_cache.my_replicaset_name();
    let topology_ref = node.topology_cache.get();

    let mut copying = HashMap::new();

    let info = topology_ref.buckets_info(my_tier_name)?;
    for range in info.ranges.iter() {
        if range.current_replicaset_name != my_replicaset_name {
            continue;
        }
        if !range.is_copying() {
            continue;
        }

        let target_replicaset_name = range.target_replicaset_name();
        debug_assert_ne!(target_replicaset_name, &range.current_replicaset_name);

        let ranges = copying
            .entry(target_replicaset_name.clone())
            .or_insert_with(|| vec![]);
        ranges.push((range.bucket_id_start, range.bucket_id_end));
    }

    if copying.is_empty() {
        _ = actual_status.send((RebalanceApplierStatus::Idle, next_version));
    } else {
        _ = actual_status.send((RebalanceApplierStatus::Rebalancing, next_version));
    }

    state.borrow_mut().copying = copying;

    // TODO:
    // - look through sharded spaces
    // - find tuples matching ranges from `copying`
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

#[derive(Default, Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RebalanceApplierStatus {
    #[default]
    Idle,
    Rebalancing,
}

impl RebalanceApplierStatus {
    #[inline(always)]
    pub fn is_idle(&self) -> bool {
        matches!(self, Self::Idle)
    }
}

#[derive(Default, Debug)]
pub struct RebalanceApplierState {
    pub copying: HashMap<SmolStr, Vec<(u64, u64)>>,
}
