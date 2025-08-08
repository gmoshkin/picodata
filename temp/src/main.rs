use std::collections::HashMap;

// mod raft;

fn main() {
    bucket_ranges_stuff();

    // raft::inspect_raft_protobuf_stuff();
}

fn bucket_ranges_stuff() {
    bucket_ranges_test1();
    bucket_ranges_test2();
}

fn bucket_ranges_test2() {
    println!(
        "### bucket_ranges_test2 -----------------------------------------------------------------------"
    );
    let mut ranges = BucketRanges::default();
    ranges.insert(BucketRecord::new(1, 3000, "A"));

    dbg!(&ranges);

    // 1500 each
    let have_extra = HashMap::from([("A".into(), 1500)]);
    let need_more = vec![("B".into(), 1500)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 1000 each
    let have_extra = HashMap::from([("A".into(), 500), ("B".into(), 500)]);
    let need_more = vec![("C".into(), 1000)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 750 each
    let have_extra = HashMap::from([("A".into(), 250), ("B".into(), 250), ("C".into(), 250)]);
    let need_more = vec![("D".into(), 750)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 600 each
    let have_extra = HashMap::from([
        ("A".into(), 150),
        ("B".into(), 150),
        ("C".into(), 150),
        ("D".into(), 150),
    ]);
    let need_more = vec![("E".into(), 600)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 750 each
    let have_extra = HashMap::from([("B".into(), 600)]);
    let need_more = vec![
        ("A".into(), 150),
        ("C".into(), 150),
        ("D".into(), 150),
        ("E".into(), 150),
    ];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 1000 each
    let have_extra = HashMap::from([("C".into(), 750)]);
    let need_more = vec![("A".into(), 250), ("D".into(), 250), ("E".into(), 250)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 1500 each
    let have_extra = HashMap::from([("A".into(), 1000)]);
    let need_more = vec![("D".into(), 500), ("E".into(), 500)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 1000 each
    let have_extra = HashMap::from([("D".into(), 500), ("E".into(), 500)]);
    let need_more = vec![("F".into(), 1000)];
    make_changes(&mut ranges, have_extra, need_more);

    // weird corner case
    let have_extra = HashMap::from([("F".into(), 100)]);
    let need_more = vec![("G".into(), 30), ("H".into(), 70)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);
}

fn bucket_ranges_test1() {
    println!(
        "### bucket_ranges_test1 -----------------------------------------------------------------------"
    );
    let mut ranges = BucketRanges::default();
    ranges.insert(BucketRecord::new(1, 100, "foo"));
    ranges.insert(BucketRecord::new(201, 300, "baz"));
    ranges.insert(BucketRecord::new(101, 200, "bar"));

    dbg!(&ranges);

    let res = ranges.lookup(1).unwrap();
    assert_eq!(res.1, 0);
    assert_eq!(res.2, true);

    let res = ranges.lookup(100).unwrap();
    assert_eq!(res.1, 0);
    assert_eq!(res.2, false);

    let res = ranges.lookup(13).unwrap();
    assert_eq!(res.1, 0);
    assert_eq!(res.2, false);

    let res = ranges.lookup(133).unwrap();
    assert_eq!(res.1, 1);
    assert_eq!(res.2, false);

    let res = ranges.lookup(200).unwrap();
    assert_eq!(res.1, 1);
    assert_eq!(res.2, false);

    let res = ranges.lookup(250).unwrap();
    assert_eq!(res.1, 2);
    assert_eq!(res.2, false);

    let res = ranges.lookup(0);
    assert_eq!(res, None);

    let res = ranges.lookup(2000);
    assert_eq!(res, None);
}

fn make_changes(
    ranges: &mut BucketRanges,
    mut have_extra: HashMap<String, u64>,
    mut need_more: Vec<(String, u64)>,
) {
    debug_assert!(!ranges.inner.is_empty(), "precondition");

    println!("   \x1b[34mmake_changes to {ranges:?}\x1b[0m");
    println!("       these have extra: {have_extra:?}");
    println!("       these need more: {need_more:?}");

    let mut changes = vec![];

    //
    // First phase: make ranges of vacant buckets from those who `have_extra`
    //
    while !have_extra.is_empty() {
        // Find the smallest range among ones whose owners have extra buckets
        let mut smallest_range_with_extra = 0;
        let mut curr_extra = 0;
        let mut curr_name = None;
        for (range, i) in ranges.inner.iter().zip(0..) {
            let Some(extra) = have_extra.get(&range.name) else {
                continue;
            };

            if curr_name.is_none()
                || range.count() < ranges.inner[smallest_range_with_extra].count()
            {
                smallest_range_with_extra = i;
                curr_extra = *extra;
                curr_name = Some(range.name.clone());
            }
        }

        let curr_name = curr_name.expect("precondition");

        // Make a vacancy out of it
        let mut i_vacancy = smallest_range_with_extra;
        let range_size = ranges.inner[i_vacancy].count();
        let piece_size = range_size.min(curr_extra);

        let prev_has_extra =
            i_vacancy > 0 && have_extra.contains_key(&ranges.inner[i_vacancy - 1].name);
        i_vacancy = ranges.make_vacancy(i_vacancy, piece_size, prev_has_extra, &mut changes);

        if piece_size == curr_extra {
            have_extra.remove(&curr_name);
        } else {
            *have_extra.get_mut(&curr_name).expect("it came from there") -= piece_size;
        }

        // Increase the vacant range as much as possible
        let mut fail_safe = 10000;
        while fail_safe > 0 {
            fail_safe -= 1;

            if i_vacancy > 0 {
                let prev_range = &mut ranges.inner[i_vacancy - 1];
                if let Some(prev_extra) = have_extra.get_mut(&prev_range.name) {
                    let range_size = prev_range.count();
                    let piece_size = range_size.min(*prev_extra);

                    if piece_size == *prev_extra {
                        have_extra.remove(&prev_range.name);
                    } else {
                        *prev_extra -= piece_size;
                    }

                    i_vacancy =
                        ranges.grow_vacancy(i_vacancy, i_vacancy - 1, piece_size, &mut changes);

                    continue;
                }
            }

            if i_vacancy < ranges.inner.len() - 1 {
                let next_range = &mut ranges.inner[i_vacancy + 1];
                if let Some(next_extra) = have_extra.get_mut(&next_range.name) {
                    let range_size = next_range.count();
                    let piece_size = range_size.min(*next_extra);

                    if piece_size == *next_extra {
                        have_extra.remove(&next_range.name);
                    } else {
                        *next_extra -= piece_size;
                    }

                    i_vacancy =
                        ranges.grow_vacancy(i_vacancy, i_vacancy + 1, piece_size, &mut changes);

                    continue;
                }
            }

            // Adjacent ranges don't have extra buckets, can't grow vacant hole any further
            break;
        }
    }

    let debug_vacancies: Vec<_> = ranges.inner.iter().filter(|r| r.name == "").collect();
    println!("       vacancies: {debug_vacancies:?}");

    //
    // Second phase: give out vacant buckets to those who `need_more`
    //

    // First try filling the larger vacanct holes
    debug_assert!(need_more.is_sorted_by_key(|(_, count)| *count));

    // Small brain algo
    while let Some((name, mut needed_count)) = need_more.pop() {
        // First pass: look for adjacent ranges to extend
        let mut i = 0;
        while i < ranges.inner.len() && needed_count > 0 {
            let vacant_range = &ranges.inner[i];
            if vacant_range.name != "" {
                // Not vacant
                i += 1;
                continue;
            }

            // Adjacent range with same owner, extend it
            let piece_size = vacant_range.count().min(needed_count);

            let prev_matched = i > 0 && ranges.inner[i - 1].name == name;
            let next_matched = i < ranges.inner.len() - 1 && ranges.inner[i + 1].name == name;
            if !prev_matched && !next_matched {
                i += 1;
                continue;
            }

            let i_match = if prev_matched { i - 1 } else { i + 1 };
            i = ranges.extend_into_vacancy(i, i_match, piece_size, &mut changes);

            needed_count -= piece_size;
        }

        // Second pass: take any vacant range you see
        let mut i = 0;
        while i < ranges.inner.len() && needed_count > 0 {
            let vacant_range = &ranges.inner[i];
            if vacant_range.name != "" {
                // Not vacant
                i += 1;
                continue;
            }

            let piece_size = vacant_range.count().min(needed_count);
            i = ranges.occupy_vacancy(i, name.clone(), piece_size, &mut changes);

            needed_count -= piece_size;
        }

        debug_assert_eq!(needed_count, 0);
    }

    ranges.verify(1, 3000);

    changes.sort_by_key(|c| c.start());
    println!("   changes: {changes:?}");
}

#[derive(PartialEq, Eq, Clone)]
pub struct BucketRecord {
    bucket_id_start: u64,
    bucket_id_end: u64,
    name: String,
}

impl BucketRecord {
    fn new(bucket_id_start: u64, bucket_id_end: u64, name: impl Into<String>) -> Self {
        Self {
            bucket_id_start,
            bucket_id_end,
            name: name.into(),
        }
    }

    /// Returns number of buckets in the range.
    #[inline(always)]
    pub fn count(&self) -> u64 {
        self.bucket_id_end - self.bucket_id_start + 1
    }

    fn split_at(self, bucket_id: u64) -> Result<(Self, Self), Self> {
        if bucket_id <= self.bucket_id_start {
            return Err(self);
        }

        if self.bucket_id_end < bucket_id {
            return Err(self);
        }

        let tail = Self::new(bucket_id, self.bucket_id_end, self.name.clone());
        let mut head = self;
        head.bucket_id_end = bucket_id - 1;
        Ok((head, tail))
    }
}

impl std::fmt::Debug for BucketRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "({}: {}..{})",
            self.name, self.bucket_id_start, self.bucket_id_end
        )?;
        Ok(())
    }
}

#[derive(Default)]
pub struct BucketRanges {
    /// An array of records ordered by [`BucketRecord::bucket_id_start`].
    inner: Vec<BucketRecord>,
}

impl BucketRanges {
    pub fn make_vacancy(
        &mut self,
        donor_index: usize,
        size: u64,
        left: bool,
        changes: &mut Vec<Change>,
    ) -> usize {
        let vacancy_index;

        let donor_range = &mut self.inner[donor_index];
        let range_size = donor_range.count();
        if range_size == size {
            // The whole range is now vacant
            donor_range.name = "".into();
            vacancy_index = donor_index;
            changes.push(Change::delete(donor_range.bucket_id_start));
        } else {
            // Split the range
            let mut vacant_range = donor_range.clone();
            vacant_range.name = "".into();

            if left {
                changes.push(Change::delete(donor_range.bucket_id_start));
                // The non vacant range is shifted
                donor_range.bucket_id_start += size;
                // Can't use update to change primary key
                changes.push(Change::insert(donor_range.clone()));

                // This donor_range is now vacant
                vacancy_index = donor_index;
                vacant_range.bucket_id_end -= range_size - size;
                self.inner.insert(vacancy_index, vacant_range);
            } else {
                donor_range.bucket_id_end -= size;
                changes.push(Change::update(
                    donor_range.bucket_id_start,
                    donor_range.bucket_id_end,
                    None,
                ));

                // Insert the vacant range after this one
                vacancy_index = donor_index + 1;
                vacant_range.bucket_id_start += range_size - size;
                self.inner.insert(vacancy_index, vacant_range.clone());
            }
        }

        vacancy_index
    }

    pub fn grow_vacancy(
        &mut self,
        vacancy_index: usize,
        donor_index: usize,
        size: u64,
        changes: &mut Vec<Change>,
    ) -> usize {
        let donor_range = &mut self.inner[donor_index];
        if size == donor_range.count() {
            changes.push(Change::delete(donor_range.bucket_id_start));

            self.inner.remove(donor_index);
            // If previous range was removed the index shifted
            return vacancy_index.min(donor_index);
        }

        if donor_index < vacancy_index {
            donor_range.bucket_id_end -= size;
            changes.push(Change::update(
                donor_range.bucket_id_start,
                donor_range.bucket_id_end,
                None,
            ));

            self.inner[vacancy_index].bucket_id_start -= size;
        } else {
            // Can't use `update` to change primary key
            changes.push(Change::delete(donor_range.bucket_id_start));
            donor_range.bucket_id_start += size;
            changes.push(Change::insert(donor_range.clone()));

            self.inner[vacancy_index].bucket_id_end += size;
        }

        vacancy_index
    }

    pub fn extend_into_vacancy(
        &mut self,
        vacancy_index: usize,
        occupant_index: usize,
        size: u64,
        changes: &mut Vec<Change>,
    ) -> usize {
        let mut next_index;

        let occupant_range = &mut self.inner[occupant_index];
        // Extend the matched range
        if occupant_index < vacancy_index {
            occupant_range.bucket_id_end += size;
            changes.push(Change::update(
                occupant_range.bucket_id_start,
                occupant_range.bucket_id_end,
                None,
            ));
        } else {
            // Can't use `update` to change primary key
            changes.push(Change::delete(occupant_range.bucket_id_start));
            occupant_range.bucket_id_start -= size;
            changes.push(Change::insert(occupant_range.clone()));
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

        next_index
    }

    pub fn occupy_vacancy(
        &mut self,
        vacancy_index: usize,
        new_occupant: String,
        size: u64,
        changes: &mut Vec<Change>,
    ) -> usize {
        let next_index = vacancy_index + 1;

        let range = &mut self.inner[vacancy_index];
        if size == range.count() {
            // The whole vacant range now has a new owner
            range.name = new_occupant;
            changes.push(Change::insert(range.clone()));
        } else {
            let mut new_vacant_range = range.clone();
            new_vacant_range.bucket_id_start += size;

            // This `range` is no longer vacant
            range.name = new_occupant.clone();
            range.bucket_id_end -= range.count() - size;
            changes.push(Change::insert(range.clone()));

            // Insert a new smaller vacant range after this one
            self.inner.insert(next_index, new_vacant_range);
        }

        next_index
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
                    "{bucket_id} < {}",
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

    pub fn verify(&self, start: u64, end: u64) {
        let mut curr_start = start;

        for (range, i) in self.inner.iter().zip(0..) {
            assert_eq!(
                range.bucket_id_start, curr_start,
                "{i}: {range:?} ({self:?})"
            );
            assert!(
                range.bucket_id_start <= range.bucket_id_end,
                "{i}: {range:?} ({self:?})"
            );
            assert!(range.name != "", "{i}: {range:?} ({self:?})");
            curr_start = range.bucket_id_end + 1;
        }

        assert_eq!(curr_start, end + 1, "({self:?})");
    }
}

impl std::fmt::Debug for BucketRanges {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self.inner)?;
        Ok(())
    }
}

pub enum Change {
    Delete {
        bucket_id_start: u64,
    },
    Update {
        bucket_id_start: u64,
        bucket_id_end: Option<u64>,
        name: Option<String>,
    },
    Insert {
        range: BucketRecord,
    },
}

impl Change {
    fn delete(bucket_id_start: u64) -> Self {
        Self::Delete { bucket_id_start }
    }

    fn update(
        bucket_id_start: u64,
        bucket_id_end: impl Into<Option<u64>>,
        name: impl Into<Option<String>>,
    ) -> Self {
        Self::Update {
            bucket_id_start,
            bucket_id_end: bucket_id_end.into(),
            name: name.into(),
        }
    }

    fn insert(range: BucketRecord) -> Self {
        Self::Insert { range }
    }

    fn start(&self) -> u64 {
        match self {
            Self::Delete { bucket_id_start } => *bucket_id_start,
            Self::Update {
                bucket_id_start, ..
            } => *bucket_id_start,
            Self::Insert { range } => range.bucket_id_start,
        }
    }
}

impl std::fmt::Debug for Change {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        match self {
            Self::Delete { bucket_id_start } => {
                write!(f, "\x1b[31m")?;
                write!(f, "delete({bucket_id_start})")?;
                write!(f, "\x1b[0m")?;
            }
            Self::Update {
                bucket_id_start,
                bucket_id_end,
                name,
            } => {
                write!(f, "\x1b[33m")?;
                write!(f, "update({bucket_id_start}")?;
                if let Some(bucket_id_end) = bucket_id_end {
                    write!(f, ", {bucket_id_end}")?;
                }
                if let Some(name) = name {
                    write!(f, ", {name}")?;
                }
                write!(f, ")")?;
                write!(f, "\x1b[0m")?;
            }
            Self::Insert { range } => {
                write!(f, "\x1b[32m")?;
                write!(f, "insert({range:?})")?;
                write!(f, "\x1b[0m")?;
            }
        }

        Ok(())
    }
}
