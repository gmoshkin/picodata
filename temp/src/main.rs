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
    println!("### bucket_ranges_test2 -----------------------------------------------------------------------");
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
    let have_extra = HashMap::from([("A".into(), 150), ("B".into(), 150), ("C".into(), 150), ("D".into(), 150)]);
    let need_more = vec![("E".into(), 600)];
    make_changes(&mut ranges, have_extra, need_more);

    dbg!(&ranges);

    // 750 each
    let have_extra = HashMap::from([("B".into(), 600)]);
    let need_more = vec![("A".into(), 150), ("C".into(), 150), ("D".into(), 150), ("E".into(), 150)];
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

    dbg!(&ranges);

}

fn bucket_ranges_test1() {
    println!("### bucket_ranges_test1 -----------------------------------------------------------------------");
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

enum ActionKind {
    Add,
    Remove,
}

fn make_changes(ranges: &mut BucketRanges, mut have_extra: HashMap<String, u64>, mut need_more: Vec<(String, u64)>) {
    debug_assert!(!ranges.inner.is_empty(), "precondition");

    println!("   make_changes");

    // Better (?) algo idea:
    // # making vacancies:
    //  1. find smallest range among owners with extra buckets -> make vacancy from it
    //  2. try to make the vacancy whole as big as possible, i.e. check if adjacent ranges have extra
    //  3. repeat 1. & 2. until no more extra buckets

    while !have_extra.is_empty() {
        // Find the smallest range among ones whose owners have extra buckets
        let mut smallest_range_with_extra = 0;
        let mut curr_extra = 0;
        let mut curr_name = None;
        for (range, i) in ranges.inner.iter().zip(0..) {
            let Some(extra) = have_extra.get(&range.name) else {
                continue;
            };

            if curr_name.is_none()|| range.count() < ranges.inner[smallest_range_with_extra].count() {
                smallest_range_with_extra = i;
                curr_extra = *extra;
                curr_name = Some(range.name.clone());
            }
        }

        let curr_name = curr_name.expect("precondition");

        // Make a vacany out of it
        let mut i_vacancy = smallest_range_with_extra;
        let range_size = ranges.inner[i_vacancy].count();
        let piece_size = range_size.min(curr_extra);

        if piece_size == range_size {
            // The whole range is now vacant
            ranges.inner[i_vacancy].name = "".into();
        } else {
            // Split the range
            let mut vacant_range = ranges.inner[i_vacancy].clone();
            vacant_range.name = "".into();

            let prev_has_extra = i_vacancy > 0 && have_extra.contains_key(&ranges.inner[i_vacancy - 1].name);
            if prev_has_extra {
                // This range is now vacant
                vacant_range.bucket_id_end -= range_size - piece_size;
                ranges.inner.insert(i_vacancy, vacant_range);
                // The non vacant range is shifted
                ranges.inner[i_vacancy + 1].bucket_id_start += piece_size;
            } else {
                // Insert the vacant range after this one
                i_vacancy += 1;
                vacant_range.bucket_id_start += range_size - piece_size;
                ranges.inner.insert(i_vacancy, vacant_range);
                ranges.inner[i_vacancy - 1].bucket_id_end -= piece_size;
            }
        }

        if piece_size == curr_extra {
            have_extra.remove(&curr_name);
        } else {
            *have_extra.get_mut(&curr_name).expect("it came from there") -= piece_size;
        }

        println!("       starting vacancy hole: {:?}", &ranges.inner[i_vacancy]);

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

                    ranges.inner[i_vacancy].bucket_id_start -= piece_size;
                    if piece_size == range_size {
                        ranges.inner.remove(i_vacancy - 1);
                        // Previous range removed so index shifted
                        i_vacancy -= 1;
                    } else {
                        ranges.inner[i_vacancy - 1].bucket_id_end -= piece_size;
                    }

                    println!("       extended left: {:?}", &ranges.inner[i_vacancy]);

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

                    ranges.inner[i_vacancy].bucket_id_end += piece_size;
                    if piece_size == range_size {
                        ranges.inner.remove(i_vacancy + 1);
                    } else {
                        ranges.inner[i_vacancy + 1].bucket_id_start += piece_size;
                    }

                    println!("       extended right: {:?}", &ranges.inner[i_vacancy]);

                    continue;
                }
            }

            // Adjacent ranges don't have extra buckets, can't grow vacant hole any further
            break;
        }
    }

    // while i < ranges.inner.len() {
    //     let range = &ranges.inner[i];
    //     let Some(extra_count) = have_extra.get_mut(&range.name) else {
    //         i += 1;
    //         continue;
    //     };

    //     let prev_range_is_vacant = i > 0 && ranges.inner[i - 1].name == "";
    //     let next_range_is_vacant = i < ranges.inner.len() - 1 && ranges.inner[i + 1].name == "";

    //     let range_size = range.count();
    //     let piece_size = range_size.min(*extra_count);

    //     if !prev_range_is_vacant && !next_range_is_vacant {
    //         if piece_size == range_size {
    //             // Make this range vacant
    //             ranges.inner[i].name = "".into();
    //             i += 1;
    //         } else {
    //             // Add a new vacant range after this one
    //             let mut vacant_range = range.clone();
    //             vacant_range.bucket_id_start += piece_size;
    //             vacant_range.name = "".into();

    //             ranges.inner[i].bucket_id_end -= piece_size;
    //             ranges.inner.insert(i + 1, vacant_range);
    //             // Skip the newly inserted vacant range
    //             i += 2;
    //         }
    //     }

    //     if prev_range_is_vacant {

    //     }

    //     if piece_size == range_size {
    //         if prev_range_is_vacant {
    //             // Extend the previous range
    //             ranges.inner[i - 1].bucket_id_end += piece_size;
    //             ranges.inner.remove(i);
    //             // Don't advance `i` because the items shifted
    //         } else if next_range_is_vacant {
    //             // Extend the next range
    //             ranges.inner[i + 1].bucket_id_start -= piece_size;
    //             ranges.inner.remove(i);
    //             // Don't advance `i` because the items shifted
    //         } else {
    //             // Make this range vacant
    //             ranges.inner[i].name = "".into();
    //             i += 1;
    //         }
    //     } else {
    //         if prev_range_is_vacant {
    //             // Extend the previous range
    //             ranges.inner[i - 1].bucket_id_end += piece_size;
    //             ranges.inner[i].bucket_id_start += piece_size;
    //             i += 1;
    //         } else if next_range_is_vacant {
    //             // Extend the next range
    //             ranges.inner[i + 1].bucket_id_end -= piece_size;
    //             ranges.inner[i].bucket_id_start += piece_size;
    //             i += 1;
    //         } else {
    //             // Add a new vacant range after this one
    //             let mut vacant_range = range.clone();
    //             vacant_range.bucket_id_start += piece_size;
    //             vacant_range.name = "".into();

    //             ranges.inner[i].bucket_id_end -= piece_size;
    //             ranges.inner.insert(i + 1, vacant_range);
    //             // Skip the newly inserted vacant range
    //             i += 2;
    //         }
    //     }

    //     if piece_size == *extra_count {
    //         have_extra.remove(&range.name);
    //     } else {
    //         *extra_count -= piece_size;
    //     }
    // }

    let debug_vacancies: Vec<_> = ranges.inner.iter().filter(|r| r.name == "").collect();
    println!("       vacancies: {debug_vacancies:?}");

    // Small brain algo

    // First try filling the larger vacancies
    debug_assert!(need_more.is_sorted_by_key(|(_, count)| *count));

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
            let vacant_range_size = vacant_range.count();
            let piece_size = vacant_range_size.min(needed_count);

            let prev_matched = i > 0 && ranges.inner[i - 1].name == name;
            let next_matched = i < ranges.inner.len() - 1 && ranges.inner[i + 1].name == name;
            if !prev_matched && !next_matched {
                i += 1;
                continue;
            }

            // Extend the matched range
            if prev_matched {
                ranges.inner[i - 1].bucket_id_end += piece_size;
            } else {
                ranges.inner[i + 1].bucket_id_start -= piece_size;
            }

            // Shorten the vacant range
            if piece_size == vacant_range_size {
                // Remove this vacant range completely
                ranges.inner.remove(i);
                // Don't advance `i` because the items shifted
            } else if prev_matched {
                ranges.inner[i].bucket_id_start += piece_size;
                i += 1;
            } else {
                ranges.inner[i].bucket_id_end -= piece_size;
                i += 1;
            }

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

            let vacant_range_size = vacant_range.count();
            let piece_size = vacant_range_size.min(needed_count);
            if piece_size == vacant_range_size {
                // The whole vacant range now has a new owner
                ranges.inner[i].name = name.clone();
                i += 1;
            } else {
                let mut vacant_range = ranges.inner[i].clone();
                vacant_range.bucket_id_start += piece_size;

                // This range is no longer vacant
                ranges.inner[i].name = name.clone();
                ranges.inner[i].bucket_id_end -= vacant_range_size - piece_size;

                // Insert a new smaller vacant range after this one
                ranges.inner.insert(i + 1, vacant_range);
                i += 1;
            }

            needed_count -= piece_size;
        }

        debug_assert_eq!(needed_count, 0);
    }

    ranges.verify(1, 3000);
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
        write!(f, "({}: {}..{})", self.name, self.bucket_id_start, self.bucket_id_end)?;
        Ok(())
    }
}

#[derive(Default)]
pub struct BucketRanges {
    /// An array of records ordered by [`BucketRecord::bucket_id_start`].
    inner: Vec<BucketRecord>,
}

impl BucketRanges {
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
            assert_eq!(range.bucket_id_start, curr_start, "{i}: {range:?}");
            assert!(range.bucket_id_start <= range.bucket_id_end, "{i}: {range:?}");
            curr_start = range.bucket_id_end + 1;
        }


        assert_eq!(curr_start, end + 1);
    }
}

impl std::fmt::Debug for BucketRanges {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{:?}", self.inner)?;
        Ok(())
    }
}

