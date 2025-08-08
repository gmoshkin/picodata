use crate::schema::IndexDef;
use crate::schema::IndexOption;
use crate::schema::INITIAL_SCHEMA_VERSION;
use crate::storage::SystemTable;
use crate::storage::ToEntryIter;
use crate::storage::MP_SERDE;
use crate::tier::Tier;
use serde::Deserialize;
use serde::Serialize;
use smol_str::SmolStr;
use tarantool::index::FieldType as IndexFieldType;
use tarantool::index::Index;
use tarantool::index::IndexIterator;
use tarantool::index::IndexType;
use tarantool::index::IteratorType;
use tarantool::index::Part;
use tarantool::space::Field;
use tarantool::space::FieldType;
use tarantool::space::Space;
use tarantool::space::SpaceId;
use tarantool::space::SpaceType;
use tarantool::tuple::Encode;

pub const BUCKET_ID_MIN: u64 = 1;

////////////////////////////////////////////////////////////////////////////////
// Buckets
////////////////////////////////////////////////////////////////////////////////

// TODO: docs
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BucketRecord {
    pub tier_name: SmolStr,
    /// Id of first bucket in the range.
    pub bucket_id_start: u64,
    /// Id of last bucket in the range.
    pub bucket_id_end: u64,
    // TODO: this should be an enum
    pub state: SmolStr,

    pub current_replicaset_name: SmolStr,
    /// `None` is equivalen to `target_replicaset_name == current_replicaset_name`.
    pub target_replicaset_name: Option<SmolStr>,
}

impl BucketRecord {
    /// Returns number of buckets in the range.
    #[inline(always)]
    pub fn count(&self) -> u64 {
        self.bucket_id_end - self.bucket_id_start + 1
    }

    #[inline(always)]
    pub fn target_replicaset_name(&self) -> &SmolStr {
        if let Some(target_replicaset_name) = &self.target_replicaset_name {
            target_replicaset_name
        } else {
            &self.current_replicaset_name
        }
    }

    #[inline(always)]
    pub fn primary_key(&self) -> (&str, u64) {
        (&self.tier_name, self.bucket_id_start)
    }

    /// Mark this range as being vacant, i.e. not belonging to any replicaset.
    #[inline(always)]
    pub fn make_vacant(&mut self) {
        self.state = SmolStr::new_static("vacant");
    }

    /// Check if this range is vacant, i.e. doesn't belong to any replicaset.
    #[inline(always)]
    pub fn is_vacant(&self) -> bool {
        self.state == "vacant"
    }

    #[inline(always)]
    pub fn make_non_vacant(&mut self) {
        self.state = SmolStr::new_static("copying");
    }

    #[inline(always)]
    pub fn is_copying(&self) -> bool {
        self.state == "copying"
    }
}

impl Encode for BucketRecord {}

impl BucketRecord {
    /// Format of the `_pico_bucket` global table.
    #[inline(always)]
    pub fn format() -> Vec<::tarantool::space::Field> {
        vec![
            Field::from(("tier_name", FieldType::String)).is_nullable(false),
            Field::from(("bucket_id_start", FieldType::Unsigned)).is_nullable(false),
            Field::from(("bucket_id_end", FieldType::Unsigned)).is_nullable(false),
            Field::from(("state", FieldType::String)).is_nullable(false),
            Field::from(("current_replicaset_name", FieldType::String)).is_nullable(false),
            Field::from(("target_replicaset_name", FieldType::String)).is_nullable(true),
        ]
    }

    #[inline]
    pub fn initial_distribution_for(tier: &Tier, replicaset_name: &str) -> Self {
        Self {
            tier_name: SmolStr::new(&tier.name),
            bucket_id_start: BUCKET_ID_MIN,
            bucket_id_end: tier.bucket_count,
            state: SmolStr::new("active"),
            current_replicaset_name: SmolStr::new(replicaset_name),
            target_replicaset_name: None,
        }
    }
}

impl std::fmt::Display for BucketRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "BucketRecord(")?;
        write!(f, "{}, ", self.tier_name)?;
        if self.bucket_id_start == self.bucket_id_end {
            write!(f, "{}, ", self.bucket_id_start)?;
        } else {
            write!(f, "{}..{}, ", self.bucket_id_start, self.bucket_id_end)?;
        }
        write!(f, "{}, ", self.state)?;
        if let Some(target_replicaset_name) = &self.target_replicaset_name {
            write!(
                f,
                "{} -> {}",
                self.current_replicaset_name, target_replicaset_name
            )?;
        } else {
            write!(f, "{}", self.current_replicaset_name)?;
        }

        write!(f, ")")?;

        Ok(())
    }
}

impl std::fmt::Debug for BucketRecord {
    #[inline(always)]
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(f, "{self}")
    }
}

////////////////////////////////////////////////////////////////////////////////
// Buckets
////////////////////////////////////////////////////////////////////////////////

/// A struct for accessing `_pico_bucket` system table contents.
#[derive(Debug, Clone)]
pub struct Buckets {
    pub space: Space,
    pub index_primary: Index,
}

impl SystemTable for Buckets {
    const TABLE_NAME: &'static str = "_pico_bucket";
    const TABLE_ID: SpaceId = 533;

    fn format() -> Vec<tarantool::space::Field> {
        BucketRecord::format()
    }

    fn index_definitions() -> Vec<IndexDef> {
        vec![IndexDef {
            table_id: Self::TABLE_ID,
            // Primary index
            id: 0,
            name: "_pico_bucket_index_primary".into(),
            ty: IndexType::Tree,
            opts: vec![IndexOption::Unique(true)],
            parts: vec![
                Part::from(("tier_name", IndexFieldType::String)).is_nullable(false),
                Part::from(("bucket_id_start", IndexFieldType::Unsigned)).is_nullable(false),
            ],
            operable: true,
            // This means the local schema is already up to date and main loop doesn't need to do anything
            schema_version: INITIAL_SCHEMA_VERSION,
        }]
    }
}

impl Buckets {
    pub fn new() -> tarantool::Result<Self> {
        let space = Space::builder(Self::TABLE_NAME)
            .id(Self::TABLE_ID)
            .space_type(SpaceType::DataLocal)
            .format(Self::format())
            .if_not_exists(true)
            .create()?;

        let index_primary = space
            .index_builder("_pico_bucket_index_primary")
            .unique(true)
            .part("tier_name")
            .part("bucket_id_start")
            .if_not_exists(true)
            .create()?;

        Ok(Self {
            space,
            index_primary,
        })
    }
}

impl ToEntryIter<MP_SERDE> for Buckets {
    type Entry = BucketRecord;

    #[inline(always)]
    fn index_iter(&self) -> tarantool::Result<IndexIterator> {
        self.space.select(IteratorType::All, &())
    }
}
