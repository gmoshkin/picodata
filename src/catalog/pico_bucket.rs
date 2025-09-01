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
use tarantool::index::IndexId;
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

/// The first bucket_id
pub const BUCKET_ID_MIN: u64 = 1;
/// Column name in which sharded tables store the bucket_id by default.
pub const DEFAULT_BUCKET_ID_COLUMN_NAME: &'static str = "bucket_id";
/// Index by bucket id is always at index 1
pub const SHARDED_TABLE_BUCKET_ID_INDEX: IndexId = 1;

////////////////////////////////////////////////////////////////////////////////
// BucketRecord
////////////////////////////////////////////////////////////////////////////////

// TODO: docs
#[derive(Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BucketRecord {
    pub tier_name: SmolStr,
    /// Id of first bucket in the range.
    pub bucket_id_start: u64,
    /// Id of last bucket in the range.
    pub bucket_id_end: u64,
    pub state: BucketState,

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

    #[inline(always)]
    pub fn bucket_ids(&self) -> std::ops::RangeInclusive<u64> {
        self.bucket_id_start..=self.bucket_id_end
    }

    /// Mark this range as being vacant, i.e. not belonging to any replicaset.
    #[inline(always)]
    pub fn make_vacant(&mut self) {
        self.state = BucketState::Vacant;
    }

    /// Check if this range is vacant, i.e. doesn't belong to any replicaset.
    #[inline(always)]
    pub fn is_vacant(&self) -> bool {
        matches!(self.state, BucketState::Vacant)
    }

    #[inline(always)]
    pub fn is_copying(&self) -> bool {
        matches!(self.state, BucketState::Copying)
    }

    #[inline(always)]
    pub fn is_copied(&self) -> bool {
        matches!(self.state, BucketState::Copied)
    }

    #[inline]
    pub fn can_read_on(&self, replicaset_name: &str) -> bool {
        self.current_replicaset_name == replicaset_name
            && matches!(
                self.state,
                BucketState::Active | BucketState::Copied | BucketState::Copying
            )
    }

    #[inline]
    pub fn can_write_on(&self, replicaset_name: &str) -> bool {
        self.current_replicaset_name == replicaset_name && matches!(self.state, BucketState::Active)
    }

    #[inline]
    pub fn is_transfering_to_or_from(&self, replicaset_name: &str) -> bool {
        matches!(self.state, BucketState::Copying | BucketState::Copied)
            && (self.current_replicaset_name == replicaset_name
                || self.target_replicaset_name.as_deref() == Some(replicaset_name))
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
            state: BucketState::Active,
            current_replicaset_name: SmolStr::new(replicaset_name),
            target_replicaset_name: None,
        }
    }
}

impl std::fmt::Display for BucketRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        // write!(f, "BucketRecord(")?;
        write!(f, "(")?;
        // write!(f, "{}, ", self.tier_name)?;
        if self.bucket_id_start == self.bucket_id_end {
            write!(f, "{}, ", self.bucket_id_start)?;
        } else {
            write!(f, "{}..{}, ", self.bucket_id_start, self.bucket_id_end)?;
        }
        write!(f, "{}, ", self.state.as_str())?;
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
// BucketState
////////////////////////////////////////////////////////////////////////////////

#[derive(Debug, Default, Clone, PartialEq, Eq, Hash)]
pub enum BucketState {
    Active,
    Copying,
    // TODO rename to `Duplicated`? `Replicated`?
    Copied,
    AbortingCopy,
    #[default]
    Vacant,
    Unknown(SmolStr),
}

impl BucketState {
    pub fn as_str(&self) -> &str {
        match self {
            BucketState::Active => "active",
            BucketState::Copying => "copying",
            BucketState::Copied => "copied",
            BucketState::AbortingCopy => "aborting-copy",
            BucketState::Vacant => "vacant",
            BucketState::Unknown(s) => &s,
        }
    }
}

impl From<BucketState> for SmolStr {
    fn from(state: BucketState) -> Self {
        match state {
            BucketState::Active => SmolStr::new_static("active"),
            BucketState::Copying => SmolStr::new_static("copying"),
            BucketState::Copied => SmolStr::new_static("copied"),
            BucketState::AbortingCopy => SmolStr::new_static("aborting-copy"),
            BucketState::Vacant => SmolStr::new_static("vacant"),
            BucketState::Unknown(s) => s,
        }
    }
}

impl std::str::FromStr for BucketState {
    type Err = std::convert::Infallible;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let res = match s {
            "active" => Self::Active,
            "copying" => Self::Copying,
            "copied" => Self::Copied,
            "aborting-copy" => Self::AbortingCopy,
            "vacant" => Self::Vacant,
            unknown => Self::Unknown(unknown.into()),
        };
        Ok(res)
    }
}

impl serde::Serialize for BucketState {
    #[inline]
    fn serialize<S>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> serde::Deserialize<'de> for BucketState {
    #[inline]
    fn deserialize<D>(deserializer: D) -> ::std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        deserializer.deserialize_str(tarantool::define_str_enum::FromStrVisitor::<Self>::default())
    }
}

////////////////////////////////////////////////////////////////////////////////
// PicoBucket
////////////////////////////////////////////////////////////////////////////////

/// A struct for accessing `_pico_bucket` system table contents.
#[derive(Debug, Clone)]
pub struct PicoBucket {
    pub space: Space,
    pub index_primary: Index,
}

impl SystemTable for PicoBucket {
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

impl PicoBucket {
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

impl ToEntryIter<MP_SERDE> for PicoBucket {
    type Entry = BucketRecord;

    #[inline(always)]
    fn index_iter(&self) -> tarantool::Result<IndexIterator> {
        self.space.select(IteratorType::All, &())
    }
}

/// Returns the index of last primary key part + 1.
pub fn index_of_bucket_id_column(
    primary_index_def: &IndexDef,
    format: &[tarantool::space::Field],
) -> u32 {
    let mut last_pk_part_index = 0;
    for part in &primary_index_def.parts {
        let name = &part.field;
        let field_index = format.iter().zip(0..).find(|(f, _)| f.name == *name);
        let Some((_, index)) = field_index else {
            crate::warn_or_panic!("invalid primary key part: field '{name}' not found");
            continue;
        };
        last_pk_part_index = last_pk_part_index.max(index);
    }

    (last_pk_part_index + 1) as _
}
