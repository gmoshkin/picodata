use tarantool::space::FieldType;
use tarantool::space::Space;
use tarantool::space::SpaceId;
use tarantool::space::SpaceType;
use tarantool::space::Field;
use tarantool::index::Index;
use tarantool::index::IndexType;
use tarantool::tuple::Encode;
use crate::schema::INITIAL_SCHEMA_VERSION;
use crate::schema::IndexDef;
use crate::schema::IndexOption;
use crate::storage::SystemTable;
use tarantool::index::FieldType as IndexFieldType;
use tarantool::index::Part;
use smol_str::SmolStr;
use serde::Serialize;
use serde::Deserialize;

////////////////////////////////////////////////////////////////////////////////
// Buckets
////////////////////////////////////////////////////////////////////////////////

#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct BucketRecord {
    pub tier_name: SmolStr,
    pub bucket_id: u64,
}

impl Encode for BucketRecord {}

impl BucketRecord {
    /// Format of the `_pico_bucket` global table.
    #[inline(always)]
    pub fn format() -> Vec<::tarantool::space::Field> {
        vec![
            Field::from(("tier_name", FieldType::String)).is_nullable(false),
            Field::from(("bucket_id", FieldType::Unsigned)).is_nullable(false),
        ]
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
        vec![
            IndexDef {
                table_id: Self::TABLE_ID,
                // Primary index
                id: 0,
                name: "_pico_bucket_index_primary".into(),
                ty: IndexType::Tree,
                opts: vec![IndexOption::Unique(true)],
                parts: vec![
                    Part::from(("tier_name", IndexFieldType::String)).is_nullable(false),
                    Part::from(("bucket_id", IndexFieldType::Unsigned)).is_nullable(false),
                ],
                operable: true,
                // This means the local schema is already up to date and main loop doesn't need to do anything
                schema_version: INITIAL_SCHEMA_VERSION,
            },
        ]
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
            .part("bucket_id")
            .if_not_exists(true)
            .create()?;

        Ok(Self {
            space,
            index_primary,
        })
    }
}
