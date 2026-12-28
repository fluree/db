//! What the caches of a table's metadata, and of everything derived from it,
//! are keyed by.
//!
//! The parsed [`TableMetadata`], a snapshot's file list and the `COUNT(*)`
//! manifest stats are kept in memory and on disk, and a later read is served
//! from them without reading the table. That is sound only when the key
//! identifies the content of the metadata file, not just its location. A
//! catalog writes each metadata version under a new name
//! (`<version>-<uuid>.metadata.json`), so there the location is enough, and
//! these caches are keyed by it as they always were. A path-based (Hadoop
//! layout) table names its versions `v1.metadata.json`, `v2.metadata.json`, …,
//! and a table deleted and written again at the same location starts again at
//! `v1.metadata.json`: keyed by location, the new table would be read through
//! the old one's schema and file list.
//!
//! A [`MetadataKey`] can only be made from what identifies the content, so a
//! cache cannot be keyed by a reused name by mistake:
//!
//! - [`MetadataKey::by_name`]: the location alone, only when its name is unique
//!   by construction ([`fluree_db_iceberg::name_is_unique`]). No I/O.
//! - [`MetadataKey::of_bytes`]: the location and a digest of the bytes read
//!   from it. A table whose metadata name is not unique pays this one read on
//!   every resolution; the parse is still skipped on a hit.
//! - [`MetadataKey::of_metadata`]: the location and the metadata's own identity
//!   (`table-uuid`, `last-updated-ms`, …), for metadata a catalog returned
//!   inline with no bytes to digest.
//! - [`MetadataKey::restore`]: a key a pointer cache recorded when it resolved
//!   the location. A pointer is a bounded-staleness cache (it is how a later
//!   read skips resolving the location at all), and it records the content it
//!   saw, so a reused name never makes it serve another content.

use std::borrow::Cow;

use fluree_db_iceberg::metadata::TableMetadata;

/// The identity of one table-metadata file's content. See the module doc.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct MetadataKey {
    location: String,
    /// `None` when the location's name is unique; otherwise what identifies
    /// the content read there.
    content: Option<String>,
}

impl MetadataKey {
    /// The key of the metadata at `location` when its name alone identifies
    /// its content; `None` when the content has to be read to be identified.
    pub(crate) fn by_name(location: &str) -> Option<Self> {
        fluree_db_iceberg::name_is_unique(location).then(|| Self {
            location: location.to_string(),
            content: None,
        })
    }

    /// The key of `bytes`, read from `location`.
    pub(crate) fn of_bytes(location: &str, bytes: &[u8]) -> Self {
        Self::by_name(location).unwrap_or_else(|| Self {
            location: location.to_string(),
            content: Some(format!(
                "xxh64={:016x};len={}",
                xxhash_rust::xxh64::xxh64(bytes, 0),
                bytes.len()
            )),
        })
    }

    /// The key of `metadata`, which a catalog returned for `location` without
    /// its bytes. A table's every commit writes a new metadata file and stamps
    /// it with its `last-updated-ms` (the spec has writers update it just
    /// before writing), and a table written again gets a new `table-uuid`.
    pub(crate) fn of_metadata(location: &str, metadata: &TableMetadata) -> Self {
        Self::by_name(location).unwrap_or_else(|| Self {
            location: location.to_string(),
            content: Some(format!(
                "table={};updated={};seq={};snapshot={}",
                metadata.table_uuid.as_deref().unwrap_or("-"),
                metadata.last_updated_ms,
                metadata.last_sequence_number,
                metadata
                    .current_snapshot_id
                    .map_or_else(|| "-".to_string(), |id| id.to_string()),
            )),
        })
    }

    /// A key a pointer cache recorded: `content` as [`Self::content`]
    /// returned it. `None` when it recorded no content for a name that is not
    /// unique (an entry written before contents were recorded), which then
    /// identifies nothing.
    pub(crate) fn restore(location: String, content: Option<String>) -> Option<Self> {
        match content {
            Some(content) => Some(Self {
                location,
                content: Some(content),
            }),
            None => Self::by_name(&location),
        }
    }

    /// The metadata file's location.
    pub(crate) fn location(&self) -> &str {
        &self.location
    }

    /// What identifies the content beyond the location, for a pointer cache
    /// to record ([`Self::restore`]): `None` when the name is unique.
    pub(crate) fn content(&self) -> Option<&str> {
        self.content.as_deref()
    }

    /// The cache key: the location when its name is unique (the key these
    /// caches have always used, so their entries stay warm), else the
    /// location qualified by the content.
    pub(crate) fn as_key(&self) -> Cow<'_, str> {
        match &self.content {
            None => Cow::Borrowed(&self.location),
            Some(content) => Cow::Owned(format!("{}#content={content}", self.location)),
        }
    }

    /// A key for tests that need one without a real location or bytes.
    #[cfg(test)]
    pub(crate) fn for_test(location: &str) -> Self {
        Self::of_bytes(location, location.as_bytes())
    }
}

/// The key of one snapshot's derived layers (its file list, its `COUNT(*)`
/// manifest stats): the metadata's key, plus the snapshot when it is not the
/// current one, so a historical pin warms like the current snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct SnapshotFilesKey(String);

impl SnapshotFilesKey {
    pub(crate) fn new(metadata: &MetadataKey, snapshot_id: Option<i64>) -> Self {
        let key = metadata.as_key();
        Self(match snapshot_id {
            None => key.into_owned(),
            Some(id) => format!("{key}#snapshot={id}"),
        })
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNIQUE: &str =
        "s3://b/t/metadata/00001-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json";
    const REUSED: &str = "file:///w/db/people/metadata/v1.metadata.json";

    #[test]
    fn a_unique_name_keys_by_its_location_alone() {
        let key = MetadataKey::by_name(UNIQUE).expect("unique");
        assert_eq!(key.as_key(), UNIQUE, "the key these caches always had");
        assert_eq!(key.content(), None);
        assert_eq!(MetadataKey::of_bytes(UNIQUE, b"anything"), key);
        assert_eq!(
            SnapshotFilesKey::new(&key, None).as_str(),
            UNIQUE,
            "a current snapshot's files keep their key"
        );
        assert_eq!(
            SnapshotFilesKey::new(&key, Some(7)).as_str(),
            format!("{UNIQUE}#snapshot=7")
        );
    }

    #[test]
    fn a_reused_name_keys_by_its_content() {
        assert!(MetadataKey::by_name(REUSED).is_none());
        let old = MetadataKey::of_bytes(REUSED, br#"{"table-uuid":"a"}"#);
        let new = MetadataKey::of_bytes(REUSED, br#"{"table-uuid":"b"}"#);
        assert_ne!(old, new, "the table written again at the same location");
        assert_ne!(old.as_key(), new.as_key());
        assert_ne!(
            SnapshotFilesKey::new(&old, None),
            SnapshotFilesKey::new(&new, None)
        );
        assert_eq!(old, MetadataKey::of_bytes(REUSED, br#"{"table-uuid":"a"}"#));
        assert_eq!(old.location(), REUSED);
    }

    #[test]
    fn a_pointer_restores_only_a_key_that_identifies_content() {
        let key = MetadataKey::of_bytes(REUSED, b"v1 of table a");
        let restored = MetadataKey::restore(REUSED.to_string(), key.content().map(str::to_string));
        assert_eq!(restored, Some(key));
        assert_eq!(
            MetadataKey::restore(REUSED.to_string(), None),
            None,
            "a pointer that recorded no content names nothing for a reused name"
        );
        assert_eq!(
            MetadataKey::restore(UNIQUE.to_string(), None),
            MetadataKey::by_name(UNIQUE)
        );
    }

    #[test]
    fn inline_metadata_is_keyed_by_its_table_and_commit() {
        let metadata = |uuid: &str, updated: i64| {
            TableMetadata::from_json(
                serde_json::json!({
                    "format-version": 2,
                    "table-uuid": uuid,
                    "location": "file:///w/db/people",
                    "last-sequence-number": 1,
                    "last-updated-ms": updated,
                    "last-column-id": 1,
                    "current-schema-id": 0,
                    "schemas": [{"type": "struct", "schema-id": 0, "fields": []}],
                    "default-spec-id": 0,
                    "partition-specs": [{"spec-id": 0, "fields": []}],
                    "last-partition-id": 999,
                    "default-sort-order-id": 0,
                    "sort-orders": [{"order-id": 0, "fields": []}],
                })
                .to_string()
                .as_bytes(),
            )
            .unwrap()
        };
        let a = MetadataKey::of_metadata(REUSED, &metadata("a", 1));
        assert_ne!(a, MetadataKey::of_metadata(REUSED, &metadata("b", 1)));
        assert_ne!(a, MetadataKey::of_metadata(REUSED, &metadata("a", 2)));
        assert_eq!(a, MetadataKey::of_metadata(REUSED, &metadata("a", 1)));
        assert_eq!(
            MetadataKey::of_metadata(UNIQUE, &metadata("a", 1)),
            MetadataKey::by_name(UNIQUE).unwrap()
        );
    }
}
