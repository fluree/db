//! Whether a cache may name one of a table's files by its path alone.
//!
//! Every cache of a table's files (the parsed metadata, a snapshot's file
//! list, Parquet bytes and footers, manifest-list totals) is looked up by the
//! file's location. That is safe only when the location names one content for
//! good. Iceberg files are immutable while their table lives, but a path is not
//! unique across tables: a table deleted and written again at the same
//! location reuses names for different bytes. The Hadoop layout always does
//! (its metadata files are `v1.metadata.json`, `v2.metadata.json`, … in every
//! table), and so does any writer whose data files carry no random part.
//!
//! A name that carries a UUID is unique by construction. Catalogs write
//! metadata as `<version>-<uuid>.metadata.json`, and the common writers put one
//! in every manifest list, manifest and data file name. Such a name identifies
//! its content and keys a cache on its own, as it always has. Any other name
//! keys a cache only together with something that identifies the content:
//!
//! - a file a table lists (a data file, a manifest list) by its path *within
//!   that table*, the table's `table-uuid` (the spec keeps a path immutable
//!   for the life of one table, and a table written again gets a new UUID);
//!   see [`TableFileKey`];
//! - the metadata file itself by a digest of its bytes, which `fluree-db-api`
//!   takes when it reads the file.

/// Whether the file name at the end of `path` carries a UUID
/// (`xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`, hex digits of either case), and so
/// names one content for good.
pub fn name_is_unique(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path);
    carries_uuid(name.as_bytes())
}

fn carries_uuid(name: &[u8]) -> bool {
    const LEN: usize = 36;
    const DASHES: [usize; 4] = [8, 13, 18, 23];
    name.windows(LEN).any(|w| {
        w.iter().enumerate().all(|(i, b)| {
            if DASHES.contains(&i) {
                *b == b'-'
            } else {
                b.is_ascii_hexdigit()
            }
        })
    })
}

/// What a cache of a table's files keys one file by, when it may keep it: the
/// path alone when the name is unique ([`name_is_unique`]), else the path
/// within the table whose snapshot lists it. A file whose name is not unique,
/// read without knowing its table, has no key and is not kept.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TableFileKey<'a> {
    /// The path, whose name is unique by construction.
    Name(&'a str),
    /// The path and the `table-uuid` of the table that lists it, joined by a
    /// unit separator (which neither contains).
    InTable(String),
}

impl<'a> TableFileKey<'a> {
    /// The key for `path`, listed by the table whose `table-uuid` is `table`.
    pub fn of(path: &'a str, table: Option<&str>) -> Option<Self> {
        if name_is_unique(path) {
            return Some(Self::Name(path));
        }
        table
            .filter(|t| !t.is_empty())
            .map(|t| Self::InTable(format!("{path}\u{1f}{t}")))
    }

    /// The key as a string.
    pub fn as_str(&self) -> &str {
        match self {
            Self::Name(path) => path,
            Self::InTable(key) => key,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_carrying_a_uuid_are_unique() {
        for unique in [
            "s3://b/t/metadata/00001-0052ed42-0633-484e-868a-a2ff5ccae9ab.metadata.json",
            "s3://b/t/metadata/00001-0052ED42-0633-484E-868A-A2FF5CCAE9AB.gz.metadata.json",
            "s3://b/t/metadata/snap-4694811788682220522-0-04a19799-3782-4e94-86ab-2fad4579b3ba.avro",
            "s3://b/t/metadata/04a19799-3782-4e94-86ab-2fad4579b3ba-m0.avro",
            "file:///w/t/data/00000-0-04a19799-3782-4e94-86ab-2fad4579b3ba-00001.parquet",
            "04a19799-3782-4e94-86ab-2fad4579b3ba.parquet",
        ] {
            assert!(name_is_unique(unique), "{unique}");
        }
    }

    #[test]
    fn names_without_a_uuid_are_not() {
        for reused in [
            "file:///w/db/people/metadata/v1.metadata.json",
            "s3://b/t/metadata/v1782390319.metadata.json",
            "s3://b/t/metadata/00001.metadata.json",
            "s3://b/t/metadata/00001-abc.metadata.json",
            "s3://b/t/data/part-00000.parquet",
            "s3://b/t/data/test-00000.parquet",
            // A UUID in a directory does not make the file name unique.
            "s3://b/04a19799-3782-4e94-86ab-2fad4579b3ba/data/part-00000.parquet",
            // One digit short, and a non-hex digit.
            "s3://b/t/data/04a19799-3782-4e94-86ab-2fad4579b3b.parquet",
            "s3://b/t/data/04a19799-3782-4e94-86ab-2fad4579b3bg.parquet",
        ] {
            assert!(!name_is_unique(reused), "{reused}");
        }
    }

    #[test]
    fn a_reused_name_is_keyed_within_its_table_or_not_at_all() {
        let unique = "s3://b/t/data/04a19799-3782-4e94-86ab-2fad4579b3ba.parquet";
        assert_eq!(
            TableFileKey::of(unique, None),
            Some(TableFileKey::Name(unique))
        );
        assert_eq!(
            TableFileKey::of(unique, Some("u1")).map(|k| k.as_str().to_string()),
            Some(unique.to_string()),
            "a unique name keeps the key it always had"
        );
        let reused = "s3://b/t/data/part-00000.parquet";
        assert_eq!(TableFileKey::of(reused, None), None);
        assert_eq!(TableFileKey::of(reused, Some("")), None);
        let a = TableFileKey::of(reused, Some("table-a")).unwrap();
        let b = TableFileKey::of(reused, Some("table-b")).unwrap();
        assert_ne!(a, b, "two tables never share a key for one path");
        assert_ne!(a.as_str(), reused);
    }
}
