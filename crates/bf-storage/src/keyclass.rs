//! Which keys are catalog metadata, as opposed to data. Benchmarks use it to give metadata a
//! different injected latency (standing in for a metadata database, DuckLake-style); a future
//! catalog backend would route the same keys.

/// Namespace subdirectories that hold metadata: WAL commit records (small entries inline, large
/// ones point into `wal-data/`), manifests, indexer leases and build records, settings, and
/// branch records. `wal-data/`, `segments/`, and `slabs/` are data.
const METADATA_DIRS: &[&str] = &[
    "wal",
    "manifest",
    "manifest-latest",
    "indexer",
    "metadata",
    "branch-commits",
    "branch-pins",
];

/// Namespace subdirectories that hold only data.
const DATA_DIRS: &[&str] = &["wal-data", "segments", "slabs"];

/// Whether `key` (an object key or listing prefix) is under a data-only namespace directory.
pub(crate) fn is_data_key(key: &str) -> bool {
    !is_metadata_key(key)
        && key
            .split('/')
            .collect::<Vec<_>>()
            .windows(3)
            .any(|w| w[0] == "ns" && !w[1].is_empty() && DATA_DIRS.contains(&w[2]))
}

/// Whether `key` (an object key or a listing prefix, with or without a deployment prefix) names
/// metadata. Keys under `_system/` and the deployment marker are metadata. A prefix too short to
/// classify (`ns/<name>/`) counts as data.
pub fn is_metadata_key(key: &str) -> bool {
    let parts: Vec<&str> = key.split('/').collect();
    if parts.contains(&"_system") || parts.last() == Some(&"blowfish.json") {
        return true;
    }
    parts
        .windows(3)
        .any(|w| w[0] == "ns" && !w[1].is_empty() && METADATA_DIRS.contains(&w[2]))
}

#[cfg(test)]
mod tests {
    use super::is_metadata_key;

    #[test]
    fn classifies_keys_and_prefixes() {
        for key in [
            "ns/a/wal/00000000000000000001.wal",
            "ns/a/wal/",
            "ns/a/manifest/00000000000000000003.json",
            "ns/a/manifest-latest",
            "ns/a/indexer/00000000000000000001.json",
            "ns/a/metadata/x",
            "ns/a/branch-commits/x.json",
            "projects/p/ns/a/wal/00000000000000000001.wal",
            "_system/format/1",
            "deployment/_system/keys",
            "blowfish.json",
        ] {
            assert!(is_metadata_key(key), "{key}");
        }
        for key in [
            "ns/a/wal-data/00000000000000000001-x.wal",
            "ns/a/segments/01J/docs.bfc",
            "ns/a/slabs/slab-1",
            "ns/a/",
            "ns/wal/segments/x",
        ] {
            assert!(!is_metadata_key(key), "{key}");
        }
    }
}
