//! Saving the metadata catalog to the bucket, and loading metadata from the bucket into the
//! catalog.
//!
//! A snapshot is every catalog row of the deployment at one moment, in two objects under
//! `_catalog/snapshots/<id>/`: `rows.jsonl.zst` (one JSON object per row, zstd-compressed), then
//! `snapshot.json`, which is written last and so marks the snapshot complete. Snapshots live under
//! their own prefix, never at the keys the metadata uses, so a server running without a catalog
//! never mistakes a saved copy for live metadata. Keys are saved relative to the storage prefix, so
//! a snapshot can be loaded into a bucket at another prefix.
//!
//! Loading has two sources: a snapshot, or the metadata a server without a catalog wrote at its
//! own keys (the bucket layout), which migrates such a deployment to a catalog.
use crate::catalog::RawRow;
use crate::{Error, HEADER, MAGIC, Storage, is_metadata_key};
use base64::Engine as _;
use bytes::Bytes;
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use object_store::path::Path;
use object_store::{ObjectStoreExt, PutMode, PutOptions};
use serde::{Deserialize, Serialize};
use sha2::Digest;
use std::io::Write;
use uuid::Uuid;

/// Version of the snapshot layout. A reader refuses a newer one.
pub const SNAPSHOT_FORMAT: u32 = 1;
const SNAPSHOTS: &str = "_catalog/snapshots";
const PAIRING: &str = "_system/catalog-pairing";

/// A complete snapshot's description (its `snapshot.json`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CatalogSnapshot {
    /// Sorts by creation time: `<UTC timestamp>-<random suffix>`.
    pub id: String,
    pub format: u32,
    pub created_at: DateTime<Utc>,
    /// The deployment (storage URL) the snapshot was taken from.
    pub source: String,
    /// The bucket-catalog pairing ID the snapshot holds.
    pub pairing: Option<String>,
    pub rows: u64,
    pub namespaces: u64,
    /// Size and SHA-256 (hex) of `rows.jsonl.zst`.
    pub bytes: u64,
    pub sha256: String,
}

/// Where [`Storage::import_catalog`] reads metadata from.
#[derive(Debug, Clone)]
pub enum ImportSource {
    /// A snapshot by ID, or `latest`.
    Snapshot(String),
    /// The metadata objects a server without a catalog wrote to the bucket.
    BucketLayout,
}

/// What [`Storage::import_catalog`] loaded.
#[derive(Debug, Clone, Serialize)]
pub struct ImportReport {
    pub source: String,
    pub rows: u64,
    pub namespaces: u64,
    /// Whether the catalog held namespaces that the import replaced (`--replace`).
    pub replaced: bool,
    pub pairing: String,
}

#[derive(Serialize, Deserialize)]
struct SavedRow {
    key: String,
    value: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    write_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wal_fp: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    wal_tombstone: Option<bool>,
    last_modified: DateTime<Utc>,
}

/// Rows that are not worth keeping: startup probe objects (one per start, never read again) and
/// the single-writer heartbeat.
fn transient(relative: &str) -> bool {
    relative.starts_with("_system/probe/") || relative == "_system/writer.json"
}

fn namespace_of(relative: &str) -> Option<&str> {
    let mut parts = relative.split('/');
    // `ns/<name>/...`, possibly under a project scope (`projects/<p>/ns/<name>/...`).
    while let Some(part) = parts.next() {
        if part == "ns" {
            return parts.next();
        }
    }
    None
}

fn corrupt(what: &'static str) -> Error {
    Error::Config(what)
}

impl Storage {
    fn full_key(&self, relative: &str) -> String {
        let prefix = self.0.prefix.as_ref();
        if prefix.is_empty() {
            relative.to_string()
        } else {
            format!("{prefix}/{relative}")
        }
    }
    fn relative_key<'a>(&self, full: &'a str) -> &'a str {
        let prefix = self.0.prefix.as_ref();
        if prefix.is_empty() {
            full
        } else {
            full.strip_prefix(prefix)
                .and_then(|k| k.strip_prefix('/'))
                .unwrap_or(full)
        }
    }
    fn bucket_path(&self, relative: &str) -> Path {
        Path::from(self.full_key(relative))
    }

    /// Save every catalog row of this deployment, as of one moment, to a new snapshot in the
    /// bucket. Safe beside running servers.
    pub async fn export_catalog(&self) -> Result<CatalogSnapshot, Error> {
        let catalog = self.0.catalog.clone().ok_or(Error::NoCatalog)?;
        let mut encoder = zstd::stream::Encoder::new(Vec::new(), 3)?;
        let (mut rows, mut namespaces, mut pairing) =
            (0u64, std::collections::BTreeSet::new(), None);
        catalog
            .export_rows(|row| {
                let relative = self.relative_key(&row.key).to_string();
                if transient(&relative) {
                    return Ok(());
                }
                if relative == PAIRING {
                    pairing = Some(String::from_utf8_lossy(&row.value).into_owned());
                }
                if let Some(ns) = namespace_of(&relative) {
                    namespaces.insert(ns.to_string());
                }
                let saved = SavedRow {
                    key: relative,
                    value: base64::engine::general_purpose::STANDARD.encode(&row.value),
                    write_id: row.write_id,
                    wal_fp: row.wal_fp,
                    wal_tombstone: row.wal_tombstone,
                    last_modified: row.last_modified,
                };
                serde_json::to_writer(&mut encoder, &saved).map_err(|_| corrupt("row encoding"))?;
                encoder.write_all(b"\n")?;
                rows += 1;
                Ok(())
            })
            .await?;
        let compressed = Bytes::from(encoder.finish()?);
        let created_at = Utc::now();
        let id = format!(
            "{}-{}",
            created_at.format("%Y%m%dT%H%M%S%.3fZ"),
            &Uuid::new_v4().simple().to_string()[..8]
        );
        let snapshot = CatalogSnapshot {
            id: id.clone(),
            format: SNAPSHOT_FORMAT,
            created_at,
            source: catalog.deployment().to_string(),
            pairing,
            rows,
            namespaces: namespaces.len() as u64,
            bytes: compressed.len() as u64,
            sha256: hex(&sha2::Sha256::digest(&compressed)),
        };
        let create = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        let dir = format!("{SNAPSHOTS}/{id}");
        self.writable()?;
        self.0
            .bucket
            .put_opts(
                &self.bucket_path(&format!("{dir}/rows.jsonl.zst")),
                compressed.into(),
                create.clone(),
            )
            .await?;
        let description =
            serde_json::to_vec_pretty(&snapshot).map_err(|_| corrupt("snapshot encoding"))?;
        self.0
            .bucket
            .put_opts(
                &self.bucket_path(&format!("{dir}/snapshot.json")),
                description.into(),
                create,
            )
            .await?;
        Ok(snapshot)
    }

    /// Complete snapshots in the bucket, oldest first.
    pub async fn catalog_snapshots(&self) -> Result<Vec<CatalogSnapshot>, Error> {
        let listed: Vec<_> = self
            .0
            .bucket
            .list(Some(&self.bucket_path(SNAPSHOTS)))
            .try_collect()
            .await?;
        let mut snapshots = vec![];
        for object in listed {
            if object.location.filename() != Some("snapshot.json") {
                continue;
            }
            let bytes = self.0.bucket.get(&object.location).await?.bytes().await?;
            snapshots.push(
                serde_json::from_slice::<CatalogSnapshot>(&bytes)
                    .map_err(|_| corrupt("a catalog snapshot description is corrupt"))?,
            );
        }
        snapshots.sort_by(|a, b| a.id.cmp(&b.id));
        Ok(snapshots)
    }

    async fn snapshot_rows(&self, id: &str) -> Result<(CatalogSnapshot, Vec<RawRow>), Error> {
        let id = if id == "latest" {
            self.catalog_snapshots()
                .await?
                .pop()
                .ok_or(Error::Config("the bucket holds no catalog snapshot"))?
                .id
        } else {
            id.to_string()
        };
        if id.contains('/') {
            return Err(Error::Config("invalid snapshot ID"));
        }
        let dir = format!("{SNAPSHOTS}/{id}");
        let description = match self
            .0
            .bucket
            .get(&self.bucket_path(&format!("{dir}/snapshot.json")))
            .await
        {
            Ok(found) => found.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => {
                return Err(Error::Config("no complete catalog snapshot with that ID"));
            }
            Err(e) => return Err(e.into()),
        };
        let snapshot: CatalogSnapshot = serde_json::from_slice(&description)
            .map_err(|_| corrupt("catalog snapshot description is corrupt"))?;
        if snapshot.format > SNAPSHOT_FORMAT {
            return Err(Error::Config(
                "the catalog snapshot is in a newer format; upgrade blowfish",
            ));
        }
        let compressed = self
            .0
            .bucket
            .get(&self.bucket_path(&format!("{dir}/rows.jsonl.zst")))
            .await?
            .bytes()
            .await?;
        if compressed.len() as u64 != snapshot.bytes
            || hex(&sha2::Sha256::digest(&compressed)) != snapshot.sha256
        {
            return Err(Error::Config(
                "catalog snapshot rows do not match their checksum",
            ));
        }
        let json = zstd::decode_all(compressed.as_ref())?;
        let mut rows = Vec::with_capacity(snapshot.rows as usize);
        for line in json.split(|b| *b == b'\n').filter(|l| !l.is_empty()) {
            let saved: SavedRow = serde_json::from_slice(line)
                .map_err(|_| corrupt("catalog snapshot row is corrupt"))?;
            rows.push(RawRow {
                key: self.full_key(&saved.key),
                value: base64::engine::general_purpose::STANDARD
                    .decode(saved.value)
                    .map_err(|_| corrupt("catalog snapshot row is corrupt"))?,
                write_id: saved.write_id,
                wal_fp: saved.wal_fp,
                wal_tombstone: saved.wal_tombstone,
                last_modified: saved.last_modified,
            });
        }
        if rows.len() as u64 != snapshot.rows {
            return Err(Error::Config(
                "catalog snapshot row count does not match its description",
            ));
        }
        Ok((snapshot, rows))
    }

    /// The metadata objects a server without a catalog wrote at their own keys.
    async fn bucket_layout_rows(&self) -> Result<Vec<RawRow>, Error> {
        let root = (!self.0.prefix.as_ref().is_empty()).then(|| self.0.prefix.clone());
        let listed: Vec<_> = self.0.bucket.list(root.as_ref()).try_collect().await?;
        let wanted: Vec<_> = listed
            .into_iter()
            .filter(|o| {
                let relative = self.relative_key(o.location.as_ref());
                is_metadata_key(relative)
                    && !transient(relative)
                    && relative != PAIRING
                    && !relative.starts_with(&format!("{SNAPSHOTS}/"))
            })
            .collect();
        futures::stream::iter(wanted)
            .map(|object| async move {
                let value = self.0.bucket.get(&object.location).await?.bytes().await?;
                let write_id = (value.len() >= HEADER && value.starts_with(MAGIC))
                    .then(|| Uuid::from_slice(&value[MAGIC.len()..HEADER]).ok())
                    .flatten();
                Ok::<_, Error>(RawRow {
                    key: object.location.to_string(),
                    value: value.to_vec(),
                    write_id,
                    // Effects unknown: a rebasing writer treats these slots as conflicts, which
                    // only matters for one that started before them.
                    wal_fp: None,
                    wal_tombstone: None,
                    last_modified: object.last_modified,
                })
            })
            .buffer_unordered(64)
            .try_collect()
            .await
    }

    /// Load metadata into the catalog, replacing this deployment's rows in one transaction. Stop
    /// every server writing this deployment first. Refuses if the catalog already holds namespaces,
    /// unless `replace`, and refuses a snapshot paired with a different bucket.
    pub async fn import_catalog(
        &self,
        source: ImportSource,
        replace: bool,
    ) -> Result<ImportReport, Error> {
        let catalog = self.0.catalog.clone().ok_or(Error::NoCatalog)?;
        self.writable()?;
        let marker = self.bucket_path("catalog-pairing");
        let in_bucket = match self.0.bucket.get(&marker).await {
            Ok(found) => Some(String::from_utf8_lossy(&found.bytes().await?).into_owned()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(e) => return Err(e.into()),
        };
        let (label, mut rows, pairing) = match &source {
            ImportSource::Snapshot(id) => {
                let (snapshot, rows) = self.snapshot_rows(id).await?;
                let pairing = snapshot
                    .pairing
                    .clone()
                    .ok_or(Error::Config("the catalog snapshot has no pairing ID"))?;
                if in_bucket.as_ref().is_some_and(|b| *b != pairing) {
                    return Err(Error::Config(
                        "the catalog snapshot belongs to a deployment paired with a different bucket",
                    ));
                }
                (format!("snapshot {}", snapshot.id), rows, pairing)
            }
            ImportSource::BucketLayout => {
                let mut rows = self.bucket_layout_rows().await?;
                let pairing = in_bucket
                    .clone()
                    .unwrap_or_else(|| Uuid::new_v4().to_string());
                rows.push(RawRow {
                    key: self.full_key(PAIRING),
                    value: pairing.clone().into_bytes(),
                    write_id: None,
                    wal_fp: None,
                    wal_tombstone: None,
                    last_modified: Utc::now(),
                });
                ("bucket layout".to_string(), rows, pairing)
            }
        };
        rows.sort_by(|a, b| a.key.cmp(&b.key));
        rows.dedup_by(|a, b| a.key == b.key);
        let namespaces = rows
            .iter()
            .filter_map(|r| namespace_of(self.relative_key(&r.key)).map(str::to_string))
            .collect::<std::collections::BTreeSet<_>>()
            .len() as u64;
        let count = rows.len() as u64;
        let replaced = catalog
            .load_rows(rows, self.0.prefix.as_ref(), replace)
            .await?;
        if in_bucket.is_none() {
            let create = PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            };
            match self
                .0
                .bucket
                .put_opts(&marker, pairing.clone().into(), create)
                .await
            {
                Ok(_) | Err(object_store::Error::AlreadyExists { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(ImportReport {
            source: label,
            rows: count,
            namespaces,
            replaced,
            pairing,
        })
    }
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use super::{namespace_of, transient};

    #[test]
    fn namespaces_and_transient_rows() {
        assert_eq!(namespace_of("ns/a/wal/1.wal"), Some("a"));
        assert_eq!(namespace_of("projects/p/ns/b/manifest/1.json"), Some("b"));
        assert_eq!(namespace_of("_system/format/6"), None);
        assert!(transient("_system/probe/x"));
        assert!(transient("_system/writer.json"));
        assert!(!transient("_system/format/6"));
    }
}
