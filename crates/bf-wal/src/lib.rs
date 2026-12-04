//! Versioned, immutable, contiguous WAL slots and extensible namespace manifests.
use bf_storage::{CreateResult, Storage};
use bf_types::{ApiError, AttributeType, DistanceMetric, Document, Id, Schema, validate_namespace};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

mod packed;

/// WAL encoding 1: one version byte followed by zstd-compressed JSON.
pub const FORMAT_VERSION: u8 = 1;
/// WAL encoding 2: as encoding 1, with the vectors of f16 attributes packed as f16 base64
/// (half the bytes, losslessly). Written for large payloads whose every such vector is exactly
/// f16; readers accept both encodings.
pub const PACKED_FORMAT_VERSION: u8 = 2;
/// Current manifest generation. Formats 1 to 4 are accepted only for automatic upgrade (format 3
/// replaced format 2's single `ann_slabs` layout with `ann_tiers`; format 4 added `lineage`).
/// Format 5 allows covering tiers to own a segment's vectors after its ANN objects are retired.
pub const MANIFEST_FORMAT_VERSION: u8 = 5;
/// Current format of a tier's slabs and directory. A tier written in an older one is rebuilt by
/// the automatic recluster.
pub const TIER_FORMAT_VERSION: u32 = 1;
fn tier_format_default() -> u32 {
    1
}

/// `ann_tiers` as written (attribute to tiers), or format 2's `ann_slabs` (attribute to one slab
/// set), read as a base tier: the next publication writes it back as `ann_tiers`.
fn tiers_or_slabs<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> Result<std::collections::BTreeMap<String, Vec<SlabSet>>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Tiers {
        Many(Vec<SlabSet>),
        One(Box<SlabSet>),
    }
    let map = std::collections::BTreeMap::<String, Tiers>::deserialize(d)?;
    Ok(map
        .into_iter()
        .map(|(attr, tiers)| {
            let tiers = match tiers {
                Tiers::Many(list) => list,
                Tiers::One(set) => vec![*set],
            };
            (attr, tiers)
        })
        .filter(|(_, tiers)| !tiers.is_empty())
        .collect())
}

fn manifest_version<'de, D: serde::Deserializer<'de>>(d: D) -> Result<u8, D::Error> {
    let version = u64::deserialize(d)?;
    if !(1..=u64::from(MANIFEST_FORMAT_VERSION)).contains(&version) {
        return Err(serde::de::Error::custom(format!(
            "unsupported manifest format version {version}; this binary supports 1 through {MANIFEST_FORMAT_VERSION}; upgrade blowfish"
        )));
    }
    Ok(version as u8)
}
/// A fully validated, deterministic write batch. Conditions are resolved before persistence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WriteBatch {
    pub upserts: Vec<Document>,
    pub deletes: Vec<Id>,
    pub schema: Schema,
    pub distance_metric: DistanceMetric,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}
/// A slot can group many validated atomic requests, or delete a namespace.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WalEntry {
    pub write_id: Uuid,
    pub committed_at: DateTime<Utc>,
    pub batches: Vec<WriteBatch>,
    #[serde(default)]
    pub tombstone: bool,
}
/// Payloads of at least this size are uploaded as concurrent parts of `WAL_PART` bytes. Below it
/// one PUT is faster: Round W11 timed both on a c7gd.2xlarge in the bucket's region (p50 ms, single
/// vs multipart: 8 MiB 93 vs 176, 10 MiB 114 vs 208, 16 MiB 171 vs 211, 24 MiB 241 vs 219), so the
/// crossover is about 20 MiB. The multipart path pays a create and a complete round trip.
const WAL_MULTIPART_MIN: usize = 20 << 20;
const WAL_PART: usize = 5 << 20;
impl WalEntry {
    /// A new group-commit entry with a stable identity for ambiguous retries.
    pub fn new(batches: Vec<WriteBatch>) -> Self {
        Self {
            write_id: Uuid::new_v4(),
            committed_at: Utc::now(),
            batches,
            tombstone: false,
        }
    }
    /// Serialize with a version header and bounded decompression on reads.
    pub fn encode(&self) -> Result<Vec<u8>, Error> {
        let (json, version) = self.to_json()?;
        encode_payload(&json, version)
    }
    /// The length of `serde_json::to_vec(self)`, counted without building it.
    pub fn json_len(&self) -> u64 {
        packed::json_len(self)
    }
    /// The entry's JSON and the encoding version that reads it back: f16 vectors are packed
    /// when the entry is too large to stay inline and every one of them packs exactly.
    fn to_json(&self) -> Result<(Vec<u8>, u8), Error> {
        if !self.tombstone
            && packed::candidate_bytes(self) > INLINE_PAYLOAD_BYTES
            && let Some(packed) = packed::pack_entry(self)
        {
            return Ok((serde_json::to_vec(&packed)?, PACKED_FORMAT_VERSION));
        }
        Ok((serde_json::to_vec(self)?, FORMAT_VERSION))
    }
    /// Read a supported WAL encoding; corrupt and future versions fail closed.
    pub fn decode(bytes: &[u8]) -> Result<Self, Error> {
        use std::io::Read;
        let version = match bytes.first() {
            Some(v) if *v == FORMAT_VERSION || *v == PACKED_FORMAT_VERSION => *v,
            _ => return Err(Error::Format),
        };
        let mut out = Vec::new();
        zstd::stream::read::Decoder::new(&bytes[1..])?
            .take(1024 * 1024 * 1024 + 1)
            .read_to_end(&mut out)?;
        if out.len() > 1024 * 1024 * 1024 {
            return Err(Error::Format);
        }
        let mut entry: Self = serde_json::from_slice(&out)?;
        if version == PACKED_FORMAT_VERSION {
            packed::unpack_entry(&mut entry)?;
        }
        Ok(entry)
    }
}
/// Payloads decoded at once, across every tail read in the process: each decode holds its whole
/// JSON text and entry, so a few at a time keep the extra memory small and still use the cores.
static DECODERS: std::sync::LazyLock<tokio::sync::Semaphore> = std::sync::LazyLock::new(|| {
    tokio::sync::Semaphore::new(
        std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 4),
    )
});
/// The length `serde_json::to_vec(entry)` would have, without building it.
fn json_len(entry: &WalEntry) -> u64 {
    entry.json_len()
}
/// Outcome of [`Wal::commit_next`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NextCommit {
    /// The entry holds this slot.
    Committed(u64),
    /// An entry committed after the writer's position may change this entry's meaning: catch
    /// up and revalidate.
    Conflict,
}

/// What an entry does to the namespace's schema, for the catalog's rebase check. Replaying a
/// batch replaces the namespace's schema and metric with the batch's, so two entries commute
/// only if they carry the same ones. `Some(0)`: changes nothing (an empty fence). `Some(fp)`:
/// every batch carries the schema and metric hashed as `fp` (never 0). `None`: batches disagree,
/// so the entry changes the schema partway and conflicts with every rebasing writer.
pub fn fingerprint(entry: &WalEntry) -> Option<i64> {
    let mut batches = entry.batches.iter().map(|b| {
        let json = serde_json::to_vec(&(&b.schema, &b.distance_metric)).unwrap_or_default();
        // FNV-1a: stable across processes and releases, unlike `DefaultHasher`.
        let hash = json.iter().fold(0xcbf29ce484222325u64, |h, byte| {
            (h ^ u64::from(*byte)).wrapping_mul(0x100000001b3)
        });
        // 63 bits, so the value is positive, and never the reserved 0.
        ((hash >> 1) as i64).max(1)
    });
    let Some(first) = batches.next() else {
        return Some(0);
    };
    batches.all(|fp| fp == first).then_some(first)
}

/// A replayed entry with its serialized size, counted once where it was decoded.
#[derive(Debug, Clone)]
pub struct SizedEntry {
    /// The slot.
    pub seq: u64,
    /// The entry.
    pub entry: WalEntry,
    /// `serde_json::to_vec(&entry).len()`.
    pub bytes: u64,
}
/// Run CPU-heavy work (serializing and compressing a large entry takes about 100 ms) without
/// holding a reactor thread: on a multi-threaded runtime the thread's queued tasks move to
/// another worker first, so the commit worker and HTTP handlers keep running.
fn off_reactor<R>(work: impl FnOnce() -> R) -> R {
    match tokio::runtime::Handle::try_current() {
        Ok(handle) if handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread => {
            tokio::task::block_in_place(work)
        }
        _ => work(),
    }
}
fn encode_payload(json: &[u8], version: u8) -> Result<Vec<u8>, Error> {
    // One-shot compression reads the contiguous JSON in place; the streaming encoder copies it
    // through a small buffer, which costs about 20% more on payloads zstd can barely shrink.
    let compressed = zstd::bulk::compress(json, 3)?;
    let mut out = Vec::with_capacity(compressed.len() + 1);
    out.push(version);
    out.extend_from_slice(&compressed);
    Ok(out)
}
// Slot occupancy and retry identities are permanent. Small payloads transition only
// from inline to redacted; atomic replacement never makes an old slot writable.
const SLOT_VERSION: u8 = 3;
/// Maximum uncompressed entry size stored directly in a commit slot (64 KiB).
pub const INLINE_PAYLOAD_BYTES: usize = 64 * 1024;
/// Out-of-line payloads `tail_bounded` fetches at once, at most. 32 reads a 32-entry cold tail's
/// bodies in one round; 16 took two, which cost a cold strong lookup about 35 ms (Round C49).
const TAIL_FETCH_CONCURRENCY: usize = 32;
/// Stored (compressed) payload bytes `tail_bounded` keeps in flight. A single payload larger than
/// this still proceeds, alone.
const TAIL_FETCH_BYTES: u64 = 64 * 1024 * 1024;
/// Records `tail_bounded` has materializing at once (their fetches wait on the shared budget).
const TAIL_FETCH_LOOKAHEAD: usize = 4 * TAIL_FETCH_CONCURRENCY;
#[derive(Debug, Clone, Serialize, Deserialize)]
struct CommitRecord {
    write_id: Uuid,
    // New payload keys identify their attempted slot, making abandoned payloads
    // reclaimable once that slot is permanently occupied and checkpointed.
    #[serde(default)]
    payload_seq: Option<u64>,
    committed_at: DateTime<Utc>,
    tombstone: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    inline: Option<WalEntry>,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    redacted: bool,
    /// Stored size of the out-of-line payload. Absent in records written by older releases,
    /// which older readers also ignore (this struct does not deny unknown fields).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    payload_bytes: Option<u64>,
}
/// The slot encoded in a staged payload key (`wal-data/<20-digit slot>-<write id>.wal`).
/// The last slot of the contiguous run of listed commit records that continues from slot
/// `after`, or `after` when none does. Keys sort by zero-padded sequence; listed slots at or below
/// `after` are skipped, and a gap or a stray key ends the run.
fn listed_run_end(listing: &[bf_storage::ObjectInfo], after: u64) -> u64 {
    let mut run_end = after;
    for object in listing {
        let listed_seq = object
            .key
            .rsplit('/')
            .next()
            .and_then(|name| name.strip_suffix(".wal"))
            .and_then(|n| n.parse::<u64>().ok());
        match listed_seq {
            Some(n) if n == run_end + 1 => run_end = n,
            Some(n) if n <= run_end => {}
            _ => break,
        }
    }
    run_end
}
fn payload_slot(key: &str) -> Option<u64> {
    let (slot, id) = key
        .rsplit('/')
        .next()?
        .strip_suffix(".wal")?
        .split_once('-')?;
    (slot.len() == 20 && Uuid::parse_str(id).is_ok())
        .then(|| slot.parse().ok())
        .flatten()
}
/// Bytes a record's fetch holds in flight: zero when nothing is fetched, its recorded stored size,
/// or the whole budget when the size is unknown.
fn fetch_cost(record: &CommitRecord) -> u64 {
    if record.tombstone || record.redacted || record.inline.is_some() {
        0
    } else {
        record.payload_bytes.unwrap_or(TAIL_FETCH_BYTES)
    }
}
/// Admission control for concurrent payload fetches: bounded by count and by summed stored bytes.
struct FetchWindow {
    count: usize,
    bytes: u64,
    /// Byte bound (`TAIL_FETCH_BYTES` unless a test narrows it).
    limit: u64,
    /// Most bytes ever held at once.
    peak: u64,
}
impl Default for FetchWindow {
    fn default() -> Self {
        Self::with_limit(TAIL_FETCH_BYTES)
    }
}
impl FetchWindow {
    fn with_limit(limit: u64) -> Self {
        Self {
            count: 0,
            bytes: 0,
            limit,
            peak: 0,
        }
    }
    /// Admit a fetch of `cost` bytes if it fits; the first fetch always does.
    fn admit(&mut self, cost: u64) -> bool {
        let fits = self.count == 0
            || (self.count < TAIL_FETCH_CONCURRENCY
                && self.bytes.saturating_add(cost) <= self.limit);
        if fits {
            self.count += 1;
            self.bytes = self.bytes.saturating_add(cost);
            self.peak = self.peak.max(self.bytes);
        }
        fits
    }
    fn finish(&mut self, cost: u64) {
        self.count -= 1;
        self.bytes = self.bytes.saturating_sub(cost);
    }
}
/// One `FetchWindow` shared by every payload fetch of a `tail_bounded` call, speculative or not, so
/// the count and byte bounds hold for all of them together. Waiters are woken when a permit drops.
#[derive(Default)]
struct FetchBudget {
    window: std::sync::Mutex<FetchWindow>,
    freed: tokio::sync::Notify,
}
/// Holds a fetch's share of the budget until dropped. A permit lives as long as the bytes it paid
/// for: it travels with the fetched body and is dropped only once the ordered replay has consumed
/// the decoded entry (or the fetch is abandoned), so fetched-but-unconsumed bodies stay in budget.
struct FetchPermit {
    budget: std::sync::Arc<FetchBudget>,
    cost: u64,
}
impl FetchBudget {
    fn with_limit(limit: u64) -> Self {
        Self {
            window: std::sync::Mutex::new(FetchWindow::with_limit(limit)),
            freed: tokio::sync::Notify::default(),
        }
    }
    /// A permit now, or `None` when the budget has no room.
    fn try_acquire(self: &std::sync::Arc<Self>, cost: u64) -> Option<FetchPermit> {
        let mut window = self.window.lock().expect("fetch window");
        let cost = cost.min(window.limit);
        window.admit(cost).then(|| FetchPermit {
            budget: self.clone(),
            cost,
        })
    }
    async fn acquire(self: &std::sync::Arc<Self>, cost: u64) -> FetchPermit {
        loop {
            let freed = self.freed.notified();
            let mut freed = std::pin::pin!(freed);
            // Register before checking, so a permit dropped in between is not missed.
            freed.as_mut().enable();
            if let Some(permit) = self.try_acquire(cost) {
                return permit;
            }
            freed.await;
        }
    }
}
impl Drop for FetchPermit {
    fn drop(&mut self) {
        self.budget
            .window
            .lock()
            .expect("fetch window")
            .finish(self.cost);
        self.budget.freed.notify_waiters();
    }
}
/// A payload body requested from a listing before any commit record confirmed it. It is used only
/// by a record naming exactly this key, and aborted when dropped.
struct Speculative {
    size: u64,
    /// Resolves to the body and the permit paying for it; dropping this drops both at once.
    task: tokio::task::JoinHandle<(Result<bytes::Bytes, bf_storage::Error>, FetchPermit)>,
}
impl Drop for Speculative {
    fn drop(&mut self) {
        self.task.abort();
    }
}
/// Speculative bodies by payload key.
/// Ordered by key, so by slot: permits are requested in slot order and unused bodies are dropped
/// by slot.
type Speculation = std::collections::BTreeMap<String, Speculative>;
/// Listed payloads started at most, so a huge listed run does not spawn a task per slot.
const SPECULATIVE_BODIES: usize = 256;
/// Keys kept from the t=0 listing of a namespace's `wal-data/` prefix (one S3 page, so a longer
/// prefix costs no second request). A longer prefix is truncated, and its listing is not used.
const PRELIST_KEYS: usize = 999;
/// How long a reader that has already confirmed two slots waits for a `TailListing` that has not
/// returned, before it probes in growing waves without it.
const PRELIST_GRACE: std::time::Duration = std::time::Duration::from_millis(60);
/// The most slots past the checkpoint a t=0 listing may make a reader read in its first run: a
/// stray payload key naming a far-away slot must not turn into millions of reads. Past it the
/// continuation waves take over.
const PRELIST_MAX_RUN: u64 = 4096;
/// Slots read past the highest staged payload slot in the same wave as the run: small writes
/// (inline entries) that followed the last large one leave no key in `wal-data/`, and a fence of
/// one would need a further round trip to find even one of them. The reads only decide the end of
/// the tail, in slot order, exactly like every other slot read.
const PRELIST_FENCE: u64 = 8;
/// The slot to read up to, from a t=0 listing of `wal-data/`: the highest staged payload slot past
/// `after`, or `None` when no payload is staged past it (a tail of only inline entries, or no
/// tail). Every payload of an unreclaimed commit sits in that prefix, and GC deletes the reclaimed
/// ones, so the listing stays short on an old namespace while `wal/` never does.
fn payload_run_end(listing: &[bf_storage::ObjectInfo], after: u64) -> Option<u64> {
    listing
        .iter()
        .filter_map(|o| payload_slot(&o.key))
        .filter(|slot| *slot > after)
        .max()
        .map(|slot| slot.min(after.saturating_add(PRELIST_MAX_RUN)))
}
/// A listing of a namespace's `wal-data/` prefix started at t=0 of a cold open, beside the manifest
/// GET, before the checkpoint (so the first slot of the tail) is known. It is advisory only,
/// exactly like the listing `scan_slots` makes itself: slots are decided by conditional reads
/// issued after the manifest returned. Dropping it aborts the listing.
pub struct TailListing {
    task: tokio::task::JoinHandle<Option<Vec<bf_storage::ObjectInfo>>>,
}
impl Drop for TailListing {
    fn drop(&mut self) {
        self.task.abort();
    }
}
impl TailListing {
    async fn wait(&mut self) -> Option<Vec<bf_storage::ObjectInfo>> {
        (&mut self.task).await.ok().flatten()
    }
}
impl CommitRecord {
    fn encode(&self) -> Result<Vec<u8>, Error> {
        let mut bytes = vec![SLOT_VERSION];
        bytes.extend(serde_json::to_vec(self)?);
        Ok(bytes)
    }
    fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if !matches!(bytes.first(), Some(2) | Some(&SLOT_VERSION)) {
            return Err(Error::Format);
        }
        let record: Self = serde_json::from_slice(&bytes[1..])?;
        if (record.inline.is_some() && (record.redacted || record.tombstone))
            || (record.redacted && record.tombstone)
        {
            return Err(Error::Format);
        }
        Ok(record)
    }
}
/// A create-only manifest snapshot. Extensions require a format generation bump.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Manifest {
    #[serde(deserialize_with = "manifest_version")]
    pub format_version: u8,
    pub schema: Schema,
    pub distance_metric: DistanceMetric,
    pub id_type: AttributeType,
    pub created_at: DateTime<Utc>,
    /// Format 2 deliberately omits the old required `indexed_through` wire field,
    /// fencing released binaries whose serde readers ignored unknown fields.
    #[serde(rename = "checkpoint_wal", alias = "indexed_through")]
    pub indexed_through: u64,
    pub indexer_epoch: u64,
    /// A tombstone checkpoint retains ordering without retaining namespace contents.
    #[serde(default)]
    pub deleted: bool,
    #[serde(default)]
    pub segments: Vec<Segment>,
    /// Namespace totals as of `indexed_through`. Per-term text statistics live in
    /// `text_stats` when present, so queries that do not rank by text never download them.
    #[serde(default)]
    pub stats: NamespaceStats,
    /// Separate object holding `stats.text` (a map of field to `TextStats`), when non-empty.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_stats: Option<SegmentFile>,
    /// Namespace ANN directories, one per vector attribute (`annv2:<attribute>` to object). A
    /// directory is valid only while its segment list equals `segments`; readers fall back to
    /// scanning document columns otherwise.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub ann_dirs: std::collections::BTreeMap<String, SegmentFile>,
    /// Namespace-wide ANN layouts (the automatic recluster's tiers) per vector attribute: a base,
    /// and later at most one delta. Rows of segments no tier covers are searched through
    /// `ann_dirs`. Format 2 manifests' `ann_slabs` is read as a base tier.
    #[serde(
        default,
        alias = "ann_slabs",
        deserialize_with = "tiers_or_slabs",
        skip_serializing_if = "std::collections::BTreeMap::is_empty"
    )]
    pub ann_tiers: std::collections::BTreeMap<String, Vec<SlabSet>>,
    /// Where the rows of tier-covered segments that compaction merged went: one entry per covered
    /// segment that is gone, while some tier still covers it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub lineage: Vec<Lineage>,
    /// Last indexed write timestamp; absent on legacy schema-only manifests.
    #[serde(default)]
    pub updated_at: Option<DateTime<Utc>>,
    /// When the indexer last flushed a bulk-load-sized tail. The automatic recluster holds its
    /// builds while a load runs, and this keeps that across restarts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bulk_load_at: Option<DateTime<Utc>>,
    /// Objects retired by a publication, with the start of their retention window.
    #[serde(default)]
    pub retired: Vec<RetiredObject>,
    /// Publication-time grace periods for reclaiming checkpointed WAL payloads.
    #[serde(default)]
    pub checkpoints: Vec<(u64, DateTime<Utc>)>,
    /// Every WAL payload up to this sequence has been reclaimed, so the next pass starts after it
    /// instead of re-reading the whole log. Absent in older manifests (zero: start from the top).
    #[serde(default)]
    pub pruned_through: u64,
    /// Set only on the reader copy at the fixed `manifest-latest` key when it was written without
    /// the segments' text headers (see [`Manifest::reader_copy`]). Never set on a manifest slot.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub root: bool,
}
impl Manifest {
    /// The compact copy a cold query that does not rank by text reads: the same manifest without
    /// the per-segment text headers (dictionary chunk indexes, about two thirds of the bytes at 100
    /// million rows), which only BM25 and full-text filters use and which are read from the
    /// segments themselves when absent.
    pub fn reader_copy(&self) -> Manifest {
        let mut root = self.clone();
        for segment in &mut root.segments {
            for file in segment.files.values_mut() {
                file.text_header = None;
            }
        }
        root.root = true;
        root
    }
    /// Whether any segment carries a text header.
    fn has_text_headers(&self) -> bool {
        self.segments
            .iter()
            .any(|s| s.files.values().any(|f| f.text_header.is_some()))
    }
}
/// A namespace-wide ANN layout: the rows of `covered` segments, repartitioned by position in
/// vector space into slabs, each a pseudo segment with its own index and block fragment. A
/// slab's row IDs are global row numbers (`SlabCover::base` plus the segment-local row).
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlabSet {
    pub covered: Vec<SlabCover>,
    pub slabs: Vec<Segment>,
    /// The block-layout directory over `slabs`.
    pub dir: SegmentFile,
    /// The same directory as a paged object (a resident coarse header, then entry pages): a query
    /// reads the header and only the pages of the cells it probes, never the whole of `dir`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pages: Option<SegmentFile>,
    /// The format of the slabs and directory ([`TIER_FORMAT_VERSION`] when written). Absent in
    /// format 2 manifests, whose slab sets are format 1.
    #[serde(default = "tier_format_default")]
    pub format: u32,
    /// The coarse cells the slabs were partitioned by (`cells x dims` little-endian f32, in the
    /// metric's prepared space). A delta tier is built against its base's cells, and a merge
    /// reuses them. Absent on a delta tier, and on tiers built before format 3 kept them.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coarse: Option<SegmentFile>,
    /// Rows the coarse cells were trained over (a merge retrains them once the base has grown four
    /// times past this).
    #[serde(default, skip_serializing_if = "is_zero")]
    pub coarse_rows: u64,
    /// Rows the leaves were trained over: every base build trains its leaves afresh over the live
    /// rows it covers, even when it reuses the coarse cells, and a repack keeps the number while
    /// the slabs shrink. Additive: absent (0) in manifests written before it, meaning unknown.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub leaf_rows: u64,
}
fn is_zero(n: &u64) -> bool {
    *n == 0
}
impl SlabSet {
    /// Rows the slabs hold (covered rows that were live when they were built).
    pub fn rows(&self) -> u64 {
        self.slabs.iter().map(|s| u64::from(s.row_count)).sum()
    }
    /// Whether `segment` is one of the covered segments.
    pub fn covers(&self, segment: &str) -> bool {
        self.covered.iter().any(|c| c.segment == segment)
    }
}
/// Where a tier-covered segment's rows went when compaction merged it away. A tier keeps
/// addressing them by its own global row numbers; each part maps the source's surviving rows to
/// rows of one segment that holds them now. Rows in no part were deleted.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Lineage {
    /// The covered segment (no longer in `segments`).
    pub source: String,
    /// The segments holding its surviving rows, in ID order. Empty when none survive.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parts: Vec<LineagePart>,
}
/// One target of a [`Lineage`] entry.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LineagePart {
    /// The segment that holds the rows now.
    pub target: String,
    /// Rows mapped (the map object's size).
    pub rows: u32,
    /// Two roaring bitmaps of equal length: the source rows placed in `target`, and the target
    /// rows they became. The k-th smallest of one is the k-th smallest of the other (both segments
    /// are in ID order), so `rank` and `select` map a row either way.
    pub map: SegmentFile,
}
/// One covered segment's span of global row numbers.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SlabCover {
    pub segment: String,
    pub base: u32,
    pub rows: u32,
    /// The segment's live-row generation when the slabs were built (rows it had deleted by then
    /// are not in the slabs).
    #[serde(default)]
    pub live_generation: u64,
}
/// Record `blowfish_wal_commit_duration_seconds` for one slot attempt, from the start of staging
/// to the end of the slot's conditional commit. Pipelined writers that call `stage` and `commit`
/// separately must call this themselves.
pub fn record_commit(result: &Result<CreateResult, Error>, started: std::time::Instant) {
    let outcome = match result {
        Ok(CreateResult::Conflict) => "conflict",
        Ok(_) => "success",
        Err(_) => "error",
    };
    metrics::histogram!("blowfish_wal_commit_duration_seconds", "outcome" => outcome)
        .record(started.elapsed().as_secs_f64());
}
/// Which form of the newest manifest a reader wants.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ManifestView {
    /// The manifest slot itself, with every field.
    Full,
    /// The fixed-key copy, which may omit the segments' text headers.
    Reader,
}
/// Immutable file reference. Lengths exclude the storage retry-identity header.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SegmentFile {
    pub key: String,
    pub size: u64,
    pub metadata_len: u64,
    /// For a chunked text statistics object: the per-field totals and the key range of each
    /// chunk, so a query reads only the chunks that hold its terms.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stats_index: Option<TextStatsIndex>,
    /// For a version 4 full-text segment: its footer (hex) and dictionary chunk index, so a query
    /// starts without reading the object's tail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub text_header: Option<TextHeaderRef>,
}
/// A full-text segment's footer and dictionary chunk index, carried in the manifest.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TextHeaderRef {
    /// The 72-byte footer, hex encoded.
    pub footer: String,
    /// `(first term, offset, length, crc32)` per dictionary chunk, in term order.
    pub chunks: Vec<(String, u64, u32, u32)>,
}
/// Chunk index of a text statistics object, carried in the manifest.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TextStatsIndex {
    pub fields: std::collections::BTreeMap<String, FieldStatsIndex>,
}
/// One field's totals and the chunks of its term frequencies, in term order.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct FieldStatsIndex {
    pub documents: u64,
    pub total_length: u64,
    /// `(first term, offset, length, crc32)` per chunk.
    pub chunks: Vec<(String, u64, u32, u32)>,
}
/// One immutable segment and its current live-row generation.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Segment {
    pub id: String,
    pub wal_start: u64,
    pub wal_end: u64,
    pub row_count: u32,
    /// Build-time schema allows queries to detect indexes needing a schema rebuild.
    #[serde(default)]
    pub schema: Schema,
    pub files: std::collections::BTreeMap<String, SegmentFile>,
    pub live: SegmentFile,
    pub live_generation: u64,
    /// Set when the segment's IDs are exactly the consecutive unsigned integers
    /// `first, first + 1, ..., first + row_count - 1` in row order (so row `r` holds ID
    /// `first + r`). Recorded when the segment is built; a lookup then computes a row from its ID
    /// with no read. Absent for string or UUID IDs, a run with a gap, and segments built before
    /// this field existed, which keep seeking the ID column.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consecutive_ids_from: Option<u64>,
}
/// Field-level corpus statistics, excluding missing/null fields.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TextStats {
    pub documents: u64,
    pub total_length: u64,
    pub document_frequencies: std::collections::BTreeMap<String, u64>,
}
/// Exact live namespace totals at the indexing checkpoint.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct NamespaceStats {
    pub rows: u64,
    pub logical_bytes: u64,
    pub text: std::collections::BTreeMap<String, TextStats>,
}
/// A file may be reclaimed only after its retirement grace period.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetiredObject {
    pub key: String,
    pub retired_at: DateTime<Utc>,
}
/// Ownership is advisory; the manifest generation and epoch are the actual fence.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexerLease {
    pub owner: Uuid,
    pub expires_at: DateTime<Utc>,
}
/// Durable log errors.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error(transparent)]
    Storage(#[from] bf_storage::Error),
    #[error("invalid WAL JSON")]
    Json(#[from] serde_json::Error),
    #[error("unsupported or corrupt manifest: {0}")]
    Manifest(String),
    #[error("invalid WAL compression")]
    Io(#[from] std::io::Error),
    #[error("unsupported or corrupt WAL format")]
    Format,
    #[error("WAL payload was reclaimed after checkpointing or namespace deletion")]
    Pruned,
    #[error("indexer was fenced by a newer manifest")]
    Fenced,
    #[error(transparent)]
    Api(#[from] ApiError),
}
fn record_stage(stage: &'static str, since: std::time::Instant) {
    metrics::histogram!("blowfish_wal_stage_seconds", "stage" => stage)
        .record(since.elapsed().as_secs_f64());
}

/// A payload made durable by `Wal::stage`, awaiting its slot's commit.
#[derive(Debug, Clone, Copy)]
pub struct Staged {
    inline: bool,
    uploaded: bool,
    payload_bytes: Option<u64>,
    /// Staged under the slot-independent key (`wal-data/<write id>.wal`), for `commit_next`.
    unslotted: bool,
}
impl Staged {
    /// A completed upload with an unknown outcome: `discard` attempts the delete regardless.
    /// The caller must wait for an abandoned upload to finish before discarding its payload.
    pub fn maybe_uploaded() -> Self {
        Self {
            inline: false,
            uploaded: true,
            payload_bytes: None,
            unslotted: false,
        }
    }
    /// [`Staged::maybe_uploaded`] for a payload staged with [`Wal::stage_unslotted`].
    pub fn maybe_uploaded_unslotted() -> Self {
        Self {
            unslotted: true,
            ..Self::maybe_uploaded()
        }
    }
}
/// WAL operations scoped to one validated namespace.
#[derive(Clone)]
pub struct Wal {
    store: Storage,
    namespace: String,
}
impl Wal {
    /// The namespace this log belongs to.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }
    /// Open a namespace log without creating it.
    pub fn new(store: Storage, namespace: &str) -> Result<Self, Error> {
        validate_namespace(namespace)?;
        Ok(Self {
            store,
            namespace: namespace.into(),
        })
    }
    /// Deterministic contiguous-slot object key.
    pub fn key(&self, seq: u64) -> String {
        format!("ns/{}/wal/{seq:020}.wal", self.namespace)
    }
    fn payload_key(&self, id: Uuid) -> String {
        format!("ns/{}/wal-data/{id}.wal", self.namespace)
    }
    fn staged_payload_key(&self, seq: u64, id: Uuid) -> String {
        format!("ns/{}/wal-data/{seq:020}-{id}.wal", self.namespace)
    }
    fn record_payload_key(&self, record: &CommitRecord) -> String {
        record
            .payload_seq
            .map(|seq| self.staged_payload_key(seq, record.write_id))
            .unwrap_or_else(|| self.payload_key(record.write_id))
    }
    /// Attempt a slot. Small entries use one create-only PUT; larger payloads are
    /// durable before the slot's conditional commit.
    /// Callers must catch up and revalidate after `Conflict`.
    pub async fn append(&self, seq: u64, entry: &WalEntry) -> Result<CreateResult, Error> {
        let started = std::time::Instant::now();
        let result = self.append_inner(seq, entry).await;
        record_commit(&result, started);
        result
    }
    async fn append_inner(&self, seq: u64, entry: &WalEntry) -> Result<CreateResult, Error> {
        let staged = self.stage(seq, entry).await?;
        self.commit(seq, entry, &staged).await
    }
    /// First half of an append: make the entry's payload durable under a key unique to this
    /// attempt (nothing references it yet, so readers cannot see it). Small entries stay inline
    /// in the slot and upload nothing. Staging several slots concurrently and committing them in
    /// order with `commit` keeps many uploads in flight at once.
    pub async fn stage(&self, seq: u64, entry: &WalEntry) -> Result<Staged, Error> {
        self.stage_at(Some(seq), entry).await
    }
    /// [`Wal::stage`] for an entry whose slot is not known yet ([`Wal::commit_next`] picks it):
    /// the payload goes under a key that names only the entry's write ID.
    pub async fn stage_unslotted(&self, entry: &WalEntry) -> Result<Staged, Error> {
        self.stage_at(None, entry).await
    }
    async fn stage_at(&self, seq: Option<u64>, entry: &WalEntry) -> Result<Staged, Error> {
        self.store.cached_bucket_format()?;
        let payload_key = match seq {
            Some(seq) => self.staged_payload_key(seq, entry.write_id),
            None => self.payload_key(entry.write_id),
        };
        let started = std::time::Instant::now();
        let (json, version) = if entry.tombstone {
            (vec![], FORMAT_VERSION)
        } else {
            off_reactor(|| entry.to_json())?
        };
        record_stage("serialize", started);
        metrics::histogram!("blowfish_wal_uncompressed_bytes").record(json.len() as f64);
        let inline = !entry.tombstone && json.len() <= INLINE_PAYLOAD_BYTES;
        let mut uploaded = false;
        let mut payload_bytes = None;
        if !entry.tombstone && !inline {
            let started = std::time::Instant::now();
            let payload = off_reactor(|| encode_payload(&json, version))?;
            record_stage("compress", started);
            let len = payload.len();
            payload_bytes = Some(len as u64);
            // The key carries this attempt's UUID, so no other writer can use it: a large
            // payload goes up as concurrent parts (one PUT stream moves about 5 MB/s).
            let started = std::time::Instant::now();
            let result = if len >= WAL_MULTIPART_MIN && self.store.is_conditional() {
                self.store
                    .create_unique_sized(&payload_key, payload, WAL_MULTIPART_MIN, WAL_PART)
                    .await?
            } else {
                self.store
                    .create_with_id(&payload_key, payload, entry.write_id)
                    .await?
            };
            record_stage("payload_put", started);
            if result == CreateResult::Created {
                metrics::counter!("blowfish_wal_bytes_written_total").increment(len as u64);
            }
            uploaded = true;
        }
        Ok(Staged {
            inline,
            uploaded,
            payload_bytes,
            unslotted: seq.is_none(),
        })
    }
    /// Delete a staged payload that will never be committed (a failed or abandoned pipeline slot).
    pub async fn discard(&self, seq: u64, entry: &WalEntry, staged: &Staged) -> Result<(), Error> {
        if staged.uploaded {
            let key = if staged.unslotted {
                self.payload_key(entry.write_id)
            } else {
                self.staged_payload_key(seq, entry.write_id)
            };
            self.store.delete(&key).await?;
        }
        Ok(())
    }
    /// Reclaim expired, unreferenced payloads whose keys identify their attempted WAL slots.
    ///
    /// An empty slot is fenced with an empty entry before deletion: an arbitrarily paused writer
    /// must lose its conditional commit, rather than publish a reference to a deleted payload.
    /// Fill earlier gaps in order, preserving the contiguous log. Payloads referenced by occupied
    /// slots remain intact, regardless of age; checkpoint reclamation is a separate operation.
    /// UUID-only keys name no slot. With a catalog they are rebasable writes' payloads: each is
    /// fenced in the catalog (it can then never commit) before it is deleted, and kept if its
    /// write committed. Without a catalog they are legacy and left untouched.
    pub async fn collect_orphan_payloads(&self, cutoff: DateTime<Utc>) -> Result<usize, Error> {
        self.store.check_bucket_format().await?;
        self.latest_manifest().await?;
        let mut attempts = std::collections::BTreeMap::<u64, Vec<String>>::new();
        let mut unslotted = vec![];
        for object in self
            .store
            .list(&format!("ns/{}/wal-data/", self.namespace))
            .await?
        {
            if object.last_modified > cutoff {
                continue;
            }
            let attempt = object
                .key
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".wal"))
                .and_then(|name| name.split_once('-'))
                .filter(|(seq, id)| seq.len() == 20 && Uuid::parse_str(id).is_ok())
                .and_then(|(seq, _)| seq.parse::<u64>().ok())
                .filter(|seq| *seq > 0);
            if let Some(seq) = attempt {
                attempts.entry(seq).or_default().push(object.key);
            } else if let Some(id) = object
                .key
                .rsplit('/')
                .next()
                .and_then(|name| name.strip_suffix(".wal"))
                .and_then(|name| Uuid::parse_str(name).ok())
            {
                unslotted.push((id, object.key));
            }
        }
        let mut removed = 0;
        if self.store.has_catalog() {
            let dir = format!("ns/{}/wal/", self.namespace);
            for (id, key) in unslotted {
                if self.store.abandon_write(&dir, id).await? {
                    self.store.delete(&key).await?;
                    removed += 1;
                }
            }
        }
        for (seq, keys) in attempts {
            let record = match self.record(seq).await? {
                Some(record) => record,
                None => {
                    let head = self.head().await?;
                    for fence in head.saturating_add(1)..=seq {
                        self.append(fence, &WalEntry::new(vec![])).await?;
                    }
                    // Another writer may have won the fence; protect its payload in that case.
                    self.record(seq).await?.ok_or(Error::Format)?
                }
            };
            let referenced = (!record.tombstone && !record.redacted && record.inline.is_none())
                .then(|| self.record_payload_key(&record));
            for key in keys {
                if referenced.as_ref() != Some(&key) {
                    self.store.delete(&key).await?;
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }
    /// Second half of an append: the create-only conditional PUT of the slot record. `Conflict`
    /// means another writer holds the slot; the staged payload is deleted and the caller must
    /// catch up and revalidate.
    pub async fn commit(
        &self,
        seq: u64,
        entry: &WalEntry,
        staged: &Staged,
    ) -> Result<CreateResult, Error> {
        self.store.cached_bucket_format()?;
        let inline = staged.inline;
        let record = CommitRecord {
            write_id: entry.write_id,
            payload_seq: Some(seq),
            committed_at: entry.committed_at,
            tombstone: entry.tombstone,
            inline: inline.then(|| entry.clone()),
            redacted: false,
            payload_bytes: staged.payload_bytes,
        };
        let started = std::time::Instant::now();
        let record = record.encode()?;
        record_stage("slot_encode", started);
        let record_len = record.len();
        let started = std::time::Instant::now();
        let result = self
            .store
            .create_slot(
                &self.key(seq),
                record,
                entry.write_id,
                fingerprint(entry),
                entry.tombstone,
            )
            .await?;
        record_stage("slot_put", started);
        if result == CreateResult::Created {
            metrics::counter!("blowfish_wal_bytes_written_total").increment(record_len as u64);
        }
        if result == CreateResult::Conflict {
            metrics::counter!("blowfish_wal_cas_conflicts_total").increment(1);
        }
        if result == CreateResult::Created {
            metrics::histogram!("blowfish_wal_batch_requests").record(entry.batches.len() as f64);
        }
        if result == CreateResult::Conflict {
            // This UUID belongs only to this attempt; a losing slot cannot reference it.
            self.discard(seq, entry, staged).await?;
        }
        Ok(result)
    }
    /// Whether [`Wal::commit_next`] is available: metadata lives in a catalog that queues
    /// commits per namespace.
    pub fn rebases(&self) -> bool {
        self.store.has_catalog()
    }
    /// Commit at the next free slot after `known`, DuckLake-style: no race for an exact slot.
    /// The catalog refuses (`NextCommit::Conflict`) when an entry committed after `known` could
    /// change the meaning of this one: a different schema fingerprint, a namespace tombstone, or
    /// an entry of unknown effect. Only entries that are valid in any order relative to such
    /// entries may use this (unconditional upserts under an unchanged schema); `fingerprint`
    /// must be `Some`. The payload must have been staged with [`Wal::stage_unslotted`]. On
    /// `Conflict` the staged payload is kept, so a retry can reuse it.
    pub async fn commit_next(
        &self,
        known: u64,
        entry: &WalEntry,
        staged: &Staged,
    ) -> Result<NextCommit, Error> {
        self.store.cached_bucket_format()?;
        let fp = fingerprint(entry).ok_or(Error::Format)?;
        if !staged.unslotted || entry.tombstone {
            return Err(Error::Format);
        }
        let record = CommitRecord {
            write_id: entry.write_id,
            // The payload key names only the write ID, so the record does not depend on its slot.
            payload_seq: None,
            committed_at: entry.committed_at,
            tombstone: false,
            inline: staged.inline.then(|| entry.clone()),
            redacted: false,
            payload_bytes: staged.payload_bytes,
        };
        let started = std::time::Instant::now();
        let record = record.encode()?;
        let record_len = record.len();
        let result = self
            .store
            .create_next(
                &format!("ns/{}/wal/", self.namespace),
                known,
                record,
                entry.write_id,
                fp,
                false,
            )
            .await?;
        record_stage("slot_put", started);
        Ok(match result {
            bf_storage::NextResult::Committed(seq) => {
                metrics::counter!("blowfish_wal_bytes_written_total").increment(record_len as u64);
                metrics::histogram!("blowfish_wal_batch_requests")
                    .record(entry.batches.len() as f64);
                if seq != known + 1 {
                    metrics::counter!("blowfish_wal_rebased_commits_total").increment(1);
                }
                NextCommit::Committed(seq)
            }
            bf_storage::NextResult::AlreadyCommitted(seq) => NextCommit::Committed(seq),
            bf_storage::NextResult::Conflict => {
                metrics::counter!("blowfish_wal_cas_conflicts_total").increment(1);
                NextCommit::Conflict
            }
        })
    }
    async fn record(&self, seq: u64) -> Result<Option<CommitRecord>, Error> {
        match self.store.get(&self.key(seq)).await {
            Ok(bytes) => {
                let record = CommitRecord::decode(&bytes)?;
                if record.payload_seq.is_some_and(|attempt| attempt != seq) {
                    return Err(Error::Format);
                }
                Ok(Some(record))
            }
            Err(bf_storage::Error::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    /// Decode a record's entry. `prefetched` is a body already fetched from this record's own
    /// payload key; otherwise the body is fetched here (the caller holds any budget permit).
    async fn materialize(
        &self,
        record: &CommitRecord,
        prefetched: Option<bytes::Bytes>,
    ) -> Result<WalEntry, Error> {
        Ok(self.materialize_sized(record, prefetched).await?.0)
    }
    /// `materialize`, also returning the entry's serialized size (what `serde_json::to_vec` would
    /// give). A stored payload is decoded and measured on the blocking pool, a few at a time, so
    /// the task polling the tail never decodes: entries still come back in the order asked.
    async fn materialize_sized(
        &self,
        record: &CommitRecord,
        prefetched: Option<bytes::Bytes>,
    ) -> Result<(WalEntry, u64), Error> {
        if record.tombstone {
            let entry = WalEntry {
                write_id: record.write_id,
                committed_at: record.committed_at,
                batches: vec![],
                tombstone: true,
            };
            let bytes = json_len(&entry);
            return Ok((entry, bytes));
        }
        if record.redacted {
            return Err(Error::Pruned);
        }
        if let Some(entry) = &record.inline {
            if entry.write_id != record.write_id
                || entry.tombstone
                || entry.committed_at != record.committed_at
            {
                return Err(Error::Format);
            }
            return Ok((entry.clone(), json_len(entry)));
        }
        let bytes = match prefetched {
            Some(bytes) => bytes,
            None => match self.store.get(&self.record_payload_key(record)).await {
                Ok(bytes) => bytes,
                Err(bf_storage::Error::NotFound) => return Err(Error::Pruned),
                Err(e) => return Err(e.into()),
            },
        };
        let permit = DECODERS.acquire().await.map_err(|_| Error::Format)?;
        // The permit moves into the blocking task, so it is released when the
        // decode finishes, not when this future is next polled: a parked or
        // cancelled reader never holds a decode slot it is not using.
        let (entry, size) = match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let entry = WalEntry::decode(&bytes)?;
            let size = json_len(&entry);
            Ok::<_, Error>((entry, size))
        })
        .await
        {
            Ok(decoded) => decoded?,
            Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
            Err(_) => return Err(Error::Format),
        };
        if entry.write_id != record.write_id || entry.tombstone {
            return Err(Error::Format);
        }
        Ok((entry, size))
    }
    /// Read a slot. A reclaimed pre-tombstone payload returns `Error::Pruned`.
    pub async fn read(&self, seq: u64) -> Result<Option<WalEntry>, Error> {
        match self.record(seq).await? {
            Some(record) => Ok(Some(self.materialize(&record, None).await?)),
            None => Ok(None),
        }
    }
    /// Start listing this namespace's `wal-data/` prefix now, for a tail read that begins once
    /// the manifest has told the reader where the tail starts. The staged payloads name their
    /// slots, and GC deletes every reclaimed one, so one page (at most 1,000 keys) holds all the
    /// payloads of an old namespace's tail even when its `wal/` prefix, which keeps every commit
    /// record, has grown far past a page. A longer listing, or a failed one, is ignored (the probe
    /// waves run). Must be called inside a tokio runtime.
    pub fn list_tail(&self) -> TailListing {
        let wal = self.clone();
        TailListing {
            task: tokio::spawn(async move {
                match wal
                    .store
                    .list_page(&format!("ns/{}/wal-data/", wal.namespace), PRELIST_KEYS)
                    .await
                {
                    Ok((payloads, false)) => Some(payloads),
                    _ => None,
                }
            }),
        }
    }
    /// Replay a contiguous tail after `after`, stopping at the first missing slot.
    /// Tombstones let cold and stale nodes skip safely reclaimed document payloads.
    pub async fn tail(&self, after: u64) -> Result<Vec<(u64, WalEntry)>, Error> {
        self.tail_bounded(after, u64::MAX).await
    }
    /// Read the committed slot records after `after`, in order, stopping at the first missing slot.
    ///
    /// Slots are probed with conditional reads, which alone decide where the tail ends: a read
    /// finding no object is the stop, whatever any listing says. A short tail costs at most a
    /// couple of probe waves. When the first wave (2 slots) is full the tail is probably long, so the
    /// prefix is also listed, concurrently with the second wave (4 slots, so a short tail pays no extra
    /// round trip; a tail of none or one slot never lists). If the second wave is full too, every
    /// listed slot of the contiguous run is read in one wave, plus the slot after it. A listing that is stale or missing the newest slots only makes that wave end early:
    /// if its last read finds a slot, probing continues in growing waves exactly as without a
    /// listing. A failed listing is ignored.
    ///
    /// The staged payload keys carry their slot, so the same moment also lists the payload prefix.
    /// Once the WAL listing shows the run, a body GET starts for every listed payload in it while
    /// the confirming slot reads are still in flight (`Speculation`); a body is used only if the
    /// commit record of its slot names that same payload key.
    async fn scan_slots(
        &self,
        after: u64,
        budget: &std::sync::Arc<FetchBudget>,
        prelisted: Option<TailListing>,
    ) -> Result<(Vec<(u64, CommitRecord)>, Speculation), Error> {
        let mut speculation = Speculation::new();
        let mut previous: Option<tokio::sync::oneshot::Receiver<()>> = None;
        let mut records = vec![];
        let mut seq = after + 1;
        let mut window = 2u64;
        let mut listed = None;
        let mut listed_payloads = None;
        // The listed run's records, when the listing arrived while the first wave was in flight.
        let mut early_run = None;
        // The run end a t=0 `wal-data/` listing shows (the highest staged payload slot).
        let mut hinted: Option<u64> = None;
        let mut prelisted = prelisted;
        'scan: loop {
            let slots = seq..seq + window;
            let found = if let Some(mut pre) = prelisted.take().filter(|_| records.is_empty()) {
                // A cold open's `wal-data/` listing began before the manifest. The first wave (the
                // two slots after the checkpoint) starts now exactly as without it, and the
                // listing is used as soon as both are in hand: when it arrives first, the commit
                // records up to its highest staged payload slot, the fence after it, and the
                // payload bodies are read in this same wave; when the first wave returns first,
                // the listing is awaited (it is nearly done) and that run is read next, in place
                // of the 4-slot probe wave and the second listing. A first wave that finds a
                // missing slot ends the tail and the listing is dropped, so a short tail pays
                // nothing for it. A listing with no payload past the checkpoint (only inline
                // entries, or none) is not used: the probes run.
                let first = futures::future::try_join_all(slots.map(|s| self.record(s)));
                tokio::pin!(first);
                let lists = pre.wait();
                tokio::pin!(lists);
                tokio::select! {
                    found = &mut first => {
                        let found = found?;
                        if found.iter().all(Option::is_some) {
                            let lists = tokio::time::timeout(PRELIST_GRACE, &mut lists)
                                .await
                                .ok()
                                .flatten();
                            hinted = lists.as_deref().and_then(|l| payload_run_end(l, after));
                            if hinted.is_some() {
                                listed_payloads = lists;
                            }
                        }
                        found
                    }
                    lists = &mut lists => match lists {
                        Some(lists) => {
                            let run_end = payload_run_end(&lists, after);
                            if let Some(run_end) = run_end {
                                self.start_bodies(
                                    lists,
                                    after,
                                    run_end,
                                    budget,
                                    &mut speculation,
                                    &mut previous,
                                );
                                // `seq + 2` is where the first wave ends: the run begins there.
                                let (found, run) = futures::future::join(
                                    first,
                                    self.read_run(seq + 2, run_end, PRELIST_FENCE),
                                )
                                .await;
                                early_run = Some(run);
                                hinted = Some(run_end);
                                found?
                            } else {
                                first.await?
                            }
                        }
                        None => first.await?,
                    },
                }
            } else if window == 4 && records.len() == 2 {
                let prefix = format!("ns/{}/wal/", self.namespace);
                let (found, listing, payloads) = futures::future::join3(
                    futures::future::try_join_all(slots.map(|s| self.record(s))),
                    self.store.list_after(&prefix, &self.key(after)),
                    self.store.list_after(
                        &format!("ns/{}/wal-data/", self.namespace),
                        // Past every key of slot `after` (`-` sorts before `.`).
                        &format!("ns/{}/wal-data/{after:020}.", self.namespace),
                    ),
                )
                .await;
                listed = listing.ok();
                listed_payloads = payloads.ok();
                found?
            } else {
                futures::future::try_join_all(slots.map(|s| self.record(s))).await?
            };
            for record in found {
                match record {
                    Some(record) => {
                        records.push((seq, record));
                        seq += 1;
                    }
                    None => break 'scan,
                }
            }
            let hint = hinted.take();
            if listed.is_some() || hint.is_some() {
                let found = match early_run.take() {
                    Some(found) => found,
                    None => {
                        // Keys sort by zero-padded sequence, so the contiguous run is a walk from
                        // `seq`. A `wal-data/` hint is the highest staged payload slot: every
                        // slot up to it is read, then the fence.
                        let (run_end, fence) = match (hint, listed.take()) {
                            (Some(end), _) => (end.max(seq.saturating_sub(1)), PRELIST_FENCE),
                            (None, Some(listing)) => {
                                (listed_run_end(&listing, seq.saturating_sub(1)), 1)
                            }
                            (None, None) => unreachable!(),
                        };
                        // Start the bodies of the listed payloads in the run now, before the
                        // reads below confirm their slots.
                        self.start_bodies(
                            listed_payloads.take().into_iter().flatten().collect(),
                            after,
                            run_end,
                            budget,
                            &mut speculation,
                            &mut previous,
                        );
                        // The run's slots, then one more: it confirms where the tail ends or, when
                        // the listing was stale, finds a slot the listing missed.
                        self.read_run(seq, run_end, fence).await
                    }
                };
                for record in found {
                    match record? {
                        Some(record) => {
                            records.push((seq, record));
                            seq += 1;
                        }
                        None => break 'scan,
                    }
                }
                window = 32;
                continue;
            }
            window = (window * 2).min(32);
        }
        Ok((records, speculation))
    }
    /// The commit records of slots `from..=run_end + fence`: the listed run, then `fence` more, which
    /// confirm where the tail ends or, when the listing was stale or showed only payloads, find the
    /// slots it missed.
    async fn read_run(
        &self,
        from: u64,
        run_end: u64,
        fence: u64,
    ) -> Vec<Result<Option<CommitRecord>, Error>> {
        use futures::StreamExt;
        // Results come in slot order; the tail ends at the first missing slot (or error), so
        // stop there and drop the reads still in flight rather than reading a stale listing's
        // whole run.
        let mut reads = std::pin::pin!(
            futures::stream::iter(from..=run_end.saturating_add(fence))
                .map(|s| self.record(s))
                .buffered(64)
        );
        let mut out = Vec::new();
        while let Some(read) = reads.next().await {
            let end = !matches!(read, Ok(Some(_)));
            out.push(read);
            if end {
                break;
            }
        }
        out
    }
    /// Start a body GET for every listed payload in `(after, run_end + 1]`, while the commit
    /// reads that confirm their slots are still in flight. Bounded like every other fetch.
    fn start_bodies(
        &self,
        payloads: Vec<bf_storage::ObjectInfo>,
        after: u64,
        run_end: u64,
        budget: &std::sync::Arc<FetchBudget>,
        speculation: &mut Speculation,
        previous: &mut Option<tokio::sync::oneshot::Receiver<()>>,
    ) {
        for object in payloads {
            let Some(slot) = payload_slot(&object.key) else {
                continue;
            };
            if slot <= after || slot > run_end + 1 {
                continue;
            }
            if speculation.len() >= SPECULATIVE_BODIES {
                break;
            }
            let (wal, budget, key) = (self.clone(), budget.clone(), object.key.clone());
            let size = object.size;
            // Permits are requested in slot order (each task waits until the previous one
            // has its permit, or was dropped): the bodies holding the budget are always a
            // prefix of the unconsumed ones, so the replay's next body is never starved
            // by later ones waiting to be consumed.
            let (acquired, next) = tokio::sync::oneshot::channel();
            let before = previous.replace(next);
            let task = tokio::spawn(async move {
                if let Some(before) = before {
                    let _ = before.await;
                }
                let permit = budget.acquire(size).await;
                let _ = acquired.send(());
                (wal.store.get(&key).await, permit)
            });
            speculation.insert(object.key, Speculative { size, task });
        }
    }
    /// Replay at most `max_bytes` of decoded logical WAL entries. Atomic entries
    /// are never split; an entry that exceeds the remaining budget stays in the tail.
    pub async fn tail_bounded(
        &self,
        after: u64,
        max_bytes: u64,
    ) -> Result<Vec<(u64, WalEntry)>, Error> {
        Ok(self
            .tail_sized_bounded(after, max_bytes)
            .await?
            .into_iter()
            .map(|e| (e.seq, e.entry))
            .collect())
    }

    /// `tail_bounded` with each entry's serialized size, counted once as it was decoded.
    pub async fn tail_sized_bounded(
        &self,
        after: u64,
        max_bytes: u64,
    ) -> Result<Vec<SizedEntry>, Error> {
        let budget = std::sync::Arc::new(FetchBudget::default());
        Ok(self
            .tail_with_budget(after, max_bytes, false, &budget, None)
            .await?
            .0)
    }

    /// `tail_sized_bounded` for a cold open that started `listing` (`list_tail`) before the
    /// manifest told it `after`. The answer is the same with or without the listing.
    pub async fn tail_sized_bounded_listed(
        &self,
        after: u64,
        max_bytes: u64,
        listing: Option<TailListing>,
    ) -> Result<Vec<SizedEntry>, Error> {
        let budget = std::sync::Arc::new(FetchBudget::default());
        Ok(self
            .tail_with_budget(after, max_bytes, false, &budget, listing)
            .await?
            .0)
    }

    /// `tail_sized_prefix` for a cold open that started `listing` (`list_tail`) early.
    pub async fn tail_sized_prefix_listed(
        &self,
        after: u64,
        max_bytes: u64,
        listing: Option<TailListing>,
    ) -> Result<(Vec<SizedEntry>, bool), Error> {
        let budget = std::sync::Arc::new(FetchBudget::default());
        self.tail_with_budget(after, max_bytes, true, &budget, listing)
            .await
    }

    /// The longest prefix of whole entries after `after` whose decoded size stays within
    /// `max_bytes`, except that the first entry is always included (so a single entry larger
    /// than the budget still makes progress). Also returns whether entries remain beyond the
    /// prefix: a replay that decodes only the prefix, publishes it, and repeats holds at most
    /// about `max_bytes` of the backlog at a time.
    pub async fn tail_prefix(
        &self,
        after: u64,
        max_bytes: u64,
    ) -> Result<(Vec<(u64, WalEntry)>, bool), Error> {
        let (entries, more) = self.tail_sized_prefix(after, max_bytes).await?;
        Ok((
            entries.into_iter().map(|e| (e.seq, e.entry)).collect(),
            more,
        ))
    }

    /// `tail_prefix` with each entry's serialized size.
    pub async fn tail_sized_prefix(
        &self,
        after: u64,
        max_bytes: u64,
    ) -> Result<(Vec<SizedEntry>, bool), Error> {
        let budget = std::sync::Arc::new(FetchBudget::default());
        self.tail_with_budget(after, max_bytes, true, &budget, None)
            .await
    }

    /// `tail_bounded` with a narrower byte budget for fetched payloads, also returning the most
    /// bytes the budget ever held at once. For tests of the memory bound.
    #[doc(hidden)]
    pub async fn tail_bounded_measured(
        &self,
        after: u64,
        max_bytes: u64,
        fetch_bytes: u64,
    ) -> Result<(Vec<(u64, WalEntry)>, u64), Error> {
        let budget = std::sync::Arc::new(FetchBudget::with_limit(fetch_bytes));
        let entries = self
            .tail_with_budget(after, max_bytes, false, &budget, None)
            .await?
            .0
            .into_iter()
            .map(|e| (e.seq, e.entry))
            .collect();
        let peak = budget.window.lock().expect("fetch window").peak;
        Ok((entries, peak))
    }

    async fn tail_with_budget(
        &self,
        after: u64,
        max_bytes: u64,
        first_always: bool,
        budget: &std::sync::Arc<FetchBudget>,
        mut prelisted: Option<TailListing>,
    ) -> Result<(Vec<SizedEntry>, bool), Error> {
        use futures::StreamExt;
        let mut previous_head = None;
        loop {
            // The listing is used by the first scan only: a rescan follows a deletion that
            // committed meanwhile, which a listing begun before it knows nothing about.
            let (records, mut speculation) =
                self.scan_slots(after, budget, prelisted.take()).await?;
            let seq = after + 1 + records.len() as u64;
            let start = records.iter().rposition(|(_, r)| r.tombstone).unwrap_or(0);
            let mut entries = vec![];
            let mut pruned = false;
            let mut included_bytes = 0u64;
            let mut truncated = false;
            // Out-of-line payloads are fetched concurrently (a cold reader of n of them paid n
            // serial round trips), yielded in WAL order, so entries are applied, budgeted, and
            // failed exactly as the serial loop did. Every fetch, including the speculative ones
            // `scan_slots` started, holds a share of one `FetchBudget`: at most
            // `TAIL_FETCH_CONCURRENCY` of them, and their summed stored sizes under
            // `TAIL_FETCH_BYTES` (the first always proceeds). A record without a size (older
            // releases) counts as the whole budget, so it fetches alone. Inline entries and
            // tombstones cost nothing.
            //
            // A share is held until the replay has consumed the entry (not merely until the GET
            // finishes), so fetched bodies waiting for their turn count against the budget.
            // Ordinary fetches are admitted here in WAL order, and the loop waits for the replay
            // to free room rather than admitting a later fetch ahead of an earlier one, so the
            // next entry to be consumed is never starved. Stopping early (budget, pruned, or
            // error) drops the fetches still in flight, speculative ones included, and with them
            // their bodies and shares.
            let mut pending = records.into_iter().skip(start).peekable();
            let mut in_flight = futures::stream::FuturesOrdered::new();
            loop {
                while in_flight.len() < TAIL_FETCH_LOOKAHEAD {
                    let Some((seq, record)) = pending.peek() else {
                        break;
                    };
                    let seq = *seq;
                    let key = self.record_payload_key(record);
                    let cost = fetch_cost(record);
                    // Speculative bodies of this slot or an earlier one that this record does not
                    // use (a losing write, a size mismatch) go now, freeing their shares.
                    let claimed = speculation.remove(&key);
                    while speculation
                        .first_key_value()
                        .is_some_and(|(k, _)| payload_slot(k).is_none_or(|slot| slot <= seq))
                    {
                        speculation.pop_first();
                    }
                    // A speculative body counts only for a record whose payload key is exactly
                    // the listed one, and whose recorded size (when it has one) agrees.
                    let speculative = (cost > 0)
                        .then_some(claimed)
                        .flatten()
                        .filter(|s| record.payload_bytes.is_none_or(|n| n == s.size));
                    let permit = if cost == 0 || speculative.is_some() {
                        None
                    } else {
                        // This record fetches on its own, so later speculative bodies must not
                        // hold budget it may need: drop them (a later record then fetches too).
                        speculation.clear();
                        match budget.try_acquire(cost) {
                            Some(permit) => Some(permit),
                            None if in_flight.is_empty() => Some(budget.acquire(cost).await),
                            // Wait for the replay to consume entries and free room.
                            None => break,
                        }
                    };
                    let (_, record) = pending.next().expect("peeked");
                    in_flight.push_back(async move {
                        let (body, permit) = match speculative {
                            // A failed speculative GET (including a payload deleted since the
                            // listing) falls back to the record's own fetch, under the same share.
                            Some(mut s) => match (&mut s.task).await {
                                Ok((Ok(body), permit)) => (Some(body), Some(permit)),
                                Ok((Err(_), permit)) => (None, Some(permit)),
                                Err(_) => (None, None),
                            },
                            None => (None, permit),
                        };
                        (seq, self.materialize_sized(&record, body).await, permit)
                    });
                }
                let Some((seq, materialized, _permit)) = in_flight.next().await else {
                    break;
                };
                match materialized {
                    Ok((entry, size)) => {
                        if included_bytes.saturating_add(size) > max_bytes
                            && !(first_always && entries.is_empty())
                        {
                            truncated = true;
                            break;
                        }
                        included_bytes += size;
                        entries.push(SizedEntry {
                            seq,
                            entry,
                            bytes: size,
                        });
                    }
                    Err(Error::Pruned) => {
                        pruned = true;
                        break;
                    }
                    Err(e) => return Err(e),
                }
            }
            if !pruned {
                return Ok((entries, truncated));
            }
            // A deletion may have committed after the record scan. Rescan to see
            // its tombstone; an unchanged head with a missing body is corruption.
            if previous_head == Some(seq - 1) {
                return Err(Error::Format);
            }
            previous_head = Some(seq - 1);
        }
    }
    /// Discover the head with one sorted listing on cold start.
    pub async fn head(&self) -> Result<u64, Error> {
        Ok(self
            .store
            .list(&format!("ns/{}/wal/", self.namespace))
            .await?
            .iter()
            .filter_map(|o| {
                o.key
                    .rsplit('/')
                    .next()?
                    .strip_suffix(".wal")?
                    .parse::<u64>()
                    .ok()
            })
            .max()
            .unwrap_or(0))
    }
    /// Persist an immutable manifest version.
    pub async fn publish_manifest(
        &self,
        seq: u64,
        manifest: &Manifest,
    ) -> Result<CreateResult, Error> {
        self.store.cached_bucket_format()?;
        // Even direct publishers must not overwrite a namespace they cannot understand.
        self.latest_manifest().await?;
        // The slot holds the whole manifest (compressed when large), so a cold reader needs
        // one GET after the listing. Older slots point at a separate payload object.
        if manifest.root {
            return Err(Error::Format);
        }
        let identity = Uuid::new_v4();
        let encoded = encode_manifest(manifest)?;
        let result = self
            .store
            .create_with_id(
                &format!("ns/{}/manifest/{seq:020}.json", self.namespace),
                encoded.clone(),
                identity,
            )
            .await?;
        if result == CreateResult::Conflict {
            self.store.check_bucket_format().await?;
        }
        if result == CreateResult::Created {
            // A copy at a fixed key, so a cold reader fetches the manifest in the same round trip
            // as the listing that confirms it is the newest. Best effort: readers verify it.
            // For a manifest of megabytes the copy omits the text headers, which a query that does
            // not rank by text never reads (`Manifest::reader_copy`).
            let above = compact_copy_above();
            let compact = if manifest.has_text_headers() && encoded.len() > above {
                encode_manifest(&manifest.reader_copy())
                    .ok()
                    // Worth the extra round trip a text query then pays only when much smaller
                    // (a threshold of zero, for tests, takes any).
                    .filter(|c| above == 0 || c.len() < encoded.len() / 2)
            } else {
                None
            };
            let mut pointer = seq.to_be_bytes().to_vec();
            pointer.extend_from_slice(compact.as_ref().unwrap_or(&encoded));
            let _ = self.store.put(&self.latest_key(), pointer).await;
        }
        Ok(result)
    }
    fn latest_key(&self) -> String {
        format!("ns/{}/manifest-latest", self.namespace)
    }
    /// Publish against exactly one predecessor. No retry may reuse stale indexer work.
    ///
    /// The check and create are safe together: a competing claim must occupy the
    /// same next slot before it can advance the epoch. A loser is always fenced.
    pub async fn publish_fenced(
        &self,
        predecessor: u64,
        epoch: u64,
        manifest: &Manifest,
    ) -> Result<u64, Error> {
        let latest = self.latest_manifest().await?;
        let (sequence, current_epoch) = latest
            .as_ref()
            .map(|(s, m)| (*s, m.indexer_epoch))
            .unwrap_or((0, 0));
        if sequence != predecessor
            || current_epoch != epoch
            || !(manifest.indexer_epoch == epoch || manifest.indexer_epoch == epoch + 1)
            || latest
                .as_ref()
                .is_some_and(|(_, m)| manifest.indexed_through < m.indexed_through)
        {
            return Err(Error::Fenced);
        }
        let mut manifest = manifest.clone();
        if predecessor > 0 {
            let bytes = self
                .store
                .get(&format!(
                    "ns/{}/manifest/{predecessor:020}.json",
                    self.namespace
                ))
                .await?;
            if let Some(payload) = slot_payload_key(&bytes) {
                manifest.retired.push(RetiredObject {
                    key: payload,
                    retired_at: Utc::now(),
                });
            }
        }
        if latest.as_ref().map_or(0, |(_, m)| m.indexed_through) < manifest.indexed_through {
            manifest
                .checkpoints
                .push((manifest.indexed_through, Utc::now()));
        }
        match self.publish_manifest(predecessor + 1, &manifest).await? {
            CreateResult::Conflict => Err(Error::Fenced),
            _ => Ok(predecessor + 1),
        }
    }
    /// Read an advisory lease. Missing leases permit a claim, never an unfenced publish.
    pub async fn indexer_lease(&self, epoch: u64) -> Result<Option<IndexerLease>, Error> {
        match self
            .store
            .get(&format!("ns/{}/indexer/{epoch:020}.json", self.namespace))
            .await
        {
            Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
            Err(bf_storage::Error::NotFound) => Ok(None),
            Err(e) => Err(e.into()),
        }
    }
    /// Record a create-only lease after winning an epoch claim in the manifest log.
    pub async fn create_lease(
        &self,
        epoch: u64,
        lease: &IndexerLease,
    ) -> Result<CreateResult, Error> {
        Ok(self
            .store
            .create(
                &format!("ns/{}/indexer/{epoch:020}.json", self.namespace),
                serde_json::to_vec(lease)?,
            )
            .await?)
    }
    /// Reclaim committed payloads through a checkpoint while preserving every slot fence.
    pub async fn prune_payloads(&self, through: u64) -> Result<(), Error> {
        self.prune_payloads_from(0, through).await
    }
    /// Like `prune_payloads`, for sequences in `(after, through]` only (the caller knows everything
    /// up to `after` is already reclaimed). Slots are processed concurrently: a serial pass over a
    /// long log would stall indexing for minutes.
    pub async fn prune_payloads_from(&self, after: u64, through: u64) -> Result<(), Error> {
        self.store.check_bucket_format().await?;
        self.latest_manifest().await?;
        use futures::StreamExt;
        let mut work = futures::stream::iter(after.saturating_add(1)..=through)
            .map(|seq| async move {
                if let Some(mut record) = self.record(seq).await?
                    && !record.tombstone
                    && !record.redacted
                {
                    if record.inline.take().is_some() {
                        record.redacted = true;
                        if !self
                            .store
                            .redact_with_id(&self.key(seq), record.encode()?, record.write_id)
                            .await?
                        {
                            return Err(Error::Fenced);
                        }
                    } else {
                        self.store.delete(&self.record_payload_key(&record)).await?;
                    }
                }
                Ok(())
            })
            .buffer_unordered(32);
        while let Some(done) = work.next().await {
            done?;
        }
        drop(work);
        let orphans: Vec<String> = self
            .store
            .list(&format!("ns/{}/wal-data/", self.namespace))
            .await?
            .into_iter()
            .filter(|object| {
                object
                    .key
                    .rsplit('/')
                    .next()
                    .and_then(|name| name.split_once('-'))
                    .filter(|(seq, _)| seq.len() == 20)
                    .and_then(|(seq, _)| seq.parse::<u64>().ok())
                    .is_some_and(|seq| seq <= through)
            })
            .map(|object| object.key)
            .collect();
        let mut deletes = futures::stream::iter(orphans)
            .map(|key| async move { self.store.delete(&key).await })
            .buffer_unordered(32);
        while let Some(done) = deletes.next().await {
            done?;
        }
        Ok(())
    }
    /// Read the most recent manifest if one exists.
    pub async fn latest_manifest(&self) -> Result<Option<(u64, Manifest)>, Error> {
        self.store.cached_bucket_format()?;
        self.manifest_after(0).await
    }
    /// Discover a newer immutable manifest, skipping payload reads and decoding when
    /// the caller already holds the latest generation. Listing still observes remote publications.
    pub async fn manifest_after(&self, known: u64) -> Result<Option<(u64, Manifest)>, Error> {
        self.manifest_view_after(known, ManifestView::Full).await
    }
    /// Rewrite the fixed-key reader copy of the newest manifest as the compact copy, for a namespace
    /// published before compact copies existed. Returns the sequence and the new copy's encoded size,
    /// or `None` when the manifest is small or has no text headers. Readers verify the copy against
    /// the manifest log, so a copy that lags a concurrent publication is ignored, not trusted.
    pub async fn write_reader_copy(&self) -> Result<Option<(u64, usize)>, Error> {
        self.store.cached_bucket_format()?;
        let Some((seq, manifest)) = self.latest_manifest().await? else {
            return Ok(None);
        };
        if !manifest.has_text_headers() {
            return Ok(None);
        }
        let compact = encode_manifest(&manifest.reader_copy())?;
        let mut pointer = seq.to_be_bytes().to_vec();
        pointer.extend_from_slice(&compact);
        let size = pointer.len();
        self.store.put(&self.latest_key(), pointer).await?;
        Ok(Some((seq, size)))
    }
    /// [`Wal::manifest_after`] with a choice of view. `ManifestView::Reader` may return the compact
    /// copy (`Manifest::root` set), which lacks the segments' text headers.
    pub async fn manifest_view_after(
        &self,
        known: u64,
        view: ManifestView,
    ) -> Result<Option<(u64, Manifest)>, Error> {
        self.store.cached_bucket_format()?;
        let result = self.manifest_view_after_inner(known, view).await;
        if matches!(
            &result,
            Err(Error::Manifest(_) | Error::Format | Error::Io(_))
        ) {
            // A newer writer may have advanced the bucket while this process was running.
            // Refresh only on failure; successful reads and publications need no marker I/O.
            self.store.check_bucket_format().await?;
        }
        result
    }
    async fn manifest_view_after_inner(
        &self,
        known: u64,
        view: ManifestView,
    ) -> Result<Option<(u64, Manifest)>, Error> {
        // A cold reader asks for the fixed-key copy while it lists; when the copy is the newest
        // manifest, that is one round trip instead of two. A copy that lags the listing is ignored.
        let t0 = std::time::Instant::now();
        let prefix = format!("ns/{}/manifest/", self.namespace);
        // A namespace with thousands of publications lists over several sequential pages. With
        // the copy in hand, only the manifests after it need listing (usually none, one page): take
        // whichever of the two ways of finding the newest sequence finishes first.
        use futures::FutureExt as _;
        let copy_read = async {
            if known == 0 {
                self.store.get(&self.latest_key()).await.ok()
            } else {
                None
            }
        }
        .shared();
        let tail = {
            let (copy_read, prefix) = (copy_read.clone(), &prefix);
            async move {
                let copy = copy_read.await?;
                let seq = u64::from_be_bytes(copy.get(..8)?.try_into().ok()?);
                let after = format!("{prefix}{seq:020}.json");
                let newer = self.store.list_after(prefix, &after).await.ok()?;
                Some((seq, after, newer))
            }
        };
        let full = self.store.list(&prefix);
        let tail = tail.boxed();
        let (objects, copy) = match futures::future::select(full.boxed(), tail).await {
            futures::future::Either::Left((listed, _)) => (listed?, copy_read.await),
            futures::future::Either::Right((Some((_, after, newer)), _)) => {
                let objects = if newer.is_empty() {
                    vec![bf_storage::ObjectInfo {
                        key: after,
                        size: 0,
                        last_modified: chrono::DateTime::from_timestamp(0, 0).unwrap_or_default(),
                    }]
                } else {
                    newer
                };
                (objects, copy_read.await)
            }
            futures::future::Either::Right((None, full)) => (full.await?, copy_read.await),
        };
        if std::env::var_os("BF_TRACE_STAGES").is_some() {
            eprintln!(
                "MANIFEST found newest after {} ms",
                t0.elapsed().as_millis()
            );
        }
        let Some(last) = objects.last() else {
            return Ok(None);
        };
        let seq: u64 = last
            .key
            .rsplit('/')
            .next()
            .and_then(|s| s.strip_suffix(".json"))
            .and_then(|s| s.parse().ok())
            .ok_or(Error::Format)?;
        if seq <= known {
            return Ok(None);
        }
        if let Some(copy) = copy
            && copy.len() > 8
            && copy[..8] == seq.to_be_bytes()
            && slot_payload_key(&copy[8..]).is_none()
        {
            let manifest = decode_manifest(&copy[8..])?;
            if view == ManifestView::Reader || !manifest.root {
                if std::env::var_os("BF_TRACE_STAGES").is_some() {
                    eprintln!("MANIFEST decoded after {} ms", t0.elapsed().as_millis());
                }
                return Ok(Some((seq, manifest)));
            }
        }
        let bytes = self.store.get(&last.key).await?;
        let manifest = if let Some(payload) = slot_payload_key(&bytes) {
            decode_manifest(&self.store.get(&payload).await?)?
        } else {
            decode_manifest(&bytes)?
        };
        Ok(Some((seq, manifest)))
    }
    /// Erase document-bearing payloads through a committed tombstone.
    /// The indexer retires segment files and manifest payloads separately.
    /// Tiny slot records remain occupied, fencing stale writers without retaining documents.
    pub async fn cleanup_deleted(&self, tombstone_seq: u64) -> Result<(), Error> {
        if !self
            .record(tombstone_seq)
            .await?
            .is_some_and(|r| r.tombstone)
        {
            return Err(Error::Format);
        }
        self.prune_payloads(tombstone_seq - 1).await?;
        // Manifest generations have their own sequence space. Keep their CAS
        // fences; readers replay the tombstone after any older checkpoint.
        Ok(())
    }
}

/// Request queue for group commit. A leader drains available requests into one WAL entry.
pub struct GroupCommit<T, R> {
    sender: tokio::sync::mpsc::Sender<Pending<T, R>>,
}
/// One request and its durable-commit reply channel.
pub struct Pending<T, R> {
    pub request: T,
    pub reply: tokio::sync::oneshot::Sender<R>,
}
impl<T, R> Clone for GroupCommit<T, R> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
        }
    }
}
impl<T: Send + 'static, R: Send + 'static> GroupCommit<T, R> {
    /// Create a bounded commit queue and its single leader receiver.
    pub fn channel(capacity: usize) -> (Self, tokio::sync::mpsc::Receiver<Pending<T, R>>) {
        let (sender, receiver) = tokio::sync::mpsc::channel(capacity);
        (Self { sender }, receiver)
    }
    /// Submit a request. Cancellation after submission does not cancel a durable write.
    pub async fn submit(&self, request: T) -> Result<R, ApiError> {
        let (reply, result) = tokio::sync::oneshot::channel();
        self.sender
            .send(Pending { request, reply })
            .await
            .map_err(|_| ApiError::new(503, "write coordinator unavailable"))?;
        result
            .await
            .map_err(|_| ApiError::new(503, "write coordinator unavailable"))
    }
}

/// Manifests carry namespace-wide term statistics and can reach megabytes of JSON, which every
/// cold query downloads. Large ones are zstd-compressed; plain JSON (always starting with `{`)
/// stays readable, so older manifests and older readers' files keep working.
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xB5, 0x2F, 0xFD];
const COMPRESS_ABOVE: usize = 64 << 10;
/// Manifests whose encoding is larger than this get a compact reader copy (when it is much
/// smaller). `BF_READER_COPY_MIN_BYTES` overrides it.
const COMPACT_COPY_ABOVE: usize = 256 << 10;

fn compact_copy_above() -> usize {
    std::env::var("BF_READER_COPY_MIN_BYTES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(COMPACT_COPY_ABOVE)
}

fn encode_manifest(manifest: &Manifest) -> Result<Vec<u8>, Error> {
    if !(1..=MANIFEST_FORMAT_VERSION).contains(&manifest.format_version) {
        return Err(Error::Manifest(format!(
            "unsupported format version {}; this binary supports up to {MANIFEST_FORMAT_VERSION}",
            manifest.format_version
        )));
    }
    let mut upgraded;
    let manifest = if manifest.format_version < MANIFEST_FORMAT_VERSION {
        upgraded = manifest.clone();
        upgraded.format_version = MANIFEST_FORMAT_VERSION;
        &upgraded
    } else {
        manifest
    };
    let json = serde_json::to_vec(manifest)?;
    if json.len() <= COMPRESS_ABOVE {
        return Ok(json);
    }
    zstd::stream::encode_all(json.as_slice(), 3).map_err(|_| Error::Format)
}

/// The payload object a manifest slot points at, for slots written before manifests were
/// stored inline. Inline slots (JSON or zstd) have none.
pub fn slot_payload_key(slot: &[u8]) -> Option<String> {
    if slot.starts_with(&ZSTD_MAGIC) {
        return None;
    }
    serde_json::from_slice::<serde_json::Value>(slot)
        .ok()?
        .get("payload")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
}

fn decode_manifest(bytes: &[u8]) -> Result<Manifest, Error> {
    if bytes.starts_with(&ZSTD_MAGIC) {
        let json = zstd::stream::decode_all(bytes).map_err(|_| Error::Format)?;
        return serde_json::from_slice(&json).map_err(|e| Error::Manifest(e.to_string()));
    }
    serde_json::from_slice(bytes).map_err(|e| Error::Manifest(e.to_string()))
}

#[cfg(test)]
mod manifest_codec_tests {
    use super::*;

    fn manifest_with_terms(terms: usize) -> Manifest {
        let mut text = TextStats::default();
        for i in 0..terms {
            text.document_frequencies
                .insert(format!("term{i:08}"), i as u64);
        }
        let mut stats = NamespaceStats::default();
        stats.text.insert("body".into(), text);
        Manifest {
            format_version: 1,
            schema: Default::default(),
            distance_metric: DistanceMetric::CosineDistance,
            id_type: AttributeType::Scalar(bf_types::ScalarType::Uint),
            created_at: Utc::now(),
            indexed_through: 7,
            indexer_epoch: 1,
            deleted: false,
            segments: vec![],
            stats,
            text_stats: None,
            ann_dirs: Default::default(),
            ann_tiers: Default::default(),
            lineage: Default::default(),
            updated_at: None,
            bulk_load_at: None,
            retired: vec![],
            checkpoints: vec![],
            pruned_through: 0,
            root: false,
        }
    }

    #[test]
    fn large_manifests_are_compressed_and_round_trip() {
        let big = manifest_with_terms(20_000);
        let plain = serde_json::to_vec(&big).unwrap();
        let packed = encode_manifest(&big).unwrap();
        assert!(packed.len() * 2 < plain.len());
        assert_eq!(decode_manifest(&packed).unwrap().indexed_through, 7);
        // Small manifests and legacy plain JSON stay readable as is.
        let small = encode_manifest(&manifest_with_terms(3)).unwrap();
        assert_eq!(small[0], b'{');
        assert_eq!(
            decode_manifest(&plain).unwrap().stats.text["body"]
                .document_frequencies
                .len(),
            20_000
        );
    }

    #[test]
    fn every_manifest_encoding_and_direct_deserializer_rejects_future_versions() {
        let mut value = serde_json::to_value(manifest_with_terms(3)).unwrap();
        for version in [0, u64::from(MANIFEST_FORMAT_VERSION) + 1, 256, u64::MAX] {
            value["format_version"] = serde_json::json!(version);
            let json = serde_json::to_vec(&value).unwrap();
            let compressed = zstd::stream::encode_all(json.as_slice(), 3).unwrap();
            for bytes in [&json, &compressed] {
                assert!(
                    decode_manifest(bytes)
                        .unwrap_err()
                        .to_string()
                        .contains(&format!("unsupported manifest format version {version}"))
                );
            }
            assert!(serde_json::from_slice::<Manifest>(&json).is_err());
        }
        let mut future = manifest_with_terms(3);
        future.format_version = MANIFEST_FORMAT_VERSION + 1;
        assert!(encode_manifest(&future).is_err());
        // Also fail closed if an extension accidentally forgets to raise its version.
        let mut value = serde_json::to_value(manifest_with_terms(3)).unwrap();
        value["future_objects"] = serde_json::json!(["segments/new-layout"]);
        assert!(decode_manifest(&serde_json::to_vec(&value).unwrap()).is_err());
        let file = serde_json::json!({
            "key": "segments/known", "size": 1, "metadata_len": 0,
            "future_object": "segments/new-layout"
        });
        assert!(serde_json::from_value::<SegmentFile>(file).is_err());
    }

    #[test]
    fn format_two_slab_sets_are_read_as_base_tiers_and_written_back_as_tiers() {
        let mut value = serde_json::to_value(manifest_with_terms(3)).unwrap();
        value["format_version"] = serde_json::json!(2);
        let file = serde_json::json!({"key": "ns/a/slabs/dir", "size": 1, "metadata_len": 0});
        value["ann_slabs"] = serde_json::json!({
            "vector": {
                "covered": [{"segment": "s1", "base": 0, "rows": 5, "live_generation": 0}],
                "slabs": [],
                "dir": file,
            }
        });
        let old = decode_manifest(&serde_json::to_vec(&value).unwrap()).unwrap();
        let tiers = &old.ann_tiers["vector"];
        assert_eq!(tiers.len(), 1);
        assert_eq!(tiers[0].covered[0].segment, "s1");
        assert_eq!(tiers[0].format, 1);
        let written: serde_json::Value =
            serde_json::from_slice(&encode_manifest(&old).unwrap()).unwrap();
        assert_eq!(written["format_version"], MANIFEST_FORMAT_VERSION);
        assert!(written.get("ann_slabs").is_none());
        assert_eq!(written["ann_tiers"]["vector"][0]["covered"][0]["rows"], 5);
        let again = decode_manifest(&serde_json::to_vec(&written).unwrap()).unwrap();
        assert_eq!(again.ann_tiers["vector"][0].format, 1);
    }
    #[test]
    fn format_four_tiers_and_lineage_upgrade_without_changing_their_objects() {
        assert_eq!(MANIFEST_FORMAT_VERSION, 5);
        let mut value = serde_json::to_value(manifest_with_terms(3)).unwrap();
        value["format_version"] = serde_json::json!(4);
        let file = serde_json::json!({"key": "ns/a/slabs/source", "size": 1, "metadata_len": 0});
        value["ann_tiers"] = serde_json::json!({"vector": [{
            "covered": [{"segment": "s1", "base": 0, "rows": 5, "live_generation": 0}],
            "slabs": [], "dir": file, "format": 1
        }]});
        value["lineage"] = serde_json::json!([{"source": "s1", "parts": [
            {"target": "s2", "rows": 5, "map": file}
        ]}]);
        let old = decode_manifest(&serde_json::to_vec(&value).unwrap()).unwrap();
        assert_eq!(old.format_version, 4);
        let encoded = encode_manifest(&old).unwrap();
        let upgraded = decode_manifest(&encoded).unwrap();
        assert_eq!(upgraded.format_version, 5);
        assert_eq!(upgraded.ann_tiers["vector"][0].dir.key, "ns/a/slabs/source");
        assert_eq!(upgraded.lineage[0].parts[0].map.key, "ns/a/slabs/source");
        assert_eq!(upgraded.lineage[0].parts[0].target, "s2");
    }
}

#[cfg(test)]
mod fetch_window_tests {
    use super::*;

    #[test]
    fn small_payloads_run_together_up_to_the_count_cap() {
        let mut w = FetchWindow::default();
        for _ in 0..TAIL_FETCH_CONCURRENCY {
            assert!(w.admit(150 * 1024));
        }
        assert!(!w.admit(150 * 1024));
        w.finish(150 * 1024);
        assert!(w.admit(150 * 1024));
    }

    #[test]
    fn bytes_bound_admission_and_an_oversized_payload_runs_alone() {
        let mut w = FetchWindow::default();
        let big = TAIL_FETCH_BYTES / 2 + 1;
        assert!(w.admit(big));
        assert!(!w.admit(big), "two halves plus one exceed the budget");
        w.finish(big);
        let huge = TAIL_FETCH_BYTES * 4;
        assert!(w.admit(1024));
        assert!(!w.admit(huge), "an oversized payload waits for others");
        w.finish(1024);
        assert!(w.admit(huge), "and proceeds when alone");
        w.finish(huge);
    }

    #[test]
    fn unknown_sizes_fetch_one_at_a_time() {
        let mut w = FetchWindow::default();
        assert!(w.admit(TAIL_FETCH_BYTES));
        assert!(!w.admit(TAIL_FETCH_BYTES));
        assert!(!w.admit(1));
        w.finish(TAIL_FETCH_BYTES);
        assert!(w.admit(TAIL_FETCH_BYTES));
    }

    #[tokio::test]
    async fn speculative_and_ordinary_fetches_share_one_budget() {
        let budget = std::sync::Arc::new(FetchBudget::default());
        // Speculative bodies (spawned tasks) and an ordinary fetch draw from the same bytes.
        let whole = budget.acquire(TAIL_FETCH_BYTES).await;
        let waiting = tokio::spawn({
            let budget = budget.clone();
            async move { budget.acquire(1).await.cost }
        });
        tokio::task::yield_now().await;
        assert!(!waiting.is_finished(), "waits while the budget is spent");
        drop(whole);
        assert_eq!(waiting.await.unwrap(), 1);
        // Count bound: the ninth waits, and a cancelled holder frees its share.
        let held: Vec<_> =
            futures::future::join_all((0..TAIL_FETCH_CONCURRENCY).map(|_| budget.acquire(1))).await;
        let ninth = tokio::spawn({
            let budget = budget.clone();
            async move { budget.acquire(1).await.cost }
        });
        tokio::task::yield_now().await;
        assert!(!ninth.is_finished());
        drop(held);
        assert_eq!(ninth.await.unwrap(), 1);
    }
}
