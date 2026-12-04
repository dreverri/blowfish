#![doc = include_str!("../README.md")]
mod cache;
mod catalog;
pub use catalog::{NextResult, PgCatalog};
mod catalog_tls;
#[cfg(feature = "bench-latency")]
mod delay;
mod diagnostics;
mod disk;
mod format;
mod hedge;
mod keyclass;
mod snapshot;
pub use snapshot::{CatalogSnapshot, ImportReport, ImportSource, SNAPSHOT_FORMAT};
mod local;
pub use keyclass::is_metadata_key;
mod mapped;
pub use diagnostics::{BackendMeasurement, BackendStats};
pub use format::BUCKET_FORMAT_VERSION;
mod observed;
use bytes::Bytes;
pub use cache::{CacheConfig, CacheStats, CacheStatsSnapshot, RangeReader};
use chrono::{DateTime, Utc};
use futures::{StreamExt, TryStreamExt};
use object_store::{ObjectStore, ObjectStoreExt, PutMode, PutOptions, path::Path};
use serde::{Deserialize, Serialize};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::Mutex;
use uuid::Uuid;

const MAGIC: &[u8; 8] = b"BFPUT001";
const HEADER: usize = 24;
/// How often the connection warmer re-touches its idle connections. Round C52 measured S3 closing
/// a connection that has been idle for about five seconds (a boto3 connection was reused after 5
/// seconds and replaced after 6; tcpdump shows S3 sending a TLS close_notify and a FIN to most of
/// an idle pool at once), and any connection after 100 requests. So at 15 seconds the pool is
/// full for about five seconds of every fifteen and sits at 0 to 80 sockets between touches, and
/// the first query after a quiet spell opens a few dozen connections. A 3 second refresh (and a
/// one-byte read of a marker object in place of the HEAD) kept 256 sockets and cut those new
/// connections from 21 to 9 a query, but did not make a 1M BM25 query after a 90 second gap any
/// faster (p50 203 ms against 187 for this interval, same instance), so the interval stays: it
/// would cost about 0.8 US cents an hour at the pool floor and 12 cents at 256 connections for no
/// measured latency.
/// Round C54 added: hyper drops a connection as soon as S3 closes it, so the pool never hands out
/// a dead socket (no EPIPE or ECONNRESET in 72 waves), and a connection that has to be opened costs
/// 10 to 13 ms before the response headers (about 1.5 ms more to receive 256 KiB on it). A rebuild
/// of the pool on the first read after a quiet spell opened 90 connections a query against 32 and
/// did not make the query faster (90 s idle 1M BM25 p50 253 ms against 246), so it was not kept.
const WARM_REFRESH: Duration = Duration::from_secs(15);
/// Safe storage errors. Backend messages are retained as sources, not displayed to HTTP clients.
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("cache prefetch concurrency limit reached")]
    PrefetchBusy,
    #[error("shared cache fetch failed")]
    Shared(#[source] Arc<Error>),
    #[error("object not found")]
    NotFound,
    #[error("object already exists")]
    AlreadyExists,
    #[error("storage configuration: {0}")]
    Config(&'static str),
    #[error("another live writer holds the storage prefix")]
    WriterActive,
    #[error("storage is read-only or its writer heartbeat failed")]
    ReadOnly,
    #[error(
        "bucket requires format version {required}; this binary supports up to {supported}; upgrade blowfish before writing or garbage collection"
    )]
    BucketFormat { required: u64, supported: u64 },
    #[error("object-store request failed")]
    Backend(#[source] object_store::Error),
    #[error("local storage I/O failed")]
    Io(#[from] std::io::Error),
    #[error("metadata catalog request failed: {0}")]
    Catalog(String),
    #[error("storage has no metadata catalog")]
    NoCatalog,
}
impl Error {
    fn from_shared(error: Arc<Self>) -> Self {
        match error.as_ref() {
            Self::NotFound => Self::NotFound,
            Self::AlreadyExists => Self::AlreadyExists,
            Self::Config(message) => Self::Config(message),
            _ => Self::Shared(error),
        }
    }
}
impl From<object_store::Error> for Error {
    fn from(e: object_store::Error) -> Self {
        match e {
            object_store::Error::NotFound { .. } => Self::NotFound,
            object_store::Error::AlreadyExists { .. }
            | object_store::Error::Precondition { .. } => Self::AlreadyExists,
            e => Self::Backend(e),
        }
    }
}
/// Result of a create-only operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CreateResult {
    Created,
    AlreadyCommitted,
    Conflict,
}
/// Coordination mode selected by startup probing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum StorageMode {
    Conditional,
    SingleWriter,
}
/// Runtime storage options; credentials may come from environment or an AWS profile.
#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct StorageConfig {
    pub url: String,
    pub endpoint: Option<String>,
    pub region: Option<String>,
    pub profile: Option<String>,
    pub read_only: bool,
    pub single_writer: bool,
    /// Budgets and concurrency limits for explicitly cached immutable reads.
    pub cache: CacheConfig,
    /// Idle object-store connections to keep open (S3 only; 0 disables; default 256).
    /// `BF_WARM_CONNECTIONS` overrides it.
    pub warm_connections: usize,
    /// A Postgres URL. When set, metadata keys (WAL commit records, manifests, leases,
    /// settings, and `_system/`) live in Postgres and only data stays in the bucket.
    pub catalog_url: Option<String>,
    /// For catalog administration (`blowfish catalog`): open without the bucket-catalog pairing
    /// check, so a snapshot can be loaded into an empty or replaced catalog. Never from a file.
    #[serde(skip)]
    pub catalog_admin: bool,
}
impl Default for StorageConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            endpoint: None,
            region: None,
            profile: None,
            read_only: false,
            single_writer: false,
            cache: CacheConfig::default(),
            warm_connections: 256,
            catalog_url: None,
            catalog_admin: false,
        }
    }
}
struct Inner {
    backend: Arc<dyn ObjectStore>,
    local: Option<Arc<local::Local>>,
    cache: cache::RangeCache,
    prefix: Path,
    mode: StorageMode,
    read_only: bool,
    healthy: AtomicBool,
    required_format: AtomicU64,
    writer: Uuid,
    serial: Mutex<()>,
    activity: Arc<observed::Activity>,
    catalog: Option<Arc<PgCatalog>>,
    /// The bucket itself, bypassing the catalog: data keys and catalog snapshots.
    bucket: Arc<dyn ObjectStore>,
}
/// Cloneable store handle. Creates carry a portable body header with a retry identity.
#[derive(Clone)]
pub struct Storage(Arc<Inner>, Arc<str>);
/// Immutable backend identity used to validate a durable local copy without downloading it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectIdentity {
    /// Physical object length, including any portable create header.
    pub size: u64,
    /// Backend entity tag. Absence requires a version identifier.
    pub etag: Option<String>,
    /// Backend generation or version identifier, when available.
    pub version: Option<String>,
}
/// Object metadata; size includes the portable conditional-create header, if present.
#[derive(Debug, Clone)]
pub struct ObjectInfo {
    pub key: String,
    pub size: u64,
    pub last_modified: DateTime<Utc>,
}
#[derive(Serialize, Deserialize)]
struct Heartbeat {
    writer: String,
    updated_at: DateTime<Utc>,
}
impl Storage {
    /// The block cache's memory budget in bytes, and the directory of its disk tier when it has
    /// one (background jobs size themselves around the first and put scratch files in the second).
    pub fn cache_limits(&self) -> (u64, Option<std::path::PathBuf>) {
        let config = &self.0.cache.config;
        (
            if self.0.cache.mapped.get().is_some() {
                0
            } else {
                config.memory_bytes
            },
            config.disk_dir.clone().filter(|_| config.disk_bytes > 0),
        )
    }
    /// The disk block cache's byte budget, or 0 without a disk tier.
    pub fn disk_cache_bytes(&self) -> u64 {
        let config = &self.0.cache.config;
        if config.disk_dir.is_some() {
            config.disk_bytes
        } else {
            0
        }
    }
    /// The simultaneous object-store reads this store allows: its connection budget (see
    /// `CacheConfig::fetch_concurrency`). Background work sizes its own parallelism from it.
    pub fn fetch_concurrency(&self) -> usize {
        self.0.cache.config.fetch_concurrency
    }
    /// Stable, opaque identity of the backend and root prefix for durable local caches.
    /// Scoped views share this identity, and must additionally separate their relative keys.
    pub fn cache_identity(&self) -> Option<String> {
        self.0
            .cache
            .config
            .namespace
            .as_ref()
            .map(crate::disk::digest)
    }
    /// Read an immutable object's entity tag, version, and physical length using HEAD only.
    /// A backend providing neither an entity tag nor a version cannot validate durable copies.
    pub async fn object_identity(&self, key: &str) -> Result<ObjectIdentity, Error> {
        let meta = self.0.backend.head(&self.path(key)).await?;
        Ok(ObjectIdentity {
            size: meta.size,
            etag: meta.e_tag,
            version: meta.version,
        })
    }
    /// Whether immutable local reads use native memory mappings, independently of the block
    /// cache's budget (which [`Storage::cache_limits`] reports as zero for mapped stores).
    pub fn has_mapped_reads(&self) -> bool {
        self.0.cache.mapped.get().is_some()
    }
    /// Empty this store's block caches. For benchmarks that need a cache-cold, process-warm
    /// state; no public route calls it.
    pub fn drop_caches(&self) {
        self.0.cache.drop_all();
    }
    /// Open a local or S3-compatible URL, probe create semantics, and acquire a fallback heartbeat.
    /// Writable local stores always fsync file data and publication directories before success.
    pub async fn open(config: &StorageConfig) -> Result<Self, Error> {
        let url = url::Url::parse(&config.url).map_err(|_| Error::Config("invalid storage URL"))?;
        let mut namespace = config.url.clone();
        let mut local = None;
        // Benchmarks only, in builds with the `bench-latency` feature: `BF_BENCH_STORE_LATENCY_MS`
        // delays every request to a `file://` store, to stand in for S3 on a local disk. It also
        // turns off the local fast paths (mapped reads), which an object store does not have.
        #[cfg(feature = "bench-latency")]
        let latency = std::env::var("BF_BENCH_STORE_LATENCY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .filter(|v| *v > 0)
            .map(Duration::from_millis);
        // `BF_BENCH_META_LATENCY_MS`, when set, delays metadata requests (`is_metadata_key`)
        // by that much instead, to model metadata held in a database next to the server.
        #[cfg(feature = "bench-latency")]
        let meta_latency = std::env::var("BF_BENCH_META_LATENCY_MS")
            .ok()
            .and_then(|v| v.parse::<u64>().ok())
            .map(Duration::from_millis);
        #[cfg(not(feature = "bench-latency"))]
        let latency: Option<Duration> = None;
        let (backend, prefix): (Arc<dyn ObjectStore>, Path) = match url.scheme() {
            "file" => {
                let path = url
                    .to_file_path()
                    .map_err(|_| Error::Config("invalid file URL"))?;
                let read_only = config.read_only;
                let disk = tokio::task::spawn_blocking(move || local::Local::open(path, read_only))
                    .await
                    .map_err(|_| Error::Config("local open task failed"))??;
                match latency {
                    #[cfg(feature = "bench-latency")]
                    Some(delay) => (
                        Arc::new(delay::Delayed {
                            inner: Arc::new(disk.backend.clone()),
                            delay,
                            meta_delay: meta_latency.unwrap_or(delay),
                        }),
                        Path::default(),
                    ),
                    _ => {
                        local = Some(disk.clone());
                        (Arc::new(disk.backend.clone()), Path::default())
                    }
                }
            }
            "s3" => {
                let bucket = url
                    .host_str()
                    .ok_or(Error::Config("S3 URL needs a bucket"))?;
                // Parallel ranged reads each need a connection (HTTP/1), and a new TLS connection
                // costs about 65 ms, so keep idle connections for ten minutes instead of 90 seconds.
                let mut b = object_store::aws::AmazonS3Builder::from_env()
                    .with_bucket_name(bucket)
                    .with_client_options(
                        object_store::ClientOptions::new()
                            .with_pool_idle_timeout(Duration::from_secs(600)),
                    );
                if let Some(endpoint) = &config.endpoint {
                    b = b
                        .with_endpoint(endpoint)
                        .with_allow_http(endpoint.starts_with("http://"));
                }
                if let Some(region) = &config.region {
                    b = b.with_region(region);
                }
                if let Some(profile) = &config.profile {
                    let credentials = profile_credentials(profile)?;
                    b = b
                        .with_access_key_id(&credentials.0)
                        .with_secret_access_key(&credentials.1);
                    if let Some(token) = credentials.2 {
                        b = b.with_token(token);
                    }
                }
                use object_store::aws::AmazonS3ConfigKey;
                namespace = serde_json::to_string(&(
                    &config.url,
                    b.get_config_value(&AmazonS3ConfigKey::S3Endpoint)
                        .or_else(|| b.get_config_value(&AmazonS3ConfigKey::Endpoint)),
                    b.get_config_value(&AmazonS3ConfigKey::Region),
                ))
                .expect("cache identity serializes");
                (
                    Arc::new(b.build()?),
                    Path::from_url_path(url.path())
                        .map_err(|_| Error::Config("invalid S3 prefix"))?,
                )
            }
            "gs" => {
                let bucket = url
                    .host_str()
                    .ok_or(Error::Config("GCS URL needs a bucket"))?;
                if config.region.is_some() || config.profile.is_some() {
                    return Err(Error::Config(
                        "storage region and profile apply to S3 only; GCS takes credentials from GOOGLE_APPLICATION_CREDENTIALS, gcloud's application default credentials, or the instance's service account",
                    ));
                }
                // Credentials, in order: GOOGLE_SERVICE_ACCOUNT (a key file), GOOGLE_SERVICE_ACCOUNT_KEY,
                // GOOGLE_APPLICATION_CREDENTIALS or gcloud's application default credentials, then
                // the metadata server. Conditional creates use `ifGenerationMatch=0`.
                let mut b = object_store::gcp::GoogleCloudStorageBuilder::from_env()
                    .with_bucket_name(bucket)
                    .with_client_options(
                        object_store::ClientOptions::new()
                            .with_pool_idle_timeout(Duration::from_secs(600))
                            .with_allow_http(
                                config
                                    .endpoint
                                    .as_deref()
                                    .is_some_and(|e| e.starts_with("http://")),
                            ),
                    );
                // An emulator such as fake-gcs-server (with GOOGLE_SKIP_SIGNATURE=true).
                if let Some(endpoint) = &config.endpoint {
                    b = b.with_base_url(endpoint.trim_end_matches('/'));
                }
                namespace = serde_json::to_string(&(&config.url, &config.endpoint))
                    .expect("cache identity serializes");
                (
                    Arc::new(b.build()?),
                    Path::from_url_path(url.path())
                        .map_err(|_| Error::Config("invalid GCS prefix"))?,
                )
            }
            "memory" => {
                // Each open creates a different ephemeral backend, even with the same URL.
                namespace = format!("memory:{}", Uuid::new_v4());
                (
                    Arc::new(object_store::memory::InMemory::new()),
                    Path::default(),
                )
            }
            _ => {
                return Err(Error::Config(
                    "supported storage schemes are file, s3, gs, and memory",
                ));
            }
        };
        let mut cache = config.cache.clone();
        if cache.namespace.is_none() {
            cache.namespace = Some(namespace);
        }
        let mapped_reads = local.is_some();
        let catalog = match &config.catalog_url {
            Some(url) => Some(PgCatalog::connect(url, &config.url).await?),
            None => None,
        };
        let store = Self::from_backend_with_local(
            backend,
            prefix,
            config.read_only,
            config.single_writer,
            cache,
            local,
            catalog.map(|c| (c, !config.catalog_admin)),
        )
        .await?;
        if cfg!(unix) && url.scheme() == "file" && mapped_reads {
            let root = url
                .to_file_path()
                .map_err(|_| Error::Config("invalid file URL"))?;
            let _ = store.0.cache.mapped.set(mapped::Mapped::new(root)?);
        }
        if url.scheme() == "s3" {
            let fixed = std::env::var("BF_WARM_CONNECTIONS")
                .ok()
                .and_then(|v| v.parse().ok());
            let floor = std::env::var("BF_WARM_FLOOR")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(16);
            store.spawn_connection_warmer(PoolSizer::new(
                fixed,
                config.warm_connections,
                floor,
                1024,
                Duration::from_secs(600),
            ));
        }
        Ok(store)
    }
    /// Keep idle connections open to the object store: a cold wave of N parallel reads otherwise
    /// pays a TLS handshake per request (measured at about 65 ms each, and about half the wall
    /// time of a 250-request wave). The pool follows the largest recent wave (see `PoolSizer`),
    /// grows within seconds of a bigger wave, and decays to a small floor after an idle period, so
    /// an idle server does not pay for hundreds of keepalive HEADs. Refreshes every
    /// [`WARM_REFRESH`], before S3 closes an idle connection.
    fn spawn_connection_warmer(&self, mut sizer: PoolSizer) {
        if sizer.fixed == Some(0) {
            return;
        }
        // The warmer never holds the store itself, only a weak reference to check that it is
        // still alive: if it upgraded, the store's last drop could land in this task, and the
        // caches (and their byte gauges) would be released after the owner's drop returned.
        let weak = Arc::downgrade(&self.0);
        let backend = self.0.backend.clone();
        let activity = self.0.activity.clone();
        let path = Path::from(format!("{}/.warm", self.0.prefix));
        tokio::spawn(async move {
            let mut warmed = 0usize;
            let mut last_refresh: Option<std::time::Instant> = None;
            loop {
                if weak.strong_count() == 0 {
                    break;
                }
                let peak = activity.take_peak();
                let now = std::time::Instant::now();
                let target = sizer.observe(peak, now);
                let due = last_refresh.is_none_or(|t| now.duration_since(t) >= WARM_REFRESH);
                if target > 0 && (due || target > warmed) {
                    // HEAD of a missing key answers 404 on a connection that then returns to the pool.
                    futures::future::join_all((0..target).map(|_| backend.head(&path))).await;
                    warmed = target;
                    last_refresh = Some(std::time::Instant::now());
                }
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
    }
    /// Wrap an object_store backend, whose caller supplies its durability policy.
    /// Read-only instances do not run a mutating CAS probe.
    pub async fn from_backend(
        backend: Arc<dyn ObjectStore>,
        prefix: Path,
        read_only: bool,
        force_single: bool,
    ) -> Result<Self, Error> {
        Self::from_backend_with_cache(
            backend,
            prefix,
            read_only,
            force_single,
            CacheConfig::default(),
        )
        .await
    }
    /// Wrap a backend with explicit cache budgets. Disk caching requires a stable, unique
    /// `cache.namespace` identifying the bucket/backend; the storage prefix is added here.
    pub async fn from_backend_with_cache(
        backend: Arc<dyn ObjectStore>,
        prefix: Path,
        read_only: bool,
        force_single: bool,
        cache: CacheConfig,
    ) -> Result<Self, Error> {
        Self::from_backend_with_local(backend, prefix, read_only, force_single, cache, None, None)
            .await
    }
    /// [`Self::from_backend`] with metadata keys kept in a Postgres catalog.
    pub async fn from_backend_with_catalog(
        backend: Arc<dyn ObjectStore>,
        prefix: Path,
        read_only: bool,
        catalog: Arc<PgCatalog>,
    ) -> Result<Self, Error> {
        Self::from_backend_with_local(
            backend,
            prefix,
            read_only,
            false,
            CacheConfig::default(),
            None,
            Some((catalog, true)),
        )
        .await
    }
    async fn from_backend_with_local(
        backend: Arc<dyn ObjectStore>,
        prefix: Path,
        read_only: bool,
        force_single: bool,
        mut cache: CacheConfig,
        local: Option<Arc<local::Local>>,
        catalog: Option<(Arc<PgCatalog>, bool)>,
    ) -> Result<Self, Error> {
        if let Some(namespace) = &mut cache.namespace {
            *namespace = serde_json::to_string(&(&namespace, prefix.as_ref()))
                .expect("cache identity serializes");
        }
        let cache = cache::RangeCache::open(cache).await?;
        let activity = Arc::new(observed::Activity::default());
        let bucket = backend.clone();
        let (catalog, check_pairing) = match catalog {
            Some((catalog, pair)) => (Some(catalog), pair),
            None => (None, false),
        };
        let backend: Arc<dyn ObjectStore> = match &catalog {
            Some(catalog) => {
                let meta = catalog::PgStore(catalog.clone());
                if check_pairing {
                    catalog::pair(&*backend, &meta, &prefix, read_only).await?;
                }
                Arc::new(catalog::Routed {
                    data: backend,
                    meta,
                })
            }
            None => backend,
        };
        let backend: Arc<dyn ObjectStore> = Arc::new(observed::Observed(backend, activity.clone()));
        // Refuse newer buckets before even the mutating CAS probe or heartbeat.
        let required_format = format::check(&*backend, &prefix).await?;
        let conditional = if read_only {
            true
        } else {
            probe_backend(&*backend, &prefix).await?
        };
        let mode = if conditional && !force_single {
            StorageMode::Conditional
        } else {
            StorageMode::SingleWriter
        };
        let store = Self(
            Arc::new(Inner {
                backend,
                local,
                cache,
                prefix,
                mode,
                read_only,
                healthy: AtomicBool::new(true),
                required_format: AtomicU64::new(required_format),
                writer: Uuid::new_v4(),
                serial: Mutex::new(()),
                activity,
                catalog,
                bucket,
            }),
            Arc::from(""),
        );
        if mode == StorageMode::SingleWriter && !read_only {
            store.acquire_heartbeat().await?;
            let weak = Arc::downgrade(&store.0);
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let Some(inner) = weak.upgrade() else { break };
                    let store = Storage(inner, Arc::from(""));
                    if store.refresh_heartbeat().await.is_err() {
                        store.0.healthy.store(false, Ordering::Release);
                        break;
                    }
                }
            });
        }
        if !read_only {
            store.ensure_bucket_format().await?;
        }
        store.spawn_bucket_format_refresher();
        Ok(store)
    }
    /// Selected write coordination mode.
    pub fn mode(&self) -> StorageMode {
        self.0.mode
    }
    /// Whether this process is the one writer of the prefix, by contract: the store runs in
    /// single-writer mode (so no other process appends to the WAL; others only read, with
    /// `read_only`), this process may write, and its writer heartbeat is still being refreshed
    /// (a failed refresh means another writer may have taken over, so the claim is withdrawn).
    /// A reader may then treat everything this process committed as the whole log.
    pub fn is_sole_writer(&self) -> bool {
        self.0.mode == StorageMode::SingleWriter
            && !self.0.read_only
            && self.0.healthy.load(Ordering::Acquire)
    }
    /// Whether writes are disabled.
    pub fn is_read_only(&self) -> bool {
        self.0.read_only
    }
    fn path(&self, key: &str) -> Path {
        if self.1.is_empty() {
            Path::from(format!("{}/{key}", self.0.prefix))
        } else {
            Path::from(format!("{}/{}/{key}", self.0.prefix, self.1))
        }
    }
    /// Identity of a key within the shared range cache: unique across scoped views.
    fn cache_key(&self, key: &str) -> String {
        if self.1.is_empty() {
            key.to_owned()
        } else {
            format!("{}/{key}", self.1)
        }
    }
    /// A view of this store rooted at a sub-prefix, such as `projects/acme`. It shares the
    /// backend, caches, write mode, and health with the original, and sees only keys beneath
    /// the sub-prefix. System state such as the writer heartbeat stays with the root store.
    pub fn scoped(&self, sub: &str) -> Self {
        let sub = sub.trim_matches('/');
        let joined = if self.1.is_empty() {
            sub.to_owned()
        } else {
            format!("{}/{sub}", self.1)
        };
        Self(self.0.clone(), Arc::from(joined))
    }
    fn writable(&self) -> Result<(), Error> {
        let required = self.0.required_format.load(Ordering::Acquire);
        if required > BUCKET_FORMAT_VERSION {
            return Err(Error::BucketFormat {
                required,
                supported: BUCKET_FORMAT_VERSION,
            });
        }
        if self.0.read_only || !self.0.healthy.load(Ordering::Acquire) {
            Err(Error::ReadOnly)
        } else {
            Ok(())
        }
    }
    /// Read an entire object, removing any portable create header.
    pub async fn get(&self, key: &str) -> Result<Bytes, Error> {
        let bytes = self.0.backend.get(&self.path(key)).await?.bytes().await?;
        Ok(if bytes.starts_with(MAGIC) && bytes.len() >= HEADER {
            bytes.slice(HEADER..)
        } else {
            bytes
        })
    }
    /// Read an exact logical byte range (header offsets are hidden).
    pub async fn get_range(&self, key: &str, range: Range<u64>) -> Result<Bytes, Error> {
        let path = self.path(key);
        let meta = self.0.backend.head(&path).await?;
        if meta.size == 0 {
            return if range == (0..0) {
                Ok(Bytes::new())
            } else {
                Err(Error::Config("invalid object range"))
            };
        }
        let prefix = self
            .0
            .backend
            .get_range(&path, 0..meta.size.min(HEADER as u64))
            .await?;
        let header = if prefix.starts_with(MAGIC) && prefix.len() >= HEADER {
            HEADER as u64
        } else {
            0
        };
        if range.start > range.end || range.end > meta.size - header {
            return Err(Error::Config("invalid object range"));
        }
        if range.is_empty() {
            return Ok(Bytes::new());
        }
        Ok(self
            .0
            .backend
            .get_range(&path, range.start + header..range.end + header)
            .await?)
    }
    /// Read object metadata without downloading the payload.
    pub async fn head(&self, key: &str) -> Result<ObjectInfo, Error> {
        if let Some(mapped) = self.0.cache.mapped.get()
            && !self.in_catalog(&self.path(key))
        {
            let start = std::time::Instant::now();
            let result = mapped.head(&self.path(key));
            observed::record_inline_head(start, &result);
            let (size, last_modified) = result?;
            return Ok(ObjectInfo {
                key: key.into(),
                size,
                last_modified,
            });
        }
        let m = self.0.backend.head(&self.path(key)).await?;
        Ok(ObjectInfo {
            key: key.into(),
            size: m.size,
            last_modified: m.last_modified,
        })
    }
    /// Wait for disk-cache writes that were started behind reads (they never delay a read).
    pub async fn flush_cache(&self) {
        self.0.cache.flush().await;
    }
    /// Replace an object. Only heartbeats and explicit mutable system objects should use this.
    pub async fn put(&self, key: &str, value: impl Into<Bytes>) -> Result<(), Error> {
        self.writable()?;
        let value = value.into();
        // Escape the reserved prefix so arbitrary overwrite payloads round-trip.
        let value = if value.starts_with(MAGIC) {
            let mut encoded = Vec::with_capacity(HEADER + value.len());
            encoded.extend_from_slice(MAGIC);
            encoded.extend_from_slice(&[0; 16]);
            encoded.extend_from_slice(&value);
            Bytes::from(encoded)
        } else {
            value
        };
        let path = self.path(key);
        self.prepare_local(&path).await?;
        self.0.backend.put(&path, value.into()).await?;
        Ok(())
    }
    /// Create with a random retry identity. Conflicts never overwrite an existing object.
    pub async fn create(&self, key: &str, value: impl Into<Bytes>) -> Result<CreateResult, Error> {
        self.create_with_id(key, value, Uuid::new_v4()).await
    }
    /// Upload an immutable object under a key no other writer can use (for example a segment
    /// file under a fresh UUID prefix). Large values go up as concurrent multipart parts,
    /// which is several times faster than one PUT stream. Multipart uploads cannot be
    /// conditional, so unlike [`Self::create`] this overwrites: callers must guarantee key
    /// uniqueness. Small values and single-writer stores use [`Self::create`].
    pub async fn create_unique(
        &self,
        key: &str,
        value: impl Into<Bytes>,
    ) -> Result<CreateResult, Error> {
        self.create_unique_sized(key, value, 32 << 20, 16 << 20)
            .await
    }
    /// Whether the store supports conditional creates, and so multipart uploads here.
    pub fn is_conditional(&self) -> bool {
        self.0.mode == StorageMode::Conditional
    }
    /// [`Self::create_unique`] with explicit thresholds: values of at least `multipart_min`
    /// bytes go up in parts of `part` bytes (object stores need at least 5 MiB per part).
    pub async fn create_unique_sized(
        &self,
        key: &str,
        value: impl Into<Bytes>,
        multipart_min: usize,
        part: usize,
    ) -> Result<CreateResult, Error> {
        const MIN_PART: usize = 5 << 20;
        let (min, part) = (multipart_min, part.max(MIN_PART));
        let value = value.into();
        if value.len() < min || self.0.mode != StorageMode::Conditional {
            return self.create(key, value).await;
        }
        self.writable()?;
        let path = self.path(key);
        self.prepare_local(&path).await?;
        let upload = self.0.backend.put_multipart(&path).await?;
        let mut writer = object_store::WriteMultipart::new_with_chunk_size(upload, part);
        let mut header = Vec::with_capacity(HEADER);
        header.extend_from_slice(MAGIC);
        header.extend_from_slice(Uuid::new_v4().as_bytes());
        writer.put(header.into());
        let mut offset = 0;
        let result = async {
            while offset < value.len() {
                writer.wait_for_capacity(8).await?;
                let end = (offset + part).min(value.len());
                writer.put(value.slice(offset..end));
                offset = end;
            }
            Ok::<_, object_store::Error>(())
        }
        .await;
        match result {
            Ok(()) => {
                writer.finish().await?;
                Ok(CreateResult::Created)
            }
            Err(e) => {
                let _ = writer.abort().await;
                Err(e.into())
            }
        }
    }
    /// Create with a caller-retained identity. A retry of an already committed put succeeds.
    pub async fn create_with_id(
        &self,
        key: &str,
        value: impl Into<Bytes>,
        write_id: Uuid,
    ) -> Result<CreateResult, Error> {
        self.writable()?;
        let _guard = if self.0.mode == StorageMode::SingleWriter {
            Some(self.0.serial.lock().await)
        } else {
            None
        };
        let path = self.path(key);
        self.prepare_local(&path).await?;
        let value = value.into();
        let mut payload = Vec::with_capacity(HEADER + value.len());
        payload.extend_from_slice(MAGIC);
        payload.extend_from_slice(write_id.as_bytes());
        payload.extend_from_slice(&value);
        if self.0.mode == StorageMode::SingleWriter {
            match self.0.backend.get(&path).await {
                Ok(found) => {
                    return self
                        .recovered_identity(&path, &found.bytes().await?, write_id)
                        .await;
                }
                Err(object_store::Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        let mode = if self.0.mode == StorageMode::Conditional {
            PutMode::Create
        } else {
            PutMode::Overwrite
        };
        match self
            .0
            .backend
            .put_opts(
                &path,
                Bytes::from(payload).into(),
                PutOptions {
                    mode,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(_) => Ok(CreateResult::Created),
            Err(
                object_store::Error::AlreadyExists { .. }
                | object_store::Error::Precondition { .. },
            ) => {
                self.recovered_identity(
                    &path,
                    &self.0.backend.get(&path).await?.bytes().await?,
                    write_id,
                )
                .await
            }
            Err(e) => {
                // Resolve a lost response before reporting failure; retry once with the same identity.
                match self.0.backend.get(&path).await {
                    Ok(found) => {
                        self.recovered_identity(&path, &found.bytes().await?, write_id)
                            .await
                    }
                    Err(object_store::Error::NotFound { .. }) => Err(e.into()),
                    Err(_) => Err(e.into()),
                }
            }
        }
    }
    /// Atomically redact an occupied permanent fence, retaining its create/retry identity.
    ///
    /// This is NOT a general compare-and-swap operation: every concurrent caller for
    /// this key must supply the identical, final redacted value. The key must never
    /// be deleted or reused. An overwrite never exposes an absent slot, so stalled
    /// create-only writers remain fenced, including during concurrent redactions.
    /// Returns false for a missing fence or a different identity.
    pub async fn redact_with_id(
        &self,
        key: &str,
        value: impl Into<Bytes>,
        write_id: Uuid,
    ) -> Result<bool, Error> {
        self.writable()?;
        let _guard = if self.0.mode == StorageMode::SingleWriter {
            Some(self.0.serial.lock().await)
        } else {
            None
        };
        let path = self.path(key);
        self.prepare_local(&path).await?;
        let current = match self.0.backend.get(&path).await {
            Ok(found) => found.bytes().await?,
            Err(object_store::Error::NotFound { .. }) => return Ok(false),
            Err(e) => return Err(e.into()),
        };
        if identity(&current, write_id) != CreateResult::AlreadyCommitted {
            return Ok(false);
        }
        let value = value.into();
        let mut encoded = Vec::with_capacity(HEADER + value.len());
        encoded.extend_from_slice(MAGIC);
        encoded.extend_from_slice(write_id.as_bytes());
        encoded.extend_from_slice(&value);
        let encoded = Bytes::from(encoded);
        if current == encoded {
            self.recover_local(&path).await?;
            return Ok(true);
        }
        match self.0.backend.put(&path, encoded.clone().into()).await {
            Ok(_) => Ok(true),
            Err(e) => {
                // A lost overwrite response is successful only when the final body is visible.
                if let Ok(found) = self.0.backend.get(&path).await
                    && found.bytes().await.is_ok_and(|bytes| bytes == encoded)
                {
                    self.recover_local(&path).await?;
                    return Ok(true);
                }
                Err(e.into())
            }
        }
    }
    /// Whether a path is served by the metadata catalog rather than the bucket.
    fn in_catalog(&self, path: &Path) -> bool {
        self.0.catalog.is_some() && is_metadata_key(path.as_ref())
    }
    /// Whether metadata lives in a Postgres catalog.
    pub fn has_catalog(&self) -> bool {
        self.0.catalog.is_some()
    }
    /// Create one WAL slot. With a catalog, slot creation queues per namespace and records the
    /// entry's schema fingerprint (`None`: unknown) for [`Self::create_next`]'s conflict check;
    /// without one this is [`Self::create_with_id`].
    pub async fn create_slot(
        &self,
        key: &str,
        value: impl Into<Bytes>,
        write_id: Uuid,
        fp: Option<i64>,
        tombstone: bool,
    ) -> Result<CreateResult, Error> {
        let Some(catalog) = &self.0.catalog else {
            return self.create_with_id(key, value, write_id).await;
        };
        self.writable()?;
        let path = self.path(key);
        catalog
            .create_slot(
                path.as_ref(),
                with_header(write_id, &value.into()),
                write_id,
                fp,
                tombstone,
            )
            .await
    }
    /// Commit at the next free slot of the WAL directory `dir` (such as `ns/a/wal/`) after
    /// `known`, unless an entry committed after `known` conflicts (DuckLake-style rebasing;
    /// needs a catalog).
    pub async fn create_next(
        &self,
        dir: &str,
        known: u64,
        value: impl Into<Bytes>,
        write_id: Uuid,
        fp: i64,
        tombstone: bool,
    ) -> Result<NextResult, Error> {
        let Some(catalog) = &self.0.catalog else {
            return Err(Error::NoCatalog);
        };
        self.writable()?;
        let dir = format!("{}/", self.path(dir).as_ref());
        catalog
            .create_next(
                &dir,
                known,
                with_header(write_id, &value.into()),
                write_id,
                fp,
                tombstone,
            )
            .await
    }
    /// With a catalog: make sure write `write_id`, staged for no slot, can never commit under the
    /// WAL directory `dir`. Returns false if it already committed. The payload may be deleted only
    /// after this returns true.
    pub async fn abandon_write(&self, dir: &str, write_id: Uuid) -> Result<bool, Error> {
        let Some(catalog) = &self.0.catalog else {
            return Err(Error::NoCatalog);
        };
        self.writable()?;
        let dir = format!("{}/", self.path(dir).as_ref());
        catalog.abandon(&dir, write_id).await
    }
    async fn prepare_local(&self, path: &Path) -> Result<(), Error> {
        if self.in_catalog(path) {
            return Ok(());
        }
        if let Some(local) = &self.0.local {
            local.prepare(path).await?;
        }
        Ok(())
    }
    async fn recover_local(&self, path: &Path) -> Result<(), Error> {
        if self.in_catalog(path) {
            return Ok(());
        }
        if let Some(local) = &self.0.local {
            local.recover(path).await?;
        }
        Ok(())
    }
    async fn recovered_identity(
        &self,
        path: &Path,
        bytes: &[u8],
        write_id: Uuid,
    ) -> Result<CreateResult, Error> {
        let result = identity(bytes, write_id);
        if result == CreateResult::AlreadyCommitted {
            self.recover_local(path).await?;
        }
        Ok(result)
    }
    /// List objects under a relative prefix, sorted by key.
    pub async fn list(&self, prefix: &str) -> Result<Vec<ObjectInfo>, Error> {
        self.list_from(prefix, None).await
    }
    /// List objects under a relative prefix whose keys sort after `after` (a relative key), sorted
    /// by key. On S3 this is one request however many keys sort before `after`.
    pub async fn list_after(&self, prefix: &str, after: &str) -> Result<Vec<ObjectInfo>, Error> {
        self.list_from(prefix, Some(after)).await
    }
    /// The first `limit` objects under a relative prefix, sorted by key, and whether more exist.
    /// On S3 this reads one page (up to 1,000 keys) when `limit` is at most 1,000, however many
    /// keys follow: a caller that only wants a short listing never pays for a long one.
    pub async fn list_page(
        &self,
        prefix: &str,
        limit: usize,
    ) -> Result<(Vec<ObjectInfo>, bool), Error> {
        let mut objects = self.list_bounded(prefix, None, Some(limit + 1)).await?;
        let more = objects.len() > limit;
        objects.truncate(limit);
        Ok((objects, more))
    }
    async fn list_from(&self, prefix: &str, after: Option<&str>) -> Result<Vec<ObjectInfo>, Error> {
        self.list_bounded(prefix, after, None).await
    }
    async fn list_bounded(
        &self,
        prefix: &str,
        after: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<ObjectInfo>, Error> {
        let base = if self.1.is_empty() {
            self.0.prefix.to_string()
        } else if self.0.prefix.as_ref().is_empty() {
            self.1.to_string()
        } else {
            format!("{}/{}", self.0.prefix, self.1)
        };
        let base = base.as_str();
        let path = self.path(prefix);
        let stream = match after {
            Some(after) => self
                .0
                .backend
                .list_with_offset(Some(&path), &self.path(after)),
            None => self.0.backend.list(Some(&path)),
        };
        let metas = match limit {
            Some(limit) => stream.take(limit).try_collect::<Vec<_>>().await?,
            None => stream.try_collect::<Vec<_>>().await?,
        };
        let mut objects = metas
            .into_iter()
            .map(|m| ObjectInfo {
                key: if base.is_empty() {
                    m.location.to_string()
                } else {
                    m.location
                        .as_ref()
                        .strip_prefix(&format!("{base}/"))
                        .unwrap_or(m.location.as_ref())
                        .into()
                },
                size: m.size,
                last_modified: m.last_modified,
            })
            .collect::<Vec<_>>();
        objects.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(objects)
    }
    /// Delete one key; a missing key is already deleted.
    pub async fn delete(&self, key: &str) -> Result<(), Error> {
        self.writable()?;
        match self.0.backend.delete(&self.path(key)).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => {
                if let Some(mapped) = self.0.cache.mapped.get() {
                    mapped.remove(&self.path(key));
                }
                Ok(())
            }
            Err(e) => Err(e.into()),
        }
    }
    async fn acquire_heartbeat(&self) -> Result<(), Error> {
        match self.get("_system/writer.json").await {
            Ok(bytes) => {
                let h: Heartbeat =
                    serde_json::from_slice(&bytes).map_err(|_| Error::WriterActive)?;
                if Utc::now().signed_duration_since(h.updated_at).num_seconds() < 30 {
                    return Err(Error::WriterActive);
                }
            }
            Err(Error::NotFound) => {}
            Err(e) => return Err(e),
        }
        self.write_heartbeat().await
    }
    async fn refresh_heartbeat(&self) -> Result<(), Error> {
        let bytes = self.get("_system/writer.json").await?;
        let h: Heartbeat = serde_json::from_slice(&bytes).map_err(|_| Error::WriterActive)?;
        if h.writer != self.0.writer.to_string() {
            return Err(Error::WriterActive);
        }
        self.write_heartbeat().await
    }
    async fn write_heartbeat(&self) -> Result<(), Error> {
        let bytes = serde_json::to_vec(&Heartbeat {
            writer: self.0.writer.to_string(),
            updated_at: Utc::now(),
        })
        .expect("heartbeat serializes");
        self.put("_system/writer.json", bytes).await
    }
}
/// A value with the portable create header that carries its retry identity.
fn with_header(write_id: Uuid, value: &Bytes) -> Bytes {
    let mut payload = Vec::with_capacity(HEADER + value.len());
    payload.extend_from_slice(MAGIC);
    payload.extend_from_slice(write_id.as_bytes());
    payload.extend_from_slice(value);
    Bytes::from(payload)
}
fn identity(bytes: &[u8], id: Uuid) -> CreateResult {
    if bytes.len() >= HEADER && bytes.starts_with(MAGIC) && &bytes[8..HEADER] == id.as_bytes() {
        CreateResult::AlreadyCommitted
    } else {
        CreateResult::Conflict
    }
}
async fn probe_backend(backend: &dyn ObjectStore, prefix: &Path) -> Result<bool, Error> {
    let path = Path::from(format!("{prefix}/_system/probe/{}", Uuid::new_v4()));
    match backend
        .put_opts(
            &path,
            Bytes::from_static(b"first").into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await
    {
        Ok(_) => {}
        Err(
            object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. },
        ) => return Ok(false),
        Err(e) => return Err(e.into()),
    }
    let second = backend
        .put_opts(
            &path,
            Bytes::from_static(b"second").into(),
            PutOptions {
                mode: PutMode::Create,
                ..Default::default()
            },
        )
        .await;
    let answer = match second {
        Err(
            object_store::Error::AlreadyExists { .. } | object_store::Error::Precondition { .. },
        ) => Ok(true),
        Ok(_)
        | Err(
            object_store::Error::NotSupported { .. } | object_store::Error::NotImplemented { .. },
        ) => Ok(false),
        Err(e) => Err(e.into()),
    };
    backend.delete(&path).await?;
    answer
}
fn profile_credentials(profile: &str) -> Result<(String, String, Option<String>), Error> {
    let path = std::env::var_os("AWS_SHARED_CREDENTIALS_FILE")
        .map(std::path::PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME").map(|h| std::path::PathBuf::from(h).join(".aws/credentials"))
        })
        .ok_or(Error::Config("AWS profile credentials file unavailable"))?;
    let content = std::fs::read_to_string(path)?;
    let mut active = false;
    let mut access = None;
    let mut secret = None;
    let mut token = None;
    for line in content.lines().map(str::trim) {
        if line.starts_with('[') {
            active = line == format!("[{profile}]");
            continue;
        }
        if active && let Some((name, value)) = line.split_once('=') {
            let value = value.trim().to_owned();
            match name.trim() {
                "aws_access_key_id" => access = Some(value),
                "aws_secret_access_key" => secret = Some(value),
                "aws_session_token" => token = Some(value),
                _ => {}
            }
        }
    }
    Ok((
        access.ok_or(Error::Config("AWS profile access key missing"))?,
        secret.ok_or(Error::Config("AWS profile secret missing"))?,
        token,
    ))
}

/// Chooses how many idle connections to keep: 1.25 times the largest wave of parallel reads seen in
/// the last `window`, between `floor` and `ceiling`. It starts from `initial` so the first query
/// after startup finds a warm pool, and falls to `floor` once the window passes without a wave that
/// big. `fixed` (from `BF_WARM_CONNECTIONS`) overrides all of it.
#[derive(Debug)]
pub(crate) struct PoolSizer {
    fixed: Option<usize>,
    floor: usize,
    ceiling: usize,
    window: Duration,
    demand: usize,
    demand_at: std::time::Instant,
}
impl PoolSizer {
    pub(crate) fn new(
        fixed: Option<usize>,
        initial: usize,
        floor: usize,
        ceiling: usize,
        window: Duration,
    ) -> Self {
        Self {
            fixed,
            floor,
            ceiling,
            window,
            demand: initial.min(ceiling),
            demand_at: std::time::Instant::now(),
        }
    }
    /// Record the peak concurrency of the last tick and return the pool size to hold.
    pub(crate) fn observe(&mut self, peak: usize, now: std::time::Instant) -> usize {
        if let Some(n) = self.fixed {
            return n;
        }
        let scaled = peak + peak / 4;
        if scaled >= self.demand || now.duration_since(self.demand_at) > self.window {
            self.demand = scaled;
            self.demand_at = now;
        }
        self.demand.clamp(self.floor, self.ceiling)
    }
}
#[cfg(test)]
mod pool_sizer_tests {
    use super::*;
    #[test]
    fn follows_the_largest_wave_and_decays_when_idle() {
        let t0 = std::time::Instant::now();
        let mut s = PoolSizer::new(None, 256, 16, 1024, Duration::from_secs(600));
        assert_eq!(s.observe(0, t0), 256, "starts warm");
        assert_eq!(s.observe(900, t0), 1024, "grows to the wave, capped");
        assert_eq!(
            s.observe(10, t0 + Duration::from_secs(300)),
            1024,
            "keeps it inside the window"
        );
        assert_eq!(
            s.observe(10, t0 + Duration::from_secs(700)),
            16,
            "decays to the floor"
        );
        assert_eq!(s.observe(200, t0 + Duration::from_secs(710)), 250);
        let mut f = PoolSizer::new(Some(64), 256, 16, 1024, Duration::from_secs(1));
        assert_eq!(f.observe(900, t0), 64, "override wins");
    }
}
