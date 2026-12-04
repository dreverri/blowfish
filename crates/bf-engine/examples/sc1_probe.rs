//! Round SC1: what the strong-consistency WAL probe costs per query on a store with a fixed
//! request latency. A local-file store is wrapped so every `HEAD` and `GET` waits `SC1_LAT_MS`
//! (default 8, about in-region S3). `SC1_META_LAT_MS`, when set, is the latency of metadata keys
//! instead (`bf_storage::is_metadata_key`: WAL slots, manifests, ...), modelling a metadata database.
//!
//! With `SC1_URL` set it runs against a real bucket instead of the injected latency.
//!
//! `sc1_probe build <dir> <rows> <dims>` writes and indexes a synthetic cosine namespace `n`.
//! `sc1_probe run <dir> <dims> <strong|eventual> <single|multi> <clients> <seconds>` opens it
//! with the latency, warms it, then runs closed-loop clients and prints
//! `p50_ms=... qps=... digest=...` (the digest covers every distinct answer, so two arms that
//! return the same rows print the same digest).
use bf_alloc as _;
use bf_engine::{Engine, EngineConfig};
use bf_storage::Storage;
use futures::stream::BoxStream;
use object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, local::LocalFileSystem, path::Path,
};
use serde_json::{Value, json};
use std::{
    fmt,
    sync::Arc,
    time::{Duration, Instant},
};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
    fn vector(&mut self, d: usize) -> Vec<f32> {
        (0..d)
            .map(|_| (self.next() % 2001) as f32 / 1000.0 - 1.0)
            .collect()
    }
}

#[derive(Debug)]
struct Slow {
    inner: LocalFileSystem,
    latency: Duration,
    meta_latency: Duration,
}
impl fmt::Display for Slow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("slow")
    }
}
#[async_trait::async_trait]
impl ObjectStore for Slow {
    async fn put_opts(
        &self,
        p: &Path,
        d: PutPayload,
        o: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.inner.put_opts(p, d, o).await
    }
    async fn put_multipart_opts(
        &self,
        p: &Path,
        o: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(p, o).await
    }
    async fn get_opts(&self, p: &Path, o: GetOptions) -> object_store::Result<GetResult> {
        let latency = if bf_storage::is_metadata_key(p.as_ref()) {
            self.meta_latency
        } else {
            self.latency
        };
        tokio::time::sleep(latency).await;
        self.inner.get_opts(p, o).await
    }
    fn delete_stream(
        &self,
        l: BoxStream<'static, object_store::Result<Path>>,
    ) -> BoxStream<'static, object_store::Result<Path>> {
        self.inner.delete_stream(l)
    }
    fn list(&self, p: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(p)
    }
    async fn list_with_delimiter(&self, p: Option<&Path>) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(p).await
    }
    async fn copy_opts(&self, a: &Path, b: &Path, o: CopyOptions) -> object_store::Result<()> {
        self.inner.copy_opts(a, b, o).await
    }
}

/// `SC1_URL=s3://bucket/prefix` (and `SC1_REGION`) opens a real bucket instead, with no injected
/// latency; the directory argument is then ignored.
async fn open(dir: &str, latency_ms: u64, meta_ms: u64, single: bool) -> Storage {
    if let Ok(url) = std::env::var("SC1_URL") {
        return Storage::open(&bf_storage::StorageConfig {
            url,
            region: std::env::var("SC1_REGION").ok(),
            single_writer: single,
            ..Default::default()
        })
        .await
        .unwrap();
    }
    let fs = LocalFileSystem::new_with_prefix(dir).unwrap();
    let backend = Arc::new(Slow {
        inner: fs,
        latency: Duration::from_millis(latency_ms),
        meta_latency: Duration::from_millis(meta_ms),
    });
    Storage::from_backend(backend, Path::from("s"), false, single)
        .await
        .unwrap()
}

#[tokio::main]
async fn main() {
    let a: Vec<String> = std::env::args().collect();
    match a[1].as_str() {
        "build" => {
            let rows: u64 = a[3].parse().unwrap();
            let d: usize = a[4].parse().unwrap();
            let engine = Engine::with_config(
                open(&a[2], 0, 0, false).await,
                EngineConfig {
                    recall_sample_rate: 0.0,
                    ..Default::default()
                },
            );
            let mut rng = Rng(7);
            let mut next = 0;
            while next < rows {
                let n = (rows - next).min(5000);
                let docs: Vec<Value> = (next..next + n)
                    .map(|id| json!({"id": id, "vector": rng.vector(d), "category": id % 8}))
                    .collect();
                let mut req = json!({"upsert_rows": docs});
                if next == 0 {
                    req["distance_metric"] = json!("cosine_distance");
                    req["schema"] = json!({"vector": {"type": format!("[{d}]f16"), "ann": true},
                        "category": {"type": "int", "filterable": true}});
                }
                engine
                    .write("n", serde_json::from_value(req).unwrap())
                    .await
                    .unwrap();
                next += n;
            }
            loop {
                let m = engine.metadata("n").await.unwrap();
                if m["index"]["status"] == "up-to-date" {
                    break;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
            engine.shutdown(Duration::from_secs(60)).await;
        }
        "run" => {
            let d: usize = a[3].parse().unwrap();
            let eventual = a[4] == "eventual";
            let single = a[5] == "single";
            let clients: usize = a[6].parse().unwrap();
            let secs: u64 = a[7].parse().unwrap();
            let lat: u64 = std::env::var("SC1_LAT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(8);
            let meta: u64 = std::env::var("SC1_META_LAT_MS")
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(lat);
            let engine = Engine::with_config(
                open(&a[2], lat, meta, single).await,
                EngineConfig {
                    indexing: false,
                    recall_sample_rate: 0.0,
                    ..Default::default()
                },
            );
            let mut rng = Rng(99);
            let queries: Vec<_> = (0..64)
                .map(|_| {
                    let mut q = json!({"rank_by": ["vector", "ANN", rng.vector(d)], "top_k": 10});
                    if eventual {
                        q["consistency"] = json!({"level": "eventual"});
                    }
                    serde_json::from_value::<bf_types::QueryRequest>(q).unwrap()
                })
                .collect();
            let mut digest = 0u64;
            for q in &queries {
                let r = engine.query("n", q.clone()).await.unwrap();
                for row in serde_json::to_string(&r.result.rows).unwrap().bytes() {
                    digest = digest.wrapping_mul(1099511628211) ^ row as u64;
                }
            }
            let queries = Arc::new(queries);
            let stop = Instant::now() + Duration::from_secs(secs);
            let tasks: Vec<_> = (0..clients)
                .map(|c| {
                    let (engine, queries) = (engine.clone(), queries.clone());
                    tokio::spawn(async move {
                        let mut lat = vec![];
                        let mut i = c;
                        while Instant::now() < stop {
                            let t = Instant::now();
                            engine
                                .query("n", queries[i % queries.len()].clone())
                                .await
                                .unwrap();
                            lat.push(t.elapsed().as_secs_f64() * 1e3);
                            i += clients;
                        }
                        lat
                    })
                })
                .collect();
            let mut all = vec![];
            for t in tasks {
                all.extend(t.await.unwrap());
            }
            all.sort_by(|a, b| a.partial_cmp(b).unwrap());
            println!(
                "{} {} clients={clients} p50_ms={:.2} p90_ms={:.2} qps={:.0} digest={digest:x}",
                a[4],
                a[5],
                all[all.len() / 2],
                all[all.len() * 9 / 10],
                all.len() as f64 / secs as f64
            );
        }
        _ => panic!("build|run"),
    }
}
