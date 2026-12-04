//! Round MW1: several independent writers committing to one namespace through the same store.
//!
//! Each writer is its own `Storage` and `Engine` (no shared state; they coordinate only through
//! the store's conditional creates, as separate processes would), with `clients` closed-loop
//! clients each. Every write upserts `rows` new rows with unique IDs, so the final row count
//! must equal the acknowledged rows.
//!
//! `mw1_writers <store url> <namespace> <writers> <clients per writer> <seconds> <rows> [payload bytes]`
//!
//! Prints one JSON line: acknowledged writes, errors, write latency p50 / p90 / p99 (ms), writes
//! per second, WAL slots used, lost slot races (`blowfish_wal_cas_conflicts_total`), and whether
//! the row count checked out. Build with `--features bf-storage/bench-latency` and set
//! `BF_BENCH_STORE_LATENCY_MS` (and optionally `BF_BENCH_META_LATENCY_MS`) to inject latency
//! into a `file://` store. With `MW1_CATALOG_URL` set, metadata lives in that Postgres catalog
//! (`BF_BENCH_META_LATENCY_MS` then delays each catalog round trip) and unconditional upserts
//! commit at the next free slot; `rebased` counts those that landed past their writer's position.
use bf_alloc as _;
use bf_engine::{Engine, EngineConfig};
use bf_storage::{Storage, StorageConfig};
use metrics::{Counter, Gauge, Histogram, Key, KeyName, Metadata, Recorder, SharedString, Unit};
use serde_json::{Value, json};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU64, Ordering},
};
use std::time::{Duration, Instant};

/// Counts only the counters this round reports; everything else is a no-op.
#[derive(Default)]
struct Counts(Mutex<Vec<(String, Arc<AtomicU64>)>>);
impl Counts {
    fn get(&self, name: &str) -> u64 {
        self.0
            .lock()
            .unwrap()
            .iter()
            .filter(|(n, _)| n == name)
            .map(|(_, c)| c.load(Ordering::Relaxed))
            .sum()
    }
}
struct CountingRecorder(Arc<Counts>);
impl Recorder for CountingRecorder {
    fn describe_counter(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_gauge(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn describe_histogram(&self, _: KeyName, _: Option<Unit>, _: SharedString) {}
    fn register_counter(&self, key: &Key, _: &Metadata<'_>) -> Counter {
        let counter = Arc::new(AtomicU64::new(0));
        (self.0)
            .0
            .lock()
            .unwrap()
            .push((key.name().to_string(), counter.clone()));
        Counter::from_arc(counter)
    }
    fn register_gauge(&self, _: &Key, _: &Metadata<'_>) -> Gauge {
        Gauge::noop()
    }
    fn register_histogram(&self, _: &Key, _: &Metadata<'_>) -> Histogram {
        Histogram::noop()
    }
}

async fn open(url: &str) -> Storage {
    Storage::open(&StorageConfig {
        url: url.to_string(),
        region: std::env::var("MW1_REGION").ok(),
        catalog_url: std::env::var("MW1_CATALOG_URL").ok(),
        ..Default::default()
    })
    .await
    .unwrap()
}

fn engine(store: Storage) -> Engine {
    Engine::with_config(
        store,
        EngineConfig {
            recall_sample_rate: 0.0,
            ..Default::default()
        },
    )
}

fn pct(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    sorted[((sorted.len() as f64 * p) as usize).min(sorted.len() - 1)]
}

#[tokio::main]
async fn main() {
    // `MW1_LOG=object_store=info` shows the object store's retries (status, backoff) on stderr.
    if let Ok(filter) = std::env::var("MW1_LOG") {
        tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::new(filter))
            .with_writer(std::io::stderr)
            .init();
    }
    let a: Vec<String> = std::env::args().collect();
    if a.len() < 7 {
        panic!(
            "usage: mw1_writers <url> <ns> <writers> <clients> <seconds> <rows> [payload bytes]"
        );
    }
    let (url, ns) = (a[1].clone(), a[2].clone());
    let writers: u64 = a[3].parse().unwrap();
    let clients: u64 = a[4].parse().unwrap();
    let secs: u64 = a[5].parse().unwrap();
    let rows: u64 = a[6].parse().unwrap();
    let payload: usize = a.get(7).map(|v| v.parse().unwrap()).unwrap_or(0);
    let counts = Arc::new(Counts::default());
    metrics::set_global_recorder(CountingRecorder(counts.clone())).unwrap();

    // Create the namespace once, then open every writer on an existing namespace.
    let setup = engine(open(&url).await);
    let schema = json!({"upsert_rows": [{"id": 0u64, "writer": 0, "pad": ""}],
        "schema": {"writer": {"type": "int", "filterable": true}, "pad": {"type": "string", "filterable": false}}});
    setup
        .write(&ns, serde_json::from_value(schema).unwrap())
        .await
        .unwrap();
    setup.shutdown(Duration::from_secs(30)).await;
    let conflicts_before = counts.get("blowfish_wal_cas_conflicts_total");

    let mut engines = vec![];
    for _ in 0..writers {
        engines.push(engine(open(&url).await));
    }
    let pad = "x".repeat(payload);
    let errors = Arc::new(AtomicU64::new(0));
    let start = Instant::now();
    let stop = start + Duration::from_secs(secs);
    let mut tasks = vec![];
    for (w, engine) in engines.iter().enumerate() {
        for c in 0..clients {
            let (engine, ns, pad, errors) =
                (engine.clone(), ns.clone(), pad.clone(), errors.clone());
            tasks.push(tokio::spawn(async move {
                let mut lat = vec![];
                let mut next = 0u64;
                // IDs: writer in the top 16 bits, client in the next 16, then a counter.
                let base = ((w as u64 + 1) << 48) | (c << 32);
                while Instant::now() < stop {
                    let docs: Vec<Value> = (0..rows)
                        .map(|i| json!({"id": base + next + i, "writer": w, "pad": pad}))
                        .collect();
                    let req = serde_json::from_value(json!({"upsert_rows": docs})).unwrap();
                    let t = Instant::now();
                    match engine.write(&ns, req).await {
                        Ok(_) => {
                            lat.push(t.elapsed().as_secs_f64() * 1e3);
                            next += rows;
                        }
                        Err(e) => {
                            if errors.fetch_add(1, Ordering::Relaxed) < 5 {
                                eprintln!("writer {w} client {c}: {e:?}");
                            }
                        }
                    }
                }
                lat
            }));
        }
    }
    let mut all = vec![];
    for t in tasks {
        all.extend(t.await.unwrap());
    }
    let elapsed = start.elapsed().as_secs_f64();
    let conflicts = counts.get("blowfish_wal_cas_conflicts_total") - conflicts_before;
    let rebased = counts.get("blowfish_wal_rebased_commits_total");
    for engine in &engines {
        engine.shutdown(Duration::from_secs(60)).await;
    }
    all.sort_by(|a, b| a.partial_cmp(b).unwrap());

    // Verify with a fresh engine: every acknowledged row, plus the setup row, is present.
    let check = engine(open(&url).await);
    let q = json!({"aggregate_by": {"count": ["Count"]}, "consistency": {"level": "strong"}});
    let r = check
        .query(&ns, serde_json::from_value(q).unwrap())
        .await
        .unwrap();
    let counted = serde_json::to_value(&r.result.aggregations).unwrap()["count"]
        .as_u64()
        .unwrap_or(0);
    let slots = bf_wal::Wal::new(open(&url).await, &ns)
        .unwrap()
        .head()
        .await
        .unwrap_or(0);
    check.shutdown(Duration::from_secs(30)).await;
    let expected = all.len() as u64 * rows + 1;
    println!(
        "{}",
        json!({
            "writers": writers, "clients": clients, "rows": rows, "payload": payload,
            "store_ms": std::env::var("BF_BENCH_STORE_LATENCY_MS").ok(),
            "meta_ms": std::env::var("BF_BENCH_META_LATENCY_MS").ok(),
            "writes": all.len(), "errors": errors.load(Ordering::Relaxed),
            "p50_ms": pct(&all, 0.5), "p90_ms": pct(&all, 0.9), "p99_ms": pct(&all, 0.99),
            "writes_per_s": all.len() as f64 / elapsed,
            "slots": slots, "cas_conflicts": conflicts, "rebased": rebased,
            "catalog": std::env::var("MW1_CATALOG_URL").is_ok(),
            "rows_ok": counted == expected, "rows_counted": counted, "rows_expected": expected,
        })
    );
}
