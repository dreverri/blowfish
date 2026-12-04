//! Several engines writing one namespace through a Postgres metadata catalog. Runs only with
//! `BF_TEST_CATALOG_URL` set.
use bf_engine::{Engine, EngineConfig};
use bf_storage::{Storage, StorageConfig};
use serde_json::{Value, json};

fn catalog_url() -> Option<String> {
    let url = std::env::var("BF_TEST_CATALOG_URL").ok();
    if url.is_none() {
        eprintln!("skipped: BF_TEST_CATALOG_URL is not set");
    }
    url
}

async fn engine(dir: &tempfile::TempDir, catalog: &str) -> Engine {
    engine_with(dir, catalog, true).await
}

/// An engine whose indexer is off does not poll the log, so its state stays as stale as a test
/// needs it to be.
async fn engine_with(dir: &tempfile::TempDir, catalog: &str, indexing: bool) -> Engine {
    let store = Storage::open(&StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(catalog.to_string()),
        ..Default::default()
    })
    .await
    .unwrap();
    Engine::with_config(
        store,
        EngineConfig {
            recall_sample_rate: 0.0,
            indexing,
            ..Default::default()
        },
    )
}

async fn write(engine: &Engine, body: Value) {
    engine
        .write("n", serde_json::from_value(body).unwrap())
        .await
        .unwrap();
}

async fn query(engine: &Engine, body: Value) -> Value {
    let mut body = body;
    body["consistency"] = json!({"level": "strong"});
    let r = engine
        .query("n", serde_json::from_value(body).unwrap())
        .await
        .unwrap();
    serde_json::to_value(&r.result).unwrap()
}

async fn count(engine: &Engine) -> u64 {
    query(engine, json!({"aggregate_by": {"count": ["Count"]}})).await["aggregations"]["count"]
        .as_u64()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_writers_schema_change_is_kept() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let (a, b) = (
        engine_with(&dir, &url, false).await,
        engine_with(&dir, &url, false).await,
    );
    write(&a, json!({"upsert_rows": [{"id": 0, "x": 0}]})).await;
    // B learns the namespace, then adds an attribute.
    assert_eq!(count(&b).await, 1);
    write(&b, json!({"upsert_rows": [{"id": 1, "x": 1, "y": "kept"}]})).await;
    // A's state predates `y`. Every write probes for newer slots first (`check_writable`), so
    // A catches up here; the race this cannot reach (a schema change landing between that probe
    // and the commit) is covered deterministically in bf-wal's `catalog` test.
    write(&a, json!({"upsert_rows": [{"id": 2, "x": 2}]})).await;
    let fresh = engine(&dir, &url).await;
    let row = query(
        &fresh,
        json!({"filters": ["id", "Eq", 1], "rank_by": ["id", "asc"], "top_k": 1, "include_attributes": true}),
    )
    .await;
    assert_eq!(row["rows"][0]["y"], "kept", "{row}");
    assert_eq!(count(&fresh).await, 3);
    for e in [a, b, fresh] {
        e.shutdown(std::time::Duration::from_secs(30)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_lose_nothing() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let engines = [
        engine(&dir, &url).await,
        engine(&dir, &url).await,
        engine(&dir, &url).await,
    ];
    write(&engines[0], json!({"upsert_rows": [{"id": 0, "w": 0}]})).await;
    let mut tasks = vec![];
    for (w, e) in engines.iter().enumerate() {
        for c in 0..4u64 {
            let e = e.clone();
            tasks.push(tokio::spawn(async move {
                for i in 0..40u64 {
                    let id = 1_000_000 * (w as u64 + 1) + 1_000 * c + i;
                    let mut body = json!({"upsert_rows": [{"id": id, "w": w}]});
                    // Mix in writes that cannot rebase: a schema change, deletes, and a
                    // conditional upsert. Each must still land exactly once.
                    match (w, c, i) {
                        (1, 0, 20) => body["upsert_rows"][0]["late"] = json!("attribute"),
                        (2, 0, _) if i % 10 == 9 => {
                            body["deletes"] = json!([1_000_000 * 3 + i - 1]);
                        }
                        (0, 1, _) if i % 8 == 7 => {
                            body["upsert_condition"] = json!(["w", "Eq", 0]);
                        }
                        _ => {}
                    }
                    e.write("n", serde_json::from_value(body).unwrap())
                        .await
                        .unwrap();
                }
            }));
        }
    }
    for t in tasks {
        t.await.unwrap();
    }
    // 1 + 3 writers x 4 clients x 40 rows, less the 4 rows writer 2's client 0 deleted.
    let fresh = engine(&dir, &url).await;
    assert_eq!(count(&fresh).await, 1 + 3 * 4 * 40 - 4);
    for e in &engines {
        assert_eq!(count(e).await, 1 + 3 * 4 * 40 - 4);
    }
    let late = query(
        &fresh,
        json!({"filters": ["id", "Eq", 2_000_020], "rank_by": ["id", "asc"], "top_k": 1, "include_attributes": true}),
    )
    .await;
    assert_eq!(late["rows"][0]["late"], "attribute", "{late}");
    for e in engines.into_iter().chain([fresh]) {
        e.shutdown(std::time::Duration::from_secs(30)).await;
    }
}
