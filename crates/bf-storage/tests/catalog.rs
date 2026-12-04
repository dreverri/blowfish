//! The Postgres metadata catalog. Runs only with `BF_TEST_CATALOG_URL` set (a database the
//! tests may create a table and functions in); each test uses its own deployment.
use bf_storage::{CreateResult, NextResult, Storage, StorageConfig};
use uuid::Uuid;

fn catalog_url() -> Option<String> {
    let url = std::env::var("BF_TEST_CATALOG_URL").ok();
    if url.is_none() {
        eprintln!("skipped: BF_TEST_CATALOG_URL is not set");
    }
    url
}

async fn open(dir: &tempfile::TempDir, url: &str) -> Storage {
    Storage::open(&StorageConfig {
        // A unique URL per test is a unique catalog deployment.
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(url.to_string()),
        ..Default::default()
    })
    .await
    .unwrap()
}

fn slot(seq: u64) -> String {
    format!("ns/a/wal/{seq:020}.wal")
}

#[tokio::test]
async fn metadata_lives_in_the_catalog_and_data_in_the_bucket() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    assert!(store.has_catalog());

    let id = Uuid::new_v4();
    assert_eq!(
        store.create_with_id(&slot(1), "one", id).await.unwrap(),
        CreateResult::Created
    );
    assert_eq!(
        store.create_with_id(&slot(1), "one", id).await.unwrap(),
        CreateResult::AlreadyCommitted
    );
    assert_eq!(
        store
            .create_with_id(&slot(1), "other", Uuid::new_v4())
            .await
            .unwrap(),
        CreateResult::Conflict
    );
    assert_eq!(store.get(&slot(1)).await.unwrap().as_ref(), b"one");
    assert_eq!(
        store.get_range(&slot(1), 1..3).await.unwrap().as_ref(),
        b"ne"
    );
    assert!(matches!(
        store.get(&slot(9)).await,
        Err(bf_storage::Error::NotFound)
    ));
    assert!(matches!(
        store.head(&slot(9)).await,
        Err(bf_storage::Error::NotFound)
    ));

    store.create(&slot(2), "two").await.unwrap();
    store.put("ns/a/manifest-latest", "v1").await.unwrap();
    store.put("ns/a/manifest-latest", "v2").await.unwrap();
    assert_eq!(
        store.get("ns/a/manifest-latest").await.unwrap().as_ref(),
        b"v2"
    );
    store
        .create("ns/a/segments/s1/docs.bfc", "data")
        .await
        .unwrap();
    store
        .create("ns/a/wal-data/x.wal", "payload")
        .await
        .unwrap();

    // Metadata is not on disk; data is.
    assert!(!dir.path().join(slot(1)).exists());
    assert!(dir.path().join("ns/a/segments/s1/docs.bfc").exists());

    let keys = |objects: Vec<bf_storage::ObjectInfo>| {
        objects.into_iter().map(|o| o.key).collect::<Vec<_>>()
    };
    assert_eq!(
        keys(store.list("ns/a/wal/").await.unwrap()),
        vec![slot(1), slot(2)]
    );
    assert_eq!(
        keys(store.list_after("ns/a/wal/", &slot(1)).await.unwrap()),
        vec![slot(2)]
    );
    let all = keys(store.list("ns/a/").await.unwrap());
    for key in [
        &slot(1),
        &slot(2),
        "ns/a/manifest-latest",
        "ns/a/segments/s1/docs.bfc",
        "ns/a/wal-data/x.wal",
    ] {
        assert!(all.iter().any(|k| k == key), "{key} missing from {all:?}");
    }
    let mut sorted = all.clone();
    sorted.sort();
    assert_eq!(all, sorted);

    // Redaction keeps the retry identity.
    assert!(
        store
            .redact_with_id(&slot(1), "redacted", id)
            .await
            .unwrap()
    );
    assert_eq!(store.get(&slot(1)).await.unwrap().as_ref(), b"redacted");
    assert!(
        !store
            .redact_with_id(&slot(1), "x", Uuid::new_v4())
            .await
            .unwrap()
    );

    store.delete(&slot(2)).await.unwrap();
    assert_eq!(keys(store.list("ns/a/wal/").await.unwrap()), vec![slot(1)]);
}

#[tokio::test]
async fn next_slot_commits_rebase_over_compatible_entries_only() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    let wal = "ns/a/wal/";

    let first = Uuid::new_v4();
    assert_eq!(
        store
            .create_next(wal, 0, "a", first, 5, false)
            .await
            .unwrap(),
        NextResult::Committed(1)
    );
    // A writer that only knows slot 0 rebases over an entry with the same schema.
    let second = Uuid::new_v4();
    assert_eq!(
        store
            .create_next(wal, 0, "b", second, 5, false)
            .await
            .unwrap(),
        NextResult::Committed(2)
    );
    // An ambiguous retry returns the slot it already holds.
    assert_eq!(
        store
            .create_next(wal, 0, "b", second, 5, false)
            .await
            .unwrap(),
        NextResult::AlreadyCommitted(2)
    );
    assert_eq!(store.get(&slot(2)).await.unwrap().as_ref(), b"b");

    // An entry with another schema conflicts with writers based before it.
    assert_eq!(
        store
            .create_slot(&slot(3), "schema change", Uuid::new_v4(), Some(9), false)
            .await
            .unwrap(),
        CreateResult::Created
    );
    assert_eq!(
        store
            .create_next(wal, 2, "c", Uuid::new_v4(), 5, false)
            .await
            .unwrap(),
        NextResult::Conflict
    );
    // A writer that has seen it commits.
    assert_eq!(
        store
            .create_next(wal, 3, "c", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Committed(4)
    );
    // An empty fence (fingerprint 0) never conflicts.
    assert_eq!(
        store
            .create_slot(&slot(5), "fence", Uuid::new_v4(), Some(0), false)
            .await
            .unwrap(),
        CreateResult::Created
    );
    assert_eq!(
        store
            .create_next(wal, 4, "d", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Committed(6)
    );
    // A slot created through the generic path has an unknown effect, and so does a tombstone.
    store.create(&slot(7), "generic").await.unwrap();
    assert_eq!(
        store
            .create_next(wal, 6, "e", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Conflict
    );
    store
        .create_slot(&slot(8), "tombstone", Uuid::new_v4(), Some(9), true)
        .await
        .unwrap();
    assert_eq!(
        store
            .create_next(wal, 7, "f", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Conflict
    );
    assert_eq!(
        store
            .create_next(wal, 8, "f", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Committed(9)
    );
    // The exact-slot path still sees every slot the next-slot path took.
    assert_eq!(
        store
            .create_slot(&slot(9), "late", Uuid::new_v4(), Some(9), false)
            .await
            .unwrap(),
        CreateResult::Conflict
    );
}

#[tokio::test]
async fn concurrent_writers_queue_instead_of_racing() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    let mut tasks = vec![];
    for _ in 0..16 {
        let store = store.clone();
        tasks.push(tokio::spawn(async move {
            let mut seqs = vec![];
            for _ in 0..25 {
                match store
                    .create_next("ns/a/wal/", 0, "x", Uuid::new_v4(), 1, false)
                    .await
                    .unwrap()
                {
                    NextResult::Committed(seq) => seqs.push(seq),
                    other => panic!("{other:?}"),
                }
            }
            seqs
        }));
    }
    let mut seqs = vec![];
    for task in tasks {
        seqs.extend(task.await.unwrap());
    }
    seqs.sort();
    assert_eq!(seqs, (1..=400).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_catalog_refuses_a_bucket_it_was_not_paired_with() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    // A new deployment pairs, and reopening it is fine.
    let store = open(&dir, &url).await;
    store
        .create_with_id(&slot(1), "one", Uuid::new_v4())
        .await
        .unwrap();
    drop(store);
    open(&dir, &url).await;
    // The bucket is wiped (same URL, so the same catalog deployment): refuse to start.
    std::fs::remove_file(dir.path().join("catalog-pairing")).unwrap();
    let config = StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(url.clone()),
        ..Default::default()
    };
    assert!(matches!(
        Storage::open(&config).await,
        Err(bf_storage::Error::Config(m)) if m.contains("no pairing record")
    ));
    // The bucket belongs to another deployment: refuse too.
    std::fs::write(
        dir.path().join("catalog-pairing"),
        Uuid::new_v4().to_string(),
    )
    .unwrap();
    assert!(matches!(
        Storage::open(&config).await,
        Err(bf_storage::Error::Config(m)) if m.contains("different deployments")
    ));
}
