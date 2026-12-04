//! The Postgres metadata catalog. Runs only with `BF_TEST_CATALOG_URL` set (a database the
//! tests may create a table and functions in); each test uses its own deployment.
use bf_storage::{CreateResult, ImportSource, NextResult, Storage, StorageConfig};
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

fn admin(dir: &tempfile::TempDir, url: &str) -> StorageConfig {
    StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(url.to_string()),
        catalog_admin: true,
        ..Default::default()
    }
}

/// Lose the catalog: delete every row of this test's deployment.
async fn wipe_catalog(dir: &tempfile::TempDir, url: &str) {
    bf_storage::PgCatalog::connect(url, &format!("file://{}", dir.path().display()))
        .await
        .unwrap()
        .forget_deployment()
        .await
        .unwrap();
}

#[tokio::test]
async fn a_snapshot_restores_a_lost_catalog_exactly() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    let wal = "ns/a/wal/";
    store
        .create_slot(&slot(1), "one", Uuid::new_v4(), Some(5), false)
        .await
        .unwrap();
    store
        .create_next(wal, 0, "two", Uuid::new_v4(), 5, false)
        .await
        .unwrap();
    store
        .create_slot(&slot(3), "three", Uuid::new_v4(), Some(9), false)
        .await
        .unwrap();
    store.put("ns/a/manifest-latest", "copy").await.unwrap();
    store
        .create("ns/b/manifest/00000000000000000001.json", "m")
        .await
        .unwrap();
    store
        .create("ns/a/segments/s/docs.bfc", "data")
        .await
        .unwrap();

    let snapshot = store.export_catalog().await.unwrap();
    assert_eq!(snapshot.namespaces, 2);
    assert!(snapshot.pairing.is_some());
    assert_eq!(
        store.catalog_snapshots().await.unwrap().last().unwrap().id,
        snapshot.id
    );
    // Snapshots are bucket objects under their own prefix, never at metadata keys.
    assert!(
        dir.path()
            .join(format!("_catalog/snapshots/{}/snapshot.json", snapshot.id))
            .exists()
    );
    let before: Vec<_> = store
        .list("ns/")
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    drop(store);

    wipe_catalog(&dir, &url).await;
    // A normal start now refuses: the bucket is paired with a catalog that is gone.
    let normal = StorageConfig {
        catalog_admin: false,
        ..admin(&dir, &url)
    };
    assert!(matches!(
        Storage::open(&normal).await,
        Err(bf_storage::Error::Config(m)) if m.contains("catalog import --snapshot")
    ));

    let report = Storage::open(&admin(&dir, &url))
        .await
        .unwrap()
        .import_catalog(ImportSource::Snapshot("latest".into()), false)
        .await
        .unwrap();
    assert_eq!(report.rows, snapshot.rows);
    assert_eq!(report.namespaces, 2);

    let store = Storage::open(&normal).await.unwrap();
    let after: Vec<_> = store
        .list("ns/")
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    assert_eq!(after, before);
    assert_eq!(store.get(&slot(2)).await.unwrap().as_ref(), b"two");
    assert_eq!(
        store.get("ns/a/manifest-latest").await.unwrap().as_ref(),
        b"copy"
    );
    // Fingerprints came back too: a writer based before slot 3's schema change conflicts, and
    // one that has seen it commits at slot 4.
    assert_eq!(
        store
            .create_next(wal, 2, "x", Uuid::new_v4(), 5, false)
            .await
            .unwrap(),
        NextResult::Conflict
    );
    assert_eq!(
        store
            .create_next(wal, 3, "x", Uuid::new_v4(), 9, false)
            .await
            .unwrap(),
        NextResult::Committed(4)
    );
}

#[tokio::test]
async fn an_import_refuses_to_overwrite_or_cross_deployments() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    store
        .create_with_id(&slot(1), "one", Uuid::new_v4())
        .await
        .unwrap();
    let snapshot = store.export_catalog().await.unwrap();
    store
        .create_with_id(&slot(2), "two", Uuid::new_v4())
        .await
        .unwrap();
    drop(store);

    let admin_store = Storage::open(&admin(&dir, &url)).await.unwrap();
    // The catalog holds namespaces: only --replace may overwrite them.
    assert!(matches!(
        admin_store.import_catalog(ImportSource::Snapshot(snapshot.id.clone()), false).await,
        Err(bf_storage::Error::Config(m)) if m.contains("--replace")
    ));
    assert!(
        admin_store.get(&slot(2)).await.is_ok(),
        "a refused import changed nothing"
    );
    let report = admin_store
        .import_catalog(ImportSource::Snapshot(snapshot.id.clone()), true)
        .await
        .unwrap();
    assert!(report.replaced);
    assert!(matches!(
        admin_store.get(&slot(2)).await,
        Err(bf_storage::Error::NotFound)
    ));

    // A snapshot from a deployment paired with another bucket is refused.
    std::fs::write(
        dir.path().join("catalog-pairing"),
        Uuid::new_v4().to_string(),
    )
    .unwrap();
    assert!(matches!(
        admin_store.import_catalog(ImportSource::Snapshot(snapshot.id), true).await,
        Err(bf_storage::Error::Config(m)) if m.contains("different bucket")
    ));
    assert!(matches!(
        admin_store
            .import_catalog(ImportSource::Snapshot("missing".into()), true)
            .await,
        Err(bf_storage::Error::Config(_))
    ));
}

#[tokio::test]
async fn a_deployment_without_a_catalog_migrates_from_its_bucket_layout() {
    let Some(url) = catalog_url() else { return };
    let dir = tempfile::tempdir().unwrap();
    let plain = Storage::open(&StorageConfig {
        url: format!("file://{}", dir.path().display()),
        ..Default::default()
    })
    .await
    .unwrap();
    assert!(!plain.has_catalog());
    let id = Uuid::new_v4();
    plain.create_with_id(&slot(1), "one", id).await.unwrap();
    plain
        .create_with_id(&slot(2), "two", Uuid::new_v4())
        .await
        .unwrap();
    plain.put("ns/a/manifest-latest", "copy").await.unwrap();
    plain
        .create("ns/a/segments/s/docs.bfc", "data")
        .await
        .unwrap();
    let before: Vec<_> = plain
        .list("ns/")
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    drop(plain);

    let report = Storage::open(&admin(&dir, &url))
        .await
        .unwrap()
        .import_catalog(ImportSource::BucketLayout, false)
        .await
        .unwrap();
    assert_eq!(report.namespaces, 1);
    assert!(dir.path().join("catalog-pairing").exists());

    let store = open(&dir, &url).await;
    let after: Vec<_> = store
        .list("ns/")
        .await
        .unwrap()
        .into_iter()
        .map(|o| o.key)
        .collect();
    assert_eq!(after, before);
    assert_eq!(store.get(&slot(1)).await.unwrap().as_ref(), b"one");
    // The retry identity came across: a retry of slot 1's write is recognized.
    assert_eq!(
        store.create_with_id(&slot(1), "one", id).await.unwrap(),
        CreateResult::AlreadyCommitted
    );
    assert_eq!(
        store
            .get("ns/a/segments/s/docs.bfc")
            .await
            .unwrap()
            .as_ref(),
        b"data"
    );
    // Imported slots have unknown effects: a writer based before them conflicts once, and the
    // next commit after catching up goes through.
    assert_eq!(
        store
            .create_next("ns/a/wal/", 1, "x", Uuid::new_v4(), 5, false)
            .await
            .unwrap(),
        NextResult::Conflict
    );
    assert_eq!(
        store
            .create_next("ns/a/wal/", 2, "x", Uuid::new_v4(), 5, false)
            .await
            .unwrap(),
        NextResult::Committed(3)
    );
}

/// `BF_TEST_CATALOG_TLS_URL`: a catalog that accepts only TLS, with its CA in the URL's
/// `sslrootcert`. The test connects, and checks that the same URL without the CA is refused.
#[tokio::test]
async fn the_catalog_connects_over_verified_tls() {
    let Ok(url) = std::env::var("BF_TEST_CATALOG_TLS_URL") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let store = open(&dir, &url).await;
    store.create("ns/a/manifest/1.json", "m").await.unwrap();
    assert_eq!(
        store.get("ns/a/manifest/1.json").await.unwrap().as_ref(),
        b"m"
    );
    let untrusted: String = url
        .split_whitespace()
        .filter(|p| !p.starts_with("sslrootcert="))
        .collect::<Vec<_>>()
        .join(" ");
    let dir = tempfile::tempdir().unwrap();
    let refused = Storage::open(&StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(untrusted),
        ..Default::default()
    })
    .await;
    assert!(
        refused.is_err(),
        "a server certificate from an unknown CA was accepted"
    );
}
