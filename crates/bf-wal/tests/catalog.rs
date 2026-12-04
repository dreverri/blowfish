//! `Wal::commit_next` against a Postgres metadata catalog, and the schema fingerprint it relies
//! on. The catalog tests run only with `BF_TEST_CATALOG_URL` set.
use bf_storage::{Storage, StorageConfig};
use bf_types::{DistanceMetric, Schema};
use bf_wal::{NextCommit, Wal, WalEntry, WriteBatch, fingerprint};
use chrono::Utc;
use serde_json::json;

fn schema(attributes: &[&str]) -> Schema {
    let mut s = json!({"id": {"type": "uint"}});
    for a in attributes {
        s[a] = json!({"type": "string"});
    }
    serde_json::from_value(s).unwrap()
}

fn entry(id: u64, schema: &Schema) -> WalEntry {
    WalEntry::new(vec![WriteBatch {
        upserts: vec![serde_json::from_value(json!({"id": id})).unwrap()],
        deletes: vec![],
        schema: schema.clone(),
        distance_metric: DistanceMetric::default(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    }])
}

#[test]
fn fingerprints_follow_the_schema() {
    let (s0, s1) = (schema(&["x"]), schema(&["x", "y"]));
    let (a, b, c) = (entry(1, &s0), entry(2, &s0), entry(3, &s1));
    assert_eq!(fingerprint(&a), fingerprint(&b));
    assert_ne!(fingerprint(&a), fingerprint(&c));
    assert!(fingerprint(&a).unwrap() > 0);
    // An empty fence changes nothing; an entry whose batches disagree changes the schema.
    assert_eq!(fingerprint(&WalEntry::new(vec![])), Some(0));
    let mut mixed = entry(4, &s0);
    mixed.batches.extend(entry(5, &s1).batches);
    assert_eq!(fingerprint(&mixed), None);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stale_upsert_cannot_rebase_past_a_schema_change() {
    let Ok(url) = std::env::var("BF_TEST_CATALOG_URL") else {
        eprintln!("skipped: BF_TEST_CATALOG_URL is not set");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let store = Storage::open(&StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(url),
        ..Default::default()
    })
    .await
    .unwrap();
    let wal = Wal::new(store, "n").unwrap();
    assert!(wal.rebases());
    let (s0, s1) = (schema(&["x"]), schema(&["x", "y"]));

    // Slot 1 with S0, then another writer's slot 2 adds `y`.
    let first = entry(1, &s0);
    let staged = wal.stage(1, &first).await.unwrap();
    wal.commit(1, &first, &staged).await.unwrap();
    let change = entry(2, &s1);
    let staged = wal.stage(2, &change).await.unwrap();
    wal.commit(2, &change, &staged).await.unwrap();

    // A writer that knows only slot 1 prepared its upsert under S0: replaying it after slot 2
    // would drop `y` from the namespace, so the catalog must refuse it.
    let stale = entry(3, &s0);
    let staged = wal.stage_unslotted(&stale).await.unwrap();
    assert_eq!(
        wal.commit_next(1, &stale, &staged).await.unwrap(),
        NextCommit::Conflict
    );

    // Rebasing over an entry with the same schema succeeds and is readable at its slot.
    let other = entry(4, &s1);
    let staged = wal.stage(3, &other).await.unwrap();
    wal.commit(3, &other, &staged).await.unwrap();
    let fresh = entry(5, &s1);
    let staged = wal.stage_unslotted(&fresh).await.unwrap();
    assert_eq!(
        wal.commit_next(2, &fresh, &staged).await.unwrap(),
        NextCommit::Committed(4)
    );
    assert_eq!(wal.read(4).await.unwrap().unwrap().write_id, fresh.write_id);
    assert_eq!(wal.head().await.unwrap(), 4);

    // A large entry (payload out of line, under its write ID) reads back after a rebase too.
    let mut big = entry(6, &s1);
    big.batches[0].upserts = (0..2_000u64)
        .map(|id| serde_json::from_value(json!({"id": id, "x": "z".repeat(64)})).unwrap())
        .collect();
    let staged = wal.stage_unslotted(&big).await.unwrap();
    assert_eq!(
        wal.commit_next(3, &big, &staged).await.unwrap(),
        NextCommit::Committed(5)
    );
    assert_eq!(
        wal.read(5).await.unwrap().unwrap().batches[0].upserts.len(),
        2_000
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_reclaimed_rebasable_payload_can_never_commit() {
    let Ok(url) = std::env::var("BF_TEST_CATALOG_URL") else {
        eprintln!("skipped: BF_TEST_CATALOG_URL is not set");
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let store = Storage::open(&StorageConfig {
        url: format!("file://{}", dir.path().display()),
        catalog_url: Some(url),
        ..Default::default()
    })
    .await
    .unwrap();
    let wal = Wal::new(store, "n").unwrap();
    let s0 = schema(&["x"]);
    let big = |first: u64| {
        let mut e = entry(first, &s0);
        e.batches[0].upserts = (first..first + 2_000)
            .map(|id| serde_json::from_value(json!({"id": id, "x": "z".repeat(64)})).unwrap())
            .collect();
        e
    };
    let payload = |e: &WalEntry| dir.path().join(format!("ns/n/wal-data/{}.wal", e.write_id));

    let first = entry(1, &s0);
    let staged = wal.stage(1, &first).await.unwrap();
    wal.commit(1, &first, &staged).await.unwrap();
    // One rebasable write commits; another uploads its payload and then pauses.
    let committed = big(10_000);
    let staged = wal.stage_unslotted(&committed).await.unwrap();
    assert_eq!(
        wal.commit_next(1, &committed, &staged).await.unwrap(),
        NextCommit::Committed(2)
    );
    let paused = big(20_000);
    let paused_staged = wal.stage_unslotted(&paused).await.unwrap();
    assert!(payload(&committed).exists() && payload(&paused).exists());

    // The sweep reclaims only the paused write's payload...
    assert_eq!(wal.collect_orphan_payloads(Utc::now()).await.unwrap(), 1);
    assert!(payload(&committed).exists());
    assert!(!payload(&paused).exists());
    assert_eq!(
        wal.read(2).await.unwrap().unwrap().batches[0].upserts.len(),
        2_000
    );
    // ...and the paused writer, resuming, cannot publish a reference to it.
    assert_eq!(
        wal.commit_next(2, &paused, &paused_staged).await.unwrap(),
        NextCommit::Conflict
    );
    assert_eq!(wal.head().await.unwrap(), 2);
    // A second sweep finds nothing left to do.
    assert_eq!(wal.collect_orphan_payloads(Utc::now()).await.unwrap(), 0);
}
