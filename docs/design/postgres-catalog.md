# Postgres metadata catalog

Status: experimental, off by default (`storage.catalog_url`). Fork work, not an upstream decision.

## Why

blowfish keeps everything in the bucket and coordinates writers with create-only PUTs: each WAL slot
`ns/<ns>/wal/<seq>.wal` is won by exactly one writer, and a loser catches up, revalidates, and retries
the next slot. Round MW1 (`bench/mw1/`) measured what that costs when metadata requests are cheap
(1 ms) and data requests are not (8 ms):

- Strong queries: the per-query probe for a newer WAL slot drops from about 10 ms to 2.5 ms (SC1).
- One writer: commits 1.7 times faster.
- Eight writers on one namespace: no gain at all. Every writer races for the same next slot, losers
  retry, and a faster store only makes them lose more often. Throughput stays at about 37 slots/s
  and p99 reaches seconds.

DuckLake saw the same ceiling: its PR #1969 measured 16 writers committing fewer transactions per
second than one, and fixed it with a server-side commit queue and group commit.

## Design

Metadata keys (`bf_storage::is_metadata_key`: WAL commit records, manifests and `manifest-latest`,
indexer leases and build records, namespace settings, branch records, and `_system/`) live in one
Postgres table, `bf_objects (deployment, key, value, ...)`. Data (segments, slabs, and WAL payloads
over 64 KiB in `wal-data/`) stays in the bucket.

**Routing, not rewriting.** `catalog::Routed` is an `ObjectStore` that sends metadata keys to
`catalog::PgStore` and the rest to the bucket. `Storage` keeps all of its own logic (create headers
and retry identities, redaction, listings), so every existing code path behaves as before:

| Object-store operation | Catalog |
|---|---|
| create-only PUT | `INSERT ... ON CONFLICT DO NOTHING` (a WAL slot also takes the namespace lock, below) |
| overwrite PUT | upsert |
| GET, ranged GET, HEAD | one row |
| LIST, list after a key | ordered range scan on the primary key (`COLLATE "C"` sorts like S3) |
| DELETE | delete |

A listing that can span both stores (the root, `ns/`, or one namespace) merges the two, so namespace
discovery and cleanup still see everything.

**The bucket and the catalog are paired.** Metadata in the catalog points at data in the bucket,
so the two must not drift apart. The first server writes one random ID to both
(`_system/catalog-pairing` in the catalog, `catalog-pairing` in the bucket), and every start compares
them. A bucket with no ID may adopt the catalog's only while the catalog holds no namespace (a new
deployment). Otherwise, a wiped or replaced bucket, or a bucket paired with another catalog, stops
startup with an error. Round MW1's first catalog run is why this exists: it reused a directory name,
and the catalog trusted the previous run's manifests, whose segments were gone.

**Commits queue instead of racing.** Every WAL slot creation runs in a SQL function that first takes
a transaction-scoped advisory lock for that namespace's WAL, so concurrent commits wait their turn
rather than fail and retry (DuckLake's "queue").

**Rebasing, DuckLake-style.** DuckLake retries a commit that lost its snapshot id without rewriting
data files when no snapshot committed in between conflicts with it, and inserts never conflict with
inserts. blowfish's equivalent:

- A write is *rebasable* when its effect does not depend on the rows it touches: only
  `upsert_rows` or `upsert_columns`, with no deletes (only live rows are logged), patches or
  conditions (they read the row), filters, or copy or branch.
- Replaying a batch replaces the namespace's schema and metric with the batch's. So a rebasable
  entry also must not change them, and no entry between the writer's position and its slot may
  either. Each WAL row carries a fingerprint of its batches' schema and metric (`bf_wal::fingerprint`):
  0 for an empty fence, `NULL` for an entry whose batches disagree or whose effect is unknown, and
  `wal_tombstone` for a namespace delete.
- `bf_create_next(known, ...)`, under the lock, commits a rebasable entry at the next free slot unless
  an entry after `known` has a different fingerprint, a `NULL` one, or is a tombstone. Then the
  writer replays the entries in between and its own, exactly as a catch-up would.
- The writer fetches the entries in between concurrently (16 at a time) and replays them in order.
- On conflict, the writer falls back to today's path: catch up, prepare the write again, retry.
  Everything that is not rebasable always takes today's path, an exact-slot create.
- Rebasable payloads are staged under `wal-data/<write id>.wal`, which does not name a slot, since the
  slot is not known until commit. An ambiguous retry (the same write ID) returns the slot it already
  holds.
- **Reclaiming them.** The orphan sweep (`Wal::collect_orphan_payloads`, run by the indexer for
  payloads past the cutoff) calls `bf_abandon` for each such payload: under the namespace lock, it
  either finds the WAL entry that committed the write (the payload stays) or records the write ID in
  `bf_abandoned`, which `bf_create_next` refuses from then on. Only then is the payload deleted, so a
  writer paused between upload and commit can never publish a reference to a deleted payload; it
  gets a conflict and retries under a new write ID. Fences are not saved in snapshots: a restore runs
  with every server stopped, so no paused writer survives it.

**The schema is versioned.** `bf_schema` holds the SQL's version. A server upgrades an older catalog
at startup and refuses one newer than itself, so an old server in a rolling upgrade cannot replace
newer functions with its own (it would, for example, drop the abandoned-write check).

Writes are also still checked by `check_writable`, which probes for newer slots before every write,
so in practice a rebase only skips entries that committed in the window between that probe and the
commit. The fingerprint check is what makes that window safe: bf-wal's `catalog` test commits a stale
upsert under an old schema and fails if the catalog lets it through.

## Connecting

`storage.catalog_url` takes either libpq form: `postgres://user:pass@host:5432/db?sslmode=verify-full`
or `host=... user=... dbname=... sslmode=verify-full`. TLS uses rustls. `sslmode` is `disable`,
`prefer` (the default: TLS whenever the server offers it), `require`, `verify-ca`, or
`verify-full`, and whenever TLS is used the server's certificate chain and host name are verified,
so `require` is as strict as `verify-full`. The platform's trusted roots and Mozilla's are always
trusted, and `sslrootcert=<PEM file>` adds more, such as Amazon RDS's CA bundle. Use
`sslmode=verify-full` with a managed Postgres, so that a server that cannot offer TLS is refused
rather than used in the clear.

Google Cloud SQL (with Google-managed CAS certificates) names each instance by a DNS name such as
`<id>.<region>.sql.goog.`, which does not resolve publicly. Connect by IP and verify against that
name, with the instance's CA from `gcloud sql instances describe <instance> --format="value(serverCaCert.cert)"`:

```text
host=<id>.<region>.sql.goog. hostaddr=<instance IP> user=... dbname=... sslmode=verify-full sslrootcert=/path/server-ca.pem
```

Keep the trailing dot in `host`: the certificates write the name with it, and libpq (`psql`) matches
names exactly. rustls never matches such a name on its own, so the catalog's verifier accepts a name
that differs only by that dot once the chain has verified; blowfish accepts `host` with or without
the dot.

## Snapshots, restore, and migration

`blowfish catalog` copies metadata between the catalog and the bucket, so the bucket can again hold
everything needed to recover a deployment:

```sh
blowfish catalog export                       # save the catalog to a new snapshot in the bucket
blowfish catalog snapshots                    # list complete snapshots, oldest first
blowfish catalog import --snapshot latest     # restore a lost catalog (or --snapshot <id>)
blowfish catalog import --from-bucket-layout  # move a deployment that ran without a catalog
```

Each takes the server's `--config`, or `--storage-url` and `--catalog-url` (and their environment
variables).

- **Export** reads every row of the deployment in one repeatable-read transaction, so a snapshot is
  one moment even while servers write. It is safe beside running servers. The rows (keys relative to
  the storage prefix, values, retry identities, fingerprints, and tombstone flags) go to
  `_catalog/snapshots/<id>/rows.jsonl.zst`, then `snapshot.json` (row count, size, and SHA-256),
  which marks the snapshot complete. Snapshots never sit at metadata keys, so a server without a
  catalog cannot mistake one for live metadata. Startup probe objects and the single-writer
  heartbeat are left out.
- **Import** replaces the deployment's rows in one transaction, with servers stopped. It refuses
  when the catalog already holds namespaces (pass `--replace`), when the snapshot fails its checksum,
  and when the snapshot's pairing ID differs from the bucket's. Fingerprints come back with a
  snapshot, so rebasing works at once.
- **Migration** (`--from-bucket-layout`) loads the metadata objects a catalog-less server wrote at
  their own keys and pairs the bucket. Their fingerprints are unknown, so each writer's first
  rebasable commit after the move takes the exact-slot path once. The old objects stay in the
  bucket, ignored, as a way back: a server started without `catalog_url` still sees the deployment
  as it was at the import.
- **A lost catalog stops startup.** A bucket with a pairing ID and a catalog holding nothing for it
  fails with an error that names `catalog import --snapshot latest`, rather than starting an empty
  deployment over the bucket's data.

A snapshot is a point-in-time restore of the metadata only. Commits after it are lost on restore,
and garbage collection may have deleted segments that an older snapshot's manifests still name, so
restore the most recent snapshot and export often (for example, on a schedule).

## On Google Cloud Storage

GCS honors create-only writes natively, so blowfish runs multi-writer on `gs://` with or without a
catalog. A spot check (2026-12-03): two servers on a laptop, a us-central1 bucket over the internet,
16 clients, 200 single-row writes. Both runs kept every row.

| | writes/s | p50 | p99 |
|---|---|---|---|
| bucket only | 9 | 1,242 ms | 4,850 ms |
| with a catalog (local Postgres) | 236 | 18 ms | 369 ms |

The gap is larger than with MW1's simulated S3 latency. Likely causes, not yet measured: every lost
slot race costs a GCS write from a distant client, and GCS allows each object about one mutation
per second, which the bucket layout's overwritten objects may hit. Caveats: one run each, a client far from its
bucket, and a Postgres on the same machine as the servers. Rerun in-region against Cloud SQL
before quoting it.

## Not done yet

- **Pool settings** beyond `BF_CATALOG_POOL`, and client certificates for TLS.
- **Going back** from a catalog to the bucket layout (writing the catalog's metadata to its own
  keys), and pruning old snapshots.
- **Continuous backup.** Snapshots are taken by hand or on a schedule; commits since the last one
  are lost if the catalog is lost. Postgres's own backups (PITR) cover that gap.
- **Group commit across nodes.** Each node already batches its own writers into one entry. DuckLake's
  second step, merging compatible commits from different clients into one snapshot, would need the
  catalog to hold queued entries.
- **Starvation of conditional writes.** A conditional write under a heavy stream of rebasable writes
  can keep losing its exact slot, as in DuckLake issue #1866. Taking the namespace lock while it
  revalidates would fix that at the cost of holding the lock longer.
- **Pruning `bf_abandoned`.** One small row per reclaimed payload, kept forever. Rows older than
  any plausible writer pause could go.
- **Real-cloud numbers.** MW1 runs on one machine with injected latency; see `bench/mw1/`.
