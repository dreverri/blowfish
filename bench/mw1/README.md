# MW1: metadata latency and concurrent writers

What moving catalog metadata out of the bucket buys, and whether DuckLake-style commits fix
multi-writer contention. See `docs/design/postgres-catalog.md`.

Arms, alternated A B C C B A on one machine over a local `file://` store with injected latency:

- `bucket`: every request waits `--data-ms` (default 8, about in-region S3). Today's behavior.
- `database`: as `bucket`, but metadata keys wait `--meta-ms` (default 1). A simulation: the
  metadata is still files, and the commit protocol is still a race for the next slot.
- `catalog` (MW1 only, with `--catalog-url`): metadata really in Postgres, each round trip delayed
  `--meta-ms`, and unconditional upserts committed at the next free slot.

```sh
# A throwaway Postgres (Postgres.app or any install), under the git-ignored .scratch/:
D=$PWD/.scratch/pg; initdb -D $D/data -U blowfish --auth=trust
pg_ctl -D $D/data -l $D/server.log -o "-p 55432 -k $D -c max_connections=400" start
createdb -h 127.0.0.1 -p 55432 -U blowfish bf

cargo build --release -p bf-engine --example sc1_probe --example ws1_tail --example mw1_writers \
    --features bf-storage/bench-latency
uv run --no-project python -I bench/mw1/ab.py --out bench/mw1/results/run.jsonl \
    --catalog-url "host=127.0.0.1 port=55432 user=blowfish dbname=bf"

pg_ctl -D $D/data stop && rm -rf $D
```

Each MW1 run checks that the namespace holds exactly the acknowledged rows (`rows_ok`).

## Results (Apple M4, 2026-12-03, 8 ms data, 1 ms metadata; medians of 4 runs per arm)

`m4-d8-m1.jsonl` (bucket and database arms of SC1, WS1, and MW1) and `m4-d8-m1-catalog.jsonl`
(all three MW1 arms). All 72 MW1 runs in the second file verified their row counts.

| MW1 case | metric | bucket | database | catalog |
|---|---|---|---|---|
| 1 writer, small writes | writes/s | 85 | 155 | 384 |
| 4 writers, small writes | writes/s / p99 | 100 / 1,026 ms | 136 / 1,155 ms | 346 / 119 ms |
| 8 writers, small writes | writes/s / p99 | 124 / 1,036 ms | 117 / 1,678 ms | 384 / 151 ms |
| 8 writers, 100 KB writes | writes/s / p99 | 42 / 11.1 s | 46 / 15.5 s | 111 / 659 ms |
| 8 writers, 100 KB writes | p50 | 96 ms | 86 ms | 281 ms |
| 8 writers, small writes | lost slot races | 1,359 | 2,353 | 0 |

How to read it:

- The contention result is the robust one. With the catalog, no writer ever loses a slot, so
  throughput holds steady as writers are added, and p99 falls from seconds to about 150 to 650 ms.
  In the other two arms, more writers or a faster store mean more lost races and the same ceiling.
- Part of the catalog's single-writer gain is this machine, not the protocol: the other arms fsync
  each metadata file on macOS, which costs more here than a Postgres commit does.
- The catalog's p50 rises with 8 writers and 100 KB payloads (281 vs 96 ms). A rebased writer
  replays the entries that landed before its slot, one payload GET at a time (8 ms each), while
  holding its namespace state lock. Fetching them concurrently helped (below), but did not close
  the gap.
- One machine, injected latency, and a local Postgres: rerun on EC2 with S3 and RDS before quoting
  absolute numbers.

## Rebase replay: serial vs concurrent fetch (Apple M4, 2026-12-03)

`m4-d8-m1-rebase-replay.jsonl`: catalog arm only, 8 writers × 4 clients, 15 s, catalog over TLS
(`verify-full`), two builds alternated A B B A twice. Medians of 4 runs; all verified their rows.

| Case | metric | serial | concurrent (16) |
|---|---|---|---|
| 100 KB writes | writes/s | 111 | 142 |
| 100 KB writes | p50 / p99 | 271 / 711 ms | 190 / 687 ms |
| small writes | writes/s | 402 | 523 |
| small writes | p50 / p99 | 85 / 175 ms | 68 / 135 ms |

With 100 KB writes the median is still about twice the bucket arm's 96 ms: replay and apply still
run under the namespace state lock, one entry at a time.

## Real cloud: GCS and Cloud SQL (2026-12-04)

`gcp-n2-8-cloudsql-2vcpu.jsonl`, from `cloud.py`: an n2-standard-8 VM, a GCS bucket, and Cloud SQL for
PostgreSQL 17 (2 dedicated vCPUs, 7.5 GB, public IP, TLS `verify-full`), all in us-central1. No
injected latency. 4 clients per writer, 15 s per run, arms alternated A B B A twice: medians of 4
runs. All 48 runs had zero errors and verified their rows.

| Case | writes/s bucket / catalog | p50 ms bucket / catalog | p99 ms bucket / catalog | lost slot races (bucket) |
|---|---|---|---|---|
| 1 writer, small writes | 25 / 439 | 142 / 9 | 418 / 17 | 0 |
| 4 writers, small writes | 29 / 430 | 129 / 16 | 6,177 / 198 | 182 |
| 8 writers, small writes | 32 / 367 | 131 / 64 | 9,411 / 371 | 493 |
| 1 writer, 100 KB writes | 19 / 58 | 197 / 63 | 368 / 198 | 0 |
| 4 writers, 100 KB writes | 20 / 62 | 183 / 209 | 15,748 / 790 | 71 |
| 8 writers, 100 KB writes | 22 / 80 | 179 / 396 | 16,354 / 1,155 | 181 |

How to read it:

- On GCS, today's protocol tops out near 20 to 30 writes/s however many writers there are, and with
  several writers p99 reaches 6 to 16 s. The catalog removes the races (0 lost) and gives 3 to 17
  times the throughput, with p99 under about 1.2 s.
- One writer gains too, since a commit is a Postgres round trip instead of GCS writes: 142 to 9 ms
  p50 for small writes.
- With 4 and 8 writers and 100 KB writes the catalog's median is worse (396 vs 179 ms at 8
  writers): a rebased writer still downloads, from GCS, each payload that landed before its slot,
  under its namespace state lock. Same pattern as the simulated rounds, larger here because a GCS
  read costs more.
- Cloud SQL was reached over its public IP; a private IP would cut each round trip a little.
