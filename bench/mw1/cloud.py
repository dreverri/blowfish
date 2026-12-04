# /// script
# requires-python = ">=3.12"
# ///
"""MW1 on real cloud storage: no injected latency, a fresh prefix per run, deleted afterwards.

Arms, alternated A B B A:

- `bucket`: metadata in the bucket (today's protocol).
- `catalog`: metadata in Postgres (`--catalog-url`), data in the bucket.

Run from a VM in the bucket's and database's region, after building the drivers:

    cargo build --release -p bf-engine --example mw1_writers --features bf-storage/bench-latency
    uv run --no-project python -I bench/mw1/cloud.py --bucket gs://BUCKET --catalog-url "$URL" \
        --out bench/mw1/results/RUN.jsonl

`--bucket` is gs:// or s3://; runs go under `<bucket>/dev/blowfish-tests/mw1/<run>/`. Deleting a prefix
uses `gcloud storage rm` or `aws s3 rm`, and a run's catalog rows are deleted with `psql`.
"""
import argparse
import json
import os
import pathlib
import statistics
import subprocess
import time
import uuid

ROOT = pathlib.Path(__file__).resolve().parents[2]
BIN = ROOT / "target" / "release" / "examples" / "mw1_writers"

P = argparse.ArgumentParser()
P.add_argument("--bucket", required=True)
P.add_argument("--catalog-url", required=True)
P.add_argument("--out", required=True)
P.add_argument("--secs", type=int, default=15)
P.add_argument("--rounds", type=int, default=2)
P.add_argument("--writers", default="1,4,8")
P.add_argument("--payloads", default="0,100000")
args = P.parse_args()


def run(cmd, env=None, check=True, stdin=None):
    return subprocess.run([str(c) for c in cmd], env=env, capture_output=True, text=True, check=check,
                          input=stdin)


def delete_prefix(url):
    tool = ["gcloud", "storage", "rm", "-r", "--quiet", url + "/"] if url.startswith("gs://") \
        else ["aws", "s3", "rm", "--recursive", "--quiet", url + "/"]
    run(tool, check=False)


def forget_catalog(url):
    # The catalog keys a deployment by its storage URL. psql interpolates :'d' only in input it reads.
    sql = "DELETE FROM bf_objects WHERE deployment = :'d';\nDELETE FROM bf_abandoned WHERE deployment = :'d';\n"
    run(["psql", args.catalog_url, "-q", "-v", f"d={url}", "-v", "ON_ERROR_STOP=1"], check=False, stdin=sql)


out = open(args.out, "a")
results = []
for payload in map(int, args.payloads.split(",")):
    for writers in map(int, args.writers.split(",")):
        for arm in ["bucket", "catalog", "catalog", "bucket"] * args.rounds:
            url = f"{args.bucket.rstrip('/')}/dev/blowfish-tests/mw1/{uuid.uuid4().hex[:12]}"
            env = {k: v for k, v in os.environ.items() if not k.startswith(("BF_BENCH_", "MW1_"))}
            if arm == "catalog":
                env["MW1_CATALOG_URL"] = args.catalog_url
            rows = 10 if payload == 0 else 2
            try:
                p = run([BIN, url, "w", writers, 4, args.secs, rows, payload], env=env, check=False)
                if p.returncode != 0:
                    print(f"{arm} writers={writers} payload={payload} failed:\n{p.stderr[-2000:]}", flush=True)
                    continue
                o = json.loads(p.stdout.strip().splitlines()[-1])
            finally:
                delete_prefix(url)
                if arm == "catalog":
                    forget_catalog(url)
            rec = dict(bench="mw1-cloud", arm=arm, case=f"writers={writers} payload={payload}",
                       storage=args.bucket.split("://")[0], at=time.time(),
                       **{k: o.get(k) for k in ("writes", "errors", "p50_ms", "p90_ms", "p99_ms", "writes_per_s",
                                                "slots", "cas_conflicts", "rebased", "rows_ok")})
            out.write(json.dumps(rec) + "\n")
            out.flush()
            results.append(rec)
            print(arm, rec["case"], {k: rec[k] for k in ("writes_per_s", "p50_ms", "p99_ms", "errors", "rows_ok")},
                  flush=True)

print(f"\n{'case':<28} {'arm':<8} {'runs':>4} {'writes/s':>9} {'p50 ms':>8} {'p99 ms':>8} {'rows ok':>8}")
for case in dict.fromkeys(r["case"] for r in results):
    for arm in ("bucket", "catalog"):
        rs = [r for r in results if r["case"] == case and r["arm"] == arm]
        if rs:
            med = lambda k: statistics.median(r[k] for r in rs)
            print(f"{case:<28} {arm:<8} {len(rs):>4} {med('writes_per_s'):>9.0f} {med('p50_ms'):>8.0f} "
                  f"{med('p99_ms'):>8.0f} {str(all(r['rows_ok'] for r in rs)):>8}")
