# /// script
# requires-python = ">=3.12"
# ///
"""Round MW1: what moving catalog metadata off the bucket would buy, modelled with injected latency.

Two arms over a local `file://` store, alternated A B B A:

    bucket:   every request waits DATA_MS (all metadata in the bucket, as today)
    database: data requests wait DATA_MS, metadata requests (`bf_storage::is_metadata_key`: WAL
              slots, manifests, leases, settings) wait META_MS, standing in for Postgres
    catalog:  (MW1 only, with --catalog-url) metadata really in Postgres, each round trip delayed
              META_MS, and unconditional upserts committed at the next free slot (DuckLake-style)

Benchmarks: SC1 (warm strong queries; the per-query WAL probe), WS1 (cold strong ID lookup over an
unindexed tail), and MW1 (N independent writers on one namespace). Needs release builds of the
examples `sc1_probe`, `ws1_tail`, and `mw1_writers` with `--features bf-storage/bench-latency`.

    uv run bench/mw1/ab.py --out bench/mw1/results/run.jsonl [--data-ms 8 --meta-ms 1 --quick]

Scratch stores go under .scratch/mw1-<pid>/ and are deleted at the end, pass or fail.
"""
import argparse, json, os, re, shutil, statistics, subprocess, sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
BIN = ROOT / "target" / "release" / "examples"
P = argparse.ArgumentParser()
P.add_argument("--out", required=True)
P.add_argument("--data-ms", type=int, default=8)
P.add_argument("--meta-ms", type=int, default=1)
P.add_argument("--quick", action="store_true", help="fewer rounds and shorter runs")
P.add_argument("--only", default="sc1,ws1,mw1")
P.add_argument("--catalog-url", help="Postgres URL: adds the catalog arm to MW1")
P.add_argument("--mw1-arms", default="bucket,database", help="comma-separated MW1 arms")
args = P.parse_args()
ROUNDS = 1 if args.quick else 2
ORDER = ["bucket", "database", "database", "bucket"] * ROUNDS
only = set(args.only.split(","))
scratch = ROOT / ".scratch" / f"mw1-{os.getpid()}"
scratch.mkdir(parents=True)
out = open(args.out, "a")


def store_env(arm):
    env = dict(os.environ, BF_BENCH_STORE_LATENCY_MS=str(args.data_ms))
    env.pop("BF_BENCH_META_LATENCY_MS", None)
    env.pop("MW1_CATALOG_URL", None)
    if arm in ("database", "catalog"):
        env["BF_BENCH_META_LATENCY_MS"] = str(args.meta_ms)
    if arm == "catalog":
        env["MW1_CATALOG_URL"] = args.catalog_url
    return env


def alternating(arms):
    """A B C C B A, repeated ROUNDS times."""
    return (arms + arms[::-1]) * ROUNDS


def run(cmd, env):
    r = subprocess.run([str(c) for c in cmd], env=env, capture_output=True, text=True)
    if r.returncode:
        sys.stderr.write(r.stderr[-3000:])
        raise SystemExit(f"failed: {cmd}")
    return r.stdout


def record(bench, arm, case, **values):
    row = dict(bench=bench, arm=arm, case=case, data_ms=args.data_ms, meta_ms=args.meta_ms, **values)
    out.write(json.dumps(row) + "\n")
    out.flush()
    print(json.dumps(row), flush=True)


def kv(text):
    return {k: v for k, v in re.findall(r"(\w+)=(\S+)", text)}


try:
    if "sc1" in only:
        d = scratch / "sc1"
        d.mkdir()
        run([BIN / "sc1_probe", "build", d, 20000, 128], dict(os.environ))
        secs = 5 if args.quick else 10
        for clients in (1, 16):
            for arm in ORDER:
                env = dict(os.environ, SC1_LAT_MS=str(args.data_ms))
                if arm == "database":
                    env["SC1_META_LAT_MS"] = str(args.meta_ms)
                o = kv(run([BIN / "sc1_probe", "run", d, 128, "strong", "multi", clients, secs], env))
                record("sc1", arm, f"strong c{clients}", p50_ms=float(o["p50_ms"]),
                       p90_ms=float(o["p90_ms"]), qps=float(o["qps"]), digest=o["digest"])
        shutil.rmtree(d)

    if "ws1" in only:
        d = scratch / "ws1"
        d.mkdir()
        url = f"file://{d}"
        run([BIN / "ws1_tail", "build", "t", 32], dict(os.environ, WS1_URL=url))
        samples = 4 if args.quick else 8
        for case in ("eq1", "inall"):
            for arm in ORDER:
                times, digests = [], set()
                for _ in range(samples):
                    o = kv(run([BIN / "ws1_tail", "read", "t", case], dict(store_env(arm), WS1_URL=url)))
                    times.append(float(o["ms"]))
                    digests.add(o["rows"])
                record("ws1", arm, f"cold {case}", p50_ms=statistics.median(times),
                       max_ms=max(times), digests=sorted(digests))
        shutil.rmtree(d)

    if "mw1" in only:
        run_id = 0
        secs = 8 if args.quick else 15
        for payload in (0, 100_000):
            arms = args.mw1_arms.split(",") + (["catalog"] if args.catalog_url else [])
            for writers in (1, 4, 8):
                for arm in alternating(arms):
                    # A fresh directory per run: a catalog deployment is keyed by the store URL.
                    run_id += 1
                    d = scratch / f"mw1-{arm}-{writers}-{payload}-{run_id}"
                    d.mkdir()
                    rows = 10 if payload == 0 else 2
                    o = json.loads(run([BIN / "mw1_writers", f"file://{d}", "w", writers, 4, secs, rows, payload],
                                       store_env(arm)).strip().splitlines()[-1])
                    shutil.rmtree(d)
                    record("mw1", arm, f"writers={writers} payload={payload}",
                           **{k: o[k] for k in ("writes", "errors", "p50_ms", "p90_ms", "p99_ms",
                                                "writes_per_s", "slots", "cas_conflicts", "rows_ok")},
                           rebased=o.get("rebased", 0))
finally:
    shutil.rmtree(scratch, ignore_errors=True)

# Summary: median per (bench, case, arm) of the headline metric, and the ratio.
rows = [json.loads(l) for l in open(args.out)]
rows = [r for r in rows if r["data_ms"] == args.data_ms and r["meta_ms"] == args.meta_ms]
ARMS = [a for a in ("bucket", "database", "catalog") if any(r["arm"] == a for r in rows)]
print(f"\n{'bench':5} {'case':28} {'metric':13} " + " ".join(f"{a:>9}" for a in ARMS))
for bench, metrics in (("sc1", ("p50_ms", "qps")), ("ws1", ("p50_ms",)),
                       ("mw1", ("p50_ms", "p99_ms", "writes_per_s", "cas_conflicts"))):
    cases = sorted({r["case"] for r in rows if r["bench"] == bench})
    for case in cases:
        for m in metrics:
            vals = []
            for arm in ARMS:
                got = [r[m] for r in rows if r["bench"] == bench and r["case"] == case and r["arm"] == arm]
                vals.append(f"{statistics.median(got):9.1f}" if got else f"{'-':>9}")
            print(f"{bench:5} {case:28} {m:13} " + " ".join(vals))
