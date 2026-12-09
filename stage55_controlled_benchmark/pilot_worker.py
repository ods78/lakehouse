"""One pilot workload run: N virtual users, 60s mixed W1-W5, raw per-request records."""
import argparse
import gzip
import json
import math
import os
import random
import resource
import statistics
import threading
import time

from config import (BASE, CLIENT_CPU_AFFINITY, CLIENT_MEMORY_LIMIT_GB, MIXTURE,
                    MIXTURE_SEED, QUERY_CLASSES, RUN_SECONDS, THINK_TIME_S, WARMUP_SECONDS,
                    utc_now)
from dataset import load_manifest
from engines import ResourceSampler, Worker, client_cpu
from workloads import fingerprint, normalize

CLASSES = list(QUERY_CLASSES)
WEIGHTS = [MIXTURE[c] for c in CLASSES]


def _pct(values, q):
    if not values:
        return None
    s = sorted(values)
    idx = max(0, math.ceil(q * len(s)) - 1)
    return s[idx]


def _lat(values):
    if not values:
        return {"n": 0}
    s = sorted(values)
    return {"n": len(s), "median_s": round(statistics.median(s), 6),
            "mean_s": round(statistics.mean(s), 6),
            "min_s": round(s[0], 6), "max_s": round(s[-1], 6),
            "p95_s": round(_pct(s, 0.95), 6),
            "p99_s": round(_pct(s, 0.99), 6) if len(s) >= 100 else None,
            "stdev_s": round(statistics.stdev(s), 6) if len(s) > 1 else 0.0}


def _limit_client():
    applied = {}
    try:
        allowed = sorted(os.sched_getaffinity(0))
        chosen = set(allowed[:CLIENT_CPU_AFFINITY])
        os.sched_setaffinity(0, chosen)
        applied["cpu_affinity"] = sorted(chosen)
    except Exception as exc:  # noqa: BLE001
        applied["cpu_affinity_error"] = f"{type(exc).__name__}: {exc}"
    try:
        hard = resource.getrlimit(resource.RLIMIT_AS)[1]
        want = CLIENT_MEMORY_LIMIT_GB * 1024 ** 3
        if hard == resource.RLIM_INFINITY or hard > want:
            resource.setrlimit(resource.RLIMIT_AS, (want, hard))
        applied["address_space_bytes"] = want
    except Exception as exc:  # noqa: BLE001
        applied["address_space_error"] = f"{type(exc).__name__}: {exc}"
    return applied


def run(args):
    # Keep virtual address space per thread small so the declared 4 GiB client
    # address-space limit still admits 50 virtual users.
    try:
        threading.stack_size(1 << 20)
    except Exception:  # noqa: BLE001
        pass
    man = load_manifest()
    oracle = man["datasets"][str(args.size)]
    expected_fp = {cls: fingerprint(cls, oracle[cls]) for cls in CLASSES}
    applied = _limit_client()
    sampler = ResourceSampler(args.config)
    cpu0 = client_cpu()
    sampler.start()
    measure_start = time.time() + WARMUP_SECONDS
    measure_end = measure_start + args.duration
    rows_lock = threading.Lock()
    records = []
    thread_status = []

    def vu(vu_id):
        w = Worker(args.rid, args.size)
        rng = random.Random(args.seed + vu_id * 1000003)
        seq = 0
        local = []
        try:
            while time.time() < measure_start:
                cls = rng.choices(CLASSES, weights=WEIGHTS, k=1)[0]
                try:
                    w.execute(args.config, cls)
                except Exception:  # noqa: BLE001
                    pass
            while True:
                now = time.time()
                if now >= measure_end:
                    break
                cls = rng.choices(CLASSES, weights=WEIGHTS, k=1)[0]
                rec = {"vu": vu_id, "seq": seq, "class": cls, "start_rel": round(now - measure_start, 6),
                       "ts": utc_now()}
                t0 = time.perf_counter()
                try:
                    r = w.execute(args.config, cls)
                    canon = normalize(cls, r["rows"])
                    correct = canon == oracle[cls]
                    rec.update({"ok": True, "correct": correct,
                                "client_s": round(r["client_s"], 6),
                                "engine_s": round(r["engine_s"], 6),
                                "rows": len(r["rows"]),
                                "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                                "query_ids": r["query_ids"],
                                "observed_fingerprint": fingerprint(cls, r["rows"]),
                                "expected_fingerprint": expected_fp[cls],
                                "part_client_s": {k: round(v["client_s"], 6) for k, v in r["parts"].items()},
                                "part_engine_s": {k: round(v["engine_s"], 6) for k, v in r["parts"].items()}})
                except Exception as exc:  # noqa: BLE001
                    rec.update({"ok": False, "correct": False,
                                "client_s": round(time.perf_counter() - t0, 6),
                                "error": f"{type(exc).__name__}: {exc}"})
                rec["end_rel"] = round(time.time() - measure_start, 6)
                local.append(rec)
                seq += 1
                time.sleep(THINK_TIME_S)
        finally:
            w.close()
            with rows_lock:
                records.extend(local)
                thread_status.append({"vu": vu_id, "requests": len(local)})

    threads = [threading.Thread(target=vu, args=(i,), daemon=True) for i in range(args.concurrency)]
    t0 = time.time()
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    wall_s = time.time() - t0
    res = sampler.stop()
    cpu1 = client_cpu()

    ok = [r for r in records if r.get("ok")]
    failed = [r for r in records if not r.get("ok")]
    lat = [r["client_s"] for r in ok]
    correct_lat = [r["client_s"] for r in ok if r.get("correct")]
    per_class = {}
    for cls in CLASSES:
        c = [r for r in ok if r["class"] == cls]
        per_class[cls] = {"requests": len([r for r in records if r["class"] == cls]),
                          "success": len(c),
                          "failed": len([r for r in records if r["class"] == cls and not r.get("ok")]),
                          "correct": sum(1 for r in c if r.get("correct")),
                          "client_visible": _lat([r["client_s"] for r in c]),
                          "engine_reported": _lat([r["engine_s"] for r in c])}
    actual_elapsed = max(args.duration, max([r["end_rel"] for r in records], default=0))
    summary = {
        "generated_at": utc_now(), "run_id": args.rid, "size": args.size,
        "config": args.config, "concurrency": args.concurrency, "repetition": args.rep,
        "seed": args.seed, "planned_duration_s": args.duration,
        "warmup_s": WARMUP_SECONDS, "think_time_s": THINK_TIME_S,
        "mixture": MIXTURE, "actual_elapsed_s": round(actual_elapsed, 6),
        "requests": len(records), "success": len(ok), "failed": len(failed),
        "correct": sum(1 for r in records if r.get("correct")),
        "success_throughput_rps": round(len(ok) / actual_elapsed, 3),
        "correct_throughput_rps": round(sum(1 for r in records if r.get("correct")) / actual_elapsed, 3),
        "client_visible": _lat(lat), "correct_client_visible": _lat(correct_lat),
        "per_class": per_class,
        "thread_status": sorted(thread_status, key=lambda x: x["vu"]),
        "client_cpu_delta": {"user_s": round(cpu1["user_s"] - cpu0["user_s"], 3),
                             "system_s": round(cpu1["system_s"] - cpu0["system_s"], 3),
                             "max_rss_kb": cpu1["max_rss_kb"]},
        "client_controls": applied,
        "resources": res,
        "errors": [r["error"] for r in failed][:5],
        "raw_file": str((BASE / "results" / "raw" / "pilot" /
                         f"{args.rid}_{args.size}_{args.config}_c{args.concurrency}_r{args.rep}.requests.jsonl.gz")
                        .relative_to(BASE)),
    }
    outjson = (BASE / "results" / "raw" / "pilot" /
               f"{args.rid}_{args.size}_{args.config}_c{args.concurrency}_r{args.rep}.json")
    outjson.parent.mkdir(parents=True, exist_ok=True)
    outjson.write_text(json.dumps(summary, indent=2, default=str) + "\n")
    with gzip.open(BASE / summary["raw_file"], "wt") as f:
        for r in sorted(records, key=lambda x: (x["start_rel"], x["vu"], x["seq"])):
            f.write(json.dumps(r, default=str) + "\n")
    return summary


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rid", required=True)
    ap.add_argument("--size", type=int, required=True)
    ap.add_argument("--config", required=True)
    ap.add_argument("--concurrency", type=int, required=True)
    ap.add_argument("--rep", type=int, required=True)
    ap.add_argument("--duration", type=float, default=RUN_SECONDS)
    ap.add_argument("--seed", type=int, default=MIXTURE_SEED)
    a = ap.parse_args()
    s = run(a)
    print(json.dumps({k: s[k] for k in ("config", "size", "concurrency", "repetition",
                                        "requests", "success", "correct",
                                        "actual_elapsed_s")}))


if __name__ == "__main__":
    main()
