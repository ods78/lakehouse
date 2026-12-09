"""Pilot execution matrix: B1/B2/B3 x {100k,2M} x {1,10,50} users x 5 repetitions."""
import json
import os
import random
import subprocess
import sys
import time
from pathlib import Path

from config import (BASE, CONCURRENCY, DATASET_SIZES, ENVIRONMENT_MODE, MIXTURE_SEED,
                    REPETITIONS, RUN_SECONDS, utc_now)

RAW = BASE / "results" / "raw" / "pilot"
OUT = BASE / "results" / "controlled_architecture_results.json"


def specs():
    rows = []
    for size in DATASET_SIZES:
        for config in ("B1", "B2", "B3"):
            for conc in CONCURRENCY:
                for rep in range(1, REPETITIONS + 1):
                    rows.append({"size": size, "config": config, "concurrency": conc,
                                 "repetition": rep,
                                 "key": f"{size}_{config}_c{conc}_r{rep}",
                                 "seed": MIXTURE_SEED + size // 1000 + conc * 7 + rep * 13})
    random.Random(55055).shuffle(rows)
    return rows


def compact(summary):
    keep = {k: summary.get(k) for k in (
        "size", "config", "concurrency", "repetition", "seed", "planned_duration_s",
        "warmup_s", "think_time_s", "mixture", "actual_elapsed_s", "requests", "success",
        "failed", "correct", "success_throughput_rps", "correct_throughput_rps",
        "client_visible", "correct_client_visible", "per_class", "client_cpu_delta",
        "client_controls", "errors", "raw_file")}
    keep["resources"] = {
        "samples": summary.get("resources", {}).get("samples"),
        "interval_s": summary.get("resources", {}).get("interval_s"),
        "containers": summary.get("resources", {}).get("containers"),
        "host_load_start": summary.get("resources", {}).get("host_load_start"),
        "host_load_end": summary.get("resources", {}).get("host_load_end"),
        "host_mem_available_start": summary.get("resources", {}).get("host_mem_available_start"),
        "host_mem_available_end": summary.get("resources", {}).get("host_mem_available_end"),
    }
    return keep


def run(rid, duration=RUN_SECONDS, only=None):
    RAW.mkdir(parents=True, exist_ok=True)
    matrix = specs()
    completed = {}
    failures = []
    started = time.time()
    for i, s in enumerate(matrix):
        path = RAW / f"{rid}_{s['key']}.json"
        if path.exists():
            completed[s["key"]] = compact(json.loads(path.read_text()))
            continue
        if only and s["key"] not in only:
            continue
        env = dict(os.environ)
        env.setdefault("MALLOC_ARENA_MAX", "2")
        cmd = [sys.executable, str(BASE / "pilot_worker.py"), "--rid", rid,
               "--size", str(s["size"]), "--config", s["config"],
               "--concurrency", str(s["concurrency"]), "--rep", str(s["repetition"]),
               "--duration", str(duration), "--seed", str(s["seed"])]
        t0 = time.time()
        try:
            cp = subprocess.run(cmd, capture_output=True, text=True, timeout=360, env=env)
        except subprocess.TimeoutExpired:
            failures.append({"key": s["key"], "error": "timeout"})
            continue
        if cp.returncode != 0 or not path.exists():
            failures.append({"key": s["key"], "returncode": cp.returncode,
                             "stdout": cp.stdout[-500:], "stderr": cp.stderr[-1200:]})
            continue
        summary = compact(json.loads(path.read_text()))
        summary["run_wall_s"] = round(time.time() - t0, 3)
        summary["order_index"] = i
        completed[s["key"]] = summary
        if (i + 1) % 5 == 0 or i == len(matrix) - 1:
            OUT.write_text(json.dumps({
                "generated_at": utc_now(), "run_id": rid,
                "environment_mode": ENVIRONMENT_MODE,
                "matrix": matrix, "completed": len(completed), "total": len(matrix),
                "elapsed_s": round(time.time() - started, 1),
                "failures": failures,
                "runs": [completed[k] for k in sorted(completed)]}, indent=2, default=str) + "\n")
            print(f"{len(completed)}/{len(matrix)} completed", flush=True)
    OUT.write_text(json.dumps({
        "generated_at": utc_now(), "run_id": rid,
        "environment_mode": ENVIRONMENT_MODE,
        "matrix": matrix, "completed": len(completed), "total": len(matrix),
        "elapsed_s": round(time.time() - started, 1), "failures": failures,
        "runs": [completed[k] for k in sorted(completed)]}, indent=2, default=str) + "\n")
    return {"completed": len(completed), "total": len(matrix), "failures": failures}


if __name__ == "__main__":
    rid = sys.argv[1] if len(sys.argv) > 1 else "s55test"
    dur = float(sys.argv[2]) if len(sys.argv) > 2 else RUN_SECONDS
    print(json.dumps(run(rid, dur), indent=2))
