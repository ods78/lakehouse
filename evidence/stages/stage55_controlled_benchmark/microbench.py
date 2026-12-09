"""Per-query microbenchmarks: warm-up plus 30 measured executions per cell."""
import json
import math
import statistics
import time

from config import BASE, MICRO_MEASURED, MICRO_WARMUP, utc_now
from dataset import load_manifest
from engines import Worker
from workloads import fingerprint, normalize

RAW = BASE / "results" / "raw" / "microbench"
CLASSES = ("W1", "W2", "W3", "W4", "W5")


def _pct(values, q):
    if not values:
        return None
    s = sorted(values)
    idx = max(0, math.ceil(q * len(s)) - 1)
    return s[idx]


def _summary(values):
    if not values:
        return {"n": 0}
    return {"n": len(values), "median_s": round(statistics.median(values), 6),
            "mean_s": round(statistics.mean(values), 6),
            "min_s": round(min(values), 6), "max_s": round(max(values), 6),
            "p95_s": round(_pct(values, 0.95), 6), "p99_s": round(_pct(values, 0.99), 6),
            "stdev_s": round(statistics.stdev(values), 6) if len(values) > 1 else 0.0}


def run(rid, sizes=None):
    RAW.mkdir(parents=True, exist_ok=True)
    man = load_manifest()
    wanted = [s for s in man["sizes"] if sizes is None or s in sizes]
    out = {"generated_at": utc_now(), "run_id": rid, "design": {
        "warmup": MICRO_WARMUP, "measured": MICRO_MEASURED,
        "note": "individual requests are not independent environmental replications"},
        "cells": {}}
    for size in wanted:
        oracle = man["datasets"][str(size)]
        for config in ("B1", "B2", "B3"):
            w = Worker(rid, size)
            try:
                for cls in CLASSES:
                    key = f"{size}_{config}_{cls}"
                    path = RAW / f"{key}.jsonl"
                    observations = []
                    for _ in range(MICRO_WARMUP):
                        w.execute(config, cls)
                    for i in range(MICRO_MEASURED):
                        rec = {"i": i, "size": size, "config": config, "class": cls,
                               "ts": utc_now()}
                        try:
                            r = w.execute(config, cls)
                            correct = normalize(cls, r["rows"]) == oracle[cls]
                            rec.update({"ok": True, "correct": correct,
                                        "client_s": r["client_s"], "engine_s": r["engine_s"],
                                        "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                                        "rows_returned": len(r["rows"]),
                                        "query_ids": r["query_ids"],
                                        "part_client_s": {k: v["client_s"] for k, v in r["parts"].items()},
                                        "part_engine_s": {k: v["engine_s"] for k, v in r["parts"].items()}})
                        except Exception as exc:  # noqa: BLE001
                            rec.update({"ok": False, "correct": False,
                                        "error": f"{type(exc).__name__}: {exc}"})
                        observations.append(rec)
                    with path.open("w") as f:
                        for rec in observations:
                            f.write(json.dumps(rec, default=str) + "\n")
                    ok = [r for r in observations if r["ok"]]
                    client = [r["client_s"] for r in ok]
                    engine = [r["engine_s"] for r in ok]
                    out["cells"][key] = {
                        "size": size, "config": config, "class": cls,
                        "warmup": MICRO_WARMUP, "measured": len(observations),
                        "success": len(ok), "failed": len(observations) - len(ok),
                        "correct": sum(1 for r in ok if r["correct"]),
                        "client_visible": _summary(client), "engine_reported": _summary(engine),
                        "rows_returned": sorted({r.get("rows_returned") for r in ok}),
                        "raw_file": str(path.relative_to(BASE)),
                        "errors": [r["error"] for r in observations if not r["ok"]][:3]}
            finally:
                w.close()
    (BASE / "results" / "query_microbenchmark_results.json").write_text(
        json.dumps(out, indent=2, default=str) + "\n")
    return out


if __name__ == "__main__":
    import sys
    rid = sys.argv[1] if len(sys.argv) > 1 else "s55test"
    r = run(rid)
    for k, v in r["cells"].items():
        print(k, v["success"], v["correct"], v["client_visible"].get("median_s"),
              v["engine_reported"].get("median_s"))
