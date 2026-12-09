"""Single-user architectural correctness gate (must pass before concurrency)."""
import json
import time

from config import BASE, utc_now
from dataset import load_manifest
from engines import Worker, ch_counts, iceberg_counts
from workloads import fingerprint, normalize


def run(rid, sizes=None):
    man = load_manifest()
    results = {"generated_at": utc_now(), "run_id": rid, "configurations": {},
               "gate": "PENDING", "errors": []}
    wanted = [s for s in man["sizes"] if sizes is None or s in sizes]
    for size in wanted:
        oracle = man["datasets"][str(size)]
        size_key = str(size)
        results["configurations"][size_key] = {}
        for config in ("B1", "B2", "B3"):
            cfg = {"queries": {}, "integrity": {}}
            w = Worker(rid, size)
            try:
                for cls in ("W1", "W2", "W3", "W4", "W5"):
                    t0 = time.perf_counter()
                    try:
                        r = w.execute(config, cls)
                        got = normalize(cls, r["rows"])
                        expected = oracle[cls]
                        match = got == expected
                        q = {"match": match, "rows_returned": len(got),
                             "expected_rows": len(expected),
                             "observed_normalized": got,
                             "expected_normalized": expected,
                             "observed_fingerprint": fingerprint(cls, r["rows"]),
                             "expected_fingerprint": fingerprint(cls, expected),
                             "client_s": round(r["client_s"], 6),
                             "engine_s": round(r["engine_s"], 6),
                             "read_rows": r["read_rows"], "read_bytes": r["read_bytes"],
                             "query_ids": r["query_ids"],
                             "parts": {k: {"rows": len(v["rows"]), "client_s": round(v["client_s"], 6),
                                           "engine_s": round(v["engine_s"], 6)}
                                       for k, v in r["parts"].items()}}
                        if not match:
                            q["missing"] = [list(x) for x in
                                            (set(map(tuple, expected)) - set(map(tuple, got)))][:5]
                            q["unexpected"] = [list(x) for x in
                                               (set(map(tuple, got)) - set(map(tuple, expected)))][:5]
                            results["errors"].append({"size": size, "config": config, "class": cls,
                                                      "missing": q["missing"],
                                                      "unexpected": q["unexpected"]})
                        cfg["queries"][cls] = q
                    except Exception as exc:  # noqa: BLE001
                        cfg["queries"][cls] = {"match": False,
                                               "error": f"{type(exc).__name__}: {exc}",
                                               "elapsed_s": round(time.perf_counter() - t0, 4)}
                        results["errors"].append({"size": size, "config": config, "class": cls,
                                                  "error": cfg["queries"][cls]["error"]})
                cfg["integrity"]["clickhouse"] = {
                    "b2": ch_counts(w.dbs["b2"]),
                    "b3": ch_counts(w.dbs["b3"]),
                }
                cfg["integrity"]["iceberg"] = iceberg_counts(w.ns)
                cfg["all_match"] = all(q.get("match") for q in cfg["queries"].values())
            finally:
                w.close()
            results["configurations"][size_key][config] = cfg
    results["gate"] = "PASS" if not results["errors"] else "FAILED"
    (BASE / "results" / "architectural_correctness_results.json").write_text(
        json.dumps(results, indent=2) + "\n")
    return results


if __name__ == "__main__":
    import sys
    rid = sys.argv[1] if len(sys.argv) > 1 else "s55test"
    r = run(rid)
    print(r["gate"])
    for size, cfgs in r["configurations"].items():
        for cfg, v in cfgs.items():
            print(size, cfg, {k: q.get("match") for k, q in v["queries"].items()},
                  "all", v.get("all_match"))
