"""Stage 5.5 orchestration with on-disk checkpoint/resume.

Order is fixed: Part 0 corrections -> (reuse loaded data) -> correctness gate ->
microbenchmarks -> controlled pilot -> accounting/manifests/reports/package.
Each step checks for a completed artifact for the same run id before executing.
"""
import argparse
import json
import time

import requests

from config import BASE, DATASET_SIZES, ENV, REST, utc_now
from dataset import load_manifest
from engines import (ch_client, db_names, iceberg_counts, iceberg_ns, load_clickhouse,
                     load_iceberg, prepare_b3_clickhouse, sync_b3_recent)

RESULTS = BASE / "results"


def _log(msg):
    print(f"[{utc_now()}] {msg}", flush=True)


def _read(name):
    p = RESULTS / name
    return json.loads(p.read_text()) if p.exists() else None


def _write(name, doc):
    RESULTS.mkdir(parents=True, exist_ok=True)
    (RESULTS / name).write_text(json.dumps(doc, indent=2, default=str) + "\n")


def namespace_tables(ns):
    try:
        r = requests.get(f"{REST}/namespaces/{ns}/tables", timeout=20)
        if r.status_code != 200:
            return []
        return [t["name"] for t in r.json().get("identifiers", [])]
    except Exception:  # noqa: BLE001
        return []


def clickhouse_tables(db):
    try:
        rows = ch_client().query(
            "SELECT name FROM system.tables WHERE database = %(db)s",
            parameters={"db": db}).result_rows
        return sorted(r[0] for r in rows)
    except Exception:  # noqa: BLE001
        return []


def data_ready(rid, size):
    man = load_manifest()
    ns = iceberg_ns(rid, size)
    dbs = db_names(rid, size)
    iceberg_tables = namespace_tables(ns)
    b2 = clickhouse_tables(dbs["b2"])
    b3 = clickhouse_tables(dbs["b3"])
    if not all(t in iceberg_tables for t in ("lineorder", "customer", "product")):
        return False, {"iceberg": iceberg_tables}
    if not all(t in b2 for t in ("lineorder", "customer", "product")):
        return False, {"b2": b2}
    if not all(t in b3 for t in ("lineorder", "fact_recent", "customer", "product")):
        return False, {"b3": b3}
    expected = man["datasets"][str(size)]
    try:
        ic = iceberg_counts(ns)
        if ic.get("lineorder") != expected["rows"]:
            return False, {"iceberg_counts": ic}
        c = ch_client()
        b2n = c.query(f"SELECT count() FROM {dbs['b2']}.lineorder").result_rows[0][0]
        b3n = c.query(f"SELECT count() FROM {dbs['b3']}.fact_recent").result_rows[0][0]
        if b2n != expected["rows"] or b3n != expected["recent_rows"]:
            return False, {"b2_rows": b2n, "b3_recent_rows": b3n}
    except Exception as exc:  # noqa: BLE001
        return False, {"error": f"{type(exc).__name__}: {exc}"}
    return True, {"iceberg": ic, "b2_rows": b2n, "b3_recent_rows": b3n}


def ensure_data(rid):
    existing = _read("load_results.json")
    if existing and existing.get("run_id") == rid:
        ok = all(entry.get("reused") and entry.get("ready") for entry in existing.get("sizes", {}).values())
        if ok:
            _log("data ready (recorded)")
            return existing
    out = {"generated_at": utc_now(), "run_id": rid, "sizes": {}}
    for size in DATASET_SIZES:
        ready, evidence = data_ready(rid, size)
        entry = {"size": size, "namespace": iceberg_ns(rid, size),
                 "databases": db_names(rid, size), "ready": ready, "evidence": evidence}
        if ready:
            entry["reused"] = True
            _log(f"{size}: reusing loaded data")
        else:
            entry["reused"] = False
            t0 = time.time()
            _log(f"{size}: loading Iceberg")
            entry["iceberg_load"] = load_iceberg(rid, size)
            _log(f"{size}: loading ClickHouse B2")
            entry["b2_load"] = load_clickhouse(rid, size)
            _log(f"{size}: preparing and syncing B3")
            entry["b3_prepare"] = prepare_b3_clickhouse(rid, size)
            entry["b3_sync"] = sync_b3_recent(rid, size)
            entry["load_wall_s"] = round(time.time() - t0, 3)
            ready2, evidence2 = data_ready(rid, size)
            entry["ready_after_load"] = ready2
            entry["evidence_after_load"] = evidence2
            entry["ready"] = ready2
        out["sizes"][str(size)] = entry
    _write("load_results.json", out)
    return out


def run_part0(rid, force=False):
    if not force:
        prev = _read("part0_results.json")
        if prev and prev.get("ret06", {}).get("status") == "PASS" \
                and prev.get("additive_schema", {}).get("status") == "PASS" \
                and prev.get("ret06", {}).get("run_id") == rid:
            _log("Part 0 already PASS for this run id")
            return prev
    from part0 import run as part0_run
    _log("running Part 0 corrections")
    return part0_run(rid)


def run_correctness(rid, force=False):
    if not force:
        prev = _read("architectural_correctness_results.json")
        if prev and prev.get("run_id") == rid and prev.get("gate") == "PASS" \
                and set(prev.get("configurations", {})) == {str(s) for s in DATASET_SIZES}:
            _log("correctness gate already PASS for both sizes")
            return prev
    from correctness import run as correctness_run
    _log("running correctness gate")
    return correctness_run(rid)


def run_micro(rid, force=False):
    if not force:
        prev = _read("query_microbenchmark_results.json")
        if prev and prev.get("run_id") == rid:
            cells = prev.get("cells") or {}
            if len(cells) == 30 and all(c.get("success") == 30 for c in cells.values()):
                _log("microbenchmarks already complete")
                return prev
    from microbench import run as micro_run
    _log("running microbenchmarks")
    return micro_run(rid)


def run_pilot(rid):
    from pilot import run as pilot_run
    _log("running pilot matrix (resumes existing per-run files)")
    return pilot_run(rid)


def validate(rid):
    checks = {}
    part0 = _read("part0_results.json") or {}
    checks["part0_ret06_pass"] = part0.get("ret06", {}).get("status") == "PASS"
    checks["part0_additive_pass"] = part0.get("additive_schema", {}).get("status") == "PASS"
    corr = _read("architectural_correctness_results.json") or {}
    checks["correctness_pass_both_sizes"] = (
        corr.get("gate") == "PASS"
        and set(corr.get("configurations", {})) == {str(s) for s in DATASET_SIZES})
    micro = _read("query_microbenchmark_results.json") or {}
    cells = micro.get("cells") or {}
    checks["microbench_30_cells"] = len(cells) == 30
    checks["microbench_all_success"] = all(c.get("success") == 30 for c in cells.values())
    pilot = _read("controlled_architecture_results.json") or {}
    runs = pilot.get("runs") or []
    checks["pilot_90_runs"] = len(runs) == 90
    checks["pilot_60s_runs"] = all(abs(r.get("planned_duration_s", 0) - 60) < 0.01 for r in runs)
    total_requests = sum(r.get("requests") or 0 for r in runs)
    total_correct = sum(r.get("correct") or 0 for r in runs)
    total_failed = sum(r.get("failed") or 0 for r in runs)
    checks["pilot_success_observed"] = total_requests > 0 and (total_requests - total_failed) > 0
    checks["pilot_correct_rate"] = (round(total_correct / total_requests, 6)
                                    if total_requests else 0.0)
    checks["pilot_correct_rate_at_least_99pct"] = checks["pilot_correct_rate"] >= 0.99
    dbs = set()
    for size in DATASET_SIZES:
        dbs |= set(db_names(rid, size).values())
    leftovers = [db for db in dbs if clickhouse_tables(db)]
    checks["isolated_databases_present_for_evidence"] = len(leftovers) == len(dbs)
    checks["all"] = all(v for k, v in checks.items()
                        if k not in ("pilot_correct_rate",))
    _write("validation.json", {"generated_at": utc_now(), "run_id": rid, "checks": checks})
    return checks


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--rid", default="s55t1")
    ap.add_argument("--force-part0", action="store_true")
    ap.add_argument("--force-correctness", action="store_true")
    ap.add_argument("--force-micro", action="store_true")
    ap.add_argument("--skip-pilot", action="store_true")
    ap.add_argument("--skip-build", action="store_true")
    args = ap.parse_args()
    rid = args.rid
    t0 = time.time()
    _log(f"stage 5.5 run id {rid}")
    run_part0(rid, force=args.force_part0)
    ensure_data(rid)
    run_correctness(rid, force=args.force_correctness)
    run_micro(rid, force=args.force_micro)
    if not args.skip_pilot:
        run_pilot(rid)
    checks = validate(rid)
    _log(f"validation: {json.dumps(checks)}")
    if checks["all"] and not args.skip_build:
        from build_reports import build
        _log("building reports and package")
        info = build(rid)
        _log(f"package: {json.dumps(info)}")
    _log(f"done in {round(time.time() - t0, 1)} s")


if __name__ == "__main__":
    main()
