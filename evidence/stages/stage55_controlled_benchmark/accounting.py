"""Storage accounting, resource aggregation and statistical summaries.

All storage boundaries are measured from the live engines (ClickHouse system
tables, Iceberg REST metadata and the Ceph object store).  Storage size is
never converted into a monetary saving claim.
"""
import json
import math
import statistics

import requests
import s3fs

from config import BASE, BUCKET, ENV, REST, RGW, docker_exec, utc_now
from engines import (ch_client, ch_storage, ceph_storage, db_names, iceberg_ns,
                     icberg_rest_metadata, trino_conn)


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------
def _percentile(values, q):
    if not values:
        return None
    s = sorted(values)
    if len(s) == 1:
        return s[0]
    pos = (len(s) - 1) * q
    lo, hi = math.floor(pos), math.ceil(pos)
    if lo == hi:
        return s[lo]
    return s[lo] + (s[hi] - s[lo]) * (pos - lo)


def _stats(values, digits=6):
    if not values:
        return {"n": 0}
    vals = [float(v) for v in values]
    mean = statistics.mean(vals)
    out = {
        "n": len(vals),
        "values": [round(v, digits) for v in vals],
        "median": round(statistics.median(vals), digits),
        "mean": round(mean, digits),
        "sample_stdev": round(statistics.stdev(vals), digits) if len(vals) > 1 else 0.0,
        "min": round(min(vals), digits),
        "max": round(max(vals), digits),
        "q1": round(_percentile(vals, 0.25), digits),
        "q3": round(_percentile(vals, 0.75), digits),
        "iqr": round(_percentile(vals, 0.75) - _percentile(vals, 0.25), digits),
    }
    out["cv_percent"] = round(100.0 * out["sample_stdev"] / mean, 3) if mean else None
    return out


def _s3():
    return s3fs.S3FileSystem(key=ENV["CEPH_ACCESS_KEY_ID"], secret=ENV["CEPH_SECRET_ACCESS_KEY"],
                             client_kwargs={"endpoint_url": RGW}, anon=False)


def _prefix_bytes(fs, prefix):
    total = 0
    files = 0
    for path in fs.find(prefix):
        try:
            total += fs.info(path)["size"]
            files += 1
        except Exception:  # noqa: BLE001
            pass
    return {"objects": files, "bytes": total}


# ---------------------------------------------------------------------------
# storage accounting
# ---------------------------------------------------------------------------
def _iceberg_table_storage(ns, table):
    fs = _s3()
    base = f"{BUCKET}/warehouse/{ns}/{table}"
    data = _prefix_bytes(fs, f"{base}/data")
    metadata = _prefix_bytes(fs, f"{base}/metadata")
    rest = icberg_rest_metadata(ns, table)
    location = rest.get("metadata-location")
    snapshots = []
    schemas = []
    if location:
        key = location.replace("s3://", "")
        with fs.open(key, "rb") as fh:
            doc = json.load(fh)
        snapshots = doc.get("snapshots", [])
        schemas = doc.get("schemas", [])
        current = doc.get("current-snapshot-id")
    else:
        current = None
    return {
        "table": f"lakehouse.{ns}.{table}",
        "data_files_bytes": data["bytes"], "data_files": data["objects"],
        "metadata_files_bytes": metadata["bytes"], "metadata_files": metadata["objects"],
        "native_total_bytes": data["bytes"] + metadata["bytes"],
        "retained_snapshots": len(snapshots),
        "retained_schema_versions": len(schemas),
        "current_snapshot_id": str(current) if current is not None else None,
        "snapshot_ids": [str(s.get("snapshot-id")) for s in snapshots],
        "metadata_location": location,
    }


def _clickhouse_storage(db):
    base = ch_storage(db)
    c = ch_client()
    try:
        extra = c.query(
            "SELECT table, sum(data_uncompressed_bytes) AS uncompressed, "
            "sum(primary_key_bytes_in_memory) AS pk_bytes, count() AS parts "
            "FROM system.parts WHERE active AND database = %(db)s GROUP BY table",
            parameters={"db": db}).result_rows
        for row in extra:
            t = base["tables"].setdefault(row[0], {"bytes_on_disk": 0, "rows": 0, "parts": int(row[3])})
            t["uncompressed_bytes"] = int(row[1] or 0)
            t["primary_key_bytes_in_memory"] = int(row[2] or 0)
            t["compression_ratio"] = (round(int(row[1]) / t["bytes_on_disk"], 3)
                                      if t["bytes_on_disk"] else None)
    except Exception as exc:  # noqa: BLE001
        base["detail_error"] = f"{type(exc).__name__}: {exc}"
    try:
        meta = c.query(
            "SELECT table, sum(bytes_on_disk) FROM system.parts WHERE active AND database = %(db)s "
            "GROUP BY table", parameters={"db": db}).result_rows
        base["tables_present"] = sorted(r[0] for r in meta)
    except Exception:  # noqa: BLE001
        pass
    return base


def _sync_record(rid, size):
    """Re-measure the authoritative-Iceberg -> ClickHouse publication."""
    from engines import sync_b3_recent
    rec = sync_b3_recent(rid, size)
    rec["freshness"] = {
        "checked": "immediately after synchronous publication",
        "authoritative_recent_rows": rec["rows"],
        "replica_rows": rec["inserted"],
        "equal": rec["rows"] == rec["inserted"],
        "continuous_change_freshness_measured": False,
        "note": "one-shot publication, not a continuously running CDC pipeline",
    }
    return rec


def post_sync_b3_check(rid, size):
    """Re-verify B3 recent and mixed results after the accounting re-sync."""
    from dataset import load_manifest
    from engines import Worker
    from workloads import normalize
    oracle = load_manifest()["datasets"][str(size)]
    w = Worker(rid, size)
    out = {"size": size, "classes": {}}
    try:
        for cls in ("W1", "W3", "W5"):
            r = w.execute("B3", cls)
            out["classes"][cls] = normalize(cls, r["rows"]) == oracle[cls]
    finally:
        w.close()
    out["all_match"] = all(out["classes"].values())
    return out


def _dir_bytes(container, path):
    try:
        out = docker_exec(container, "sh", "-c",
                          f"du -sb {path} 2>/dev/null | cut -f1", timeout=30)
        text = (out.get("stdout") or "").strip().splitlines()
        return int(text[0]) if text and text[0].isdigit() else 0
    except Exception:  # noqa: BLE001
        return None


def temporary_storage():
    ch_tmp = _dir_bytes("lakehouse-clickhouse", "/var/lib/clickhouse/tmp")
    trino_tmp = _dir_bytes("lakehouse-trino", "/tmp")
    return {
        "clickhouse_tmp_bytes": ch_tmp,
        "trino_tmp_bytes": trino_tmp,
        "note": "scratch directories at measurement time; Trino spill is not configured "
                "and ClickHouse temporary parts are transient",
    }


def storage_accounting(rid, sizes, sync=True):
    out = {"generated_at": utc_now(), "run_id": rid,
           "method": "measured from live engines and Ceph object store",
           "warning": "storage size is not converted into economic savings",
           "boundaries": {
               "native_data_files": "parquet files in Ceph written by Iceberg",
               "metadata": "Iceberg metadata JSON + manifest/statistics files",
               "clickhouse_disk": "system.parts bytes_on_disk including primary key index",
               "retained_snapshots": "snapshots still referenced by the Iceberg table",
               "materialized_copy": "B3 recent replica held in ClickHouse fact_recent",
           },
           "sizes": {}}
    for size in sizes:
        ns = iceberg_ns(rid, size)
        dbs = db_names(rid, size)
        entry = {"namespace": ns, "databases": dbs}
        entry["b1_iceberg"] = {t: _iceberg_table_storage(ns, t)
                               for t in ("lineorder", "customer", "product")}
        entry["b1_iceberg"]["total_native_bytes"] = sum(
            v["native_total_bytes"] for v in entry["b1_iceberg"].values())
        entry["temporary_storage"] = temporary_storage()
        entry["b2_clickhouse"] = _clickhouse_storage(dbs["b2"])
        entry["b3_clickhouse"] = _clickhouse_storage(dbs["b3"])
        if sync:
            entry["b3_sync"] = _sync_record(rid, size)
            entry["b3_post_sync_check"] = post_sync_b3_check(rid, size)
        b1 = entry["b1_iceberg"]["total_native_bytes"]
        b2 = entry["b2_clickhouse"]["total_bytes"]
        b3 = entry["b3_clickhouse"]["total_bytes"]
        entry["comparison"] = {
            "b1_native_bytes": b1,
            "b2_clickhouse_bytes": b2,
            "b3_clickhouse_bytes": b3,
            "b3_total_bytes_sharing_b1_history": b1 + b3,
            "b3_over_b1_duplication_ratio": round((b1 + b3) / b1, 4) if b1 else None,
            "b2_over_b1_ratio": round(b2 / b1, 4) if b1 else None,
            "note": "B3 shares the authoritative Iceberg history with B1; only the "
                    "recent replica is duplicated.  No economic inference is drawn.",
        }
        out["sizes"][str(size)] = entry
    return out


# ---------------------------------------------------------------------------
# resource utilization
# ---------------------------------------------------------------------------
HOST_CAPACITY = None


def host_capacity():
    global HOST_CAPACITY
    if HOST_CAPACITY is None:
        import os
        mem = 0
        for line in open("/proc/meminfo"):
            if line.startswith("MemTotal:"):
                mem = int(line.split()[1]) * 1024
        HOST_CAPACITY = {"logical_cpus": os.cpu_count(), "memory_bytes": mem}
    return HOST_CAPACITY


def _container_rollup(runs):
    per = {}
    for run in runs:
        containers = run.get("resources", {}).get("containers") or {}
        for name, v in containers.items():
            cur = per.setdefault(name, {"runs": 0, "cpu_seconds": [], "cpu_percent_mean": [],
                                        "mem_used_max_bytes": [], "net_in_bytes": [],
                                        "net_out_bytes": [], "blk_write_bytes": [],
                                        "blk_read_bytes": [], "pids_max": []})
            cur["runs"] += 1
            cur["cpu_seconds"].append(v.get("cpu_seconds_integrated",
                                           v.get("cpu_seconds_estimate")) or 0)
            cur["cpu_percent_mean"].append(v.get("cpu_percent_mean") or 0)
            cur["mem_used_max_bytes"].append(v.get("mem_used_max_bytes") or 0)
            cur["net_in_bytes"].append(v.get("net_in_delta_bytes",
                                             v.get("net_in_bytes")) or 0)
            cur["net_out_bytes"].append(v.get("net_out_delta_bytes",
                                              v.get("net_out_bytes")) or 0)
            cur["blk_read_bytes"].append(v.get("blk_read_delta_bytes",
                                               v.get("blk_read_bytes")) or 0)
            cur["blk_write_bytes"].append(v.get("blk_write_delta_bytes",
                                                v.get("blk_write_bytes")) or 0)
            cur["pids_max"].append(v.get("pids_max") or 0)
    out = {}
    for name, v in per.items():
        out[name] = {
            "runs": v["runs"],
            "cpu_seconds": _stats(v["cpu_seconds"], 3),
            "cpu_percent_mean": _stats(v["cpu_percent_mean"], 2),
            "mem_used_max_bytes": _stats(v["mem_used_max_bytes"], 0),
            "net_in_delta_bytes": _stats(v["net_in_bytes"], 0),
            "net_out_delta_bytes": _stats(v["net_out_bytes"], 0),
            "blk_read_delta_bytes": _stats(v["blk_read_bytes"], 0),
            "blk_write_delta_bytes": _stats(v["blk_write_bytes"], 0),
            "pids_max": max(v["pids_max"]) if v["pids_max"] else 0,
        }
    return out


def resource_utilization(pilot):
    runs = pilot.get("runs", [])
    cells = {}
    for run in runs:
        key = f"{run['config']}_{run['size']}_c{run['concurrency']}"
        cell = cells.setdefault(key, {"config": run["config"], "size": run["size"],
                                      "concurrency": run["concurrency"], "runs": []})
        cell["runs"].append(run)
    out = {"generated_at": utc_now(), "run_id": pilot.get("run_id"),
           "environment_mode": pilot.get("environment_mode"),
           "declaration": {
               "host_capacity": host_capacity(),
               "enforced_engine_limits": False,
               "note": ("Production service limits were not modified.  Values are observed "
                        "consumption on a shared host, not equal allocations."),
               "client_controls": run_controls(runs),
           },
           "cells": {}}
    for key, cell in cells.items():
        entry = {
            "config": cell["config"], "size": cell["size"], "concurrency": cell["concurrency"],
            "repetitions": len(cell["runs"]),
            "host_load": {
                "start": [r.get("resources", {}).get("host_load_start") for r in cell["runs"]],
                "end": [r.get("resources", {}).get("host_load_end") for r in cell["runs"]],
            },
            "host_mem_available": {
                "start_bytes": [r.get("resources", {}).get("host_mem_available_start") for r in cell["runs"]],
                "end_bytes": [r.get("resources", {}).get("host_mem_available_end") for r in cell["runs"]],
            },
            "client_cpu_delta": {
                "user_s": _stats([r.get("client_cpu_delta", {}).get("user_s") or 0 for r in cell["runs"]], 3),
                "system_s": _stats([r.get("client_cpu_delta", {}).get("system_s") or 0 for r in cell["runs"]], 3),
                "max_rss_kb": _stats([r.get("client_cpu_delta", {}).get("max_rss_kb") or 0 for r in cell["runs"]], 0),
            },
            "containers": _container_rollup(cell["runs"]),
        }
        entry["engine_cpu_seconds_total"] = round(sum(
            v["cpu_seconds"]["median"] for v in entry["containers"].values()), 3)
        entry["engine_peak_mem_bytes_total"] = sum(
            v["mem_used_max_bytes"]["max"] for v in entry["containers"].values())
        entry["engine_peak_mem_note"] = ("sum of per-container maxima; containers peak at "
                                         "different times, so this is an upper bound")
        entry["engine_net_in_bytes_median_total"] = int(sum(
            v["net_in_delta_bytes"]["median"] for v in entry["containers"].values()))
        entry["engine_blk_write_bytes_median_total"] = int(sum(
            v["blk_write_delta_bytes"]["median"] for v in entry["containers"].values()))
        out["cells"][key] = entry
    return out


def run_controls(runs):
    controls = {"cpu_affinity": None, "address_space_bytes": None}
    for run in runs:
        c = run.get("client_controls") or {}
        if c.get("cpu_affinity"):
            controls["cpu_affinity"] = c["cpu_affinity"]
        if c.get("address_space_bytes"):
            controls["address_space_bytes"] = c["address_space_bytes"]
    controls["think_time_s"] = runs[0].get("think_time_s") if runs else None
    controls["max_virtual_users"] = max((r.get("concurrency") or 0) for r in runs) if runs else None
    return controls


# ---------------------------------------------------------------------------
# statistical summary
# ---------------------------------------------------------------------------
def statistical_summary(pilot):
    runs = pilot.get("runs", [])
    cells = {}
    for run in runs:
        key = f"{run['config']}_{run['size']}_c{run['concurrency']}"
        cells.setdefault(key, []).append(run)
    out = {
        "generated_at": utc_now(), "run_id": pilot.get("run_id"),
        "design": {
            "repetitions_per_cell": len(next(iter(cells.values()))) if cells else 0,
            "unit_of_analysis": "one 60 s mixed-workload run at fixed config/size/concurrency",
            "requests_within_a_run_are_not_environmental_replications": True,
            "confidence_intervals": "not constructed; n=5 is too small for distribution-free CIs",
            "significance": "no statistical significance is claimed between configurations",
            "uncertainty_assumptions": [
                "run-to-run variance on the shared host is the dominant uncertainty",
                "no normality assumption is made; median and IQR are reported alongside mean and SD",
                "requests within one run are autocorrelated and are not independent replications",
                "container resource samples have roughly one-to-two second granularity",
                "host load is recorded but not used to adjust or post-stratify the observations",
            ],
            "raw_run_level_observations": [
                "results/controlled_architecture_results.json (runs[])",
                "results/raw/pilot/<run>.json and <run>.requests.jsonl.gz",
                "results/raw/microbench/<cell>.jsonl",
            ],
        },
        "cells": {},
        "recommendation": {},
    }
    cvs = []
    for key, rs in sorted(cells.items()):
        def pick(fn):
            return [fn(r) for r in rs if fn(r) is not None]

        med_lat = pick(lambda r: (r.get("client_visible") or {}).get("median_s"))
        p95 = pick(lambda r: (r.get("client_visible") or {}).get("p95_s"))
        p99 = pick(lambda r: (r.get("client_visible") or {}).get("p99_s"))
        succ_rps = pick(lambda r: r.get("success_throughput_rps"))
        corr_rps = pick(lambda r: r.get("correct_throughput_rps"))
        success = pick(lambda r: r.get("success"))
        correct = pick(lambda r: r.get("correct"))
        failed = pick(lambda r: r.get("failed"))
        requests = pick(lambda r: r.get("requests"))
        elapsed = pick(lambda r: r.get("actual_elapsed_s"))
        cell = {
            "config": rs[0]["config"], "size": rs[0]["size"],
            "concurrency": rs[0]["concurrency"], "runs": len(rs),
            "median_latency_s": _stats(med_lat),
            "p95_latency_s": _stats(p95),
            "p99_latency_s": _stats(p99),
            "success_throughput_rps": _stats(succ_rps, 3),
            "correct_throughput_rps": _stats(corr_rps, 3),
            "requests": _stats(requests, 0),
            "success": _stats(success, 0),
            "correct": _stats(correct, 0),
            "failed": _stats(failed, 0),
            "actual_elapsed_s": _stats(elapsed, 3),
        }
        cell["correct_rate"] = round(sum(correct) / sum(requests), 6) if sum(requests) else None
        cell["success_rate"] = round(sum(success) / sum(requests), 6) if sum(requests) else None
        out["cells"][key] = cell
        if cell["success_throughput_rps"].get("cv_percent") is not None:
            cvs.append(cell["success_throughput_rps"]["cv_percent"])
    if cvs:
        out["recommendation"] = {
            "median_cv_percent_across_cells": round(statistics.median(cvs), 3),
            "cells_with_cv_over_10_percent": sum(1 for c in cvs if c > 10),
            "more_repetitions_justified": statistics.median(cvs) > 10 or max(cvs) > 25,
            "rationale": "pilot n=5 quantifies spread; larger n would be needed before any "
                         "comparative significance test or CI.",
        }
    return out
