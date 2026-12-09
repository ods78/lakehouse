"""Environment, baseline-configuration, dataset and query-bundle manifests.

Manifests contain versions, hashes, routing and policy only.  Credentials from
the repository .env are never copied into any artifact; only the presence of the
expected variables is asserted.
"""
import hashlib
import json
import os
import platform
import shutil
import subprocess
from pathlib import Path

from config import (BASE, BUCKET, CLIENT_CPU_AFFINITY, CLIENT_MEMORY_LIMIT_GB,
                    CONCURRENCY, DATASET_SIZES, ENFORCED_ENGINE_LIMITS,
                    ENVIRONMENT_MODE, MICRO_MEASURED, MICRO_WARMUP, MIXTURE,
                    MIXTURE_SEED, QUERY_CLASSES, RECENT_START, REPETITIONS,
                    RUN_SECONDS, SEED, THINK_TIME_S, WARMUP_SECONDS, utc_now)
from dataset import load_manifest
from engines import ch_client, trino_conn
from workloads import (ch_hot_w5, ch_sql, fingerprint, trino_cold_w5, trino_sql)

SERVICES = {
    "trino": "lakehouse-trino",
    "clickhouse": "lakehouse-clickhouse",
    "spark": "lakehouse-spark-master",
    "iceberg_rest": "lakehouse-iceberg-rest",
    "ceph_rgw": "lakehouse-ceph-rgw",
}


def _run(cmd, timeout=60):
    try:
        cp = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        return (cp.stdout or cp.stderr).strip()
    except Exception as exc:  # noqa: BLE001
        return f"unavailable: {type(exc).__name__}"


def _image(name):
    return _run(["docker", "inspect", "--format", "{{.Config.Image}}", name])


def _limits(name):
    raw = _run(["docker", "inspect", "--format",
                "{{.HostConfig.NanoCpus}}|{{.HostConfig.Memory}}|{{.HostConfig.CpuQuota}}"
                "|{{.HostConfig.CpuPeriod}}|{{.HostConfig.PidsLimit}}", name])
    parts = raw.split("|")
    if len(parts) != 5:
        return {"raw": raw}

    def num(text):
        try:
            return int(str(text).strip())
        except (TypeError, ValueError):
            return 0

    values = [num(x) for x in parts]
    return {"nano_cpus": values[0], "memory_bytes": values[1],
            "cpu_quota": values[2], "cpu_period": values[3],
            "pids_limit": values[4],
            "any_enforced": any(v > 0 for v in values[:3])}


def _cpu_model():
    for line in Path("/proc/cpuinfo").read_text().splitlines():
        if line.lower().startswith("model name"):
            return line.split(":", 1)[1].strip()
    return "unknown"


def _mem_total():
    for line in Path("/proc/meminfo").read_text().splitlines():
        if line.startswith("MemTotal:"):
            return int(line.split()[1]) * 1024
    return 0


def collect_environment():
    env_keys = ["CLICKHOUSE_HTTP_HOST_PORT", "TRINO_HOST_PORT", "ICEBERG_REST_HOST_PORT",
                "CEPH_RGW_HOST_PORT", "CLICKHOUSE_USER", "S3_BUCKET_ICEBERG",
                "CEPH_ACCESS_KEY_ID", "CEPH_SECRET_ACCESS_KEY", "CLICKHOUSE_PASSWORD"]
    env = {}
    for line in (BASE.parent / ".env").read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k = line.split("=", 1)[0].strip()
            if k in env_keys:
                env[k] = True
    trino_version = None
    ch_version = None
    try:
        cur = trino_conn().cursor()
        cur.execute("SELECT version()")
        trino_version = cur.fetchone()[0]
    except Exception as exc:  # noqa: BLE001
        trino_version = f"unavailable: {type(exc).__name__}"
    try:
        ch_version = ch_client().query("SELECT version()").result_rows[0][0]
    except Exception as exc:  # noqa: BLE001
        ch_version = f"unavailable: {type(exc).__name__}"
    disk = shutil.disk_usage(BASE)
    services = {}
    for key, name in SERVICES.items():
        services[key] = {"container": name, "image": _image(name), "limits": _limits(name)}
    return {
        "generated_at": utc_now(),
        "host": {
            "platform": platform.platform(), "kernel": platform.release(),
            "machine": platform.machine(), "cpu_model": _cpu_model(),
            "logical_cpus": os.cpu_count(), "memory_total_bytes": _mem_total(),
            "load_average_at_manifest": os.getloadavg(),
            "workspace_disk": {"total_bytes": disk.total, "used_bytes": disk.used,
                               "free_bytes": disk.free},
        },
        "docker": {
            "server_version": _run(["docker", "version", "--format", "{{.Server.Version}}"]),
            "cgroup_version": _run(["docker", "info", "--format", "{{.CgroupVersion}}"]),
        },
        "engines": {"trino_version": trino_version, "clickhouse_version": ch_version,
                    "spark_image": services["spark"]["image"],
                    "iceberg_rest_image": services["iceberg_rest"]["image"],
                    "ceph_rgw_image": services["ceph_rgw"]["image"],
                    "object_store_bucket": BUCKET},
        "services": services,
        "engine_enforced_resource_limits": {
            "any": any(v["limits"].get("any_enforced") for v in services.values()),
            "sources": "docker HostConfig NanoCpus/Memory/CpuQuota",
        },
        "credentials": {
            "env_variables_present": env,
            "values_exported": False,
            "note": "repository .env is read at runtime; no secret value is written here",
        },
    }


def baseline_manifest(pilot=None):
    env = collect_environment()
    routing = {
        "B1": {
            "description": "Trino over Iceberg with the complete dataset on Ceph",
            "authoritative_copy": "Iceberg (all rows, all periods)",
            "recent_serving_path": "Trino -> Iceberg scan with lo_orderdate >= boundary",
            "historical_serving_path": "Trino -> Iceberg scan with lo_orderdate < boundary",
            "mixed_serving_path": "single Trino query with CASE aggregates",
            "sync": "none (single authoritative copy)",
            "storage_duplication": "none",
        },
        "B2": {
            "description": "ClickHouse-only with the complete dataset",
            "authoritative_copy": "ClickHouse MergeTree lineorder",
            "recent_serving_path": "ClickHouse lineorder WHERE lo_orderdate >= boundary",
            "historical_serving_path": "ClickHouse lineorder WHERE lo_orderdate < boundary",
            "mixed_serving_path": "single ClickHouse query with sumIf/countIf",
            "sync": "none",
            "storage_duplication": "none",
        },
        "B3": {
            "description": "Iceberg authoritative history plus ClickHouse recent representation",
            "authoritative_copy": "same full Iceberg table as B1 (including recent rows)",
            "recent_serving_path": "ClickHouse fact_recent (recent-only replica)",
            "historical_serving_path": "Trino -> Iceberg WHERE lo_orderdate < boundary",
            "mixed_serving_path": "ClickHouse hot aggregate + Trino cold aggregate, "
                                  "additive client-side merge on strictly disjoint predicates",
            "double_counting_guard": ("recent predicate is lo_orderdate >= boundary; cold predicate "
                                      "is lo_orderdate < boundary; the predicates are complementary "
                                      "so a row is counted in exactly one side"),
            "sync": "actual Trino read of Iceberg recent rows followed by ClickHouse insert "
                    "(truncate then batch insert), measured",
            "storage_duplication": "recent rows duplicated; full history shared with B1",
        },
    }
    matrix = None
    if pilot and pilot.get("matrix"):
        matrix = pilot["matrix"]
    return {
        "generated_at": utc_now(),
        "stage": "5.5 controlled architectural benchmark pilot",
        "environment_mode": ENVIRONMENT_MODE,
        "principal_architecture_frozen": True,
        "configurations": routing,
        "engines": env["engines"],
        "host": env["host"],
        "docker": env["docker"],
        "services": env["services"],
        "credential_handling": env["credentials"],
        "resource_controls": {
            "host_capacity": {"logical_cpus": env["host"]["logical_cpus"],
                              "memory_total_bytes": env["host"]["memory_total_bytes"]},
            "enforced_engine_limits": ENFORCED_ENGINE_LIMITS,
            "observed_engine_limits": env["services"],
            "client_side_only_controls": {
                "cpu_affinity_logical_cpus": CLIENT_CPU_AFFINITY,
                "address_space_limit_gb": CLIENT_MEMORY_LIMIT_GB,
                "think_time_ms": int(THINK_TIME_S * 1000),
                "max_virtual_users": max(CONCURRENCY),
            },
            "claim": "shared-environment observational pilot; no equal-allocation claim",
        },
        "workload_policy": {
            "classes": QUERY_CLASSES, "mixture": MIXTURE, "mixture_seed": MIXTURE_SEED,
            "dataset_seed": SEED, "warmup_seconds_per_run": WARMUP_SECONDS,
            "measured_seconds_per_run": RUN_SECONDS, "repetitions": REPETITIONS,
            "concurrency_levels": CONCURRENCY, "randomization": "matrix shuffled once with seed 55055",
            "cache_policy": ("no host cache was cleared and no TTL was changed; warm-up traffic "
                             "is discarded and each run starts from the previous run's steady state"),
            "microbenchmark": {"warmup_executions": MICRO_WARMUP,
                               "measured_executions": MICRO_MEASURED,
                               "note": "requests within one run are not environmental replications"},
        },
        "matrix": matrix,
        "sizes": DATASET_SIZES, "recent_boundary": RECENT_START,
    }


def query_bundle():
    man = load_manifest()
    classes = {}
    for cls in QUERY_CLASSES:
        entry = {
            "class": cls,
            "logical": {
                "W1": "recent orders grouped by year and discount: count, price sum, quantity sum",
                "W2": "historical orders grouped by year: count, price sum, quantity sum",
                "W3": "recent orders joined to customer and product grouped by region and category",
                "W4": "historical orders joined to customer and product grouped by region and category",
                "W5": "mixed-period per-region recent and historical revenue and order counts",
            }[cls],
            "boundary_sensitive": cls in ("W1", "W3", "W5"),
            "sql": {
                "clickhouse_B2": ch_sql("{db}", cls),
                "trino_B1": trino_sql("{ns}", cls),
            },
            "oracle": {},
        }
        if cls in ("W1", "W2", "W3", "W4"):
            entry["sql"]["trino_B3"] = trino_sql("{ns}", cls, cold_only=cls in ("W2", "W4"))
            entry["sql"]["clickhouse_B3"] = (
                ch_sql("{db}", cls, fact_table="fact_recent", recent_only=True)
                if cls in ("W1", "W3") else None)
        else:
            entry["sql"]["clickhouse_B3_hot"] = ch_hot_w5("{db}")
            entry["sql"]["trino_B3_cold"] = trino_cold_w5("{ns}")
            entry["sql"]["merge"] = ("client-side additive merge of hot and cold aggregates; "
                                     "see workloads.merge_w5")
        for size in DATASET_SIZES:
            rows = man["datasets"][str(size)][cls]
            entry["oracle"][str(size)] = {"rows": len(rows),
                                          "fingerprint": fingerprint(cls, rows)}
        classes[cls] = entry
    return {
        "generated_at": utc_now(),
        "run_id": None,
        "recent_boundary": RECENT_START,
        "semantics": {
            "join_type": "inner join on customer and product keys",
            "null_handling": "SQL NULL semantics preserved; no COALESCE except the explicit "
                             "W5 CASE defaults",
            "decimal_precision": "lo_price is DECIMAL(12,2); sums are compared as fixed 2-decimal "
                                 "strings after exact decimal arithmetic",
            "multiplicity": "duplicate fact rows are preserved; aggregations use count(*) not "
                            "count(distinct)",
            "verification": "value-level comparison against an independently computed oracle, "
                            "not a row-count-only check",
        },
        "mixture": {"weights": MIXTURE, "seed": MIXTURE_SEED,
                    "per_virtual_user_rng": "random.Random(seed + vu_index * 1000003)"},
        "classes": classes,
    }


def dataset_manifest_doc():
    man = load_manifest()
    data_dir = BASE / "data"
    hashes = {}
    for name in man["files"]:
        h = hashlib.sha256()
        with (data_dir / name).open("rb") as fh:
            for chunk in iter(lambda: fh.read(1 << 20), b""):
                h.update(chunk)
        hashes[name] = h.hexdigest()
    prefix_ok = None
    small = data_dir / "lineorder_100000.csv"
    large = data_dir / "lineorder_2000000.csv"
    if small.exists() and large.exists():
        with small.open("rb") as fs, large.open("rb") as fl:
            prefix_ok = fs.read() == fl.read(small.stat().st_size)
    datasets = {}
    for size in DATASET_SIZES:
        d = man["datasets"][str(size)]
        datasets[str(size)] = {
            "rows": d["rows"], "recent_rows": d["recent_rows"], "cold_rows": d["cold_rows"],
            "boundary_rows": d["boundary_rows"],
            "recent_fraction": round(d["recent_rows"] / d["rows"], 8),
            "price_cents_sum": d["price_cents_sum"], "quantity_sum": d["quantity_sum"],
            "oracle_groups": {cls: len(d[cls]) for cls in QUERY_CLASSES},
            "file": f"lineorder_{size}.csv", "file_sha256": hashes.get(f"lineorder_{size}.csv"),
        }
    return {
        "generated_at": utc_now(),
        "generator": man["generator"], "seed": man["seed"], "design": man["design"],
        "sizes": DATASET_SIZES,
        "dimensions": man["dimensions"],
        "recent_window": man["recent_window"],
        "boundary_rule": "lo_orderdate >= 2024-07-01 is recent; < 2024-07-01 is historical",
        "files": hashes,
        "prefix_consistency_verified": prefix_ok,
        "datasets": datasets,
        "logical_schema": {
            "lineorder": ["lo_orderkey", "lo_custkey", "lo_prodkey", "lo_orderdate",
                          "lo_quantity", "lo_price DECIMAL(12,2)", "lo_discount",
                          "lo_year", "lo_channel"],
            "customer": ["c_id", "c_name", "c_region", "c_nation", "c_mktsegment"],
            "product": ["p_id", "p_name", "p_brand", "p_category", "p_size"],
        },
        "no_distribution_substitution": True,
    }
