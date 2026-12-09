"""Stage 5.4.A — execute real live integration smoke tests SM-01..SM-08."""
import json
import sys
import time
from pathlib import Path

import requests

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
sys.path.insert(0, str(BASE.parent / "contract_stage53b"))
sys.path.insert(0, str(BASE.parent / "contract_benchmark_kit"))

from common import sha256_file, utc_now, write_json, write_jsonl  # noqa: E402
from config import BASE as CFG_BASE, ENV, REPO, docker_exec, host_port, run_id, sql_ident  # noqa: E402
from adapters import kafka_adapter, registry_adapter, spark_adapter, ceph_adapter  # noqa: E402
from adapters import clickhouse_adapter, trino_adapter, starrocks_adapter  # noqa: E402
from workloads import load_supplied_fixture  # noqa: E402  (reused synthetic fixture builder)

RESULTS = BASE / "results"
RAW = RESULTS / "raw"
MANIFESTS = BASE / "manifests"
SAMPLE_N = 40


def load_cases():
    cases = load_supplied_fixture()[:SAMPLE_N]
    oracle = {}
    for line in (REPO / "contract_benchmark_kit" / "fixtures" / "oracle.jsonl").read_text().splitlines():
        r = json.loads(line)
        oracle[r["case_id"]] = r
    for c in cases:
        c["payload"] = dict(c["payload"])
        c["payload"]["case_id"] = c["case_id"]
    expected_valid = [c for c in cases if oracle[c["case_id"]]["expected_valid"]]
    return cases, expected_valid, oracle


def main():
    for p in (RESULTS, RAW, MANIFESTS):
        p.mkdir(parents=True, exist_ok=True)
    rid = run_id()
    cases, valid_cases, oracle = load_cases()
    ns = sql_ident("stage54a_" + rid)
    topic = f"stage54a.{rid}.events"
    bucket = ceph_adapter.bucket_name(rid)
    raw_dir = RAW / rid
    raw_dir.mkdir(parents=True, exist_ok=True)
    write_jsonl(raw_dir / "smoke_inputs.jsonl", cases)

    all_results = []
    started = time.perf_counter_ns()

    r01 = kafka_adapter.produce_and_consume(cases, rid)
    all_results.append(r01)

    r02 = registry_adapter.check(rid)
    all_results.append(r02)

    ceph_adapter.ensure_bucket(rid)  # isolated warehouse bucket for Spark/Iceberg
    spark_results = spark_adapter.run(rid, ns, topic, bucket, len(valid_cases))
    all_results.extend(spark_results if isinstance(spark_results, list) else [spark_results])

    r05 = ceph_adapter.run(rid, cases)
    all_results.append(r05)

    r06 = clickhouse_adapter.run(rid, valid_cases)
    all_results.append(r06)

    r07 = trino_adapter.run(ns, len(valid_cases))
    all_results.append(r07)

    r08 = starrocks_adapter.run(ns, len(valid_cases))
    all_results.append(r08)

    # ---- cleanup of isolated research resources only ----------------------
    cleanup = {}
    cleanup["kafka_topic"] = docker_exec(
        "lakehouse-kafka", "/opt/kafka/bin/kafka-topics.sh",
        "--bootstrap-server", "localhost:9092", "--delete", "--topic", topic, timeout=60)["returncode"]
    try:
        ceph_adapter.fs().rm(bucket)
        cleanup["ceph_bucket"] = 0
    except Exception as exc:
        cleanup["ceph_bucket"] = f"{type(exc).__name__}: {exc}"
    cleanup["spark_tmp_files"] = docker_exec(
        "lakehouse-spark-master", "sh", "-c",
        "rm -rf /tmp/stage54a_lib /tmp/stage54a_job.py", timeout=30)["returncode"]
    iceberg_base = "http://127.0.0.1:18181/v1"
    try:
        cleanup["iceberg_table_delete"] = requests.delete(
            f"{iceberg_base}/namespaces/{ns}/tables/events", timeout=15).status_code
        cleanup["iceberg_namespace_delete"] = requests.delete(
            f"{iceberg_base}/namespaces/{ns}", timeout=15).status_code
    except Exception as exc:
        cleanup["iceberg_cleanup"] = f"{type(exc).__name__}: {exc}"

    for r in all_results:
        write_json(raw_dir / f"{r['test_id'].replace('/', '_')}.json", r)
    write_json(raw_dir / "cleanup.json", cleanup)
    write_json(raw_dir / "input_hashes.json", {
        "smoke_inputs_sha256": sha256_file(raw_dir / "smoke_inputs.jsonl"),
        "oracle_sha256": sha256_file(REPO / "contract_benchmark_kit" / "fixtures" / "oracle.jsonl"),
    })

    by_id = {r["test_id"]: r for r in all_results}
    summary = {t: by_id.get(t, {}).get("status", "blocked")
               for t in ("SM-01", "SM-02", "SM-03", "SM-04", "SM-05", "SM-06", "SM-07", "SM-08")}
    doc = {
        "generated_at": utc_now(), "run_id": rid, "implementation": "stage54a-live-v1.0.0",
        "scope": "Stage 5.4.A live integration smoke tests; isolated synthetic resources only",
        "sample_case_count": len(cases), "expected_valid_count": len(valid_cases),
        "summary": summary,
        "passed": sum(1 for v in summary.values() if v == "passed"),
        "failed": sum(1 for v in summary.values() if v == "failed"),
        "blocked": sum(1 for v in summary.values() if v == "blocked"),
        "unsupported": sum(1 for v in summary.values() if v == "unsupported"),
        "total_duration_s": round((time.perf_counter_ns() - started) / 1e9, 6),
        "cleanup": cleanup, "tests": all_results,
        "raw_evidence_dir": str(raw_dir.relative_to(BASE)),
        "note": "All operations used real services; local files only staged inputs and captured observations.",
    }
    write_json(RESULTS / "service_smoke_results.json", doc)
    write_json(RESULTS / "registry_validation_results.json", {
        "generated_at": utc_now(), "run_id": rid,
        "adapter_result": r02,
        "registry": "confluent_schema_registry",
        "note": "Compatibility checked on an isolated subject; no production subject was modified.",
    })
    print(json.dumps({"run_id": rid, "summary": summary,
                      "passed": doc["passed"], "failed": doc["failed"],
                      "unsupported": doc["unsupported"]}, indent=2))


if __name__ == "__main__":
    main()
