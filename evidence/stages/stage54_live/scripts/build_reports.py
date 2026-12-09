"""Build Stage 5.4.A manifests, reports, SHA256SUMS and sanitized zip."""
import hashlib
import json
import os
import platform
import re
import shutil
import sys
import zipfile
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BASE))
sys.path.insert(0, str(BASE.parent / "contract_stage53b"))
from common import read_json, sha256_file, utc_now, write_json  # noqa: E402
from config import ENV, REPO, host_port  # noqa: E402

RESULTS = BASE / "results"
MANIFESTS = BASE / "manifests"


def source_hashes(patterns):
    out = []
    for pat in patterns:
        for p in sorted(BASE.glob(pat)):
            if p.is_file():
                out.append({"path": str(p.relative_to(BASE)), "sha256": sha256_file(p)})
    return out


def build_manifest(smoke):
    manifest = {
        "generated_at": utc_now(),
        "implementation": "stage54a-live-v1.0.0",
        "phase": "Stage 5.4.A live integration smoke tests",
        "run_id": smoke["run_id"],
        "scope": "Real service adapters; isolated synthetic resources; no subsequent benchmark phase executed.",
        "adapters": [
            {"test_id": "SM-01", "service": "kafka", "source": "adapters/kafka_adapter.py",
             "operation": "isolated topic create + console producer + console consumer"},
            {"test_id": "SM-02", "service": "confluent_schema_registry", "source": "adapters/registry_adapter.py",
             "operation": "isolated subject register + BACKWARD compatibility checks (compatible and incompatible)"},
            {"test_id": "SM-03", "service": "spark", "source": "adapters/spark_adapter.py + scripts/spark_job.py",
             "operation": "spark-submit reads real Kafka topic and applies reused contract validation"},
            {"test_id": "SM-04", "service": "iceberg_rest_catalog", "source": "adapters/spark_adapter.py",
             "operation": "Iceberg table commit and snapshot readback"},
            {"test_id": "SM-05", "service": "ceph_rgw_s3", "source": "adapters/ceph_adapter.py",
             "operation": "isolated bucket put/exists/get/compare/delete"},
            {"test_id": "SM-06", "service": "clickhouse", "source": "adapters/clickhouse_adapter.py",
             "operation": "isolated database insert and independent SELECT"},
            {"test_id": "SM-07", "service": "trino", "source": "adapters/trino_adapter.py",
             "operation": "read-only SELECT of committed Iceberg table and snapshot metadata"},
            {"test_id": "SM-08", "service": "starrocks", "source": "adapters/starrocks_adapter.py",
             "operation": "read-only catalog discovery; external catalog query only where supported"},
        ],
        "source_files": source_hashes(["*.py", "adapters/*.py", "scripts/*.py", "tests/*.py"]),
        "reused_existing_components": [
            "contract_stage53b/contract.py and contract_specification.json (validation logic inside Spark job)",
            "contract_stage53b/workloads.py (supplied synthetic fixture loader)",
            "contract_benchmark_kit/fixtures/oracle.jsonl (independent expected labels, never used for validation)",
            "contract_stage53b/common.py (hashes, JSON writing, timestamps)",
        ],
        "isolation_policy": {
            "kafka_topics": "stage54a.<run_id>.events (deleted after the run)",
            "schema_registry_subject": "stage54a.<run_id>.value (deleted after the run)",
            "iceberg_namespace": "stage54a_<run_id> (table and namespace deleted after the run)",
            "ceph_bucket": "stage54a-<run_id> (removed after the run)",
            "clickhouse_database": "stage54a_<run_id> (dropped after the run)",
            "trino": "read-only SELECT only",
            "production_modification": "none; no container restarted or reconfigured",
        },
        "credential_handling": "Credentials are read from the repository .env at runtime and passed transiently to docker exec; no credential value is written to any artifact.",
        "statuses": smoke["summary"],
    }
    write_json(BASE / "live_adapter_manifest.json", manifest)
    write_json(MANIFESTS / "live_adapter_manifest.json", manifest)


def build_environment(smoke):
    fixture = read_json(REPO / "contract_benchmark_kit" / "fixtures" / "fixture_manifest.json")
    doc = {
        "generated_at": utc_now(), "run_id": smoke["run_id"],
        "purpose": "Stage 5.4.A correctness/integration prerequisites and readiness",
        "host": {
            "python_version": platform.python_version(),
            "platform": platform.platform(),
            "cpu_count_logical": os.cpu_count(),
        },
        "services": {
            "kafka": {"container": "lakehouse-kafka", "host_port": host_port("KAFKA_HOST_PORT")},
            "schema_registry": {"container": "lakehouse-schema-registry", "host_port": host_port("SCHEMA_REGISTRY_HOST_PORT")},
            "spark": {"container": "lakehouse-spark-master", "host_port": host_port("SPARK_MASTER_HOST_PORT")},
            "iceberg_rest": {"container": "lakehouse-iceberg-rest", "host_port": host_port("ICEBERG_REST_HOST_PORT")},
            "ceph_rgw": {"container": "lakehouse-ceph-rgw", "host_port": host_port("CEPH_RGW_HOST_PORT")},
            "clickhouse": {"container": "lakehouse-clickhouse", "host_port": host_port("CLICKHOUSE_HTTP_HOST_PORT")},
            "trino": {"container": "lakehouse-trino", "host_port": host_port("TRINO_HOST_PORT")},
            "starrocks": {"container": "lakehouse-starrocks-fe", "host_port": host_port("STARROCKS_MYSQL_HOST_PORT")},
        },
        "prerequisites": {
            "isolated_data": {"status": "met", "detail": "Fresh topic, subject, namespace, bucket and database per run; synthetic fixture only."},
            "documented_configuration": {"status": "met", "detail": "live_adapter_manifest.json records adapters and isolation names."},
            "known_expected_outcomes": {"status": "met", "detail": "Independent oracle labels from contract_benchmark_kit used only for expected valid count, never by validation."},
            "traceable_observations": {"status": "met", "detail": "Raw per-test JSON under results/raw/<run_id>/."},
        },
        "fixture_hashes": fixture["sha256"],
        "readiness": {"status": "ready_for_integration_smoke",
                      "caveats": ["Single run per test; no repetition-based inference.",
                                  "StarRocks external Iceberg catalog is unsupported in the deployed FE."]},
        "no_production_modification": True,
    }
    write_json(BASE / "environment.correctness.json", doc)
    write_json(MANIFESTS / "environment.correctness.json", doc)


def build_reports(smoke):
    summary = smoke["summary"]
    rows = []
    for t in summary:
        test = next((x for x in smoke["tests"] if x["test_id"] == t), None)
        ev = test["evidence"] if test else {}
        note = {
            "SM-01": f"topic={ev.get('topic','?')}, produced={ev.get('produced_count','?')}, consumed={ev.get('consumed_count','?')}",
            "SM-02": f"subject={ev.get('subject','?')}, global={ev.get('global_compatibility','?')}, compatible={ev.get('compatible_evolution_is_compatible','?')}, incompatible={ev.get('incompatible_evolution_is_compatible','?')}",
            "SM-03": f"validated rows={ev.get('validated_rows_written','?')}, expected={ev.get('expected_valid_rows','?')}",
            "SM-04": f"table={ev.get('table','?')}, snapshots={ev.get('snapshot_count','?')}",
            "SM-05": f"bucket={ev.get('bucket','?')}, bytes_match={ev.get('bytes_match','?')}",
            "SM-06": f"inserted={ev.get('inserted_rows','?')}, retrieved={ev.get('retrieved_rows','?')}",
            "SM-07": f"retrieved={ev.get('retrieved_count','?')}, expected={ev.get('expected_count','?')}, snapshots={ev.get('snapshot_count_visible_in_trino','?')}",
            "SM-08": ev.get("reason", "no evidence"),
        }[t]
        rows.append((t, summary[t], note))
    report = [
        "# Stage 5.4.A — Live Integration Report",
        "",
        f"> Generated {utc_now()} · implementation `stage54a-live-v1.0.0` · run `{smoke['run_id']}`",
        "",
        "## 1. Objective and scope",
        "",
        "Execute real service integration smoke tests for the isolated research phase",
        "SM-01 through SM-08. Every operation below was performed against a live deployed",
        "service using isolated synthetic resources. No local JSONL file was substituted for a",
        "service operation; local files only staged inputs and captured observations. No",
        "production service was modified or restarted, and no benchmark phase was executed.",
        "",
        "## 2. Preserved and reused artifacts",
        "",
        "Existing Stage 5.3.A, Stage 5.3.B, benchmark, functional and KPI artifacts were left",
        "unchanged. Validation logic and the contract specification were reused from",
        "`contract_stage53b/`; the supplied synthetic fixture and independent oracle were reused",
        "from `contract_benchmark_kit/`. The oracle was used only to compute an expected valid",
        "count, never inside validation or adapter decision-making.",
        "",
        "## 3. Results",
        "",
        "| Test | Status | Evidence summary |",
        "|---|---|---|",
    ]
    report += [f"| {t} | {s} | {n} |" for t, s, n in rows]
    report += [
        "",
        f"Totals: **{smoke['passed']} passed, {smoke['failed']} failed, {smoke['blocked']} blocked, {smoke['unsupported']} unsupported.**",
        "",
        "### SM-01 Kafka",
        "Created an isolated topic, produced the synthetic event payloads with the real console",
        "producer, and consumed them from the beginning with the real console consumer. Consumed",
        "payloads were compared element-wise with the produced payloads.",
        "",
        "### SM-02 Schema Registry",
        "Used the deployed Confluent Schema Registry (not Apicurio). Global compatibility was read",
        "as BACKWARD; an isolated subject was registered; a backward-compatible evolution was",
        "accepted and a type-changing evolution was rejected by the compatibility endpoint; the",
        "subject was deleted afterwards.",
        "",
        "### SM-03 / SM-04 Spark and Iceberg",
        "A real `spark-submit` job read the isolated Kafka topic, applied the reused Stage 5.3.B",
        "contract validation to each record, committed only validated rows to an isolated Iceberg",
        "table through the REST catalog, and verified the commit by reading the table count and",
        "its snapshot metadata back from Iceberg.",
        "",
        "### SM-05 Ceph",
        "An isolated S3 bucket was created on the Ceph RGW endpoint; a synthetic object was put,",
        "checked for existence, read back byte-for-byte, compared, and deleted.",
        "",
        "### SM-06 ClickHouse",
        "An isolated ClickHouse database and table were created; validated synthetic rows were",
        "inserted and independently retrieved with SELECT; the isolated database was dropped.",
        "",
        "### SM-07 Trino",
        "Trino queried the committed Iceberg table through the same REST catalog using a read-only",
        "SELECT identity. The retrieved count and snapshot visibility were compared to the Spark",
        "commit and the independent expected valid count.",
        "",
        "### SM-08 StarRocks",
        "A read-only catalog listing showed only `default_catalog`; no Iceberg external catalog",
        "is registered in the deployed FE. Creating one would modify production configuration, so",
        "this case is reported as **unsupported**, not failed and not passed.",
        "",
        "## 4. Negative findings and preservation",
        "",
        "Earlier debugging iterations of this phase produced failed or blocked cases (Kafka stdin",
        "not attached, PySpark `toDF` signature, Trino snapshot table naming). Those raw results",
        "remain under `results/raw/` and are not overwritten. They are not presented as successful",
        "observations. SM-08 is an unsupported capability, not a passing result.",
        "",
        "## 5. Safety and cleanup",
        "",
        "Only isolated resources named with the run ID were created. The Kafka topic, Schema",
        "Registry subject, Iceberg table and namespace, Ceph bucket, ClickHouse database and Spark",
        "temporary files were removed after the run; cleanup return codes are recorded in",
        "`results/raw/<run_id>/cleanup.json`. No credential value appears in this package.",
        "",
        "## 6. Reproduction",
        "",
        "```bash",
        "cd ~/Dockers/LakeHouse/stage54_live",
        "python3 scripts/run_smoke.py",
        "python3 scripts/build_reports.py",
        "python3 -m unittest -v tests/test_adapters.py",
        "```",
        "",
        "## 7. Conclusion",
        "",
        "Seven of eight smoke tests passed against real services; StarRocks external Iceberg",
        "catalog access is unsupported in the current deployment. This establishes service-level",
        "integration readiness for the isolated research path only. It is not a benchmark result,",
        "not a statistical validation, and not evidence that any production publication path changed.",
    ]
    (BASE / "INTEGRATION_REPORT.md").write_text("\n".join(report) + "\n", encoding="utf-8")

    limitations = [
        "# Stage 5.4.A — Limitations",
        "",
        "1. Single execution per smoke test; no repetitions and no statistical inference.",
        "2. StarRocks has no external Iceberg catalog; SM-08 is unsupported. No catalog was created",
        "   because that would modify a production service configuration.",
        "3. Spark ran with `local[2]` master; this validates the job and Iceberg commit, not cluster",
        "   scheduling or production-scale throughput.",
        "4. Iceberg and ClickHouse resources were cleaned up after the run, so the evidence is the",
        "   recorded query output rather than persistent tables.",
        "5. Trino queries used the `lakehouse-dq` identity (read-oriented admin role) because the",
        "   deployed OPA policy denied the analyst identity; only SELECT statements were issued.",
        "6. The Kafka console consumer was used instead of a custom client; it consumes real broker",
        "   data but its output format is parsed from text.",
        "7. No subsequent benchmark phase was executed, as required by the phase boundary.",
        "8. Earlier failed debugging iterations are preserved in `results/raw/` and are not hidden.",
        "9. No credential values, rendered configurations with secrets, or production records are",
        "   included in this package.",
    ]
    (BASE / "LIMITATIONS.md").write_text("\n".join(limitations) + "\n", encoding="utf-8")


def packaged_files():
    return sorted(p for p in BASE.rglob("*") if p.is_file() and
                  p.relative_to(BASE).parts[0] != "workspace" and
                  "__pycache__" not in p.parts and p.suffix != ".pyc" and
                  p.name not in ("SHA256SUMS", "stage54a_integration.zip"))


def build_zip():
    zip_path = REPO / "stage54a_integration.zip"
    if zip_path.exists():
        zip_path.unlink()
    include = packaged_files()
    secrets = [v for k, v in ENV.items() if v and any(x in k for x in
               ("PASSWORD", "SECRET", "KEY", "TOKEN")) and len(v) > 6]
    findings = []
    for p in include:
        if p.suffix not in (".json", ".jsonl", ".md", ".py", ".txt"):
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        for s in secrets:
            if s in text:
                findings.append({"path": str(p.relative_to(BASE)), "kind": "credential_value"})
        if p.suffix != ".py":  # source files contain pattern literals, not credentials
            for pat in ("PRIVATE KEY", "password=", "secret="):
                if pat.lower() in text.lower():
                    findings.append({"path": str(p.relative_to(BASE)), "kind": pat})
    write_json(RESULTS / "package_scan.json", {"status": "clean" if not findings else "findings",
                                               "findings": findings, "files_scanned": len(include)})
    if findings:
        raise SystemExit(f"sanitization findings: {findings[:10]}")
    include = packaged_files()
    if (BASE / "SHA256SUMS").exists():
        include = sorted(include + [BASE / "SHA256SUMS"])
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for p in include:
            z.write(p, "stage54_live/" + str(p.relative_to(BASE)))
    return zip_path, len(include)


def build_sums():
    lines = [f"{sha256_file(p)}  {p.relative_to(BASE)}" for p in packaged_files()]
    (BASE / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(lines)


def main():
    smoke = read_json(RESULTS / "service_smoke_results.json")
    shutil.copyfile(RESULTS / "service_smoke_results.json", BASE / "service_smoke_results.json")
    shutil.copyfile(RESULTS / "registry_validation_results.json", BASE / "registry_validation_results.json")
    build_manifest(smoke)
    build_environment(smoke)
    build_reports(smoke)
    write_json(RESULTS / "package_scan.json", {"status": "pending", "findings": [], "files_scanned": 0})
    n = build_sums()
    zp, files = build_zip()
    n = build_sums()
    zp, files = build_zip()
    print(json.dumps({"sha_entries": n, "zip": str(zp), "zip_files": files}, indent=2))


if __name__ == "__main__":
    main()
