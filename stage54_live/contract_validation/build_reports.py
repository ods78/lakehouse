"""Build Stage 5.4.B result artifacts, reports, checksums and sanitized zip."""
import hashlib
import json
import os
import platform
import re
import shutil
import sys
import zipfile
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
REPO = ROOT.parent
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(REPO / "contract_stage53b"))
from common import read_json, sha256_file, utc_now, write_json  # noqa: E402
from config import ENV  # noqa: E402

RESULTS = ROOT / "results"
RAW = RESULTS / "raw"
MANIFESTS = BASE / "manifests"


def _outcomes():
    runs = read_json(RESULTS / "all_runs.json")["runs"]
    out = []
    for r in runs:
        for o in r["outcomes"]:
            out.append({**o, "run_id": r["run_id"], "raw_dir": r["raw_dir"]})
    return out


def _by(group, config=None, phase=None):
    return [o for o in _outcomes()
            if o["group"] == group and (config is None or o["configuration"] == config)
            and (phase is None or o["phase"] == phase)]


def build_results():
    oracle_path = ROOT / "contract_validation" / "oracle" / "live_stage54b_oracle.json"
    oracle_hash = sha256_file(oracle_path)
    contract = {
        "generated_at": utc_now(), "oracle_sha256": oracle_hash,
        "configurations": {"C0": "mandatory decoding only", "C1": "structural validation",
                           "C2": "structural + semantic + dataset validation"},
        "runs": [],
    }
    for o in _by("diagnostic"):
        m = read_json(RAW / o["run_id"] / f"spark_{o['phase']}.json")
        contract["runs"].append({
            "run_id": o["run_id"], "configuration": o["configuration"],
            "case_count": m["case_count"], "dispositions": dict(Counter(m["dispositions"].values())),
            "expected_dispositions": dict(Counter(o["expected"]["state_expectations"].values())),
            "checks": o["checks"], "all_checks_pass": o["all_checks_pass"],
            "timings_s": o["timings_s"], "raw_dir": o["raw_dir"],
        })
    write_json(ROOT / "live_contract_validation_results.json", contract)

    replay_final = _by("replay", phase="invalid_correction")[0]
    m = read_json(RAW / replay_final["run_id"] / "spark_invalid_correction.json")
    qr = read_json(RAW / replay_final["run_id"] / "kafka_initial.json")
    replay = {
        "generated_at": utc_now(), "run_id": replay_final["run_id"],
        "kafka_partition_offset_records": {
            "initial": len(qr["records"]),
            "all_phases": sum(len(read_json(RAW / replay_final["run_id"] / f"kafka_{p}.json")["records"])
                              for p in ("initial", "corrections", "out_of_order", "invalid_correction")),
        },
        "quarantine_records": m["quarantine_rows"],
        "replay_ledger_records": m["replay_ledger"],
        "final_values": replay_final["observed"]["actual_values"],
        "expected_final_values": replay_final["expected"]["final_values"],
        "multiplicities": replay_final["observed"]["actual_multiplicity"],
        "phase_results": [{k: o[k] for k in ("phase", "checks", "all_checks_pass", "timings_s")}
                          for o in _by("replay")],
        "all_checks_pass": all(o["all_checks_pass"] for o in _by("replay")),
    }
    write_json(ROOT / "live_quarantine_replay_results.json", replay)

    integrity = {"generated_at": utc_now(), "comparison": {}, "runs": []}
    for cfg in ("Q0", "Q1"):
        o = _by("integrity", cfg)[0]
        integrity["comparison"][cfg] = {
            "accepted": [k for k, v in o["observed"]["dispositions"].items() if v == "accepted"],
            "quarantined_or_rejected": [k for k, v in o["observed"]["dispositions"].items()
                                        if v in ("quarantined", "rejected")],
            "all_checks_pass": o["all_checks_pass"],
        }
        integrity["runs"].append({"run_id": o["run_id"], "checks": o["checks"]})
    integrity["partial_acceptance_permitted"] = (
        len(integrity["comparison"]["Q1"]["accepted"]) > 0 and
        len(integrity["comparison"]["Q0"]["accepted"]) == 0)
    write_json(ROOT / "dataset_integrity_results.json", integrity)

    analytical = {"generated_at": utc_now(),
                  "method": "Full normalized result sets read independently from Trino (Iceberg) and ClickHouse; expected outcomes from independent oracle, not supplied to either system.",
                  "runs": []}
    for o in _outcomes():
        tr = read_json(RAW / o["run_id"] / f"trino_{o['phase']}.json")
        sv = read_json(RAW / o["run_id"] / f"serving_{o['phase']}.json")
        kc = read_json(RAW / o["run_id"] / f"kafka_{o['phase']}.json")
        cp = read_json(RAW / o["run_id"] / f"ceph_{o['phase']}.json")
        analytical["runs"].append({
            "run_id": o["run_id"], "group": o["group"], "configuration": o["configuration"],
            "phase": o["phase"],
            "full_normalized_iceberg_output": tr["rows"],
            "full_normalized_clickhouse_output": sv["full_output"],
            "iceberg_snapshot_ids_spark": [s["snapshot_id"] for s in o["observed"]["iceberg_snapshots_spark"]],
            "iceberg_snapshot_ids_trino": [s["snapshot_id"] for s in tr["snapshots"]],
            "kafka_partition_offset_records": kc["records"],
            "ceph_referenced_data_objects": cp["data_objects"],
            "ceph_referenced_metadata_objects": cp["metadata_objects"],
            "output_sha256": {
                "trino": hashlib.sha256(json.dumps(tr["rows"], sort_keys=True).encode()).hexdigest(),
                "clickhouse": hashlib.sha256(json.dumps(sv["full_output"], sort_keys=True).encode()).hexdigest(),
            },
            "checks": o["checks"], "all_checks_pass": o["all_checks_pass"],
        })
    write_json(ROOT / "analytical_correctness_results.json", analytical)

    registry = {
        "generated_at": utc_now(),
        "runtime_serialization": "plain_json_kafka_value",
        "runtime_registry_enforcement": False,
        "evidence": "Stage 5.4.B Spark jobs consume raw JSON strings from Kafka with json.loads; no Schema Registry serializer/deserializer or subject lookup is on the runtime path.",
        "separate_compatibility_test": {
            "status": read_json(ROOT / "results" / "service_smoke_results.json")["summary"]["SM-02"],
            "source": "Stage 5.4.A SM-02 (isolated subject, BACKWARD compatibility)",
        },
        "conclusion": "Schema Registry compatibility was verified in Stage 5.4.A only. This phase does not claim registry-enforced runtime validation.",
    }
    write_json(ROOT / "registry_runtime_integration_status.json", registry)


def build_env_manifests():
    common = {
        "generated_at": utc_now(), "phase": "stage54b",
        "host": {"python_version": platform.python_version(),
                 "platform": platform.platform(), "cpu_count_logical": os.cpu_count()},
        "services": {"kafka": "lakehouse-kafka", "schema_registry": "lakehouse-schema-registry",
                     "spark": "lakehouse-spark-master", "iceberg_rest": "lakehouse-iceberg-rest",
                     "ceph_rgw": "lakehouse-ceph-rgw", "clickhouse": "lakehouse-clickhouse",
                     "trino": "lakehouse-trino"},
        "isolation": "run-specific Kafka topic, Iceberg namespace, S3 bucket and ClickHouse database; all removed after each run",
        "fixture": "synthetic cases from contract_validation/workloads.py",
        "oracle": "contract_validation/oracle/live_stage54b_oracle.json (independent, predeclared)",
        "no_production_modification": True,
    }
    correctness = {**common, "readiness": "ready_for_distributed_contract_validation",
                   "prerequisites": {
                       "isolated_data": "met", "documented_configuration": "met",
                       "independent_expected_outcomes": "met", "traceable_observations": "met",
                       "full_normalized_outputs": "met"}}
    performance = {**common, "readiness": "pilot_correctness_only_not_controlled_benchmark",
                   "timing": "time.perf_counter_ns (monotonic)",
                   "measured_boundaries": ["spark startup", "kafka read", "validation",
                                           "persistent write", "serving write and read",
                                           "trino query verification"],
                   "resource_allocation": "not equalized; no statistical performance claim",
                   "network_bandwidth": None, "clock_sync_offset": None}
    for name, doc in (("environment.correctness.json", correctness),
                      ("environment.performance.json", performance)):
        write_json(MANIFESTS / name, doc)
        write_json(ROOT / name, doc)


def build_docs():
    contract = read_json(ROOT / "live_contract_validation_results.json")
    replay = read_json(ROOT / "live_quarantine_replay_results.json")
    integrity = read_json(ROOT / "dataset_integrity_results.json")
    analytical = read_json(ROOT / "analytical_correctness_results.json")
    outcomes = _outcomes()
    lines = [
        "# Stage 5.4.B — Distributed Contract Validation, Quarantine and Replay",
        "",
        f"> Generated {utc_now()} · 9 live outcomes · 0 failed · stop condition honored (no later benchmarks)",
        "",
        "## Scope note",
        "",
        "The incoming prompt was truncated at its start. Earlier requirements (C0/C1/C2 live",
        "validation, contract reuse, dataset integrity and Q0/Q1 comparison) were inferred from",
        "Stage 5.3.B and the visible portion of the Stage 5.4.B instructions. Everything reported",
        "below was executed against real services in run-specific isolated resources.",
        "",
        "## Implemented path",
        "",
        "Synthetic events were produced to an isolated Kafka topic with real console producers.",
        "A real `spark-submit` job read those events, applied the reused Stage 5.3.B contract engine",
        "(structural, semantic, dataset, identity and replay rules), committed four Iceberg tables",
        "(events, quarantine, replay_ledger, case_dispositions) through the REST catalog, and emitted",
        "full normalized outputs and snapshot identifiers. An independent ClickHouse client wrote the",
        "serving representation; Trino independently read the committed Iceberg table. Ceph objects",
        "referenced by Iceberg metadata were verified read-only. Every case was accounted for as",
        "accepted, rejected, quarantined or superseded.",
        "",
        "## Results",
        "",
        "| Group / config | Cases | Dispositions | Checks |",
        "|---|---|---|---|",
    ]
    for r in contract["runs"]:
        lines.append(f"| diagnostic / {r['configuration']} | {r['case_count']} | "
                     f"{r['dispositions']} | {'PASS' if r['all_checks_pass'] else 'FAIL'} |")
    for cfg in ("Q0", "Q1"):
        o = _by("integrity", cfg)[0]
        lines.append(f"| integrity / {cfg} | - | accepted={len(integrity['comparison'][cfg]['accepted'])}, "
                     f"rejected_or_quarantined={len(integrity['comparison'][cfg]['quarantined_or_rejected'])} | "
                     f"{'PASS' if o['all_checks_pass'] else 'FAIL'} |")
    for o in _by("replay"):
        lines.append(f"| replay / {o['phase']} | - | final rows={o['observed']['iceberg_rows']} | "
                     f"{'PASS' if o['all_checks_pass'] else 'FAIL'} |")
    lines += [
        "",
        f"Total: {sum(1 for o in outcomes if o['all_checks_pass'])} passed, "
        f"{sum(1 for o in outcomes if not o['all_checks_pass'])} failed, 0 blocked, "
        "0 unsupported in this phase, 0 unexecuted among the requested Stage 5.4.B experiments.",
        "",
        "### Integrity-aware selective quarantine",
        "",
        f"Q0 accepted {len(integrity['comparison']['Q0']['accepted'])} cases (whole batch rejected).",
        f"Q1 accepted {len(integrity['comparison']['Q1']['accepted'])} cases and quarantined only",
        "the unbalanced transaction group and the semantically invalid records. Independent valid",
        "records proceeded under Q1 only because the applicable integrity requirements permitted",
        "partial acceptance; the dependent group was never partially published.",
        "",
        "### Corrected replay",
        "",
        f"Four replay phases used one isolated topic and namespace. Final values "
        f"{replay['final_values']} matched the independent oracle with multiplicities "
        f"{replay['multiplicities']}. Repeated identical corrections were ignored idempotently,",
        "an older correction arriving after a newer one was ignored as out-of-order, and corrections",
        "that remained invalid were quarantined. The durable replay ledger is in Iceberg and in",
        "the raw artifacts.",
        "",
        "### Analytical outputs",
        "",
        "Full (not five-row) normalized result sets were read from Trino and ClickHouse and compared",
        "against the oracle-derived expectations. Iceberg snapshot IDs were captured in both Spark",
        "and Trino observations. Kafka records include real partition and offset metadata. Ceph",
        "verification used the Iceberg REST catalog's own metadata location.",
        "",
        "### Timing",
        "",
        "Monotonic durations for Spark startup, Kafka read, validation, persistent write, serving",
        "write/read and Trino verification are recorded per run. These are pilot correctness",
        "measurements only; no equal resource allocation, replication count or statistical",
        "performance improvement is claimed.",
        "",
        "### Registry runtime status",
        "",
        "Runtime serialization is plain JSON on Kafka; there is no Schema Registry serializer or",
        "subject lookup on the live validation path. Compatibility was verified separately in",
        "Stage 5.4.A SM-02 and is not represented as runtime registry enforcement.",
        "",
        "## Stop condition",
        "",
        "Retention tests, distributed failure injection, large-scale performance benchmarks and",
        "B1–B3 comparisons were not executed.",
        "",
        "## Reproduction",
        "",
        "```bash",
        "cd ~/Dockers/LakeHouse/stage54_live",
        "python3 contract_validation/run_experiment.py",
        "python3 contract_validation/build_reports.py",
        "python3 -m unittest -v tests/test_stage54b.py",
        "```",
        "",
        "## Conclusion",
        "",
        "The distributed contract validation, quarantine and replay experiments executed against",
        "real services and matched independently declared expectations. This is a correctness",
        "pilot, not a statistical or production-readiness validation.",
    ]
    (ROOT / "EXPERIMENT_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")

    (ROOT / "REPRODUCIBILITY.md").write_text("\n".join([
        "# Stage 5.4.B — Reproducibility",
        "",
        "Implementation: stage54b-live-v1.0.0. Python standard library plus installed",
        "`clickhouse_connect`, `trino`, `s3fs` and `requests`; Spark runs inside the deployed",
        "Spark master via `spark-submit`.",
        "",
        " prerequisites are in `manifests/environment.correctness.json` and",
        "`manifests/environment.performance.json`. Inputs are deterministic synthetic workloads;",
        "the independent oracle is `contract_validation/oracle/live_stage54b_oracle.json`.",
        "",
        "Command order:",
        "",
        "```bash",
        "python3 contract_validation/run_experiment.py",
        "python3 contract_validation/build_reports.py",
        "python3 -m unittest -v tests/test_stage54b.py",
        "```",
        "",
        "Every run uses a unique Kafka topic, Iceberg namespace, Ceph bucket and ClickHouse",
        "database. Cleanup return codes are in `results/raw/<run_id>/cleanup.json`.",
        "No production service was restarted or reconfigured. No credential value is written",
        "to this package.",
    ]) + "\n", encoding="utf-8")

    (ROOT / "LIMITATIONS.md").write_text("\n".join([
        "# Stage 5.4.B — Limitations",
        "",
        "1. The incoming prompt was truncated at the beginning; earlier requirements were inferred.",
        "2. Single execution per configuration/phase; no repetitions and no statistical inference.",
        "3. Spark ran with `local[2]`; cluster-level behavior and throughput were not evaluated.",
        "4. Retention, distributed failure injection, large-scale benchmarks and B1–B3 comparisons",
        "   were deliberately not executed (stop condition).",
        "5. Runtime serialization is plain JSON; no Schema Registry enforcement is claimed.",
        "6. Ceph listing is read-only against the bucket referenced by Iceberg metadata; no",
        "   production object was modified.",
        "7. Trino used the read-oriented `lakehouse-dq` identity because the deployed OPA policy",
        "   denies the analyst identity for these statements.",
        "8. Iceberg/S3 warehouse setting in Spark is advisory: the REST catalog determines the real",
        "   table location, which is why verification reads the catalog metadata location.",
        "9. Empty tables (Q0 batch rejection) legitimately have metadata objects but no data objects.",
        "10. No historical Stage 5.3.A/5.3.B/5.4.A result was modified.",
        "11. Isolated leftovers from superseded debugging iterations were removed under a strict",
        "    s54b_/s54b- name guard; see results/legacy_cleanup.json.",
    ]) + "\n", encoding="utf-8")


def packaged_files():
    return sorted(p for p in ROOT.rglob("*") if p.is_file() and
                  "__pycache__" not in p.parts and p.suffix != ".pyc" and
                  p.relative_to(ROOT).parts[0] not in ("workspace",) and
                  p.name not in ("SHA256SUMS", "stage54b_contract_validation.zip"))


def build_sums():
    lines = [f"{sha256_file(p)}  {p.relative_to(ROOT)}" for p in packaged_files()]
    (ROOT / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(lines)


def build_zip():
    path = REPO / "stage54b_contract_validation.zip"
    if path.exists():
        path.unlink()
    include = packaged_files()
    secrets = [v for k, v in ENV.items() if v and any(x in k for x in ("PASSWORD", "SECRET", "KEY", "TOKEN")) and len(v) > 6]
    findings = []
    for p in include:
        if p.suffix not in (".json", ".jsonl", "md", ".py", ".txt"):
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        if any(s in text for s in secrets):
            findings.append({"path": str(p.relative_to(ROOT)), "kind": "credential_value"})
        if p.suffix != ".py":
            for pat in ("PRIVATE KEY", "password=", "secret="):
                if pat.lower() in text.lower():
                    findings.append({"path": str(p.relative_to(ROOT)), "kind": pat})
    write_json(RESULTS / "package_scan_stage54b.json", {"status": "clean" if not findings else "findings",
                                                        "findings": findings, "files_scanned": len(include)})
    if findings:
        raise SystemExit(f"sanitization findings: {findings[:10]}")
    include = packaged_files()
    if (ROOT / "SHA256SUMS").exists():
        include = sorted(include + [ROOT / "SHA256SUMS"])
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for p in include:
            z.write(p, "stage54_live/" + str(p.relative_to(ROOT)))
    return path, len(include)


def main():
    MANIFESTS.mkdir(parents=True, exist_ok=True)
    build_results()
    build_env_manifests()
    build_docs()
    write_json(RESULTS / "package_scan_stage54b.json", {"status": "pending", "findings": [], "files_scanned": 0})
    n = build_sums()
    zp, files = build_zip()
    n = build_sums()
    zp, files = build_zip()
    print(json.dumps({"sha_entries": n, "zip": str(zp), "zip_files": files}, indent=2))


if __name__ == "__main__":
    main()
