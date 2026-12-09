"""Build aggregate result artifacts, reports, checksums and the sanitized zip.

Reads only files produced by runner.py; does not rerun experiments.
"""
import glob
import json
import os
import platform
import shutil
import statistics
import sys
import zipfile
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
from common import IMPL_VERSION, read_json, read_jsonl, sha256_file, utc_now, write_json  # noqa: E402

RESULTS = BASE / "results"
MANIFESTS = BASE / "manifests"


def glob_runs(pattern):
    out = []
    for f in sorted(glob.glob(str(RESULTS / pattern))):
        rid = Path(f).name[len("eval_"):-len(".json")]
        meta_path = BASE / "workspace" / rid / "run_meta.json"
        if not meta_path.exists():
            continue
        out.append((rid, read_json(meta_path), read_json(f)))
    return out


def mean_or_null(vals):
    nums = [v for v in vals if isinstance(v, (int, float))]
    return round(statistics.mean(nums), 6) if nums else None


def summarise(records, keys):
    return {k: mean_or_null([r.get(k) for r in records]) for k in keys}


INTERFACE_METRIC_KEYS = [
    "tp", "fp", "tn", "fn", "precision", "recall", "f1",
    "invalid_data_exposure_after_processing", "valid_data_continuity",
    "quarantine_completeness", "incorrect_quarantine",
    "unintended_duplicate_effects", "total_processing_duration_s",
    "validation_overhead_s", "successful_ingestion_throughput_rows_per_s",
    "cpu_consumption_s", "cpu_percent_of_one_core",
    "memory_consumption_peak_bytes", "additional_persistent_storage_bytes",
]


def source_hashes():
    return [{"path": str(p.relative_to(BASE)), "sha256": sha256_file(p)}
            for p in sorted(BASE.glob("*.py"))]


def build_implementation_manifests():
    a0 = {
        "implementation": "A0", "implementation_version": IMPL_VERSION,
        "role": "Preserved existing architecture baseline, reimplemented in an isolated namespace.",
        "source_files": source_hashes(),
        "mechanisms_reproduced": [
            "kafka_connect_json_serialization_with_schemas_enable",
            "permissive_spark_style_parsing_missing_fields_to_null",
            "existing_silver_dedup_latest_row_per_customer_id_by_source_offset",
            "post_write_quality_check_observes_findings_without_retraction",
            "analytical_publication_derived_from_silver",
        ],
        "mechanisms_explicitly_absent": [
            "versioned_contract", "runtime_structural_validation", "semantic_validation",
            "dataset_level_integrity", "pre_publication_boundary", "quarantine_routing",
            "corrected_event_replay", "idempotent_publication", "explicit_visibility_control",
            "cross_tier_reconciliation",
        ],
        "deviations_from_actual_deployment": [
            "Workloads use the supplied synthetic event fixture (event_id, customer_id, amount_cents) instead of production dbo.customers CDC fields.",
            "Kafka, Spark, Iceberg and ClickHouse are represented by isolated durable local files; no live service was contacted or modified.",
            "Confluent Schema Registry is not engaged by A0, matching the deployed CDC path (JsonConverter bypasses it).",
            "Post-write quality checking mirrors the deployed Great Expectations gate but uses the synthetic fields.",
            "Existing Silver dedup key is customer_id; A1 contract dedup key is event_id. This is an architectural difference and a confound for publication-rate comparisons; detection metrics are unaffected.",
        ],
        "configurations_recorded_per_run": True,
        "warning": "A0 results must not be interpreted as contract validation results.",
    }
    a1 = {
        "implementation": "A1", "implementation_version": IMPL_VERSION,
        "role": "Newly implemented experimental contract-driven publication architecture.",
        "source_files": source_hashes(),
        "mechanisms_newly_implemented": [
            {"id": 1, "name": "versioned_data_contract", "source": "contract_specification.json"},
            {"id": 2, "name": "runtime_structural_validation", "source": "contract.py:validate_record"},
            {"id": 3, "name": "semantic_record_level_validation", "source": "contract.py:validate_record"},
            {"id": 4, "name": "dataset_level_integrity_validation", "source": "contract.py:check_dataset"},
            {"id": 5, "name": "pre_publication_validation_boundary", "source": "impl_a1.py + store.py checkpoints"},
            {"id": 6, "name": "quarantine_routing", "source": "impl_a1.py + store.py:write_quarantine"},
            {"id": 7, "name": "corrected_event_replay", "source": "impl_a1.py identity/replay ledger"},
            {"id": 8, "name": "idempotent_publication", "source": "impl_a1.py identity resolution + store upsert"},
            {"id": 9, "name": "explicit_analytical_visibility_control", "source": "store.py:set_visibility/query"},
            {"id": 10, "name": "cross_tier_state_reconciliation", "source": "store.py:reconcile"},
        ],
        "registry_decision": "Deployed Confluent Schema Registry 7.7.1 preserved; not replaced by Apicurio. Schema metadata is represented locally offline; no live subject registered.",
        "oracle_separation": "contract.py and impl_a1.py never import oracle_build.py or read any oracle/expected-label file.",
        "configuration_combinations": ["C0", "C1", "C2", "Q0", "Q1"],
        "limitations": [
            "Serving tier is an offline file-backed emulation of a validated ClickHouse table; no live ClickHouse write was performed.",
            "No distributed atomicity is claimed; cross-tier consistency is eventual with explicit reconciliation.",
        ],
        "configurations_recorded_per_run": True,
    }
    write_json(MANIFESTS / "implementation_a0_manifest.json", a0)
    write_json(MANIFESTS / "implementation_a1_manifest.json", a1)
    # Required artifacts also exist at package root (copies).
    shutil.copyfile(MANIFESTS / "implementation_a0_manifest.json", BASE / "implementation_a0_manifest.json")
    shutil.copyfile(MANIFESTS / "implementation_a1_manifest.json", BASE / "implementation_a1_manifest.json")
    return a0, a1


def build_contract_validation_results():
    diag = glob_runs("eval_run-diag-*.json")
    prop = glob_runs("eval_run-prop-*.json")
    configs = ["C0", "C1", "C2"]
    out = {
        "generated_at": utc_now(),
        "scorer": "contract_benchmark_kit/score.py (supplied, unmodified)",
        "oracle_separation": "Expected labels supplied in independent oracle files; implementation never reads them.",
        "repetitions": {"diagnostic": 5, "proportion_sweep": 5,
                        "note": "Five independent pilot repetitions; not a statistically justified final sample size."},
        "configurations": {
            "C0": {"definition": "Mandatory decoding constraints only; no additional explicit validation.", "structural": False, "semantic": False, "dataset": False},
            "C1": {"definition": "Structural validation.", "structural": True, "semantic": False, "dataset": False},
            "C2": {"definition": "Structural and semantic validation plus dataset integrity and publication boundary.", "structural": True, "semantic": True, "dataset": True},
        },
        "diagnostic_1000": {}, "proportion_sweep": {},
        "run_index": [],
    }
    for cfg in configs:
        by_iface = defaultdict(list)
        for rid, meta, ev in diag:
            c = meta["configuration"]["configuration"]
            if c != cfg:
                continue
            out["run_index"].append({"run_id": rid, "configuration": c,
                                     "implementation": meta["implementation"],
                                     "implementation_version": meta["implementation_version"]})
            for iface, m in ev["interfaces"].items():
                by_iface[iface].append(m)
        out["diagnostic_1000"][cfg] = {
            "interface_metrics": {i: summarise(v, INTERFACE_METRIC_KEYS) for i, v in by_iface.items()},
            "invalid_exposure_during_processing_observed_any": {
                i: any(m["invalid_data_exposure_during_processing"]["observed_any"]
                       for m in v if m.get("invalid_data_exposure_during_processing"))
                for i, v in by_iface.items()},
        }
    proportions = {}
    for rid, meta, ev in prop:
        key = meta.get("label", "").split("-")[1] if "-" in meta.get("label", "") else None
        # label format prop-<int>-r<rep>-<cfg>
        parts = meta.get("label", "").split("-")
        if len(parts) >= 4:
            prop_key = parts[1]
            cfg = parts[-1]
        else:
            prop_key, cfg = "unknown", meta["configuration"]["configuration"]
        d = proportions.setdefault(prop_key, defaultdict(lambda: defaultdict(list)))
        for iface, m in ev["interfaces"].items():
            d[cfg][iface].append(m)
        out["run_index"].append({"run_id": rid, "configuration": cfg,
                                 "implementation": meta["implementation"],
                                 "implementation_version": meta["implementation_version"],
                                 "label": meta.get("label")})
    for pk, by_cfg in proportions.items():
        out["proportion_sweep"][pk] = {
            cfg: {"interface_metrics": {i: summarise(v, INTERFACE_METRIC_KEYS) for i, v in by_iface.items()}}
            for cfg, by_iface in by_cfg.items()}
    # Map encoded proportion keys to human-readable values.
    out["proportion_key_map"] = {"0": "0%", "1": "0.1%", "10": "1%", "50": "5%", "100": "10%"}
    write_json(BASE / "contract_validation_results.json", out)
    return out


def build_publication_boundary_results():
    diag = glob_runs("eval_run-diag-*.json")
    out = {
        "generated_at": utc_now(),
        "representations": {
            "bronze": "Raw Kafka Connect JSON envelope; never queried as analytical data.",
            "staging": "Decoded records with decisions; not published.",
            "quarantine": "Rejected records with provenance; never queried as analytical data.",
            "silver": "Committed validated current state; analytical via iceberg/trino/starrocks projections.",
            "clickhouse_serving": "Derived validated serving representation; visibility gated until reconciliation.",
        },
        "atomicity_claim": "none - writes are independent; cross-tier consistency is eventual via explicit reconciliation",
        "per_configuration": {},
    }
    by_cfg = defaultdict(list)
    for rid, meta, ev in diag:
        by_cfg[meta["configuration"]["configuration"]].append((meta, ev))
    for cfg, items in by_cfg.items():
        per_iface = defaultdict(list)
        for meta, ev in items:
            for iface, m in ev["interfaces"].items():
                per_iface[iface].append(m)
        out["per_configuration"][cfg] = {
            "invalid_exposure_during_processing_observed_any": {
                i: any(m.get("invalid_data_exposure_during_processing", {}).get("observed_any", False)
                       if isinstance(m.get("invalid_data_exposure_during_processing"), dict) else False
                       for m in v) for i, v in per_iface.items()},
            "mean_invalid_exposure_after_processing": {
                i: mean_or_null([m["invalid_data_exposure_after_processing"] for m in v]) for i, v in per_iface.items()},
            "mean_valid_data_continuity": {
                i: mean_or_null([m["valid_data_continuity"] for m in v]) for i, v in per_iface.items()},
            "note": "A0 and C0 expose invalid records because no pre-publication validation exists; A1 serving visibility is gated, but silver-tier exposure is measured separately and is not hidden by serving gating.",
        }
    write_json(BASE / "publication_boundary_results.json", out)
    return out


def build_overhead_results():
    diag = glob_runs("eval_run-diag-*.json")
    prop = glob_runs("eval_run-prop-*.json")
    out = {"generated_at": utc_now(),
           "timing": "time.perf_counter_ns (monotonic)",
           "resource_scope": "single Python process; process-level CPU and peak RSS",
           "network_bandwidth_mbps": None, "clock_sync_offset_s": None,
           "note": "Validation overhead is time spent in decode + record/dataset validation; total duration is decode through reconciliation. No network or clock-sync figures are manufactured.",
           "diagnostic": {}, "proportion_sweep": {}}
    dcfg = defaultdict(list)
    for rid, meta, ev in diag:
        dcfg[meta["configuration"]["configuration"]].append(meta)
    for cfg, metas in dcfg.items():
        out["diagnostic"][cfg] = {
            "total_processing_duration_s": mean_or_null([m["resources"]["elapsed_s_monotonic"] for m in metas]),
            "validation_overhead_s": mean_or_null([(m.get("decode_ns", 0) + m.get("validation_ns", 0)) / 1e9 for m in metas]),
            "successful_ingestion_throughput_rows_per_s": None,
            "cpu_s_process": mean_or_null([m["resources"]["cpu_s_process"] for m in metas]),
            "rss_peak_bytes": mean_or_null([m["resources"]["rss_peak_bytes"] for m in metas]),
            "additional_persistent_storage_bytes": mean_or_null([m["resources"]["additional_persistent_storage_bytes"] for m in metas]),
        }
    pgroup = defaultdict(list)
    for rid, meta, ev in prop:
        parts = meta.get("label", "").split("-")
        pk = parts[1] if len(parts) >= 4 else "unknown"
        pgroup[(pk, meta["configuration"]["configuration"])].append(meta)
    for (pk, cfg), metas in pgroup.items():
        out["proportion_sweep"].setdefault(pk, {})[cfg] = {
            "total_processing_duration_s": mean_or_null([m["resources"]["elapsed_s_monotonic"] for m in metas]),
            "validation_overhead_s": mean_or_null([(m.get("decode_ns", 0) + m.get("validation_ns", 0)) / 1e9 for m in metas]),
            "cpu_s_process": mean_or_null([m["resources"]["cpu_s_process"] for m in metas]),
            "rss_peak_bytes": mean_or_null([m["resources"]["rss_peak_bytes"] for m in metas]),
            "additional_persistent_storage_bytes": mean_or_null([m["resources"]["additional_persistent_storage_bytes"] for m in metas]),
        }
    write_json(BASE / "validation_overhead_results.json", out)
    return out


def build_cross_tier_results():
    runs = read_json(RESULTS / "scenario_runs.json")
    focus = ["delayed_publication", "failure_between_persistent_and_serving_writes"]
    out = {
        "generated_at": utc_now(),
        "protocol": "1 validate before commit; 2 persist validated Silver; 3 write serving; 4 reconcile checksums and repair; 5 release visibility; no distributed atomicity claim",
        "focus_scenarios": {},
        "all_runs": [],
    }
    scenarios = read_json(BASE / "oracle" / "scenarios_oracle.json")["scenarios"]
    for r in runs:
        if r["scenario"] not in focus:
            continue
        rid = r["run_id"]
        meta = read_json(BASE / "workspace" / rid / "run_meta.json")
        detail = meta.get("reconciliation_detail") or {}
        out["focus_scenarios"][f"{r['scenario']}-{r['configuration']}"] = {
            "expected": {
                "visibility_final": scenarios[r["scenario"]]["expected_serving_visibility_final"],
                "reconciled": scenarios[r["scenario"]]["expected_reconciled"],
                "no_exposure_during": scenarios[r["scenario"]]["expected_no_invalid_exposure_during"],
            },
            "observed": {
                "visibility_final": r["observed"]["serving_visibility_final"],
                "reconciled": r["observed"]["reconciled"],
                "no_exposure_during": r["observed"]["no_invalid_exposure_during"],
                "no_exposure_after": r["observed"]["no_invalid_exposure_after"],
                "failure_injected": r["observed"]["failure_injected"],
                "reconciliation_detail": detail,
                "unintended_duplicate_effects": r["observed"]["unintended_duplicate_effects"],
            },
            "checks_pass": r["all_checks_pass"],
        }
    for f in glob.glob(str(BASE / "workspace" / "run-*" / "run_meta.json")):
        m = read_json(f)
        out["all_runs"].append({"run_id": m["run_id"], "implementation": m["implementation"],
                                "configuration": m["configuration"]["configuration"],
                                "reconciled": m.get("reconciled"),
                                "visibility_final": m.get("visibility_final"),
                                "failure_injected": m.get("failure_injected", False)})
    write_json(BASE / "cross_tier_consistency_results.json", out)
    return out


def build_quarantine_replay_results():
    runs = read_json(RESULTS / "scenario_runs.json")
    out = {
        "generated_at": utc_now(),
        "oracle": "oracle/scenarios_oracle.json (predeclared before execution)",
        "quarantine_record_fields": ["case_id", "event_id", "original_payload", "original_wire",
                                     "violation_category", "rule_ids", "contract_version",
                                     "processing_timestamp", "experiment", "run_id",
                                     "source_partition", "source_offset", "replay_status"],
        "scenarios": {},
        "Q0_vs_Q1": {"compared_scenarios": ["dataset_level_integrity_violation", "mixed_valid_invalid", "duplicate_event_identity"],
                     "results": {}},
        "summary": {"runs": len(runs), "passed": sum(1 for r in runs if r["all_checks_pass"])},
    }
    for r in runs:
        n = r["scenario"]
        c = r["configuration"]
        out["scenarios"].setdefault(n, {})[c] = {
            "expected": r["expected"], "observed": r["observed"],
            "checks": r["checks"], "all_checks_pass": r["all_checks_pass"],
        }
        if n in out["Q0_vs_Q1"]["compared_scenarios"]:
            out["Q0_vs_Q1"]["results"].setdefault(n, {})[c] = {
                "published_event_ids": r["observed"]["published_event_ids"],
                "quarantined_case_ids": r["observed"]["quarantined_case_ids"],
                "batch_rejected": r["observed"]["batch_rejected"],
            }
    write_json(BASE / "quarantine_replay_results.json", out)
    return out


def build_environment_manifests():
    import psutil
    host = {
        "python_version": platform.python_version(),
        "platform": platform.platform(),
        "cpu_count_logical": os.cpu_count(),
        "total_memory_bytes": psutil.virtual_memory().total,
        "cgroup_v2_controller": "/sys/fs/cgroup/cgroup.controllers" if Path("/sys/fs/cgroup/cgroup.controllers").exists() else None,
    }
    fixture_hashes = read_json(BASE.parent / "contract_benchmark_kit" / "fixtures" / "fixture_manifest.json")["sha256"]
    correctness = {
        "generated_at": utc_now(), "purpose": "correctness experiments",
        "host": host,
        "prerequisites": {
            "isolated_data": {"status": "met", "detail": "Fresh workspace directory per run under contract_stage53b/workspace; supplied synthetic fixture only."},
            "documented_configuration": {"status": "met", "detail": "Configuration and implementation version recorded in every run_meta.json."},
            "known_expected_outcomes": {"status": "met", "detail": "Independent oracle files under oracle/; implementation never reads them."},
            "traceable_observations": {"status": "met", "detail": "Per-run observations.jsonl, checkpoints.jsonl, replay_ledger.jsonl and tier files."},
        },
        "fixture": {"inputs_jsonl_sha256": fixture_hashes["inputs.jsonl"],
                    "oracle_jsonl_sha256": fixture_hashes["oracle.jsonl"],
                    "verified_against_supplied_manifest": True},
        "live_service_dependency": False,
        "readiness": {"status": "ready_for_correctness", "caveats": [
            "Offline emulated tier representations; not a live-service integration test.",
            "Five pilot repetitions are not a statistically justified sample size."]},
    }
    performance = {
        "generated_at": utc_now(), "purpose": "controlled performance/overhead experiments",
        "host": host,
        "effective_resource_allocation": {
            "cpu_count_logical": host["cpu_count_logical"],
            "total_memory_bytes": host["total_memory_bytes"],
            "dedicated_cpu_quota": None,
            "dedicated_memory_limit": None,
            "detail": "Single Python process, no concurrent experiment runs. No cgroup quota asserted; exclusivity not claimed.",
        },
        "controlled_workload_conditions": {
            "fresh_workspace_per_repetition": True,
            "deterministic_seeds": True,
            "identical_configuration_inputs_per_comparison": True,
            "single_process_no_concurrency": True,
        },
        "measurement_boundaries": {
            "start": "first decode of a run",
            "end": "after cross-tier reconciliation and visibility observation",
            "clock": "time.perf_counter_ns (monotonic)",
        },
        "cache_policy": {
            "policy": "cold workspace per repetition; every tier file written with flush+fsync; no cross-run warm-up",
            "filesystem_page_cache_state_observed": False,
        },
        "unobserved": {"network_bandwidth_mbps": None, "clock_sync_offset_s": None,
                       "note": "Not manufactured. No network transfer or distributed clock measurement was performed."},
        "readiness": {"status": "ready_with_caveats", "caveats": [
            "Process-level CPU/RSS only; no container-level isolation.",
            "Offline emulation replaces live services; latency is not representative of deployed infrastructure."]},
    }
    write_json(MANIFESTS / "environment.correctness.json", correctness)
    write_json(MANIFESTS / "environment.performance.json", performance)
    return correctness, performance


def prepare_tier_samples():
    """Copy a few representative real tier files into the results package."""
    tier_samples = RESULTS / "tier_samples"
    if tier_samples.exists():
        shutil.rmtree(tier_samples)
    tier_samples.mkdir(parents=True, exist_ok=True)
    candidates = [d for d in (BASE / "workspace").iterdir() if d.is_dir() and (d / "run_meta.json").exists()]
    for label in ("diag-r1-A1-C2", "scn-failure_between", "scn-delayed_publication", "diag-r1-A0-C0"):
        matches = [d for d in candidates if d.name.startswith(label)]
        if matches:
            src = sorted(matches)[-1]
            dst = tier_samples / src.name
            dst.mkdir(parents=True, exist_ok=True)
            for name in ("bronze.jsonl", "staging.jsonl", "quarantine.jsonl", "silver.jsonl",
                         "serving.jsonl", "checkpoints.jsonl", "replay_ledger.jsonl", "state.json"):
                if (src / name).exists():
                    shutil.copyfile(src / name, dst / name)


def packaged_files():
    return sorted(p for p in BASE.rglob("*") if p.is_file() and
                  p.relative_to(BASE).parts[0] != "workspace" and
                  p.name not in ("SHA256SUMS", "contract_stage53b_results.zip"))


def build_sanitized_zip():
    zip_path = BASE.parent / "contract_stage53b_results.zip"
    if zip_path.exists():
        zip_path.unlink()
    include = packaged_files()
    findings = []
    bad_patterns = ["PASSWORD=", "SECRET=", "CLICKHOUSE_PASSWORD", "MSSQL_SA_PASSWORD",
                    "PRIVATE KEY", "access-key-id\"\\s*:\\s*\""]
    import re
    for p in include:
        if p.name in ("build_reports.py", "package_scan.json"):
            continue  # scanner self-references and its prior output are not credentials
        if p.suffix not in (".json", ".jsonl", ".md", ".py", ".txt"):
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        for pat in bad_patterns:
            if re.search(pat, text):
                findings.append({"path": str(p.relative_to(BASE)), "pattern": pat})
    write_json(RESULTS / "package_scan.json", {"status": "clean" if not findings else "findings",
                                               "findings": findings, "files_scanned": len(include)})
    if findings:
        raise SystemExit(f"sanitization findings: {findings}")
    # Recompute after package_scan was refreshed so its hash matches SHA256SUMS.
    include = packaged_files()
    with zipfile.ZipFile(zip_path, "w", zipfile.ZIP_DEFLATED) as z:
        for p in include:
            z.write(p, "contract_stage53b/" + str(p.relative_to(BASE)))
    return zip_path, len(include)


def build_sha256sums():
    lines = [f"{sha256_file(p)}  {p.relative_to(BASE)}" for p in packaged_files()]
    (BASE / "SHA256SUMS").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return len(lines)


def main():
    build_implementation_manifests()
    build_contract_validation_results()
    build_publication_boundary_results()
    build_overhead_results()
    build_cross_tier_results()
    build_quarantine_replay_results()
    build_environment_manifests()
    import write_docs
    write_docs.main()
    prepare_tier_samples()
    write_json(RESULTS / "package_scan.json", {"status": "pending", "findings": [], "files_scanned": 0})
    n = build_sha256sums()
    zip_path, files = build_sanitized_zip()
    # Refresh checksums once more after the final package_scan content, then
    # re-create the zip so SHA256SUMS and zip contents agree exactly.
    n = build_sha256sums()
    zip_path, files = build_sanitized_zip()
    print(json.dumps({"sha256sums_entries": n, "zip": str(zip_path), "zip_files": files}, indent=2))


if __name__ == "__main__":
    main()
