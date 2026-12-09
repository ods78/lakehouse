"""Controlled experiment runner for Stage 5.3.B.

Executes real pipelines, writes real tier files, observes actual query
visibility, and scores against independent oracles with the supplied scorer.
No production service is contacted.
"""
import argparse
import json
import sys
import time
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parent
KIT = BASE.parent / "contract_benchmark_kit"
sys.path.insert(0, str(KIT))
sys.path.insert(0, str(BASE))

import score as kit_score  # noqa: E402  (supplied independent scorer)

from common import (ResourceMeter, dir_size_bytes, perf_ns, read_json, read_jsonl,
                    sha256_file, utc_now, write_json, write_jsonl)  # noqa: E402
from contract import C0, C1, C2, Q0, Q1, CONFIGS, Contract  # noqa: E402
from impl_a0 import run_a0  # noqa: E402
from impl_a1 import run_a1  # noqa: E402
from store import INTERFACES, TieredStore  # noqa: E402
from workloads import (generate_proportion, load_supplied_fixture,  # noqa: E402
                       persist_scenario_workloads)

RESULTS = BASE / "results"
WORKSPACE = BASE / "workspace"
ORACLE = BASE / "oracle"
OBS_DIR = RESULTS / "observations"
SCORE_DIR = RESULTS / "scoring"


def _prepare_dirs():
    for p in (RESULTS, WORKSPACE, ORACLE, OBS_DIR, SCORE_DIR, RESULTS / "scenarios", RESULTS / "workloads"):
        p.mkdir(parents=True, exist_ok=True)


# ---------------------------------------------------------------------------
# single run
# ---------------------------------------------------------------------------
def run_one(label, cases, config, impl, oracle_path, options=None, manifest=None,
            scenario=None):
    run_id = f"run-{label}-{time.strftime('%Y%m%dT%H%M%S')}-{len(list(OBS_DIR.glob('*.jsonl'))):04d}"
    run_dir = WORKSPACE / run_id
    run_dir.mkdir(parents=True, exist_ok=True)
    write_jsonl(run_dir / "inputs.jsonl", cases)

    meter = ResourceMeter()
    meter.start()
    if impl == "A0":
        meta = run_a0(cases, run_id, str(WORKSPACE), config)
    else:
        meta = run_a1(cases, run_id, str(WORKSPACE), config,
                      contract=Contract(), options=options, manifest=manifest)
    resources = meter.stop()
    resources["additional_persistent_storage_bytes"] = dir_size_bytes(run_dir)
    resources["network_bandwidth_mbps"] = None
    resources["clock_sync_offset_s"] = None

    meta["resources"] = resources
    meta["label"] = label
    meta["oracle_sha256"] = sha256_file(oracle_path) if Path(oracle_path).exists() else None
    meta["completed_utc"] = utc_now()
    write_json(run_dir / "run_meta.json", meta)

    shutil_copy = lambda src, dst: (dst.write_bytes(Path(src).read_bytes()))
    shutil_copy(run_dir / "observations.jsonl", OBS_DIR / f"{run_id}.jsonl")

    if scenario is None:
        evaluation = evaluate_case_run(run_dir, oracle_path, meta)
    else:
        evaluation = evaluate_scenario_run(run_dir, scenario, config.name, meta)
    write_json(RESULTS / f"eval_{run_id}.json", evaluation)
    return {"run_id": run_id, "label": label, "implementation": impl,
            "configuration": config.name, "scenario": scenario, "meta": meta,
            "evaluation": evaluation}


# ---------------------------------------------------------------------------
# case-level evaluation (fixture / proportion workloads)
# ---------------------------------------------------------------------------
def evaluate_case_run(run_dir, oracle_path, meta):
    oracle = kit_score.read(oracle_path)
    obs = read_jsonl(run_dir / "observations.jsonl")
    obs_by = {o["case_id"]: o for o in obs}
    if set(oracle) != set(obs_by):
        raise ValueError(f"{run_dir}: oracle/observation ID mismatch")

    invalid_cases = {c for c, o in oracle.items() if not o["expected_valid"]}
    valid_cases = set(oracle) - invalid_cases
    eid_of = {c: obs_by[c].get("event_id") for c in oracle}
    invalid_eids = {eid_of[c] for c in invalid_cases if eid_of[c]}
    checkpoints = read_jsonl(run_dir / "checkpoints.jsonl")
    final_steps = {"after_reconciliation", "post_write_quality_check"}

    interfaces = {}
    for i in INTERFACES:
        per_case = {c: {"detected_invalid": bool(obs_by[c]["detected_invalid"]),
                        "published_validated": i in obs_by[c].get("published_interfaces", [])}
                    for c in oracle}
        s = kit_score.score(oracle, per_case)
        s["configuration"] = meta["configuration"]["configuration"]
        s["run_id"] = meta["run_id"]
        s["interface"] = i
        s["input_oracle_sha256"] = sha256_file(oracle_path)
        write_json(SCORE_DIR / f"{meta['run_id']}_{i}.json", s)

        during_samples = []
        for cp in checkpoints:
            if cp.get("step") in final_steps:
                continue
            by_case = cp.get("visible_case_ids", {}).get(i)
            if by_case is not None:
                hit = set(by_case) & invalid_cases
            else:
                hit = set(cp.get("visible_ids", {}).get(i, [])) & invalid_eids
            during_samples.append({
                "step": cp.get("step"), "timestamp": cp.get("timestamp"),
                "invalid_ids_visible": sorted(hit),
            })
        served = read_jsonl(run_dir / "serving.jsonl")
        mult = Counter(r["event_id"] for r in served)
        dup_effects = sum(max(0, c - 1) for c in mult.values())

        elapsed = meta["resources"]["elapsed_s_monotonic"]
        validation_s = (meta.get("decode_ns", 0) + meta.get("validation_ns", 0)) / 1e9
        interfaces[i] = {
            "tp": s["tp"], "fp": s["fp"], "tn": s["tn"], "fn": s["fn"],
            "precision": s["precision"], "recall": s["recall"], "f1": s["f1"],
            "invalid_data_exposure_during_processing": {
                "observed_any": any(x["invalid_ids_visible"] for x in during_samples),
                "samples": during_samples,
                "note": "checkpoint-based observation at real write boundaries; null is not used where checkpoints exist",
            } if during_samples else None,
            "invalid_data_exposure_after_processing": s["invalid_exposed"],
            "valid_data_continuity": s["valid_publication_rate"],
            "quarantine_completeness": (sum(1 for c in invalid_cases if obs_by[c]["quarantined"]) / len(invalid_cases)) if invalid_cases else None,
            "incorrect_quarantine": sum(1 for c in valid_cases if obs_by[c]["quarantined"]),
            "replay_correctness": None,
            "unintended_duplicate_effects": dup_effects,
            "total_processing_duration_s": elapsed,
            "validation_overhead_s": validation_s,
            "successful_ingestion_throughput_rows_per_s": (s["valid_published"] / elapsed) if elapsed else None,
            "cpu_consumption_s": meta["resources"]["cpu_s_process"],
            "cpu_percent_of_one_core": meta["resources"]["cpu_percent_of_one_core"],
            "memory_consumption_peak_bytes": meta["resources"]["rss_peak_bytes"],
            "additional_persistent_storage_bytes": meta["resources"]["additional_persistent_storage_bytes"],
            "network_bandwidth_mbps": None,
            "clock_sync_offset_s": None,
        }
    return {"interfaces": interfaces,
            "global": {
                "case_count": len(oracle), "invalid_count": len(invalid_cases),
                "valid_count": len(valid_cases),
                "quarantined_count": sum(1 for o in obs if o["quarantined"]),
                "replay_correctness": None,
            }}


# ---------------------------------------------------------------------------
# scenario-level evaluation (aggregated expected outcomes)
# ---------------------------------------------------------------------------
def evaluate_scenario_run(run_dir, scenario, config_name, meta):
    oracle_doc = read_json(ORACLE / "scenarios_oracle.json")
    exp = dict(oracle_doc["scenarios"][scenario])
    overrides = exp.get("by_configuration", {}).get(config_name)
    if overrides:
        exp.update(overrides)

    obs = read_jsonl(run_dir / "observations.jsonl")
    detected = {o["case_id"] for o in obs if o["detected_invalid"]}
    quarantined = {o["case_id"] for o in obs if o["quarantined"]}
    published = {o["event_id"] for o in obs if o["published_validated"]}
    invalid_cases = set(exp["expected_quarantined_case_ids"])

    silver = read_jsonl(run_dir / "silver.jsonl")
    serving = read_jsonl(run_dir / "serving.jsonl")
    final_values = {r["event_id"]: r["amount_cents"] for r in silver}
    mult = Counter(r["event_id"] for r in silver)
    mult_d = {k: v for k, v in mult.items()}
    checkpoints = read_jsonl(run_dir / "checkpoints.jsonl")
    final_steps = {"after_reconciliation"}
    during = []
    for cp in checkpoints:
        if cp.get("step") in final_steps:
            continue
        for i in INTERFACES:
            by_case = cp.get("visible_case_ids", {}).get(i)
            hit = (set(by_case) & invalid_cases) if by_case is not None else set()
            if hit:
                during.append({"step": cp["step"], "interface": i,
                               "invalid_case_ids_visible": sorted(hit)})
    no_exposure_during = len(during) == 0
    # Case-level exposure: a quarantined case must never be observed as
    # published, even when a corrected event shares its event_id.
    published_cases = {o["case_id"] for o in obs if o["published_validated"]}
    no_exposure_after = not (published_cases & invalid_cases)

    observed = {
        "detected_invalid_case_ids": sorted(detected),
        "published_event_ids": sorted(published),
        "quarantined_case_ids": sorted(quarantined),
        "final_values": final_values,
        "multiplicity": mult_d,
        "batch_rejected": meta.get("batch_blocked", False),
        "replay_correct": (final_values == exp["expected_final_values"] and
                           mult_d == exp["expected_multiplicity"]),
        "serving_visibility_final": meta.get("visibility_final"),
        "reconciled": meta.get("reconciled"),
        "no_invalid_exposure_during": no_exposure_during,
        "no_invalid_exposure_after": no_exposure_after,
        "unintended_duplicate_effects": sum(max(0, c - 1) for c in mult.values()),
        "serving_rows": len(serving),
        "failure_injected": meta.get("failure_injected", False),
    }
    checks = {
        "detection_matches": sorted(detected) == exp["expected_detected_invalid_case_ids"],
        "publication_matches": sorted(published) == exp["expected_published_event_ids"],
        "quarantine_matches": sorted(quarantined) == exp["expected_quarantined_case_ids"],
        "final_values_match": final_values == exp["expected_final_values"],
        "multiplicity_match": mult_d == exp["expected_multiplicity"],
        "batch_rejection_matches": observed["batch_rejected"] == exp["expected_batch_rejected"],
        "visibility_matches": observed["serving_visibility_final"] == exp["expected_serving_visibility_final"],
        "reconciliation_matches": observed["reconciled"] == exp["expected_reconciled"],
        "no_exposure_during_matches": no_exposure_during == exp["expected_no_invalid_exposure_during"],
        "no_exposure_after_matches": no_exposure_after == exp["expected_no_invalid_exposure_after"],
        "no_unintended_duplicates": observed["unintended_duplicate_effects"] == 0,
    }
    return {"scenario": scenario, "configuration": config_name,
            "expected": exp, "observed": observed, "checks": checks,
            "all_checks_pass": all(checks.values())}


# ---------------------------------------------------------------------------
# phases
# ---------------------------------------------------------------------------
def phase_smoke():
    cases = load_supplied_fixture()[:20]
    ids = {c["case_id"] for c in cases}
    oracle_lines = [o for o in read_jsonl(KIT / "fixtures" / "oracle.jsonl") if o["case_id"] in ids]
    op = ORACLE / "smoke_oracle.jsonl"
    write_jsonl(op, oracle_lines)
    results = []
    for impl, cfg in (("A0", C0), ("A1", C0), ("A1", C1), ("A1", C2)):
        results.append(run_one(f"smoke-{impl}-{cfg.name}", cases, cfg, impl, op))
    # Expected outcomes for the smoke test are derived from the independent
    # oracle's declared structural/semantic labels, not from any run output.
    expected_scored = {
        "A0-C0": kit_score.score({c["case_id"]: c for c in oracle_lines},
                                 {c["case_id"]: {"detected_invalid": False, "published_validated": True} for c in oracle_lines}),
        "A1-C0": kit_score.score({c["case_id"]: c for c in oracle_lines},
                                 {c["case_id"]: {"detected_invalid": False, "published_validated": True} for c in oracle_lines}),
        "A1-C1": kit_score.score({c["case_id"]: c for c in oracle_lines},
                                 {c["case_id"]: {"detected_invalid": not c["expected_structural_valid"],
                                                 "published_validated": c["expected_structural_valid"]} for c in oracle_lines}),
        "A1-C2": kit_score.score({c["case_id"]: c for c in oracle_lines},
                                 {c["case_id"]: {"detected_invalid": not c["expected_valid"],
                                                 "published_validated": c["expected_valid"]} for c in oracle_lines}),
    }
    checks = []
    for r in results:
        key = f"{r['implementation']}-{r['configuration']}"
        f1s = [v["f1"] for v in r["evaluation"]["interfaces"].values()]
        exp = expected_scored[key]["f1"]
        checks.append({"key": key, "expected": exp, "observed_f1": f1s,
                       "pass": all(f == exp for f in f1s)})
    doc = {"phase": "smoke", "generated_at": utc_now(), "case_count": len(cases),
           "checks": checks, "success": all(c["pass"] for c in checks),
           "runs": [r["run_id"] for r in results]}
    write_json(RESULTS / "smoke_test.json", doc)
    print(json.dumps({"phase": "smoke", "success": doc["success"]}, indent=2))
    return doc


def phase_diagnostic(reps=5):
    cases = load_supplied_fixture()
    op = ORACLE / "fixture_oracle.jsonl"
    if not op.exists():
        from oracle_build import build_fixture_oracle
        build_fixture_oracle()
    runs = []
    for rep in range(1, reps + 1):
        for impl, cfg in (("A0", C0), ("A1", C0), ("A1", C1), ("A1", C2)):
            runs.append(run_one(f"diag-r{rep}-{impl}-{cfg.name}", cases, cfg, impl, op))
    write_json(RESULTS / "diagnostic_runs.json", [
        {"run_id": r["run_id"], "implementation": r["implementation"],
         "configuration": r["configuration"], "meta": r["meta"]["resources"],
         "interfaces": r["evaluation"]["interfaces"]} for r in runs])
    print(json.dumps({"phase": "diagnostic", "runs": len(runs)}, indent=2))
    return runs


def phase_proportion(reps=5, n=5000):
    import oracle_build
    runs = []
    manifest_rows = []
    for proportion in (0.0, 0.001, 0.01, 0.05, 0.10):
        for rep in range(1, reps + 1):
            seed = 9000 + int(proportion * 10000) + rep
            cases, meta = generate_proportion(seed, n, proportion)
            case_file = RESULTS / "workloads" / f"prop_{seed}_inputs.jsonl"
            write_jsonl(case_file, cases)
            op, gen_meta = oracle_build.build_proportion_oracle(seed, n, proportion)
            manifest_rows.append({"seed": seed, "proportion": proportion,
                                  "inputs_sha256": sha256_file(case_file),
                                  "oracle_sha256": sha256_file(op), **gen_meta})
            for cfg in (C0, C1, C2):
                runs.append(run_one(f"prop-{int(proportion*1000)}-r{rep}-{cfg.name}",
                                    cases, cfg, "A1", op))
    write_json(RESULTS / "proportion_workload_manifest.json", manifest_rows)
    write_json(RESULTS / "proportion_runs.json", [
        {"run_id": r["run_id"], "configuration": r["configuration"],
         "meta": r["meta"]["resources"], "interfaces": r["evaluation"]["interfaces"]}
        for r in runs])
    print(json.dumps({"phase": "proportion", "runs": len(runs)}, indent=2))
    return runs


def phase_scenarios():
    import oracle_build
    paths = persist_scenario_workloads(RESULTS / "scenarios")
    oracle_build.build_scenario_oracle()
    scenario_cases = {}
    for name, d in paths.items():
        scenario_cases[name] = read_jsonl(Path(d) / "inputs.jsonl")
    runs = []
    for name, cases in scenario_cases.items():
        runs.append(run_one(f"scn-{name}-C2", cases, C2, "A1",
                            ORACLE / "scenarios_oracle.json",
                            options=read_json(Path(paths[name]) / "scenario_meta.json")["options"],
                            scenario=name))
        if name in ("dataset_level_integrity_violation", "mixed_valid_invalid", "duplicate_event_identity"):
            for cfg in (Q0, Q1):
                runs.append(run_one(f"scn-{name}-{cfg.name}", cases, cfg, "A1",
                                    ORACLE / "scenarios_oracle.json", scenario=name))
    write_json(RESULTS / "scenario_runs.json", [
        {"run_id": r["run_id"], "configuration": r["configuration"], "scenario": r["scenario"],
         "all_checks_pass": r["evaluation"]["all_checks_pass"],
         "expected": r["evaluation"]["expected"], "observed": r["evaluation"]["observed"],
         "checks": r["evaluation"]["checks"]} for r in runs])
    print(json.dumps({"phase": "scenarios", "runs": len(runs),
                      "passed": sum(1 for r in runs if r["evaluation"]["all_checks_pass"])}, indent=2))
    return runs


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--phase", choices=["smoke", "diagnostic", "proportion", "scenarios", "all"], default="all")
    p.add_argument("--reps", type=int, default=5)
    p.add_argument("--proportion-count", type=int, default=5000)
    a = p.parse_args()
    _prepare_dirs()
    if a.phase in ("smoke", "all"):
        phase_smoke()
    if a.phase in ("diagnostic", "all"):
        phase_diagnostic(a.reps)
    if a.phase in ("proportion", "all"):
        phase_proportion(a.reps, a.proportion_count)
    if a.phase in ("scenarios", "all"):
        phase_scenarios()


if __name__ == "__main__":
    main()
