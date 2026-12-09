"""Stage 5.4.B orchestrator: live contract validation, quarantine, replay, analytical checks."""
import json
import sys
import time
from collections import Counter
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
sys.path.insert(0, str(BASE))
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT.parent / "contract_stage53b"))

from common import sha256_file, utc_now, write_json, write_jsonl  # noqa: E402
from config import REPO, run_id  # noqa: E402
from contract_validation.adapters import (cleanup, ceph_verify, ensure_bucket, produce,  # noqa: E402
                                           run_spark, serving_write, trino_verify)
from contract_validation.oracle import (diagnostic_expected, integrity_expected,  # noqa: E402
                                         replay_expected, write_oracles)
from contract_validation.workloads import all_cases_for, replay_phase  # noqa: E402

RESULTS = ROOT / "results"
RAW = RESULTS / "raw"


def _cases_index(cases):
    return {c["case_id"]: c for c in cases}


def _expected_values(accepted_ids, cases):
    ci = _cases_index(cases)
    def _int(v):
        try:
            return int(v)
        except (TypeError, ValueError):
            return 0
    return {ci[k]["event_id"]: _int(ci[k].get("amount_cents")) for k in accepted_ids}


def _norm(rows):
    return sorted(tuple(r[:7]) for r in rows)


def _int_helper(v):
    try:
        return int(v)
    except (TypeError, ValueError):
        return 0


def run_group(name, config, group, cases, phases=None):
    rid = run_id()
    raw_dir = RAW / rid
    raw_dir.mkdir(parents=True, exist_ok=True)
    topic = f"stage54b.{rid}.events"
    ns = f"s54b_{rid}_{config}".lower()
    bucket, fs = ensure_bucket(rid)
    phase_list = phases or [None]
    write_jsonl(raw_dir / "inputs.jsonl", cases)
    write_json(raw_dir / "input_hashes.json", {"inputs_sha256": sha256_file(raw_dir / "inputs.jsonl")})

    expected = None
    if group == "diagnostic":
        expected = diagnostic_expected()[config]
    elif group == "integrity":
        expected = integrity_expected()[config]
    elif group == "replay":
        expected = replay_expected()

    outcomes = []
    for phase in phase_list:
        phase_cases = replay_phase(phase) if phase else cases
        kafka = produce(topic, phase_cases)
        write_json(raw_dir / f"kafka_{phase or 'main'}.json", kafka)
        marker = run_spark(rid, ns, topic, bucket, config, group, phase or "main")
        write_json(raw_dir / f"spark_{phase or 'main'}.json", marker)
        serving = serving_write(marker["accepted_rows"], rid, config)
        write_json(raw_dir / f"serving_{phase or 'main'}.json", serving)
        trino = trino_verify(ns, marker["iceberg_count"])
        write_json(raw_dir / f"trino_{phase or 'main'}.json", trino)
        ceph = ceph_verify(bucket, fs, ns)
        write_json(raw_dir / f"ceph_{phase or 'main'}.json", ceph)

        if group == "replay":
            all_case_ids = set(expected["phase_cases"][phase])
        else:
            all_case_ids = set(_cases_index(cases))
        dispositions = marker["dispositions"]
        allowed = {"accepted", "quarantined", "rejected", "superseded", "unresolved"}
        accounted = set(dispositions.keys()) == all_case_ids and set(dispositions.values()) <= allowed
        iceberg_norm = _norm(marker["full_normalized_iceberg_output"])
        clickhouse_norm = _norm(serving["full_output"])
        trino_norm = _norm(trino["rows"])
        equal_outputs = iceberg_norm == clickhouse_norm == trino_norm

        if group == "replay":
            expected_values = expected["phase_final_values"][phase]
            expected_mult = {k: 1 for k in expected_values}
        else:
            expected_values = _expected_values(expected["accepted"], cases)
            expected_mult = expected.get("multiplicity", {})
        actual_values = {r[0]: int(r[3]) for r in trino["rows"]}
        actual_mult = dict(Counter(r[0] for r in trino["rows"]))
        ci = _cases_index(cases)
        expected_pairs = Counter((ci[k]["event_id"], _int_helper(ci[k].get("amount_cents")))
                                 for k in expected["accepted"]) if group != "replay" else Counter(
                                     (k, v) for k, v in expected_values.items())
        actual_pairs = Counter((r[0], int(r[3])) for r in trino["rows"])
        values_ok = expected_pairs == actual_pairs and all(
            actual_mult.get(k, 0) == v for k, v in expected_mult.items())
        expected_states = {}
        if group == "replay":
            if phase in expected.get("phase_expected_states", {}):
                expected_states.update(expected["phase_expected_states"][phase])
            else:
                for cid in all_case_ids:
                    dec = expected["replay_decisions"][cid]
                    expected_states[cid] = ("quarantined" if "rejected" in dec else
                                            "superseded" if "ignored" in dec or "superseded" in dec else "accepted")
        else:
            for cid in expected["accepted"]:
                expected_states[cid] = "accepted"
            for cid in expected["quarantined"]:
                expected_states[cid] = "rejected" if expected["batch_rejected"] else "quarantined"
            for cid in expected["superseded"]:
                expected_states[cid] = "superseded"
        states_ok = all(dispositions.get(k) == v for k, v in expected_states.items())
        snapshots_ok = bool(trino["snapshots"]) and len(marker["iceberg_snapshots"]) >= 4
        checks = {
            "all_cases_accounted": accounted,
            "dispositions_match_independent_oracle": states_ok,
            "iceberg_clickhouse_trino_outputs_identical": equal_outputs,
            "final_values_and_multiplicities_match": values_ok,
            "snapshots_recorded_in_spark_and_trino": snapshots_ok,
            "ceph_metadata_objects_verified": ceph["metadata_verified"],
            "kafka_partition_offset_captured": len(kafka["records"]) == len(phase_cases),
        }
        comp = {
            "run_id": rid, "group": group, "configuration": config, "phase": phase or "main",
            "expected": {"final_values": expected_values, "multiplicity": expected_mult,
                         "state_expectations": expected_states},
            "observed": {
                "dispositions": dispositions,
                "iceberg_rows": len(trino["rows"]), "clickhouse_rows": serving["rows_retrieved"],
                "trino_rows": len(trino["rows"]), "actual_values": actual_values,
                "actual_multiplicity": actual_mult,
                "iceberg_snapshots_spark": marker["iceberg_snapshots"],
                "iceberg_snapshots_trino": trino["snapshots"],
            },
            "checks": checks, "all_checks_pass": all(checks.values()),
            "timings_s": {
                **marker["timings_s"],
                "kafka_produce_consume": kafka["duration_s"],
                "serving_write_and_read": serving["duration_s"],
                "trino_query_verification": trino["duration_s"],
            },
        }
        write_json(raw_dir / f"comparison_{phase or 'main'}.json", comp)
        outcomes.append(comp)

    cleaned = cleanup(bucket, fs, ns, topic, rid, config)
    write_json(raw_dir / "cleanup.json", cleaned)
    return {"run_id": rid, "group": group, "configuration": config,
            "outcomes": outcomes, "cleanup": cleaned, "raw_dir": str(raw_dir.relative_to(ROOT))}


def main():
    for p in (RESULTS, RAW):
        p.mkdir(parents=True, exist_ok=True)
    oracle_path = write_oracles()
    write_json(RESULTS / "oracle_path.json", {"path": str(oracle_path.relative_to(ROOT)),
                                              "sha256": sha256_file(oracle_path)})
    runs = []
    for cfg in ("C0", "C1", "C2"):
        runs.append(run_group("diagnostic", cfg, "diagnostic", all_cases_for("diagnostic")))
    for cfg in ("Q0", "Q1"):
        runs.append(run_group("integrity", cfg, "integrity", all_cases_for("integrity")))
    runs.append(run_group("replay", "C2", "replay", all_cases_for("replay"),
                          phases=["initial", "corrections", "out_of_order", "invalid_correction"]))
    doc = {
        "generated_at": utc_now(), "phase": "stage54b", "runs": runs,
        "passed": sum(1 for r in runs for o in r["outcomes"] if o["all_checks_pass"]),
        "failed": sum(1 for r in runs for o in r["outcomes"] if not o["all_checks_pass"]),
    }
    write_json(RESULTS / "all_runs.json", doc)
    print(json.dumps({"runs": len(runs), "passed": doc["passed"], "failed": doc["failed"],
                      "run_ids": [r["run_id"] for r in runs]}, indent=2))


if __name__ == "__main__":
    main()
