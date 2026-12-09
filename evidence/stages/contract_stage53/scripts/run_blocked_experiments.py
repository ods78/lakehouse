#!/usr/bin/env python3
"""Emit honest blocked/result artifacts for Stage 5.3.A.

The supplied fixture (inputs.jsonl, oracle.jsonl, score.py) is absent. This
script does NOT invent pilot runs, timings, scores, visibility decisions or
quarantine outcomes. It records each scenario as blocked with null metrics.
"""
import hashlib
import json
import pathlib
import shlex
import subprocess
import sys

def _repo_root(p):
    for parent in p.parents:
        if (parent / "docker-compose.yml").exists():
            return parent
    return p.parents[4]


ROOT = _repo_root(pathlib.Path(__file__).resolve())
STAGE = ROOT / "evidence" / "stages" / "contract_stage53"
RES = STAGE / "results"
SCORING = STAGE / "scoring"
OBS = RES / "observations"
for d in (RES, SCORING, OBS):
    d.mkdir(parents=True, exist_ok=True)

inspection = json.loads((RES / "enforcement_inspection.json").read_text())
fixture = inspection["fixture"]
available = fixture["status"] == "available"


def write(name, obj):
    path = RES / name
    path.write_text(json.dumps(obj, indent=2) + "\n")
    print("wrote", path)


blocked_reason = ("Supplied contract_benchmark_kit not present: inputs.jsonl, oracle.jsonl "
                  "and score.py were not found on the filesystem.")

# --- fixture status record (used as an honest artifact hash source) ----------
fixture_status = {
    "status": fixture["status"],
    "reason": blocked_reason,
    "inputs_manifest_sha256": None,
    "note": "No dataset manifest hash can be produced without the input fixture.",
}
write("fixture-status.json", fixture_status)

# --- C0/C1/C2 ---------------------------------------------------------------
configs = []
for cfg, label in (
    ("C0", "mandatory decoding constraints only"),
    ("C1", "structural validation"),
    ("C2", "structural and semantic validation"),
):
    configs.append({
        "configuration": cfg,
        "label": label,
        "status": "blocked" if not available else "not_executed",
        "pilot_repetitions": 0,
        "expected_pilot_repetitions": 5,
        "input_manifest_sha256": fixture["inputs_manifest_sha256"],
        "validation_decisions": [],
        "analytical_visibility": [],
        "metrics": None,
        "reason": blocked_reason if not available else "runner requires explicit fixture path",
    })
write("contract_validation_results.json", {
    "status": "blocked",
    "observation_interval_utc": inspection["observation_interval_utc"],
    "input_fixture": fixture,
    "configurations": configs,
    "actual_enforcement": inspection["classifications"],
    "summary": inspection["summary"],
    "no_fabrication_statement": "No pilot repetition, score, or visibility decision was recorded because the fixture was unavailable.",
})

# --- quarantine / replay ----------------------------------------------------
scenarios = [
    "mixed_valid_invalid", "duplicate_event_identity", "referential_integrity_failure",
    "dataset_level_integrity_failure", "compatible_schema_evolution",
    "incompatible_schema_evolution", "corrected_event_replay",
]
qrows = []
for name in scenarios:
    qrows.append({
        "scenario": name,
        "status": "blocked",
        "pilot_repetitions": 0,
        "metrics": {
            "valid_data_continuity": None,
            "quarantine_completeness": None,
            "incorrect_quarantine": None,
            "replay_correctness": None,
            "unintended_duplicate_effects": None,
        },
        "reason": blocked_reason,
    })
write("quarantine_replay_results.json", {
    "status": "blocked",
    "fixture_generator_coverage": "basic record-level cases only (per task); extended scenarios require explicit extension",
    "scenarios": qrows,
    "comparison": {
        "whole_batch_rejection": "not_executed",
        "selective_quarantine": "not_implemented_in_deployed_architecture",
        "note": "See quarantine_routing classification in enforcement_inspection.json.",
    },
})

# --- publication boundary ---------------------------------------------------
direct = next(f for f in inspection["classifications"] if f["item"] == "direct_kafka_to_clickhouse")
write("publication_boundary_results.json", {
    "status": "not_implemented_no_observation",
    "direct_kafka_to_clickhouse": direct,
    "invalid_record_visibility_during_ingestion": None,
    "invalid_record_visibility_after_processing": None,
    "interfaces": {
        "clickhouse": {"observed": False, "reason": "no Kafka-engine table present; no fixture run"},
        "iceberg": {"observed": False, "reason": "no controlled input run"},
        "trino": {"observed": False, "reason": "no controlled input run"},
        "starrocks": {"observed": False, "reason": "no Iceberg external catalog and no controlled input run"},
    },
    "note": "Absence from a final table is not treated as proof that a record was never exposed.",
})

# --- per-run observations ---------------------------------------------------
for cfg in ("C0", "C1", "C2"):
    p = OBS / ("%s_pilot_observations.jsonl" % cfg)
    p.write_text("")  # zero records: no run was executed

# --- per-interface scoring --------------------------------------------------
for interface in ("clickhouse", "iceberg", "trino", "starrocks"):
    (SCORING / ("%s_scores.json" % interface)).write_text(json.dumps({
        "interface": interface,
        "status": "blocked",
        "runs": [],
        "metrics": None,
        "reason": blocked_reason,
    }, indent=2) + "\n")
    print("wrote", SCORING / ("%s_scores.json" % interface))

# --- raw timing records -----------------------------------------------------
start, end = inspection["observation_interval_utc"]["start"], inspection["observation_interval_utc"]["end"]
import datetime
a = datetime.datetime.fromisoformat(start)
b = datetime.datetime.fromisoformat(end)
write("inspection_timings.json", {
    "inspection_wall_seconds": round((b - a).total_seconds(), 3),
    "start": start, "end": end,
    "experiment_run_timings": None,
    "note": "Only the read-only inspection was timed; no C0/C1/C2 or scenario run occurred.",
})

print("fixture availability:", fixture["status"])
sys.exit(0)
