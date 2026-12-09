"""Independent expected-outcome oracle builder.

This module lives outside the implementation under test. It derives expected
outcomes from how each workload was constructed, never from runtime output of
impl_a0.py / impl_a1.py / contract.py. The implementation never imports this
module.
"""
import json
import shutil
from pathlib import Path

from common import sha256_file, write_json, write_jsonl
from workloads import KIT_FIXTURES, generate_proportion, generate_scenarios

BASE = Path(__file__).resolve().parent


def build_fixture_oracle():
    src = KIT_FIXTURES / "oracle.jsonl"
    dst = BASE / "oracle" / "fixture_oracle.jsonl"
    shutil.copyfile(src, dst)
    return {"path": str(dst), "source": str(src), "sha256": sha256_file(dst),
            "note": "verbatim copy of the supplied independent oracle; not read by the implementation"}


def build_proportion_oracle(seed, n, proportion):
    cases, meta = generate_proportion(seed, n, proportion)
    path = BASE / "oracle" / f"proportion_{seed}.jsonl"
    recs = []
    for c in cases:
        kind = c["kind"]
        recs.append({
            "case_id": c["case_id"], "event_id": c["event_id"], "category": kind,
            "expected_valid": kind == "valid",
            "expected_structural_valid": kind not in ("missing", "wrong_type"),
        })
    write_jsonl(path, recs)
    return path, meta


def _sc(name, description, detected, published, quarantined, final, mult,
        batch_rejected=False, replay_correct=True, visibility=True,
        reconciled=True, no_exposure_during=True, no_exposure_after=True,
        by_configuration=None):
    d = {
        "scenario": name, "description": description,
        "expected_detected_invalid_case_ids": sorted(detected),
        "expected_published_event_ids": sorted(published),
        "expected_quarantined_case_ids": sorted(quarantined),
        "expected_final_values": final,
        "expected_multiplicity": mult,
        "expected_batch_rejected": batch_rejected,
        "expected_replay_correct": replay_correct,
        "expected_serving_visibility_final": visibility,
        "expected_reconciled": reconciled,
        "expected_no_invalid_exposure_during": no_exposure_during,
        "expected_no_invalid_exposure_after": no_exposure_after,
    }
    if by_configuration:
        d["by_configuration"] = by_configuration
    return d


def build_scenario_oracle():
    scenarios = generate_scenarios()
    o = {}
    o["compatible_schema_evolution"] = _sc(
        "compatible_schema_evolution", scenarios["compatible_schema_evolution"]["description"],
        [], ["e900001", "e900002"], [], {"e900001": 100, "e900002": 200}, {"e900001": 1, "e900002": 1})
    o["incompatible_schema_evolution"] = _sc(
        "incompatible_schema_evolution", scenarios["incompatible_schema_evolution"]["description"],
        ["sc02a", "sc02b"], [], ["sc02a", "sc02b"], {}, {})
    o["duplicate_event_identity"] = _sc(
        "duplicate_event_identity", scenarios["duplicate_event_identity"]["description"],
        ["sc03a"], ["e900005", "e900006"], ["sc03a"], {"e900005": 200, "e900006": 300},
        {"e900005": 1, "e900006": 1},
        by_configuration={
            "Q0": {
                "expected_detected_invalid_case_ids": [],
                "expected_published_event_ids": [],
                "expected_quarantined_case_ids": ["sc03a", "sc03b", "sc03c", "sc03d"],
                "expected_final_values": {}, "expected_multiplicity": {},
                "expected_batch_rejected": True,
            }
        })
    o["referential_integrity_violation"] = _sc(
        "referential_integrity_violation", scenarios["referential_integrity_violation"]["description"],
        ["sc04b"], ["e900007"], ["sc04b"], {"e900007": 100}, {"e900007": 1})
    o["dataset_level_integrity_violation"] = _sc(
        "dataset_level_integrity_violation", scenarios["dataset_level_integrity_violation"]["description"],
        ["sc05a", "sc05b"], ["e900011"], ["sc05a", "sc05b"], {"e900011": 300}, {"e900011": 1},
        by_configuration={
            "Q0": {
                "expected_detected_invalid_case_ids": [],
                "expected_published_event_ids": [],
                "expected_quarantined_case_ids": ["sc05a", "sc05b", "sc05c"],
                "expected_final_values": {}, "expected_multiplicity": {},
                "expected_batch_rejected": True,
                "note": "Whole-batch rejection suppresses valid publication without classifying valid rows individually.",
            }
        })
    o["mixed_valid_invalid"] = _sc(
        "mixed_valid_invalid", scenarios["mixed_valid_invalid"]["description"],
        ["sc06b", "sc06c", "sc06d", "sc06e"], ["e900012"],
        ["sc06b", "sc06c", "sc06d", "sc06e"], {"e900012": 100}, {"e900012": 1},
        by_configuration={
            "Q0": {
                "expected_detected_invalid_case_ids": [],
                "expected_published_event_ids": [],
                "expected_quarantined_case_ids": ["sc06a", "sc06b", "sc06c", "sc06d", "sc06e"],
                "expected_final_values": {}, "expected_multiplicity": {},
                "expected_batch_rejected": True,
            }
        })
    o["corrected_event_replay"] = _sc(
        "corrected_event_replay", scenarios["corrected_event_replay"]["description"],
        [], ["e900017"], [], {"e900017": 175}, {"e900017": 1})
    o["repeated_replay"] = _sc(
        "repeated_replay", scenarios["repeated_replay"]["description"],
        [], ["e900018"], [], {"e900018": 250}, {"e900018": 1})
    o["delayed_publication"] = _sc(
        "delayed_publication", scenarios["delayed_publication"]["description"],
        [], ["e900019", "e900020"], [], {"e900019": 100, "e900020": 200}, {"e900019": 1, "e900020": 1})
    o["failure_between_persistent_and_serving_writes"] = _sc(
        "failure_between_persistent_and_serving_writes",
        scenarios["failure_between_persistent_and_serving_writes"]["description"],
        [], ["e900021", "e900022"], [], {"e900021": 100, "e900022": 200}, {"e900021": 1, "e900022": 1})

    path = BASE / "oracle" / "scenarios_oracle.json"
    write_json(path, {
        "generated_by": "oracle_build.py (independent of implementation)",
        "predeclared_before_execution": True,
        "scenarios": o,
    })
    return path


def main():
    out = {"fixture": str(build_fixture_oracle()), "scenarios": str(build_scenario_oracle())}
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    main()
