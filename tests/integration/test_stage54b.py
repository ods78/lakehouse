"""Artifact checks for Stage 5.4.B (no live service calls)."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
MANIFESTS = ROOT / "evidence" / "manifests"
REPORTS = ROOT / "docs" / "reports"
STAGES = ROOT / "evidence" / "stages"


class Stage54BChecks(unittest.TestCase):
    def test_required_artifacts(self):
        paths = [
            MANIFESTS / "live_contract_validation_results.json",
            MANIFESTS / "live_quarantine_replay_results.json",
            MANIFESTS / "dataset_integrity_results.json",
            MANIFESTS / "analytical_correctness_results.json",
            MANIFESTS / "registry_runtime_integration_status.json",
            MANIFESTS / "environment.correctness.json",
            MANIFESTS / "environment.performance.json",
            REPORTS / "EXPERIMENT_REPORT.md",
            REPORTS / "REPRODUCIBILITY.md",
            REPORTS / "LIMITATIONS.md",
            ROOT / "evidence" / "SHA256SUMS",
        ]
        for p in paths:
            self.assertTrue(p.exists(), str(p))

    def test_all_outcomes_passed(self):
        outcomes = []
        runs = json.loads((ROOT / "evidence" / "results" / "all_runs.json").read_text())["runs"]
        for r in runs:
            outcomes.extend(r["outcomes"])
        self.assertEqual(len(outcomes), 9)
        self.assertTrue(all(o["all_checks_pass"] for o in outcomes))

    def test_oracle_independent(self):
        d = json.loads((STAGES / "contract_validation" / "oracle" / "live_stage54b_oracle.json").read_text())
        self.assertTrue(d["independent"] and d["predeclared_before_execution"])

    def test_no_runtime_registry_enforcement_claimed(self):
        d = json.loads((MANIFESTS / "registry_runtime_integration_status.json").read_text())
        self.assertFalse(d["runtime_registry_enforcement"])

    def test_full_outputs_present(self):
        d = json.loads((MANIFESTS / "analytical_correctness_results.json").read_text())
        self.assertTrue(all("full_normalized_iceberg_output" in r and
                            "full_normalized_clickhouse_output" in r for r in d["runs"]))


if __name__ == "__main__":
    unittest.main()
