"""Artifact checks for Stage 5.4.C (no service calls)."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Stage54CChecks(unittest.TestCase):
    def test_required_artifacts(self):
        names = ["prototype_dependency_manifest.json", "kafka_offset_verification_results.json",
                 "cleanup_verification_results.json", "dataset_integrity_supplement.json",
                 "publication_state_machine_results.json", "live_reconciliation_results.json",
                 "live_visibility_results.json", "live_retention_results.json",
                 "recoverability_verification_results.json", "environment.correctness.json",
                 "EXPERIMENT_REPORT.md", "REPRODUCIBILITY.md", "LIMITATIONS.md",
                 "STAGE_5_4_C_INTEGRATED_REPORT.md", "SHA256SUMS"]
        for n in names:
            self.assertTrue((ROOT / n).exists(), n)

    def test_contract_deps_included(self):
        for n in ("contract.py", "contract_specification.json"):
            self.assertTrue((ROOT / "contract_deps" / n).exists(), n)

    def test_verification_counts(self):
        d = json.loads((ROOT / "results" / "verification_stage54c.json").read_text())
        self.assertEqual(len(d["checks"]["passed"]), 17)
        self.assertEqual(len(d["checks"]["failed"]), 0)

    def test_no_failed_cleanup(self):
        d = json.loads((ROOT / "cleanup_verification_results.json").read_text())
        self.assertEqual(d["total_unresolved_failures"], 0)

    def test_visibility_reader_identity_honest(self):
        d = json.loads((ROOT / "live_visibility_results.json").read_text())
        self.assertEqual(d["reader_identity"], "lakehouse-dq")
        self.assertTrue(d["observations"])
