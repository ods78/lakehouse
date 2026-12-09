"""Artifact checks for Stage 5.4.D (no service calls)."""
import json
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class Stage54DChecks(unittest.TestCase):
    def test_required_artifacts(self):
        names = ["live_interoperability_results.json", "shared_snapshot_verification.json",
                 "publication_correctness_supplement.json", "retention_reconstruction_results.json",
                 "environment.correctness.json", "EXPERIMENT_REPORT.md", "LIMITATIONS.md",
                 "REPRODUCIBILITY.md", "SHA256SUMS", "oracle/stage54d_oracle.json"]
        for n in names:
            self.assertTrue((ROOT / n).exists(), n)

    def test_spark_trino_all_match(self):
        d = json.loads((ROOT / "live_interoperability_results.json").read_text())
        self.assertTrue(all(s["all_match"] for s in d["states"].values()))

    def test_starrocks_unsupported_reported(self):
        d = json.loads((ROOT / "live_interoperability_results.json").read_text())
        self.assertTrue(all(s["starrocks"]["status"] == "unsupported" for s in d["states"].values()))

    def test_supplement_and_reconstruction(self):
        b = json.loads((ROOT / "publication_correctness_supplement.json").read_text())
        c = json.loads((ROOT / "retention_reconstruction_results.json").read_text())
        self.assertEqual(b["summary"]["failed"], 0)
        self.assertTrue(c["result"]["rebuilt_matches_persistent"])
