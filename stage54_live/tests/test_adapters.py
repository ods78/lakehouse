"""Local validation of Stage 5.4.A artifacts (does not contact services)."""
import json
import unittest
from pathlib import Path

BASE = Path(__file__).resolve().parents[1]


class ArtifactChecks(unittest.TestCase):
    def test_required_artifacts(self):
        for name in ("live_adapter_manifest.json", "environment.correctness.json",
                     "INTEGRATION_REPORT.md", "LIMITATIONS.md", "SHA256SUMS"):
            self.assertTrue((BASE / name).exists(), name)
        for name in ("service_smoke_results.json", "registry_validation_results.json",
                     "package_scan.json"):
            self.assertTrue((BASE / "results" / name).exists(), name)

    def test_all_eight_tests_recorded(self):
        d = json.loads((BASE / "results" / "service_smoke_results.json").read_text())
        self.assertEqual(set(d["summary"]), {f"SM-{i:02d}" for i in range(1, 9)})
        self.assertTrue(all(v in ("passed", "failed", "blocked", "unsupported")
                            for v in d["summary"].values()))

    def test_unsupported_not_reported_as_pass(self):
        d = json.loads((BASE / "results" / "service_smoke_results.json").read_text())
        sr = next(t for t in d["tests"] if t["test_id"] == "SM-08")
        self.assertEqual(sr["status"], "unsupported")

    def test_registry_result_present(self):
        d = json.loads((BASE / "results" / "registry_validation_results.json").read_text())
        self.assertEqual(d["adapter_result"]["test_id"], "SM-02")

    def test_no_secret_literals_in_results(self):
        for p in (BASE / "results").rglob("*.json"):
            text = p.read_text()
            self.assertNotIn("CLICKHOUSE_PASSWORD=", text)
            self.assertNotIn("CEPH_SECRET_ACCESS_KEY=", text)


if __name__ == "__main__":
    unittest.main()
