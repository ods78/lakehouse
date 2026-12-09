"""Local harness checks for the Stage 5.3.B package (no live services)."""
import json
import unittest
from pathlib import Path

BASE = Path(__file__).resolve().parent
import sys
sys.path.insert(0, str(BASE))

from contract import C0, C1, C2, Contract  # noqa: E402

sys.path.insert(0, str(BASE.parent / "contract_benchmark_kit"))
from score import score as kit_score  # noqa: E402


class Checks(unittest.TestCase):
    def test_contract_has_required_sections(self):
        c = Contract().spec
        for key in ("dataset_id", "contract_version", "structural_schema", "compatibility",
                    "required_attributes", "numeric_constraints", "domain_constraints",
                    "referential_integrity", "dataset_constraints", "identity",
                    "violation_policy", "publication"):
            self.assertIn(key, c)

    def test_validation_distinguishes_structural_and_semantic(self):
        c = Contract()
        good = {"event_id": "e000001", "customer_id": 5, "amount_cents": 10}
        schema = {"fields": [{"field": "event_id", "type": "string"},
                             {"field": "customer_id", "type": "int32"},
                             {"field": "amount_cents", "type": "int64"}]}
        v1, d1 = c.validate_record(good, schema, C1)
        self.assertEqual(d1, "valid")
        v2, d2 = c.validate_record({k: good[k] for k in ("event_id", "customer_id")}, schema, C1)
        self.assertEqual(d2, "invalid")
        self.assertTrue(any(x["rule_id"] == "STRUCT_010" for x in v2))
        v3, d3 = c.validate_record({"event_id": "e000001", "customer_id": 101, "amount_cents": -1}, schema, C2)
        self.assertEqual(d3, "invalid")
        ids = {x["rule_id"] for x in v3}
        self.assertTrue({"NUM_001", "DOM_001", "REF_001"}.issubset(ids))

    def test_c0_detects_nothing(self):
        c = Contract()
        schema = {"fields": []}
        v, d = c.validate_record({"event_id": "bad", "customer_id": 999, "amount_cents": -5}, schema, C0)
        self.assertEqual(d, "valid")
        self.assertEqual(v, [])

    def test_smoke_passed(self):
        d = json.loads((BASE / "results" / "smoke_test.json").read_text())
        self.assertTrue(d["success"])

    def test_scenarios_all_passed(self):
        d = json.loads((BASE / "results" / "scenario_runs.json").read_text())
        self.assertTrue(all(r["all_checks_pass"] for r in d))

    def test_required_artifacts_present(self):
        required = ["implementation_a0_manifest.json", "implementation_a1_manifest.json",
                    "contract_specification.json", "contract_validation_results.json",
                    "quarantine_replay_results.json", "publication_boundary_results.json",
                    "validation_overhead_results.json", "cross_tier_consistency_results.json",
                    "ARCHITECTURE_DIFF.md", "EXPERIMENT_REPORT.md", "REPRODUCIBILITY.md",
                    "LIMITATIONS.md", "SHA256SUMS"]
        for name in required:
            self.assertTrue((BASE / name).exists(), name)


if __name__ == "__main__":
    unittest.main()
