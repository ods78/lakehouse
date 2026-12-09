#!/usr/bin/env python3
"""Automated tests for the LakeHouse research evidence kit.

Run:  python3 tests/test_kit.py
Writes: tests/test_results.json
"""
import copy
import hashlib
import importlib.util
import json
import pathlib
import subprocess
import sys
import tempfile
import unittest

KIT = pathlib.Path(__file__).resolve().parents[1]


def load_module(name, path):
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


V = load_module("lh_validate", KIT / "validate.py")


def current():
    return json.loads((KIT / "environment.current.json").read_text())


def schema():
    return json.loads((KIT / "environment.schema.json").read_text())


def registry():
    return json.loads((KIT / "manifest_registry.json").read_text())


def run_validator(manifest, tmp, levels="123"):
    path = pathlib.Path(tmp) / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2) + "\n")
    return V.validate(path, KIT / "environment.schema.json", KIT / "manifest_registry.json", KIT, set(levels))


class KitTests(unittest.TestCase):
    def test_01_preserved_manifests_byte_for_byte(self):
        baseline = json.loads((KIT / "preserved_hashes.json").read_text())["files"]
        for name, expected in baseline.items():
            actual = hashlib.sha256((KIT / name).read_bytes()).hexdigest()
            self.assertEqual(actual, expected, "%s changed" % name)

    def test_02_structural_completeness_passes(self):
        r = run_validator(current(), tempfile.mkdtemp(), "1")
        self.assertTrue(r["levels"]["1_structural"]["passed"])

    def test_03_missing_required_field_fails_structure(self):
        m = current()
        del m["workload"]["dataset_manifest_sha256"]
        r = run_validator(m, tempfile.mkdtemp(), "1")
        self.assertFalse(r["levels"]["1_structural"]["passed"])
        self.assertTrue(any("dataset_manifest_sha256" in e["path"] or "dataset_manifest_sha256" in e["message"]
                            for e in r["levels"]["1_structural"]["errors"]))

    def test_04_invalid_type_fails_structure(self):
        m = current()
        m["hosts"][0]["observed_hardware"]["logical_cpus_visible"] = "thirty-two"
        r = run_validator(m, tempfile.mkdtemp(), "1")
        self.assertFalse(r["levels"]["1_structural"]["passed"])

    def test_05_incorrect_hash_fails_integrity(self):
        m = current()
        m["artifact_hashes"][0]["sha256"] = "0" * 64
        r = run_validator(m, tempfile.mkdtemp(), "2")
        self.assertFalse(r["levels"]["2_integrity"]["passed"])
        self.assertTrue(any(c["status"] == "failed" and "artifact" in c["check"]
                            for c in r["levels"]["2_integrity"]["checks"]))

    def test_06_inventory_unknowns_are_accepted(self):
        m = current()
        self.assertEqual(m["network"]["bandwidth_bps"], "not_measured")
        self.assertEqual(m["workload"]["cache_policy"], "not_verified")
        r = run_validator(m, tempfile.mkdtemp(), "123")
        self.assertTrue(r["levels"]["1_structural"]["passed"])
        self.assertTrue(r["levels"]["2_integrity"]["passed"])
        self.assertEqual(r["levels"]["3_readiness"]["status"], "not_applicable")

    def test_07_unknown_measurement_fails_experiment_readiness(self):
        m = copy.deepcopy(current())
        m["manifest_class"] = "prospective_experiment"
        m["classification"]["class"] = "prospective_experiment"
        m["experimental_protocol"] = {"name": "test protocol"}
        m["experimental_resource_budget"] = {
            "status": "enforced", "cpu_cores": 8, "memory_bytes": 17179869184,
            "persistent_storage_bytes": 100000000000,
            "shared_services_accounting": "dedicated budget",
        }
        m["baseline"] = "not_specified"
        m["network"]["bandwidth_bps"] = "not_measured"
        r = run_validator(m, tempfile.mkdtemp(), "3")
        self.assertEqual(r["classification"]["manifest_class"], "prospective_experiment")
        self.assertEqual(r["levels"]["3_readiness"]["status"], "not_ready")
        self.assertTrue(any("essential" in x or "unknown" in x for x in r["levels"]["3_readiness"]["reasons"]))

    def test_08_host_capacity_not_enforced_budget(self):
        m = current()
        cap = m["hosts"][0]["host_capacity"]
        m["experimental_resource_budget"].update({
            "status": "enforced",
            "cpu_cores": cap["logical_cpus_visible"],
            "memory_bytes": cap["memory_bytes_reported"],
            "persistent_storage_bytes": cap["persistent_storage_bytes"],
        })
        r = run_validator(m, tempfile.mkdtemp(), "2")
        self.assertFalse(r["levels"]["2_integrity"]["passed"])
        self.assertTrue(any("host capacity assigned as budget" in c["detail"]
                            for c in r["levels"]["2_integrity"]["checks"]))

    def test_09_historical_manifest_classification(self):
        r = V.validate(KIT / "environment.partial.json", KIT / "environment.schema.json",
                       KIT / "manifest_registry.json", KIT, {"1", "2", "3"})
        self.assertEqual(r["classification"]["manifest_class"], "historical_benchmark")
        self.assertEqual(r["levels"]["1_structural"]["status"], "not_applicable_legacy")
        self.assertEqual(r["levels"]["3_readiness"]["status"], "historical_reference_only")
        self.assertTrue(r["levels"]["2_integrity"]["passed"])
        src = json.loads((KIT / "environment.partial.json").read_text())
        self.assertIs(src["historical_environment_verified"], False)

    def test_10_http_round_trip_provenance_preserved(self):
        m = current()
        self.assertNotIn("measured_rtt_ms", m["network"])
        self.assertEqual(m["network"]["http_app_round_trip_ms"], 5.33)
        prov = m["network"]["http_app_round_trip_provenance"]
        self.assertEqual(prov["unit"], "ms")
        self.assertEqual(len(prov["samples_s"]), 3)
        evidence = json.loads((KIT / "evidence/current-env-01/http-app-roundtrip.json").read_text())
        self.assertAlmostEqual(sum(evidence["samples_s"]) / 3 * 1000, 5.33, places=1)

    def test_11_current_manifest_reconstructible(self):
        with tempfile.TemporaryDirectory() as td:
            out = pathlib.Path(td) / "rebuilt.json"
            proc = subprocess.run([
                sys.executable, str(KIT / "build_current_manifest.py"),
                "--evidence-dir", str(KIT / "evidence/current-env-01"),
                "--inventory", str(KIT / "evidence/current-env-01/container-inventory.json"),
                "--output", str(out),
                "--capture-date", current()["capture_date_utc"],
            ], capture_output=True, text=True, timeout=120)
            self.assertEqual(proc.returncode, 0, proc.stderr)
            self.assertEqual(json.loads(out.read_text()), current())

    def test_12_no_benchmark_participation_claim(self):
        m = current()
        self.assertTrue(all(s["original_benchmark_participation"] == "not_established" for s in m["services"]))
        self.assertFalse(m["historical_environment_verified"])

    def test_13_no_secrets_in_manifest_or_evidence(self):
        files = [KIT / "environment.current.json", KIT / "manifest_registry.json"] + sorted(
            (KIT / "evidence/current-env-01").glob("*.json"))
        patterns = [
            "BEGIN " + "PRIVATE KEY", "AKIA", "CEPH_SECRET_ACCESS_KEY=", "MSSQL_SA_PASSWORD=",
        ]
        for f in files:
            text = f.read_text(errors="replace")
            for pat in patterns[1:]:
                self.assertNotIn(pat, text, "%s contains %s" % (f.name, pat))

    def test_14_rendered_configs_excluded_from_manifest(self):
        m = current()
        refs = [a["file"] for a in m["artifact_hashes"]]
        for forbidden in ("storage/clickhouse/config.d/storage.xml",
                          "serving/trino/etc/catalog/lakehouse.properties"):
            self.assertNotIn(forbidden, refs)


class ResultCollector(unittest.TextTestResult):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.records = []

    def addSuccess(self, test):
        super().addSuccess(test)
        self.records.append({"test": test.id().split(".")[-1], "status": "PASS", "detail": ""})

    def addFailure(self, test, err):
        super().addFailure(test, err)
        self.records.append({"test": test.id().split(".")[-1], "status": "FAIL", "detail": str(err[1])})

    def addError(self, test, err):
        super().addError(test, err)
        self.records.append({"test": test.id().split(".")[-1], "status": "ERROR", "detail": str(err[1])})


def main():
    suite = unittest.defaultTestLoader.loadTestsFromTestCase(KitTests)
    result = unittest.TextTestRunner(verbosity=2, resultclass=ResultCollector).run(suite)
    out = KIT / "tests" / "test_results.json"
    out.write_text(json.dumps({
        "generated_at": __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
        "total": result.testsRun,
        "passed": sum(1 for r in result.records if r["status"] == "PASS"),
        "failed": sum(1 for r in result.records if r["status"] in ("FAIL", "ERROR")),
        "results": result.records,
    }, indent=2) + "\n")
    print("wrote %s" % out)
    return 0 if result.wasSuccessful() else 1


if __name__ == "__main__":
    sys.exit(main())
