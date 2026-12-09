#!/usr/bin/env python3
"""Validate LakeHouse research environment manifests.

Three independent levels are reported separately:
  1 structural completeness  - JSON Schema (required fields, types, units, enums)
  2 artifact integrity       - SHA-256 of packaged artifacts, references, evidence consistency,
                               budget usurpation, secret patterns
  3 experiment readiness     - only meaningful for prospective_experiment manifests

Usage:
  python3 validate.py environment.current.json [--level 1|2|3|all] [--json]
                        [--schema environment.schema.json] [--registry manifest_registry.json]
                        [--package-root .]
"""
import argparse
import hashlib
import json
import pathlib
import re
import sys

try:
    import jsonschema
except ImportError:  # pragma: no cover - environment check
    jsonschema = None

KIT = pathlib.Path(__file__).resolve().parent
HEX64 = re.compile(r"^[0-9a-f]{64}$")
UNKNOWN = {"not_measured", "not_verified", "not_specified", "unknown", "not_applicable", "not_established", "unlimited"}
SECRET_PATTERNS = [
    ("private key header", re.compile(r"BEGIN [A-Z ]*PRIVATE KEY")),
    ("aws access key id", re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b")),
    ("password assignment", re.compile(r"(?i)\b(password|secret|token|access_key)\s*=\s*\S+")),
    ("internal ipv4", re.compile(r"\b(10\.\d+\.\d+\.\d+|172\.(1[6-9]|2\d|3[01])\.\d+\.\d+|192\.168\.\d+\.\d+)\b")),
]


def sha256(path):
    return hashlib.sha256(pathlib.Path(path).read_bytes()).hexdigest()


def load(path):
    return json.loads(pathlib.Path(path).read_text())


def classify(manifest, registry, manifest_path):
    if not registry:
        return manifest.get("manifest_class", "unknown"), "manifest field"
    name = pathlib.Path(manifest_path).name
    entry = registry.get("entries", {}).get(name)
    if entry:
        return entry["manifest_class"], "registry entry for %s" % name
    return manifest.get("manifest_class", "unknown"), "manifest field"


def structural(manifest, schema, manifest_path):
    if manifest.get("schema_version") != 2:
        return {
            "status": "not_applicable_legacy",
            "passed": True,
            "errors": [],
            "note": ("Schema version %s is a preserved legacy/template manifest; it is classified "
                     "separately and is not rewritten or validated against schema v2."
                     % manifest.get("schema_version")),
        }
    if jsonschema is None:
        return {"status": "error", "passed": False, "errors": ["jsonschema module unavailable"]}
    validator = jsonschema.Draft202012Validator(schema)
    errors = []
    for e in validator.iter_errors(manifest):
        errors.append({"path": ".".join(str(x) for x in e.path) or "<root>", "message": e.message})
    return {
        "status": "passed" if not errors else "failed",
        "passed": not errors,
        "errors": errors,
        "note": "JSON Schema draft 2020-12 validation of required fields, types, units and evidence-status enums.",
    }


def integrity(manifest, package_root, manifest_class, manifest_path=None):
    checks = []

    def add(name, ok, detail):
        checks.append({"check": name, "status": "passed" if ok else "failed", "detail": detail})

    if manifest.get("schema_version") != 2:
        baseline_path = pathlib.Path(package_root) / "preserved_hashes.json"
        baseline = load(baseline_path).get("files", {}) if baseline_path.exists() else {}
        name = pathlib.Path(manifest_path).name if manifest_path else ""
        expected = baseline.get(name)
        actual = sha256(manifest_path) if manifest_path and pathlib.Path(manifest_path).is_file() else None
        add("legacy manifest preserved byte-for-byte", expected is not None and actual == expected,
            "sha256 match" if expected == actual else "expected %s, got %s" % (expected, actual))
        passed = all(c["status"] == "passed" for c in checks)
        return {"status": "passed" if passed else "failed", "passed": passed, "checks": checks,
                "note": "Legacy v1 manifests are not rewritten or checked against v2 artifact rules; only byte-for-byte preservation is verified."}

    artifacts = manifest.get("artifact_hashes", [])
    packaged = {a["file"]: a for a in artifacts if a.get("scope") == "packaged"}
    # 1. packaged artifact existence + hash
    for rel, art in sorted(packaged.items()):
        path = pathlib.Path(package_root) / rel
        safe = ".." not in pathlib.PurePosixPath(rel).parts and not pathlib.Path(rel).is_absolute()
        if not safe:
            add("artifact path %s" % rel, False, "unsafe path")
        elif not path.is_file():
            add("artifact %s" % rel, False, "missing packaged artifact")
        else:
            actual = sha256(path)
            add("artifact %s" % rel, actual == art["sha256"],
                "sha256 match" if actual == art["sha256"] else "expected %s, got %s" % (art["sha256"], actual))
    external = [a for a in artifacts if a.get("scope") == "external_reference"]
    if external:
        add("external references", True, "%d recorded but not packaged; hash format checked" % len(external))
        for a in external:
            add("external hash %s" % a["file"], bool(HEX64.match(str(a["sha256"]))), "hash format")

    # 2. host capture refs resolve to packaged artifacts
    aliases = set()
    for host in manifest.get("hosts", []):
        aliases.add(host.get("alias"))
        for ref in host.get("capture_refs", []):
            add("capture ref %s" % ref, ref in packaged, "resolves to packaged artifact" if ref in packaged else "unresolved")
    # 3. service host aliases resolve
    for i, svc in enumerate(manifest.get("services", [])):
        add("service[%d] host_alias %s" % (i, svc.get("host_alias")),
            svc.get("host_alias") in aliases, "host alias resolves" if svc.get("host_alias") in aliases else "unknown host alias")

    # 4. historical verification flag
    hv = manifest.get("historical_environment_verified")
    add("historical_environment_verified", hv is False,
        "false (no historical evidence supplied)" if hv is False else "must remain false without historical evidence")

    # 5. HTTP application round-trip terminology + provenance
    net = manifest.get("network", {})
    legacy_terms = [k for k in ("measured_rtt_ms", "rtt_ms", "icmp_rtt_ms") if k in net]
    add("HTTP round-trip terminology", not legacy_terms,
        "explicit HTTP application round-trip field" if not legacy_terms else "ambiguous/ICMP terms: %s" % legacy_terms)
    if isinstance(net.get("http_app_round_trip_ms"), (int, float)):
        prov = net.get("http_app_round_trip_provenance", {})
        add("round-trip provenance", prov.get("unit") == "ms" and bool(prov.get("method")) and len(prov.get("samples_s", [])) > 0,
            "unit/method/samples present" if prov.get("unit") == "ms" and prov.get("method") and prov.get("samples_s") else "missing provenance")

    # 6. experimental budget must not inherit host capacity
    budget = manifest.get("experimental_resource_budget", {})
    host_cap = (manifest.get("hosts") or [{}])[0].get("host_capacity", {})
    usurped = []
    for key in ("cpu_cores", "memory_bytes", "persistent_storage_bytes"):
        b, h = budget.get(key), host_cap.get(key)
        if isinstance(b, (int, float)) and b == h and h is not None:
            usurped.append("%s=%s" % (key, b))
    add("budget not inherited from host capacity", not usurped,
        "no numeric host capacity copied into budget" if not usurped else "host capacity assigned as budget: %s" % ", ".join(usurped))
    if manifest_class == "inventory":
        add("budget unenforced for inventory", budget.get("status") in ("not_specified", "not_applicable"),
            "status=%s" % budget.get("status"))

    # 7. no claim of original benchmark participation
    if manifest_class == "inventory":
        claims = [s.get("alias") for s in manifest.get("services", [])
                  if s.get("original_benchmark_participation") not in (None, "not_established")]
        add("no benchmark participation claims", not claims,
            "all services not_established" if not claims else "claims on %s" % claims)

    # 8. secret-pattern scan of the manifest text
    text = json.dumps(manifest)
    hits = [name for name, pattern in SECRET_PATTERNS if pattern.search(text)]
    add("no credential/internal-address patterns", not hits,
        "clean" if not hits else "found patterns: %s" % ", ".join(hits))

    passed = all(c["status"] == "passed" for c in checks)
    return {"status": "passed" if passed else "failed", "passed": passed, "checks": checks,
            "note": "Packaged SHA-256 verification, cross-reference consistency, evidence classification and redaction checks."}


def readiness(manifest, manifest_class):
    reasons = []
    if manifest_class == "inventory":
        return {"status": "not_applicable", "ready": False, "reasons": [
            "Inventory manifests describe current deployments; they do not define an experimental protocol."],
            "note": "Reported separately from structural completeness and integrity."}
    if manifest_class == "historical_benchmark":
        hv = manifest.get("historical_environment_verified")
        if hv is not False:
            reasons.append("historical_environment_verified must remain false without sufficient historical evidence")
        return {"status": "historical_reference_only", "ready": False, "reasons": reasons or [
            "Historical manifests are references, not authorization to run a controlled experiment."],
            "note": "Unknown fields are expected and do not fail structural validation."}
    # prospective_experiment
    protocol = manifest.get("experimental_protocol")
    if not isinstance(protocol, dict) or not protocol:
        reasons.append("experimental_protocol missing or empty")
    budget = manifest.get("experimental_resource_budget", {})
    if budget.get("status") in UNKNOWN or budget.get("status") != "enforced":
        reasons.append("experimental_resource_budget.status must be 'enforced' with explicit values")
    for key in ("cpu_cores", "memory_bytes", "persistent_storage_bytes"):
        if budget.get(key) in UNKNOWN or not isinstance(budget.get(key), (int, float)):
            reasons.append("budget.%s must be an explicit number" % key)
    for name, value in (("baseline", manifest.get("baseline")),
                        ("network.http_app_round_trip_ms", manifest.get("network", {}).get("http_app_round_trip_ms")),
                        ("workload.cache_policy", manifest.get("workload", {}).get("cache_policy")),
                        ("workload.clock_sync_method", manifest.get("workload", {}).get("clock_sync_method")),
                        ("network.bandwidth_bps", manifest.get("network", {}).get("bandwidth_bps"))):
        if value in UNKNOWN:
            reasons.append("%s is an explicit unknown and is essential to the selected protocol" % name)
    for key in ("dataset_manifest_sha256", "query_bundle_sha256"):
        v = str(manifest.get("workload", {}).get(key, ""))
        if not HEX64.match(v):
            reasons.append("workload.%s is missing or not a sha256 digest" % key)
    if manifest.get("historical_environment_verified") is not False:
        reasons.append("historical_environment_verified must be false unless historical evidence is supplied")
    return {"status": "ready" if not reasons else "not_ready", "ready": not reasons,
            "reasons": reasons, "note": "Experiment-specific readiness gate; unknown measurements are rejected here."}


def validate(manifest_path, schema_path, registry_path, package_root, levels):
    manifest = load(manifest_path)
    schema = load(schema_path) if schema_path.exists() else None
    registry = load(registry_path) if registry_path.exists() else None
    mclass, source = classify(manifest, registry, manifest_path)
    report = {
        "manifest": str(manifest_path),
        "classification": {"manifest_class": mclass, "source": source,
                           "schema_version": manifest.get("schema_version")},
        "levels": {},
    }
    if "1" in levels:
        if schema is None:
            report["levels"]["1_structural"] = {"status": "error", "passed": False, "errors": ["schema file missing"]}
        else:
            report["levels"]["1_structural"] = structural(manifest, schema, manifest_path)
    if "2" in levels:
        report["levels"]["2_integrity"] = integrity(manifest, package_root, mclass, manifest_path)
    if "3" in levels:
        report["levels"]["3_readiness"] = readiness(manifest, mclass)
    stage1 = report["levels"].get("1_structural", {"passed": True})
    stage2 = report["levels"].get("2_integrity", {"passed": True})
    stage3 = report["levels"].get("3_readiness", {"status": "not_applicable"})
    report["overall"] = {
        "structural_completeness": stage1.get("status", "not_run"),
        "artifact_integrity": stage2.get("status", "not_run"),
        "experiment_readiness": stage3.get("status", "not_run"),
        "passed": bool(stage1.get("passed", True) and stage2.get("passed", True)),
        "note": "Experiment readiness is reported separately and never used as a substitute for structural completeness.",
    }
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("manifest", type=pathlib.Path, nargs="?", default=KIT / "environment.current.json")
    p.add_argument("--level", choices=["1", "2", "3", "all"], default="all")
    p.add_argument("--schema", type=pathlib.Path, default=KIT / "environment.schema.json")
    p.add_argument("--registry", type=pathlib.Path, default=KIT / "manifest_registry.json")
    p.add_argument("--package-root", type=pathlib.Path, default=KIT)
    p.add_argument("--json", action="store_true")
    a = p.parse_args()
    levels = set("123") if a.level == "all" else {a.level}
    report = validate(a.manifest, a.schema, a.registry, a.package_root, levels)
    if a.json:
        print(json.dumps(report, indent=2))
    else:
        print("Manifest: %s" % report["manifest"])
        print("Class: %s (source: %s)" % (report["classification"]["manifest_class"], report["classification"]["source"]))
        for key, stage in report["levels"].items():
            print("%s: %s" % (key, stage.get("status")))
            for err in stage.get("errors", []):
                print("   - %s: %s" % (err.get("path", ""), err.get("message", err)))
            for chk in stage.get("checks", []):
                if chk["status"] != "passed":
                    print("   - FAILED %s: %s" % (chk["check"], chk["detail"]))
            for reason in stage.get("reasons", []):
                print("   - %s" % reason)
        print("Overall: %s" % ("PASS" if report["overall"]["passed"] else "FAIL"))
        print("Structural=%s | Integrity=%s | Readiness=%s" % (
            report["overall"]["structural_completeness"], report["overall"]["artifact_integrity"],
            report["overall"]["experiment_readiness"]))
    return 0 if report["overall"]["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
