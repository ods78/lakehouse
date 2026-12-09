#!/usr/bin/env python3
"""Render VALIDATION_REPORT.md from validator output, tests and local scans."""
import datetime
import importlib.util
import json
import pathlib

KIT = pathlib.Path(__file__).resolve().parent
spec = importlib.util.spec_from_file_location("lh_validate", KIT / "validate.py")
V = importlib.util.module_from_spec(spec)
spec.loader.exec_module(V)

L = []
A = L.append


def table(headers, rows):
    A("| " + " | ".join(headers) + " |")
    A("|" + "|".join(["---"] * len(headers)) + "|")
    for r in rows:
        A("| " + " | ".join(str(c) for c in r) + " |")
    A("")


def load(name, default=None):
    p = KIT / name
    return json.loads(p.read_text()) if p.exists() else default


reports = {}
for name in ("environment.current.json", "environment.partial.json", "enviroment.json"):
    reports[name] = V.validate(KIT / name, KIT / "environment.schema.json",
                               KIT / "manifest_registry.json", KIT, {"1", "2", "3"})

tests = load("tests/test_results.json", {})
scan = load("package_scan.json", {})
rendered = load("rendered_config_inspection.json", {})
baseline = load("preserved_hashes.json", {})

A("# LakeHouse Research Environment Kit — Validation Report")
A("")
A("> Generated: %s · Schema: `environment.schema.json` (draft 2020-12) · Validator: `validate.py`"
  % datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds"))
A("")
A("## 1. Scope and safety")
A("")
A("This package documents the **current live deployment** and preserves the historical "
  "benchmark manifests byte-for-byte. No claim is made that all live services participated "
  "in the original benchmarks. No running container, Docker resource limit or host clock "
  "setting was modified; no destructive SQL was run; no artifact was uploaded externally.")
A("")
A("## 2. Manifest classification and three-level validation")
A("")
table(["Manifest", "Class", "Structural completeness", "Artifact integrity", "Experiment readiness", "Overall"],
      [[name,
        r["classification"]["manifest_class"],
        r["levels"].get("1_structural", {}).get("status", "not_run"),
        r["levels"].get("2_integrity", {}).get("status", "not_run"),
        r["levels"].get("3_readiness", {}).get("status", "not_run"),
        "PASS" if r["overall"]["passed"] else "FAIL"]
       for name, r in reports.items()])
A("Structural completeness uses JSON Schema only. Artifact integrity verifies packaged SHA-256 "
  "hashes, cross-references, evidence status, budget usurpation and redaction. Experiment "
  "readiness is reported separately and is `not_applicable` for inventory manifests and "
  "`historical_reference_only` for the historical manifest — never as a substitute for "
  "structural completeness.")
A("")
A("### Integrity checks on the current manifest")
A("")
checks = reports["environment.current.json"]["levels"]["2_integrity"]["checks"]
table(["Check", "Status", "Detail"], [[c["check"], c["status"], c["detail"]] for c in checks])
A("### Readiness outcomes")
A("")
table(["Manifest", "Status", "Reasons"],
      [[name, r["levels"].get("3_readiness", {}).get("status", "not_run"),
        "; ".join(r["levels"].get("3_readiness", {}).get("reasons", [])) or "-"]
       for name, r in reports.items()])
A("")

A("## 3. Preserved originals")
A("")
table(["File", "Baseline SHA-256", "Current SHA-256", "Unchanged"],
      [[name, digest, __import__("hashlib").sha256((KIT / name).read_bytes()).hexdigest(),
        "YES" if __import__("hashlib").sha256((KIT / name).read_bytes()).hexdigest() == digest else "NO"]
       for name, digest in baseline.get("files", {}).items()])
A("")

A("## 4. Automated tests")
A("")
if tests:
    table(["Metric", "Value"],
          [["Total", tests.get("total")], ["Passed", tests.get("passed")],
           ["Failed", tests.get("failed")], ["Generated", tests.get("generated_at")]])
    table(["Test", "Status", "Detail"],
          [[r["test"], r["status"], r["detail"] or "-"] for r in tests.get("results", [])])
else:
    A("Tests have not been executed yet; no result is claimed.")
A("")

A("## 5. Local rendered-config inspection (not exported)")
A("")
if rendered:
    table(["Rendered file", "Secret-keyword matches", "Exported"],
          [[x["file"], x["secret_keyword_matches"], "NO"] for x in rendered.get("files", [])])
    A(rendered.get("decision", ""))
else:
    A("Rendered configs were not inspected.")
A("")

A("## 6. Export package scan")
A("")
if scan:
    table(["Metric", "Value"],
          [["Scan status", scan.get("status")], ["Files scanned", scan.get("scanned_files")],
           ["Local secret values checked (never exported)", scan.get("secret_values_checked")],
           ["Findings", len(scan.get("findings", []))]])
else:
    A("The export package has not been built or scanned yet; no result is claimed.")
A("")

A("## 7. Assumptions and unresolved limitations")
A("")
A("- The original benchmark evidence for network bandwidth, cache policy and clock "
  "synchronization was not available; explicit unknown values are retained in the inventory "
  "and would have to be resolved before any controlled experiment manifest could be marked ready.")
A("- The current HTTP application round-trip value (5.33 ms) is preserved from the earlier "
  "measurement, with the internal endpoint identifier redacted; it is not an ICMP measurement.")
A("- `enviroment.json` is the original template filename and is preserved verbatim rather than "
  "renamed to `environment.json`.")
A("- A historical manifest cannot become `historical_environment_verified: true` without "
  "sufficient historical evidence; none was supplied.")
A("- Container configured limits and effective cgroup constraints are observations, not "
  "enforced experimental budgets.")

out = KIT / "VALIDATION_REPORT.md"
out.write_text("\n".join(L) + "\n")
print("wrote", out)
