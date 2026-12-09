#!/usr/bin/env python3
"""Generate EXPERIMENT_REPORT.md and LIMITATIONS.md from recorded results."""
import datetime
import json
import pathlib

def _repo_root(p):
    for parent in p.parents:
        if (parent / "docker-compose.yml").exists():
            return parent
    return p.parents[4]


ROOT = _repo_root(pathlib.Path(__file__).resolve())
STAGE = ROOT / "evidence" / "stages" / "contract_stage53"
RES = STAGE / "results"


def load(name):
    return json.loads((RES / name).read_text())


ins = load("enforcement_inspection.json")
c = load("contract_validation_results.json")
q = load("quarantine_replay_results.json")
p = load("publication_boundary_results.json")
val = load("experiment_manifest_validation.json")
tim = load("inspection_timings.json")

L = []
A = L.append


def table(headers, rows):
    A("| " + " | ".join(headers) + " |")
    A("|" + "|".join(["---"] * len(headers)) + "|")
    for r in rows:
        A("| " + " | ".join(str(x) for x in r) + " |")
    A("")


A("# Stage 5.3.A — Contract, Quarantine and Publication Validation Report")
A("")
A(f"> Generated: {datetime.datetime.now(datetime.timezone.utc).isoformat(timespec='seconds')} · "
  f"Observation interval: {ins['observation_interval_utc']['start']} → {ins['observation_interval_utc']['end']}")
A("")
A("## 1. Executive result")
A("")
A("**No controlled experiment was executed.** The supplied `contract_benchmark_kit` "
  "(`inputs.jsonl`, `oracle.jsonl`, `score.py`) was not present on the filesystem. "
  "All fixture-dependent configurations and scenarios are reported as **blocked**, "
  "with null metrics, not as failed tests. Step 1 (inspection of actual enforcement) "
  "was completed read-only and is the only executed stage.")
A("")
table(["Stage", "Status", "Executed?", "Evidence"],
      [["1. Inspect actual enforcement", "COMPLETED", "yes", "results/enforcement_inspection.json"],
       ["2. Integrate supplied fixture", "BLOCKED", "no", "results/fixture-status.json"],
       ["3. C0/C1/C2 comparison", "BLOCKED", "no", "results/contract_validation_results.json"],
       ["4. Publication bypass", "NOT IMPLEMENTED / NOT OBSERVED", "no", "results/publication_boundary_results.json"],
       ["5. Quarantine and replay", "BLOCKED", "no", "results/quarantine_replay_results.json"],
       ["6. Overhead measurement", "NOT MEASURED", "no", "results/inspection_timings.json"],
       ["7. Preserve evidence", "COMPLETED", "yes", "this package"]])
A("")
A("## 2. Actual enforcement classification")
A("")
A("This classification is based on the deployed compose files, job scripts and "
  "read-only runtime queries. Missing mechanisms are recorded as `not_implemented` "
  "rather than replaced by newly created ones.")
A("")
table(["Item", "Status", "Evidence / note"],
      [[f["item"], f["status"], f["note"] or str(f["evidence"])[:160]]
       for f in ins["classifications"]])
A("")
A("### Enforcement points by question")
A("")
table(["Question", "Finding"],
      [["Runtime structural validation points",
        "Confluent Schema Registry has BACKWARD compatibility configured but zero subjects; Debezium uses JsonConverter with schemas.enable and no SMTs; Spark `from_json` is permissive."],
       ["Semantic validation points",
        "Great Expectations checks non-null id/name/email and email regex on silver after it is written; dbt has no tests."],
       ["Schema compatibility policies",
        "Schema Registry global BACKWARD compatibility exists but is not used by the CDC path; Iceberg supports evolution but has no compatibility policy."],
       ["Actual quarantine routing",
        "Not implemented: no quarantine topic, table, DLQ or routing code was found in processing/ingestion/storage/catalog/serving/ops/scripts."],
       ["Direct Kafka-to-ClickHouse ingestion",
        "No Kafka-engine table and no benchcdc topic currently exist; benchmarks/phase2_cdc_ingestion.py used a temporary Kafka-engine consumer and referenced bench.cdc_orders, which is not present now."],
       ["Validated analytical interfaces",
        "Stage 5.2 functional suite passed for ClickHouse, Iceberg REST, Trino reads, StarRocks table I/O and OPA decisions; these validate the current deployment, not historical benchmark participation."],
       ["Provisional analytical interfaces",
        "StarRocks Iceberg external catalog (not registered), Schema Registry contract store (no subjects), direct Kafka-to-ClickHouse (not currently implemented)."],
       ["Existing replay procedures",
        "Bronze filters kafka_offset > max stored offset, enabling idempotent re-read; no documented replay procedure, checkpoint contract or corrected-event replay exists."]])
A("")
A("```mermaid")
A("flowchart LR")
A("  M[MSSQL CDC] --> D[Debezium<br/>JsonConverter + schemas] --> K[Kafka topic<br/>auto-created]")
A("  K --> S[Spark bronze<br/>permissive from_json] --> B[(Iceberg bronze)] --> SV[Silver dedup] --> GX[Great Expectations<br/>post-write gate] --> DB[dbt marts]")
A("  K -. temporary benchmark only .-> CH[(ClickHouse Kafka engine<br/>NOT PRESENT NOW)]")
A("  B --> T[Trino / Iceberg REST]")
A("  SV --> SR[StarRocks<br/>external catalog NOT REGISTERED]")
A("  Q[Quarantine / DLQ]:::missing")
A("  classDef missing stroke-dasharray: 5 5,fill:#fff0f0")
A("```")
A("")

A("## 3. Fixture and configuration comparison")
A("")
table(["Item", "Value"],
      [["Fixture directory", ins["fixture"]["kit_directory"] or "not found"],
       ["inputs.jsonl", ins["fixture"]["inputs_jsonl"] or "not found"],
       ["oracle.jsonl", ins["fixture"]["oracle_jsonl"] or "not found (kept separate by design)"],
       ["score.py", ins["fixture"]["score_py"] or "not found"],
       ["Input manifest SHA-256", ins["fixture"]["inputs_manifest_sha256"] or "unavailable"]])
A("")
table(["Configuration", "Definition", "Status", "Pilot runs", "Metrics"],
      [[x["configuration"], x["label"], x["status"], x["pilot_repetitions"],
        "null" if x["metrics"] is None else x["metrics"]] for x in c["configurations"]])
A("No equivalent input records were processed, so no validation decisions, analytical "
  "visibility outcomes or per-interface scores exist. Each observation JSONL is empty "
  "and each scoring JSON contains `runs: []` with status `blocked`.")
A("")

A("## 4. Publication boundary")
A("")
table(["Interface", "Observed", "Reason"],
      [[k, str(v["observed"]), v["reason"]] for k, v in p["interfaces"].items()])
A("")
A("The direct Kafka-to-ClickHouse path is classified as `not_currently_implemented`. "
  "Invalid-record visibility during ingestion and after processing is **null** — not "
  "false. Absence from a final table is not treated as evidence that a record was "
  "never exposed.")
A("")

A("## 5. Quarantine and replay scenarios")
A("")
table(["Scenario", "Status", "Pilot runs", "Metrics"],
      [[s["scenario"], s["status"], s["pilot_repetitions"],
        "all null" if all(v is None for v in s["metrics"].values()) else s["metrics"]]
       for s in q["scenarios"]])
A("")
A("Comparison of whole-batch rejection versus selective quarantine was not executed. "
  "Selective quarantine is `not_implemented_in_deployed_architecture`; whole-batch "
  "rejection was `not_executed` because no controlled batch was supplied.")
A("")

A("## 6. Overhead")
A("")
A(f"Only the read-only inspection was timed: {tim['inspection_wall_seconds']} s "
  f"({tim['start']} → {tim['end']}). No total processing duration, validation-only "
  "duration, ingest throughput, CPU, memory, quarantine storage or replay overhead "
  "was measured, because no C0/C1/C2 run or scenario run occurred. No component of "
  "processing latency is attributed to validation.")
A("")

A("## 7. Experiment manifest validation")
A("")
table(["Level", "Status"],
      [["Structural completeness", val["levels"]["1_structural"]["status"]],
       ["Artifact integrity", val["levels"]["2_integrity"]["status"]],
       ["Experiment readiness", val["levels"]["3_readiness"]["status"]],
       ["Overall", "PASS" if val["overall"]["passed"] else "FAIL"]])
A("")
A("The prospective experiment manifest is structurally valid and its packaged "
  "artifact hashes verify. It is explicitly **not ready** because the budget is not "
  "enforced and essential measurements (baseline, bandwidth, cache policy, clock sync) "
  "remain unknown. This is reported separately and is not hidden by the structural pass.")
A("")

A("## 8. Evidence inventory")
A("")
A("- `results/enforcement_inspection.json` — 20 classified findings")
A("- `results/fixture-status.json` — fixture availability")
A("- `results/contract_validation_results.json` — C0/C1/C2 blocked")
A("- `results/quarantine_replay_results.json` — 7 blocked scenarios")
A("- `results/publication_boundary_results.json` — not implemented / not observed")
A("- `results/observations/*.jsonl` — zero records (no runs)")
A("- `scoring/*_scores.json` — per-interface blocked scoring records")
A("- `manifests/environment.contract-experiment.json` — experiment-specific manifest")
A("- `results/inspection_timings.json`, `results/experiment_manifest_validation.json`")
A("- `scripts/*.py` — actual scripts executed for inspection/reporting")
A("- `preserved_baseline.sha256` and root `SHA256SUMS`")
A("")
A("## 9. Reproduction")
A("")
A("```bash")
A("cd ~/Dockers/LakeHouse")
A("python3 contract_stage53/scripts/inspect_enforcement.py   # exit 2 while fixture is absent")
A("python3 contract_stage53/scripts/run_blocked_experiments.py")
A("python3 contract_stage53/scripts/make_experiment_manifest.py")
A("python3 contract_stage53/scripts/make_reports.py")
A("python3 contract_stage53/scripts/package_evidence.py")
A("```")
A("")
A("## 10. Sanitized package")
A("")
scan_path = RES / "package_scan.json"
if scan_path.exists():
    scan = json.loads(scan_path.read_text())
    A("The sanitized evidence archive is `contract_scientific_validation.zip` under `evidence/archives/`. "
      "The pre-export scan status is `%s` with %d findings across %d files; the current "
      "archive SHA-256 is recorded in `results/package_scan.json`."
      % (scan.get("status"), len(scan.get("findings", [])), scan.get("scanned_files", 0)))
else:
    A("Package has not been built; no scan result is claimed.")

out = STAGE / "EXPERIMENT_REPORT.md"
out.write_text("\n".join(L) + "\n")

lim = []
B = lim.append
B("# Stage 5.3.A — Limitations and Blockers")
B("")
B("## Blocked")
B("")
B("1. **Supplied fixture absent.** `contract_benchmark_kit` was not found under "
  "`/home/darabi` or `/tmp`; `inputs.jsonl`, `oracle.jsonl` and `score.py` are missing. "
  "C0/C1/C2, all five pilot repetitions per configuration, all seven quarantine/replay "
  "scenarios and all per-interface scoring are therefore blocked.")
B("2. **No input manifest hash.** Without `inputs.jsonl` no input SHA-256 can be produced.")
B("3. **No score.py.** The required scorer was unavailable; no per-interface metrics were computed.")
B("")
B("## Not implemented in the deployed architecture")
B("")
B("- Apicurio (no container, image or configuration).")
B("- CDC schema enforcement through Schema Registry (no subjects; JsonConverter bypass).")
B("- Quarantine / DLQ routing and selective quarantine.")
B("- Persistent direct Kafka-to-ClickHouse contract boundary.")
B("- dbt tests; StarRocks Iceberg external catalog.")
B("- Formal replay procedure and corrected-event replay path.")
B("")
B("## Measurement limitations")
B("")
B("- Only the read-only inspection was timed; no experiment overhead was measured.")
B("- No invalid-record publication observation was made; null is not a negative result.")
B("- Analytical interfaces validated by the Stage 5.2 functional suite validate the "
  "current deployment only, not the original historical benchmarks.")
B("- The experiment manifest inherits current host/service facts; it does not create "
  "a new resource budget or claim experimental readiness.")
B("- No container was restarted or modified, no destructive SQL was run, and no "
  "credential or business record was exported.")
B("")
lim_out = STAGE / "LIMITATIONS.md"
lim_out.write_text("\n".join(lim) + "\n")
print("wrote", out, "and", lim_out)
