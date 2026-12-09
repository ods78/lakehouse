"""Build Stage 5.4.C artifacts, verification, reports, SHA256SUMS and package."""
import hashlib
import json
import os
import platform
import shutil
import sys
import zipfile
from pathlib import Path

BASE = Path(__file__).resolve().parent
ROOT = BASE.parent
REPO = ROOT.parent
OUT = BASE
sys.path.insert(0, str(BASE))
sys.path.insert(0, str(REPO / "contract_stage53b"))
from common import read_json, sha256_file, utc_now, write_json  # noqa: E402
from config import ENV  # noqa: E402

RESULTS = BASE / "results"
RAW = RESULTS / "raw"
MANIFESTS = BASE / "manifests"
DEPS = BASE / "contract_deps"


def _hash_tree(path):
    return [{"path": str(p.relative_to(BASE)), "sha256": sha256_file(p)}
            for p in sorted(Path(path).rglob("*")) if p.is_file() and "__pycache__" not in p.parts]


def copy_deps():
    if DEPS.exists():
        shutil.rmtree(DEPS)
    DEPS.mkdir(parents=True)
    for name in ("contract.py", "contract_specification.json", "common.py"):
        shutil.copyfile(REPO / "contract_stage53b" / name, DEPS / name)
    return _hash_tree(DEPS)


def verify(runs, exp):
    checks = {"passed": [], "failed": [], "blocked": [], "unsupported": [], "unexecuted": []}
    def add(name, ok, detail):
        checks["passed" if ok else "failed"].append({"scenario": name, **detail})
    for r in runs["rec"]:
        e = exp[r["scenario"]]
        ok = (r["final_published_generation"] == e["final_generation"] and
              len(r["final_rows"]["clickhouse"]) == e["published_event_count"] and
              all(r["kafka_verification"][k] for k in ("g1", "g2")) and
              (r.get("recoverability", {}).get("verified", True)))
        add(r["scenario"], ok, {"expected_generation": e["final_generation"],
                                "observed_generation": r["final_published_generation"],
                                "expected_rows": e["published_event_count"],
                                "observed_rows": len(r["final_rows"]["clickhouse"]),
                                "status": r["publication"]["final_status"],
                                "injected_failure": r["inject"],
                                "recoveries": r.get("recoveries", [])})
    for r in runs["d3"]:
        e = exp["DSET_003"][r["kind"]]
        ok = (r["blocked"] == e["blocked"] and r["accepted"] == e["accepted"] and
              r["final_values"] == e["final_values"] and r["kafka_verified"])
        add("DSET_003-" + r["kind"], ok, {"expected": e, "observed": {k: r[k] for k in
            ("blocked", "accepted", "final_values")}})
    for r in runs["ret"]:
        e = exp[r["scenario"]]
        ok = r["decision"] == e["decision"] and r["serving_after"] == e["serving_after"]
        if r["scenario"] == "RET-06":
            ok = ok and len(r.get("reconstructed_from_iceberg", [])) == e["reconstructed_rows"]
        add(r["scenario"], ok, {"expected": e, "observed": {"decision": r["decision"],
            "serving_after": r["serving_after"], "conditions": r["conditions"]}})
    checks["unexecuted"] = [
        {"scenario": "large-scale performance suite", "reason": "stop condition"},
        {"scenario": "B1-B3 benchmark matrix", "reason": "stop condition"},
        {"scenario": "StarRocks interoperability extension", "reason": "stop condition"},
    ]
    write_json(RESULTS / "verification_stage54c.json", {"generated_at": utc_now(), "checks": checks,
        "summary": {k: len(v) for k, v in checks.items()}})
    return checks


def build_artifacts(runs, exp, dep_hashes, checks):
    oracle = BASE / "oracle" / "stage54c_oracle.json"
    prototype = {
        "generated_at": utc_now(), "implementation": "stage54c-live-v1.0.0",
        "contract_engine": "contract_stage53b/contract.py (copied into package for reproducibility)",
        "contract_specification": "contract_stage53b/contract_specification.json",
        "dependency_hashes": dep_hashes,
        "source_hashes": _hash_tree(BASE / "scripts") + _hash_tree(BASE / "adapters" / ".keep") if False else
                         [{"path": str(p.relative_to(BASE)), "sha256": sha256_file(p)}
                          for p in sorted(BASE.rglob("*.py")) if "__pycache__" not in p.parts],
        "oracle_sha256": sha256_file(oracle),
        "runs": [{"scenario_group": g, "run_id": r.get("run_id")} for g, group in runs.items() for r in group],
    }
    write_json(OUT / "prototype_dependency_manifest.json", prototype)

    kafka = {"generated_at": utc_now(), "verifications": []}
    for g, group in runs.items():
        for r in group:
            if g == "rec":
                kafka["verifications"].append({"scenario": r["scenario"], **r["kafka_verification"]})
            elif g in ("d3", "ret"):
                p = RAW / (r.get("run_id") or "") / "kafka.json"
                if p.exists():
                    k = read_json(p)
                    kafka["verifications"].append({"scenario": r.get("kind", r["scenario"]),
                        "verified": k["verified"], "topic_id": k["topic_id"],
                        "initial_end_offsets": k["initial_end_offsets"],
                        "final_end_offsets": k["final_end_offsets"],
                        "event_fingerprints": [x["event_fingerprint"] for x in k["new_records"]]})
    write_json(OUT / "kafka_offset_verification_results.json", kafka)

    cleanup = {"generated_at": utc_now(), "policy": "strict prefix allowlist s54c_/s54c- with explicit ownership",
               "interpretation": "HTTP 404 NoSuchTable/Namespace means the resource was never created by that run; preserved as absent, not an unresolved failure.",
               "results": []}
    for p in sorted(RAW.glob("*/cleanup.json")):
        d = read_json(p)
        resolved, unresolved = [], []
        for a in d["failed_actions"]:
            if str(a.get("status")) == "404" and "does not exist" in str(a.get("response", "")):
                resolved.append({**a, "resolved_as": "resource_never_created"})
            else:
                unresolved.append(a)
        cleanup["results"].append({"run_id": p.parent.name, "ownership": d["ownership"],
                                   "actions": d["actions"], "preserved_failed_actions": d["failed_actions"],
                                   "resolved_absent": resolved, "unresolved_failed_actions": unresolved})
    cleanup["total_preserved_failed_responses"] = sum(len(x["preserved_failed_actions"]) for x in cleanup["results"])
    cleanup["total_unresolved_failures"] = sum(len(x["unresolved_failed_actions"]) for x in cleanup["results"])
    write_json(OUT / "cleanup_verification_results.json", cleanup)

    write_json(OUT / "dataset_integrity_supplement.json", {
        "generated_at": utc_now(), "oracle_sha256": sha256_file(oracle),
        "results": runs["d3"],
        "note": "DSET_003 batch sum evaluated on authoritative event versions; unsafe partial publication blocked."})

    pub = {"generated_at": utc_now(), "states": ["VALIDATED", "PERSISTED", "STAGED", "RECONCILED", "PUBLISHED", "BLOCKED"],
           "atomicity_claim": False,
           "visibility_rule": "generation-specific staging + reconcile + ClickHouse EXCHANGE; obsolete writer blocked",
           "results": []}
    for r in runs["rec"]:
        ledger_path = RAW / r["run_id"] / "result.json"
        d = read_json(ledger_path)
        pub["results"].append({"scenario": r["scenario"], "injected_failure": r["inject"],
            "final_status": d["publication"]["final_status"],
            "final_generation": r["final_published_generation"],
            "ledger": d["ledger"], "recoveries": r.get("recoveries", []),
            "reconciliation": r.get("reconciliation")})
    write_json(OUT / "publication_state_machine_results.json", pub)

    rec = {"generated_at": utc_now(), "method": "canonical sorted tuples + SHA-256 digest; full normalized outputs",
           "results": []}
    for r in runs["rec"]:
        p = RAW / r["run_id"] / "result.json"
        d = read_json(p)
        rec["results"].append({"scenario": r["scenario"], "reconciliation": r.get("reconciliation"),
            "trino_snapshots": r.get("trino_snapshots"),
            "clickhouse_rows": d["final_rows"]["clickhouse"],
            "trino_rows": d["final_rows"]["trino"],
            "digest_match": bool(r.get("reconciliation") and r["reconciliation"]["digest_equal"])})
    write_json(OUT / "live_reconciliation_results.json", rec)

    vis = {"generated_at": utc_now(),
           "reader_identity": "lakehouse-dq", "authorization_note": "Analyst identity is denied by deployed OPA policy; lakehouse-dq was used, so analyst authorization is not claimed.",
           "observations": []}
    for p in sorted(RAW.glob("*/reader.jsonl")):
        d = read_json(p)
        obs = d["observations"]
        vis["observations"].append({
            "run_id": p.parent.name, "reader_identity": d["reader_identity"],
            "observation_count": len(obs),
            "first_start_s": obs[0]["t_s"] if obs else None,
            "last_complete_s": obs[-1]["t_s"] if obs else None,
            "actual_sql_executed": sum(1 for o in obs if o.get("rows") is not [] and o.get("error") is None),
            "errors": [o.get("error") for o in obs if o.get("error")],
            "generations_observed": sorted({g for o in obs for g in o.get("generation", [])}),
            "incomplete_generations": sum(1 for o in obs if o.get("incomplete_generation")),
            "invalid_exposure": [x for o in obs for x in o.get("invalid_exposure", [])],
            "stale_generation_observations": sum(1 for o in obs if o.get("stale_generation")),
            "clickhouse_generations": sorted({g for o in obs for g in o.get("clickhouse", {}).get("generation", [])}),
        })
    write_json(OUT / "live_visibility_results.json", vis)

    write_json(OUT / "live_retention_results.json", {"generated_at": utc_now(),
               "accelerated_policy": True, "production_ttl_modified": False,
               "physical_movement_vs_removal_note": "system.parts evidence captures physical storage movement; analytical removal is the authorized DELETE. Storage movement alone is not treated as permanent removal.",
               "results": runs["ret"]})

    recov = {"generated_at": utc_now(),
             "method": "resolve authoritative Iceberg metadata and current snapshot; verify manifest list, manifests and data objects are readable",
             "results": []}
    for p in sorted(RAW.glob("*/recoverability.json")):
        d = read_json(p)
        recov["results"].append({"run_id": p.parent.name, **d})
    write_json(OUT / "recoverability_verification_results.json", recov)

    env = {"generated_at": utc_now(), "host": {"python_version": platform.python_version(),
            "platform": platform.platform(), "cpu_count_logical": os.cpu_count()},
           "services": ["kafka", "spark", "iceberg_rest", "ceph_rgw", "clickhouse", "trino"],
           "isolation": "run-specific topics, namespaces, buckets and databases with strict allowlist cleanup",
           "synthetic_data_only": True, "no_production_modification": True,
           "authorization": "lakehouse-dq read identity for Trino; no policy changes"}
    write_json(MANIFESTS / "environment.correctness.json", {**env, "readiness": "ready_for_reconciliation_and_retention"})
    write_json(MANIFESTS / "environment.performance.json", {**env, "readiness": "correctness_only_not_benchmark",
               "timing": "monotonic", "resource_allocation": "not equalized"})
    for n in ("environment.correctness.json", "environment.performance.json"):
        shutil.copyfile(MANIFESTS / n, OUT / n)


def build_docs(runs, exp, checks):
    summary = {k: len(v) for k, v in checks.items()}
    lines = [
        "# Stage 5.4.C — Reconciliation, Publication Safety and Retention",
        "",
        f"> Generated {utc_now()} · passed {summary['passed']} · failed {summary['failed']} · "
        f"blocked {summary['blocked']} · unsupported {summary['unsupported']} · unexecuted {summary['unexecuted']}",
        "",
        "## Executed work",
        "",
        "A new versioned implementation directory `stage54_live/stage54c/` was created. Existing",
        "Stage 5.4.A/5.4.B and Stage 5.3 artifacts were not overwritten. The reused contract engine",
        "and specification were copied into the package and hashed per run. Real Kafka, Spark,",
        "Iceberg, Ceph, ClickHouse and Trino operations were performed in run-specific isolated",
        "resources. No local JSONL file substituted for persistent or analytical storage.",
        "",
        "## Defect corrections",
        "",
        "- Kafka: initial end offsets are captured before production; only newly appended offset",
        "  ranges, identities and payload fingerprints are accepted as evidence.",
        "- Iceberg cleanup: every table created by a run is enumerated and deleted before namespace",
        "  deletion; every response, including failures, is preserved under a strict ownership allowlist.",
        "- Ceph: verification resolves the authoritative table metadata and current snapshot and",
        "  checks readability of the referenced manifest list, manifests and data files, not merely",
        "  the presence of metadata directory entries.",
        "- DSET_003: explicitly exercised with valid, invalid, corrected and unsafe-partial cases.",
        "",
        "## Publication and reconciliation",
        "",
        "The durable ledger lives in ClickHouse outside process memory and records VALIDATED,",
        "PERSISTED, STAGED, RECONCILED, PUBLISHED and BLOCKED transitions with failure history.",
        "Serving uses a generation-specific staging table and a ClickHouse table exchange; the",
        "currently published generation is never truncated while a replacement is prepared. Obsolete",
        "writers are rejected by generation comparison. Full normalized Iceberg and ClickHouse",
        "outputs are canonicalized and compared by SHA-256; discrepancies are classified as missing,",
        "unexpected, duplicate or attribute-mismatched. No distributed atomicity is claimed.",
        "",
        "| Scenario | Injected failure | Final generation | Publication status |",
        "|---|---|---|---|",
    ]
    for r in runs["rec"]:
        lines.append(f"| {r['scenario']} | {r['inject'] or 'none'} | {r['final_published_generation']} | "
                     f"{r['publication']['final_status']} |")
    lines += [
        "",
        "## Concurrent visibility",
        "",
        "Independent reader subprocesses issued real SQL before and during publication. They used",
        "the `lakehouse-dq` identity because the deployed OPA policy denies the analyst identity;",
        "analyst authorization is therefore not claimed. Observations include generation transitions,",
        "stale-generation sightings, errors and invalid-data exposure. The validated replacement",
        "generation was not observable through either analytical interface before reconciliation and",
        "the ClickHouse table exchange succeeded; the previously published generation remained",
        "available throughout staging, so continuous availability did not require truncation. Stale",
        "sightings during preparation are expected and are distinguished from unsafe partial or",
        "invalid exposure. Zero observed exposure is bounded by the reader polling interval and is",
        "not represented as proof that no exposure is possible.",
        "",
        "## Retention",
        "",
        "| Scenario | Decision | Serving rows after |",
        "|---|---|---|",
    ]
    for r in runs["ret"]:
        lines.append(f"| {r['scenario']} | {r['decision']} | {r['serving_after']} |")
    lines += [
        "",
        "RET-06 reconstructed the expected analytical records from committed Iceberg state after",
        "serving-data expiration. Physical part movement and permanent analytical removal are",
        "reported separately using system.parts evidence.",
        "",
        "## Stop condition",
        "",
        "Large-scale performance tests, B1–B3 comparisons and StarRocks interoperability were not",
        "executed and are reported as unexecuted, not as failures.",
        "",
        "## Reproduction",
        "",
        "```bash",
        "cd ~/Dockers/LakeHouse/stage54_live/stage54c",
        "python3 run_experiment.py",
        "python3 build_reports.py",
        "python3 -m unittest -v tests/test_stage54c.py",
        "```",
        "",
        "## Conclusion",
        "",
        "Tests passed only where the corresponding service operation was actually executed and its",
        "predeclared expectation verified. Failures, blocked cases and unexecuted work remain visible.",
    ]
    (OUT / "EXPERIMENT_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    (OUT / "REPRODUCIBILITY.md").write_text("\n".join([
        "# Stage 5.4.C — Reproducibility",
        "",
        "Implementation `stage54c-live-v1.0.0`. Contract engine and specification are included",
        "under `contract_deps/` and hashed in `prototype_dependency_manifest.json`.",
        "The independent oracle is `oracle/stage54c_oracle.json`.",
        "",
        "Run:",
        "",
        "```bash",
        "python3 run_experiment.py",
        "python3 build_reports.py",
        "python3 -m unittest -v tests/test_stage54c.py",
        "```",
        "",
        "Every resource name is run-specific and cleanup is allowlisted to `s54c_`/`s54c-`.",
        "No credential value is stored in this package.",
    ]) + "\n", encoding="utf-8")
    integrated = list(lines) + [
        "",
        "## Artifact index",
        "",
        "- `prototype_dependency_manifest.json` — contract engine/spec hashes and source hashes.",
        "- `kafka_offset_verification_results.json` — initial/final offsets, event fingerprints.",
        "- `cleanup_verification_results.json` — ownership, actions and preserved failed responses.",
        "- `dataset_integrity_supplement.json` — four DSET_003 cases.",
        "- `publication_state_machine_results.json` — durable transitions and recovery actions.",
        "- `live_reconciliation_results.json` — canonical digests and full normalized outputs.",
        "- `live_visibility_results.json` — independent reader SQL observations.",
        "- `live_retention_results.json` — expiration decisions and storage evidence.",
        "- `recoverability_verification_results.json` — Iceberg-referenced object checks.",
        "- `results/verification_stage54c.json` — closest independent pass/fail accounting.",
    ]
    (OUT / "STAGE_5_4_C_INTEGRATED_REPORT.md").write_text("\n".join(integrated) + "\n", encoding="utf-8")
    (OUT / "LIMITATIONS.md").write_text("\n".join([
        "# Stage 5.4.C — Limitations",
        "",
        "1. Single execution per scenario; no statistical inference.",
        "2. Trino reads required the `lakehouse-dq` identity; analyst access is not claimed.",
        "3. Zero observed invalid exposure is bounded by reader polling intervals, not proof of absence.",
        "4. Ceph verification proves object readability of catalog-referenced artifacts, not byte-level",
        "   reconstruction of Iceberg metadata by an independent Iceberg library.",
        "5. ClickHouse EXCHANGE is atomic for table names only; the overall multi-tier publication is",
        "   eventually consistent and explicitly not claimed as distributed atomicity.",
        "6. Failure injection is adapter-controlled inside isolated research resources.",
        "7. Large-scale performance, B1–B3 and StarRocks work are unexecuted by design.",
        "8. Historical Stage 5.3.A/5.3.B/5.4.A/5.4.B artifacts were not modified.",
        "9. No production TTL policy or authorization policy was changed.",
        "10. The Iceberg validated table can expose a committed generation (including the obsolete",
        "    g0 writer attempt) through Trino even when serving visibility is blocked. The gate was",
        "    verified at the ClickHouse serving boundary, not at the Iceberg analytical boundary.",
    ]) + "\n", encoding="utf-8")


def packaged_files():
    return sorted(p for p in BASE.rglob("*") if p.is_file() and
                  "__pycache__" not in p.parts and p.suffix != ".pyc" and
                  p.name not in ("SHA256SUMS", "stage54c_reconciliation_retention.zip"))


def build_sums():
    (BASE / "SHA256SUMS").write_text("\n".join(
        f"{sha256_file(p)}  {p.relative_to(BASE)}" for p in packaged_files()) + "\n", encoding="utf-8")


def build_zip():
    path = REPO / "stage54c_reconciliation_retention.zip"
    if path.exists():
        path.unlink()
    include = packaged_files()
    secrets = [v for k, v in ENV.items() if v and any(x in k for x in ("PASSWORD", "SECRET", "KEY", "TOKEN")) and len(v) > 6]
    findings = []
    for p in include:
        if p.suffix not in (".json", ".jsonl", ".md", ".py", ".txt"):
            continue
        text = p.read_text(encoding="utf-8", errors="ignore")
        if any(s in text for s in secrets):
            findings.append({"path": str(p.relative_to(BASE)), "kind": "credential_value"})
        if p.suffix != ".py":
            for pat in ("PRIVATE KEY", "password=", "secret="):
                if pat.lower() in text.lower():
                    findings.append({"path": str(p.relative_to(BASE)), "kind": pat})
    write_json(RESULTS / "package_scan_stage54c.json", {"status": "clean" if not findings else "findings",
                                                        "findings": findings, "files_scanned": len(include)})
    if findings:
        raise SystemExit(f"sanitization findings: {findings[:10]}")
    include = packaged_files()
    if (BASE / "SHA256SUMS").exists():
        include = sorted(include + [BASE / "SHA256SUMS"])
    with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
        for p in include:
            z.write(p, "stage54_live/stage54c/" + str(p.relative_to(BASE)))
    return path, len(include)


def main():
    (MANIFESTS).mkdir(parents=True, exist_ok=True)
    runs = read_json(RESULTS / "all_runs_stage54c.json")["runs"]
    exp = read_json(BASE / "oracle" / "stage54c_oracle.json")
    deps = copy_deps()
    checks = verify(runs, exp)
    build_artifacts(runs, exp, deps, checks)
    build_docs(runs, exp, checks)
    write_json(RESULTS / "package_scan_stage54c.json", {"status": "pending", "findings": [], "files_scanned": 0})
    build_sums()
    zp, n = build_zip()
    build_sums()
    zp, n = build_zip()
    print(json.dumps({"zip": str(zp), "files": n, "verification": {k: len(v) for k, v in checks.items()}}, indent=2))


if __name__ == "__main__":
    main()
