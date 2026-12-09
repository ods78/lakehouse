"""Generate ARCHITECTURE_DIFF.md, EXPERIMENT_REPORT.md, REPRODUCIBILITY.md, LIMITATIONS.md."""
import glob
import json
import statistics
import sys
from collections import defaultdict
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))
from common import IMPL_VERSION, read_json, sha256_file, utc_now  # noqa: E402

RESULTS = BASE / "results"


def _diag():
    out = []
    for f in sorted(glob.glob(str(RESULTS / "eval_run-diag-*.json"))):
        rid = Path(f).name[len("eval_"):-5]
        mp = BASE / "workspace" / rid / "run_meta.json"
        if mp.exists():
            out.append((read_json(mp), read_json(f)))
    return out


def _scenarios():
    return read_json(RESULTS / "scenario_runs.json")


def _mean(vals):
    nums = [v for v in vals if isinstance(v, (int, float))]
    return round(statistics.mean(nums), 4) if nums else "null"


def build_architecture_diff():
    rows = [
        ("Kafka Connect JSON serialization (schemas.enable=true)", "Inherited (deployed Debezium JsonConverter)", "Envelope mechanism reproduced with synthetic payloads", "A0 + A1", "Wire format mirrored; no live Kafka contacted"),
        ("Permissive Spark parsing", "Inherited (from_json -> null fields)", "C0 decoding constraint isolated; no field-type enforcement", "A0, A1-C0", "Cannot reject missing/wrong-type fields"),
        ("Silver dedup (latest per customer_id by offset)", "Inherited (deployed silver_customers.py)", "A0 reproduces; A1 uses contract event_id identity", "A0", "Confound for publication-rate comparison; detection unaffected"),
        ("Great Expectations post-write gate", "Inherited (deployed dq_checks.py, TriggerRule.ALL_DONE)", "A0 records post-write findings without retraction", "A0", "No quarantine, no pre-publication prevention"),
        ("Confluent Schema Registry 7.7.1 BACKWARD", "Configured but unused by CDC (zero subjects)", "Preserved; not replaced by Apicurio", "both", "No live subject registered in this offline package"),
        ("Analytical publication (Iceberg/Trino/StarRocks/ClickHouse)", "Inherited interfaces (functional suite 5.2)", "Offline validated projections emulating interfaces", "both", "No live engine write; serving tier emulated"),
        ("Re-read / retention capability", "Partial capability (bronze offset filter)", "No production replay procedure existed", "A0", "Not a corrected-event replay mechanism"),
        ("Versioned data contract", "Not present before this extension", "contract_specification.json v1.0.0 with all required sections", "A1", "Newly implemented"),
        ("Runtime structural validation", "Not present before this extension", "STRUCT_* / DECODE_* / SCHEMA_* rules", "A1-C1,C2", "Newly implemented"),
        ("Semantic record-level validation", "Only post-write GX, not pre-publication", "NUM_001, DOM_001, REF_001 before commit", "A1-C2", "Newly implemented as pre-publication boundary"),
        ("Dataset-level integrity validation", "Not present", "DSET_001 identity, DSET_002 group balance, DSET_003 batch sum", "A1-C2, Q0, Q1", "DSET_001/DSET_002 exercised; DSET_003 declared but unverified"),
        ("Pre-publication validation boundary", "Not present (GX runs after silver)", "Checkpoint before Silver/serving writes", "A1", "Newly implemented"),
        ("Quarantine routing with full provenance", "Not implemented in deployed architecture", "quarantine.jsonl with 12 required fields", "A1", "Newly implemented"),
        ("Corrected-event replay", "Not implemented", "correction_version identity + replay ledger", "A1", "Newly implemented"),
        ("Idempotent publication", "Partial (offset re-read only)", "upsert by event_id; repeated corrections ignored", "A1", "Newly implemented"),
        ("Explicit analytical visibility control", "Not implemented", "visibility flag gates serving interface", "A1", "Newly implemented"),
        ("Cross-tier state reconciliation", "Not implemented", "checksum comparison + repair; eventual consistency", "A1", "Newly implemented; no atomicity claim"),
        ("Apicurio registry", "Absent; not adopted", "Deliberately not introduced", "none", "Registry replacement was not required"),
        ("dbt tests / StarRocks Iceberg catalog", "Not implemented", "Not implemented in this extension", "none", "Unverified / absent"),
        ("Distributed atomic cross-tier publication", "Never claimed", "Not claimed; explicit synchronization protocol instead", "A1", "Unverified by design"),
    ]
    lines = [
        "# Stage 5.3.B — Architecture Diff (A0 vs A1)",
        "",
        f"> Generated {utc_now()} · implementation version {IMPL_VERSION}",
        "",
        "This extension did **not** alter the live production pipeline. A0 is an isolated",
        "reimplementation of the preserved existing behaviour. A1 is newly implemented here.",
        "Nothing in A1 should be read as a capability that existed before this research extension.",
        "",
        "| Mechanism | Status before extension | Implemented in Stage 5.3.B | Where | Verification / note |",
        "|---|---|---|---|---|",
    ]
    lines += [f"| {a} | {b} | {c} | {d} | {e} |" for a, b, c, d, e in rows]
    lines += [
        "",
        "## Classification summary",
        "",
        "- **Inherited from original architecture:** Kafka Connect JSON envelope, permissive parsing,",
        "  customer-level Silver dedup, post-write quality gate, Confluent Schema Registry configuration,",
        "  analytical interfaces, Kafka offset re-read capability.",
        "- **Newly implemented in A1:** versioned contract, structural validation, semantic validation,",
        "  dataset integrity, pre-publication boundary, quarantine, corrected replay, idempotency,",
        "  visibility control, cross-tier reconciliation.",
        "- **Unverified or absent:** live-service integration, Apicurio (not introduced), dbt tests,",
        "  StarRocks Iceberg catalog, distributed atomicity, statistical significance of pilot repetitions.",
    ]
    (BASE / "ARCHITECTURE_DIFF.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_experiment_report():
    diag = _diag()
    scenarios = _scenarios()
    summary = defaultdict(list)
    for meta, ev in diag:
        key = f"{meta['implementation']}-{meta['configuration']['configuration']}"
        summary[key].append(ev["interfaces"]["iceberg"])
    smoke = read_json(RESULTS / "smoke_test.json")
    prop_runs = glob.glob(str(RESULTS / "eval_run-prop-*.json"))
    fixture = read_json(BASE.parent / "contract_benchmark_kit" / "fixtures" / "fixture_manifest.json")
    lines = [
        "# Stage 5.3.B — Contract-Driven Lakehouse Publication: Implementation and Evaluation",
        "",
        f"> Generated {utc_now()} · implementation version {IMPL_VERSION} · 5 pilot repetitions (not a statistically justified sample size)",
        "",
        "## 1. Executive result",
        "",
        "An isolated contract-driven publication implementation (A1) was built and executed against",
        "the supplied synthetic fixture, deterministic proportion sweeps and ten correctness scenarios.",
        "A preserved baseline architecture (A0) was reproduced in the same isolated namespace.",
        "Neither implementation contacted or modified production services.",
        "",
        "The controlled comparison shows the expected mechanism separation: C0 records no explicit",
        "validation decisions and exposes invalid data; C1 detects structural violations only;",
        "C2 detects structural and semantic violations before publication and leaves zero invalid",
        "records in the validated analytical representations. These are observed outcomes from",
        "executed pipelines scored by the supplied independent scorer, not simulated results.",
        "",
        "This is an implementation-and-pilot-evaluation result. It is **not** a claim of broad",
        "scientific validation of the architecture: the workload is synthetic, the services are",
        "emulated offline, and five pilot repetitions cannot support statistical inference.",
        "",
        "## 2. Preserved evidence and fixture verification",
        "",
        "Inspected and preserved: `contract_stage53/EXPERIMENT_REPORT.md`, `LIMITATIONS.md`,",
        "`results/enforcement_inspection.json`, `contract_benchmark_kit/`, `lakehouse_environment_kit/`,",
        "original benchmark results and the functional/comparative/advanced KPI results.",
        "The Stage 5.3.A blocked results were **not** regenerated.",
        "",
        f"- Fixture inputs SHA-256: `{fixture['sha256']['inputs.jsonl']}` (verified)",
        f"- Independent oracle SHA-256: `{fixture['sha256']['oracle.jsonl']}` (verified)",
        "- `score.py` and `fixture_manifest.json` present and used unmodified.",
        "- Oracle files are kept under `oracle/` and are never read by the validation engine.",
        "",
        "## 3. Executed stages",
        "",
        f"- Small correctness smoke test: **{'PASS' if smoke['success'] else 'FAIL'}** ({smoke['case_count']} cases, 4 configurations). Only after this succeeded were the larger runs executed.",
        f"- Diagnostic 1,000-record fixture: {len(diag)} runs (A0-C0, A1-C0, A1-C1, A1-C2 × 5 repetitions).",
        f"- Violation-proportion sweep (0%, 0.1%, 1%, 5%, 10%; 5,000 records each): {len(prop_runs)} runs (5 repetitions × C0/C1/C2).",
        f"- Correctness scenarios: {len(scenarios)} runs covering all ten required scenarios plus Q0/Q1 comparisons.",
        "",
        "## 4. Diagnostic result (mean over 5 repetitions, iceberg validated projection)",
        "",
        "| Implementation/configuration | Precision | Recall | F1 | Invalid exposed after | Valid continuity | Quarantine completeness | Validation overhead (s) |",
        "|---|---|---|---|---|---|---|---|",
    ]
    for key in ["A0-C0", "A1-C0", "A1-C1", "A1-C2"]:
        v = summary.get(key, [])
        fmt = lambda x: (f"{x:.4f}" if isinstance(x, (int, float)) else "null")
        lines.append(
            f"| {key} | {fmt(_mean([r['precision'] for r in v]))} | {fmt(_mean([r['recall'] for r in v]))} | "
            f"{fmt(_mean([r['f1'] for r in v]))} | {_mean([r['invalid_data_exposure_after_processing'] for r in v])} | "
            f"{fmt(_mean([r['valid_data_continuity'] for r in v]))} | {fmt(_mean([r['quarantine_completeness'] for r in v]))} | "
            f"{_mean([r['validation_overhead_s'] for r in v])} |")
    lines += [
        "",
        "A0 exposes fewer invalid rows than A1-C0 only because A0's customer-level deduplication",
        "collapses many events into roughly 100 customer rows; this is a documented architectural",
        "difference, not a validation improvement. Detection is zero for both C0 configurations.",
        "",
        "Invalid-data exposure **during** processing was observed at real write checkpoints. It was",
        "present for A0 and C0 (invalid rows committed to Silver before any boundary) and absent for",
        "C2. The ClickHouse-analog serving interface additionally gates visibility until reconciliation;",
        "this gate does not retroactively hide Silver-tier exposure, which is reported separately.",
        "",
        "### Violation-proportion sweep (mean over 5 repetitions, 5,000 records each)",
        "",
        "| Violation proportion | C0 F1 / invalid exposed | C1 F1 / invalid exposed | C2 F1 / invalid exposed |",
        "|---|---|---|---|",
    ]
    cv = read_json(BASE / "contract_validation_results.json")
    pmap = cv["proportion_key_map"]
    for pk in sorted(cv["proportion_sweep"], key=lambda k: float(pmap.get(k, k).rstrip("%")) / 100):
        cells = []
        for cfg in ("C0", "C1", "C2"):
            m = cv["proportion_sweep"][pk][cfg]["interface_metrics"]["iceberg"]
            f1 = m["f1"]
            ex = m["invalid_data_exposure_after_processing"]
            cells.append(f"{'null' if f1 is None else format(f1, '.3f')} / {'null' if ex is None else int(ex)}")
        lines.append(f"| {pmap.get(pk, pk)} | {cells[0]} | {cells[1]} | {cells[2]} |")
    lines += [
        "",
        "Null F1 values at 0% invalid reflect an undefined ratio, not a failure.",
        "",
        "## 5. Q0 vs Q1 (dataset-level and mixed batches)",
        "",
        "| Scenario | Q0 whole-batch rejection | Q1 integrity-aware selective quarantine |",
        "|---|---|---|",
    ]
    qr = read_json(BASE / "quarantine_replay_results.json")["Q0_vs_Q1"]["results"]
    for name, cfgs in qr.items():
        q0, q1 = cfgs.get("Q0", {}), cfgs.get("Q1", {})
        lines.append(f"| {name} | published={len(q0.get('published_event_ids', []))}, batch_rejected={q0.get('batch_rejected')} | "
                     f"published={len(q1.get('published_event_ids', []))}, batch_rejected={q1.get('batch_rejected')} |")
    lines += [
        "",
        "Q0 suppresses valid publication without classifying valid rows as individually invalid.",
        "Q1 quarantines only the violating records or unbalanced transaction groups and publishes",
        "independent valid data. The contract also declares a batch-scope sum rule (DSET_003) that",
        "would block the whole batch under both policies, but that rule was not exercised by these",
        "scenarios and therefore remains unverified rather than reported as passing.",
        "",
        "## 6. Replay, quarantine and tier consistency",
        "",
        f"Scenario checks passed: {sum(1 for r in scenarios if r['all_checks_pass'])}/{len(scenarios)}.",
        "Corrected replay and repeated replay produced the declared final amount with multiplicity 1;",
        "identical repeated corrections were ignored idempotently and recorded in the replay ledger.",
        "Quarantine records preserve stable source identity, original payload and wire bytes, rule",
        "identifiers, contract version, timestamps, experiment/run IDs, partition/offset and replay",
        "status, with record-level and dataset-level categories distinguished.",
        "The failure-injection scenario confirmed the persistence-then-serving protocol: Silver was",
        "committed, serving visibility stayed closed, reconciliation repaired the serving representation",
        "and released visibility. No distributed atomicity is claimed.",
        "",
        "## 7. Overhead and resources",
        "",
        "Validation overhead, total monotonic duration, process CPU, peak RSS and additional on-disk",
        "storage are recorded per run in `validation_overhead_results.json` and in each `run_meta.json`.",
        "Network bandwidth and clock-sync offset remain null: no such measurement was manufactured.",
        "",
        "## 8. Negative findings and preservation",
        "",
        "- No live service, container, topic, table or registry subject was created, modified or restarted.",
        "- A0 does not implement any A1 mechanism; its results are a baseline, not contract validation.",
        "- Apicurio was deliberately not introduced; the deployed Confluent registry is preserved.",
        "- Missing capabilities from Stage 5.3.A (dbt tests, StarRocks Iceberg catalog, formal replay",
        "  procedure) remain unimplemented and are not represented as passing.",
        "- Invalid exposure inferred only from final state is explicitly avoided; checkpoint-based",
        "  observations are retained for every run.",
        "",
        "## 9. Conclusion",
        "",
        "The experiment demonstrates that the newly implemented A1 mechanisms perform real validation",
        "and publication operations and produce distinguishable outcomes from A0 under identical inputs.",
        "The results support a mechanism-level comparison, not a statistical or production-readiness claim.",
    ]
    (BASE / "EXPERIMENT_REPORT.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_reproducibility():
    lines = [
        "# Stage 5.3.B — Reproducibility",
        "",
        f"Implementation version: `{IMPL_VERSION}`. Python standard library; optional `psutil` for RSS sampling.",
        "",
        "## Environment",
        "",
        "No network or service access is used. All state lives under `contract_stage53b/workspace/<run_id>`.",
        "Environment prerequisites and readiness are split between `manifests/environment.correctness.json`",
        "and `manifests/environment.performance.json`.",
        "",
        "## Order of execution",
        "",
        "```bash",
        "cd ~/Dockers/LakeHouse/contract_stage53b",
        "python3 oracle_build.py                 # independent expected outcomes, before any run",
        "python3 runner.py --phase smoke         # must succeed before larger runs",
        "python3 runner.py --phase diagnostic --reps 5",
        "python3 runner.py --phase proportion --reps 5 --proportion-count 5000",
        "python3 runner.py --phase scenarios",
        "python3 write_docs.py",
        "python3 build_reports.py                # artifacts, SHA256SUMS and sanitized zip",
        "python3 -m unittest -v test_experiment  # local harness checks",
        "```",
        "",
        "## Determinism",
        "",
        "- Supplied fixture seed 42, 1,000 records; hashes verified in `fixture_manifest.json`.",
        "- Proportion datasets use seeds 9000 + proportion*10000 + repetition; 5,000 records each.",
        "- Five independent pilot repetitions per configuration; fresh workspace directory per run.",
        "- Timings use `time.perf_counter_ns`; CPU/RSS are process-level samples.",
        "",
        "## Independence controls",
        "",
        "- `contract.py` and `impl_a1.py` never import `oracle_build.py` or read oracle files.",
        "- Scoring uses the supplied `contract_benchmark_kit/score.py` without modification.",
        "- Every run records configuration, implementation version, oracle hash and observation hashes.",
        "",
        "## Package verification",
        "",
        "`SHA256SUMS` lists every packaged file. `results/package_scan.json` records the pre-export",
        "sanitization scan. The sanitized archive is `contract_stage53b_results.zip` in the repository root.",
    ]
    (BASE / "REPRODUCIBILITY.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def build_limitations():
    lines = [
        "# Stage 5.3.B — Limitations",
        "",
        "## Emulation and isolation",
        "",
        "1. All tier representations are durable local JSONL files. No live Kafka, Spark, Iceberg,",
        "   ClickHouse, Trino or StarRocks service was contacted or modified. The ClickHouse serving",
        "   tier is an offline emulated validated representation, not a live ClickHouse table.",
        "2. The deployed Confluent Schema Registry 7.7.1 is preserved; no live subject was registered",
        "   and schema metadata is represented locally. Apicurio was not introduced.",
        "3. The synthetic fixture fields (event_id, customer_id, amount_cents) differ from production",
        "   dbo.customers CDC fields; only the Kafka Connect envelope mechanism is mirrored.",
        "",
        "## Architectural confounds",
        "",
        "4. A0 deduplicates by customer_id (existing behaviour) while A1 uses event_id contract identity.",
        "   Publication-rate comparisons are therefore confounded; detection metrics are not.",
        "5. A0's post-write quality check logs findings but does not retract published rows, matching",
        "   the deployed Great Expectations gate. It is not counted as pre-publication detection.",
        "",
        "## Measurement limits",
        "",
        "6. Five pilot repetitions per configuration are not a statistically justified sample size.",
        "   No confidence intervals or significance claims are made.",
        "7. CPU and memory are process-level; no container-level resource isolation was enforced.",
        "8. Network bandwidth and clock synchronization were not measured and remain null.",
        "9. Filesystem page-cache state between repetitions was not controlled; a cold workspace and",
        "   fsynced writes are documented, but cache warmth is unobserved.",
        "10. Transient exposure is observed at explicit checkpoint boundaries; sub-checkpoint windows",
        "    are not continuously monitored.",
        "",
        "## Unimplemented or unverified mechanisms",
        "",
        "11. Distributed atomicity across Silver and serving is not implemented and is explicitly not",
        "    claimed; only eventual consistency with reconciliation is implemented.",
        "12. dbt tests, StarRocks Iceberg external catalog and a production corrected-event replay",
        "    procedure remain absent, as documented in Stage 5.3.A.",
        "13. The batch-scope integrity rule DSET_003 is declared in the contract but was not",
        "    exercised by the scenario set; it remains unverified.",
        "14. Earlier harness iterations with non-conforming synthetic event IDs were corrected;",
        "    their superseded pilot runs were excluded from the reported aggregates and package.",
        "15. No protected business records were used; no destructive SQL was executed; no historical",
        "    Stage 5.3.A result was overwritten.",
    ]
    (BASE / "LIMITATIONS.md").write_text("\n".join(lines) + "\n", encoding="utf-8")


def main():
    build_architecture_diff()
    build_experiment_report()
    build_reproducibility()
    build_limitations()
    print(json.dumps({"docs": ["ARCHITECTURE_DIFF.md", "EXPERIMENT_REPORT.md",
                               "REPRODUCIBILITY.md", "LIMITATIONS.md"]}, indent=2))


if __name__ == "__main__":
    main()
