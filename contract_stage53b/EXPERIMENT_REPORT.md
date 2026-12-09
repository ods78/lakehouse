# Stage 5.3.B — Contract-Driven Lakehouse Publication: Implementation and Evaluation

> Generated 2026-12-02T06:33:07.988803+00:00 · implementation version stage53b-impl-v1.0.0 · 5 pilot repetitions (not a statistically justified sample size)

## 1. Executive result

An isolated contract-driven publication implementation (A1) was built and executed against
the supplied synthetic fixture, deterministic proportion sweeps and ten correctness scenarios.
A preserved baseline architecture (A0) was reproduced in the same isolated namespace.
Neither implementation contacted or modified production services.

The controlled comparison shows the expected mechanism separation: C0 records no explicit
validation decisions and exposes invalid data; C1 detects structural violations only;
C2 detects structural and semantic violations before publication and leaves zero invalid
records in the validated analytical representations. These are observed outcomes from
executed pipelines scored by the supplied independent scorer, not simulated results.

This is an implementation-and-pilot-evaluation result. It is **not** a claim of broad
scientific validation of the architecture: the workload is synthetic, the services are
emulated offline, and five pilot repetitions cannot support statistical inference.

## 2. Preserved evidence and fixture verification

Inspected and preserved: `contract_stage53/EXPERIMENT_REPORT.md`, `LIMITATIONS.md`,
`results/enforcement_inspection.json`, `contract_benchmark_kit/`, `lakehouse_environment_kit/`,
original benchmark results and the functional/comparative/advanced KPI results.
The Stage 5.3.A blocked results were **not** regenerated.

- Fixture inputs SHA-256: `eebc1be2e4651ebbf376b23398df9d053c0b994955cebfa27ba8f3bea6f382b0` (verified)
- Independent oracle SHA-256: `7b3523df1f0ea427ae15e259251bd84e53a11a1dfdeb36048f68a92d0aded0f9` (verified)
- `score.py` and `fixture_manifest.json` present and used unmodified.
- Oracle files are kept under `oracle/` and are never read by the validation engine.

## 3. Executed stages

- Small correctness smoke test: **PASS** (20 cases, 4 configurations). Only after this succeeded were the larger runs executed.
- Diagnostic 1,000-record fixture: 20 runs (A0-C0, A1-C0, A1-C1, A1-C2 × 5 repetitions).
- Violation-proportion sweep (0%, 0.1%, 1%, 5%, 10%; 5,000 records each): 75 runs (5 repetitions × C0/C1/C2).
- Correctness scenarios: 16 runs covering all ten required scenarios plus Q0/Q1 comparisons.

## 4. Diagnostic result (mean over 5 repetitions, iceberg validated projection)

| Implementation/configuration | Precision | Recall | F1 | Invalid exposed after | Valid continuity | Quarantine completeness | Validation overhead (s) |
|---|---|---|---|---|---|---|---|
| A0-C0 | null | 0.0000 | 0.0000 | 75 | 0.1300 | 0.0000 | 0.0 |
| A1-C0 | null | 0.0000 | 0.0000 | 800 | 1.0000 | 0.0000 | 0.0108 |
| A1-C1 | 1.0000 | 0.5000 | 0.6667 | 400 | 1.0000 | 0.5000 | 0.0156 |
| A1-C2 | 1.0000 | 1.0000 | 1.0000 | 0 | 1.0000 | 1.0000 | 0.018 |

A0 exposes fewer invalid rows than A1-C0 only because A0's customer-level deduplication
collapses many events into roughly 100 customer rows; this is a documented architectural
difference, not a validation improvement. Detection is zero for both C0 configurations.

Invalid-data exposure **during** processing was observed at real write checkpoints. It was
present for A0 and C0 (invalid rows committed to Silver before any boundary) and absent for
C2. The ClickHouse-analog serving interface additionally gates visibility until reconciliation;
this gate does not retroactively hide Silver-tier exposure, which is reported separately.

### Violation-proportion sweep (mean over 5 repetitions, 5,000 records each)

| Violation proportion | C0 F1 / invalid exposed | C1 F1 / invalid exposed | C2 F1 / invalid exposed |
|---|---|---|---|
| 0% | null / 0 | null / 0 | null / 0 |
| 0.1% | 0.000 / 5 | 0.750 / 2 | 1.000 / 0 |
| 1% | 0.000 / 50 | 0.684 / 24 | 1.000 / 0 |
| 5% | 0.000 / 250 | 0.670 / 124 | 1.000 / 0 |
| 10% | 0.000 / 500 | 0.667 / 250 | 1.000 / 0 |

Null F1 values at 0% invalid reflect an undefined ratio, not a failure.

## 5. Q0 vs Q1 (dataset-level and mixed batches)

| Scenario | Q0 whole-batch rejection | Q1 integrity-aware selective quarantine |
|---|---|---|
| dataset_level_integrity_violation | published=0, batch_rejected=True | published=1, batch_rejected=False |
| duplicate_event_identity | published=0, batch_rejected=True | published=2, batch_rejected=False |
| mixed_valid_invalid | published=0, batch_rejected=True | published=1, batch_rejected=False |

Q0 suppresses valid publication without classifying valid rows as individually invalid.
Q1 quarantines only the violating records or unbalanced transaction groups and publishes
independent valid data. The contract also declares a batch-scope sum rule (DSET_003) that
would block the whole batch under both policies, but that rule was not exercised by these
scenarios and therefore remains unverified rather than reported as passing.

## 6. Replay, quarantine and tier consistency

Scenario checks passed: 16/16.
Corrected replay and repeated replay produced the declared final amount with multiplicity 1;
identical repeated corrections were ignored idempotently and recorded in the replay ledger.
Quarantine records preserve stable source identity, original payload and wire bytes, rule
identifiers, contract version, timestamps, experiment/run IDs, partition/offset and replay
status, with record-level and dataset-level categories distinguished.
The failure-injection scenario confirmed the persistence-then-serving protocol: Silver was
committed, serving visibility stayed closed, reconciliation repaired the serving representation
and released visibility. No distributed atomicity is claimed.

## 7. Overhead and resources

Validation overhead, total monotonic duration, process CPU, peak RSS and additional on-disk
storage are recorded per run in `validation_overhead_results.json` and in each `run_meta.json`.
Network bandwidth and clock-sync offset remain null: no such measurement was manufactured.

## 8. Negative findings and preservation

- No live service, container, topic, table or registry subject was created, modified or restarted.
- A0 does not implement any A1 mechanism; its results are a baseline, not contract validation.
- Apicurio was deliberately not introduced; the deployed Confluent registry is preserved.
- Missing capabilities from Stage 5.3.A (dbt tests, StarRocks Iceberg catalog, formal replay
  procedure) remain unimplemented and are not represented as passing.
- Invalid exposure inferred only from final state is explicitly avoided; checkpoint-based
  observations are retained for every run.

## 9. Conclusion

The experiment demonstrates that the newly implemented A1 mechanisms perform real validation
and publication operations and produce distinguishable outcomes from A0 under identical inputs.
The results support a mechanism-level comparison, not a statistical or production-readiness claim.
