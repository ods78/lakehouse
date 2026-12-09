# Stage 5.3.B — Integrated Report: Implementation and Evaluation of Contract-Driven Lakehouse Publication

> Implementation version `stage53b-impl-v1.0.0` · 115 recorded runs · 5 pilot repetitions per configuration (not a statistically justified sample size) · all work isolated from production services.

---

## 1. Research objective and scope

Extend the existing lakehouse with an **isolated experimental** contract-driven publication architecture (A1), compare it with a preserved reproduction of the existing architecture (A0), and report observed results without representing A1 mechanisms as pre-existing features.

No live service, container, topic, table, registry subject, or production configuration was created, modified, or restarted. All state lives under `contract_stage53b/workspace/<run_id>/` as durable local JSONL files. The ClickHouse serving tier is an **offline validated representation**, not a live ClickHouse write.

## 2. Preserved evidence and fixture verification

Inspected and preserved: `contract_stage53/EXPERIMENT_REPORT.md`, `contract_stage53/LIMITATIONS.md`, `contract_stage53/results/enforcement_inspection.json`, the entire `contract_benchmark_kit/`, `lakehouse_environment_kit/`, the original benchmark results, and the functional/comparative/advanced KPI results. The Stage 5.3.A blocked-result scripts were **not** rerun, and the 10 baseline hashes in `contract_stage53/results/preserved_baseline.sha256` still verify.

| Required item | Status |
|---|---|
| `fixtures/inputs.jsonl` | present, SHA-256 `eebc1be2e4651ebbf376b23398df9d053c0b994955cebfa27ba8f3bea6f382b0` (verified) |
| `fixtures/oracle.jsonl` | present, SHA-256 `7b3523df1f0ea427ae15e259251bd84e53a11a1dfdeb36048f68a92d0aded0f9` (verified) |
| `score.py` | present, used unmodified |
| `fixtures/fixture_manifest.json` | present, hashes match |

The oracle is kept in `oracle/` and is **never read by the validation engine**. The scorer defines "truly invalid" under the full contract even for C0 and C1.

## 3. A0 — existing architecture baseline (isolated reproduction)

`impl_a0.py` reproduces: Kafka Connect JsonConverter JSON envelope decoding (mandatory decoding only); permissive Spark-style parsing (missing fields become null, wrong types are not rejected); Silver deduplication as the *latest row per customer_id by source offset*; post-write quality checking that logs findings but never retracts published rows; and analytical publication derived from Silver.

Documented deviations from the deployment: synthetic fixture fields differ from production `dbo.customers`; live Kafka/Spark/Iceberg/ClickHouse are represented by local files; Confluent Schema Registry is not engaged, matching the deployed JsonConverter bypass; A0 deduplicates by `customer_id` while A1 uses `event_id`, which confounds publication-rate comparisons but not detection metrics.

## 4. A1 — newly implemented experimental architecture

| # | Mechanism | Implementation | Status |
|---|---|---|---|
| 1 | Versioned data contract | `contract_specification.json` v1.0.0 | implemented |
| 2 | Runtime structural validation | `contract.py:validate_record` STRUCT_/DECODE_/SCHEMA_ | implemented |
| 3 | Semantic record-level validation | NUM_001, DOM_001, REF_001 before commit | implemented |
| 4 | Dataset-level integrity | DSET_001 identity, DSET_002 group balance, DSET_003 batch sum | DSET_001/002 exercised; **DSET_003 declared but unverified** |
| 5 | Pre-publication boundary | checkpoint before Silver/serving writes | implemented |
| 6 | Quarantine routing | `store.py:write_quarantine` + 12-field provenance | implemented |
| 7 | Corrected-event replay | `correction_version` identity + replay ledger | implemented |
| 8 | Idempotent publication | upsert by `event_id`; repeated corrections ignored | implemented |
| 9 | Explicit analytical visibility control | `store.py:set_visibility/query` | implemented |
| 10 | Cross-tier state reconciliation | `store.py:reconcile` checksum repair | implemented; **no atomicity claim** |

**Registry decision:** the deployed Confluent Schema Registry 7.7.1 (BACKWARD) is preserved; Apicurio was deliberately **not** introduced. No live subject was registered; schema metadata is represented locally.

### 4.1 Contract contents

Dataset `contract_stage53b.customer_events`, version `1.0.0`; structural schema (`event_id` string matching `^e[0-9]{6,}$`, `customer_id` int32, `amount_cents` int64); BACKWARD compatibility policy; required attributes; numeric constraint (`amount_cents >= 0`); domain/referential constraints (`customer_id` 1–100); dataset constraints (unique identity, transaction-group balance, batch amount sum); identity/dedup policy (latest `correction_version`, then source offset); violation-handling policy (record quarantine, dependent-scope or batch quarantine, no unvalidated serving exposure); publication requirements (validation before Silver, reconciliation before visibility).

### 4.2 Publication representations and protocol

Five distinct durable representations: raw Bronze (Kafka Connect envelope + source metadata, never analytical), validated staging, quarantine (never analytical), committed validated Silver, and derived ClickHouse-analog serving. Serving visibility is closed until reconciliation succeeds.

Because the writes are independent, **no distributed atomicity is claimed**. The implemented protocol is: validate → commit Silver → write serving → compare checksums and repair serving from Silver → release visibility. Bronze and quarantine can never be returned by analytical queries.

## 5. Quarantine and replay

Every quarantined record preserves: stable `case_id`/`event_id`, original payload and wire bytes, violation category (`record_level` / `dataset_level` / `dataset_level_batch`), violated rule IDs, contract version, processing timestamp, experiment and run IDs, source partition/offset, correction version, and replay status. Record-level failures are distinguished from dataset-level failures; unbalanced transaction groups and whole-batch failures are quarantined atomically, so selective quarantine cannot partially publish dependent records.

Corrected replay uses stable identity plus an explicit correction version, revalidates against v1.0.0, records accept/ignore decisions in `replay_ledger.jsonl`, and verifies final values and multiplicities by reading back the committed state.

## 6. Controlled experiments

- **Smoke:** 20 supplied cases, configurations A0-C0, A1-C0/C1/C2. Expected F1 derived from independent oracle labels: 0.0, 0.0, 0.5714, 1.0; observed identical. **PASS**, so larger runs proceeded.
- **Diagnostic:** 1,000 supplied cases, 5 repetitions × 4 configurations = 20 runs.
- **Proportion sweep:** deterministic 5,000-record datasets at 0%, 0.1%, 1%, 5%, 10% invalid, 5 repetitions × C0/C1/C2 = 75 runs.
- **Scenarios:** 10 required scenarios under C2, plus Q0/Q1 on dataset integrity, duplicate identity, and mixed batches = 16 runs.

Configuration definition: **C0** = mandatory decoding only; **C1** = + structural validation; **C2** = + semantic and dataset validation and publication boundary; **Q0** = whole-batch rejection; **Q1** = integrity-aware selective quarantine. Every run records its actual configuration combination and implementation version.

## 7. Results

### 7.1 Diagnostic fixture (mean over 5 repetitions, validated Iceberg projection)

| Config | Precision | Recall | F1 | Invalid exposed after | Valid continuity | Quarantine completeness | Validation overhead (s) | During-processing invalid exposure |
|---|---|---|---|---|---|---|---|---|
| A0-C0 | null | 0.000 | 0.000 | 75 | 0.130 | 0.000 | 0.000 | observed in 5/5 |
| A1-C0 | null | 0.000 | 0.000 | 800 | 1.000 | 0.000 | 0.011 | observed in 5/5 |
| A1-C1 | 1.000 | 0.500 | 0.667 | 400 | 1.000 | 0.500 | 0.016 | observed in 5/5 |
| A1-C2 | 1.000 | 1.000 | 1.000 | 0 | 1.000 | 1.000 | 0.018 | **not observed in 5/5** |

Null precision at C0 reflects an undefined ratio (no detections), not a failure. A0 exposes fewer invalid rows than A1-C0 only because its customer-level dedup collapses events into roughly 100 rows — a documented architectural difference, not a validation improvement. Exposure during processing was measured at real write checkpoints, not inferred from final state; the serving visibility gate does not retroactively hide Silver-tier exposure.

### 7.2 Violation-proportion sweep (mean over 5 repetitions, 5,000 records)

| Invalid proportion | C0 F1 / invalid exposed | C1 F1 / invalid exposed | C2 F1 / invalid exposed |
|---|---|---|---|
| 0% | null / 0 | null / 0 | null / 0 |
| 0.1% | 0.000 / 5 | 0.750 / 2 | 1.000 / 0 |
| 1% | 0.000 / 50 | 0.684 / 24 | 1.000 / 0 |
| 5% | 0.000 / 250 | 0.670 / 124 | 1.000 / 0 |
| 10% | 0.000 / 500 | 0.667 / 250 | 1.000 / 0 |

### 7.3 Q0 vs Q1

| Scenario | Q0 whole-batch rejection | Q1 selective quarantine |
|---|---|---|
| Dataset integrity (unbalanced group) | 0 published, batch rejected; all 3 cases quarantined | independent valid record published; only the 2 unbalanced cases quarantined |
| Duplicate identity | 0 published, batch rejected; all 4 cases quarantined | 2 valid events published; conflicting duplicate quarantined |
| Mixed valid/invalid | 0 published, batch rejected; all 5 cases quarantined | 1 valid event published; 4 invalid cases quarantined |

Q0 suppresses valid publication **without** classifying valid rows as individually invalid. Q1 publishes independent valid data while never partially publishing a dependent group.

### 7.4 Scenarios

All **16/16** scenario runs matched their predeclared expectations: compatible evolution, incompatible evolution, duplicate identity, referential integrity, dataset-level integrity, mixed records, corrected replay, repeated replay, delayed publication, serving-write failure, plus Q0/Q1 comparisons. Corrected and repeated replay produced the declared final amounts with multiplicity 1; no unintended duplicates were introduced.

### 7.5 Cross-tier consistency

- Delayed publication: visibility stayed closed during the delay; no invalid exposure during or after; Silver and serving checksums equal; 0 duplicate effects.
- Serving-write failure: failure injected after Silver commit; serving visibility closed; reconciliation repaired both divergent IDs; checksums equal; no invalid exposure; 0 duplicate effects.
- Across all 115 runs, reconciliation succeeded in 109; the 6 exceptions are A0 runs, which have no reconciliation mechanism. This is reported as a missing mechanism, not a pass.

### 7.6 Overhead and resources (diagnostic means)

| Config | Total duration (s) | Validation overhead (s) | Process CPU (s) | Peak RSS (bytes) | Extra storage (bytes) |
|---|---|---|---|---|---|
| C0 | 0.217 | 0.005 | 0.173 | 31.4 M | 2.01 M |
| C1 | 0.247 | 0.016 | 0.201 | 32.5 M | 2.43 M |
| C2 | 0.196 | 0.018 | 0.147 | 32.4 M | 2.55 M |

Elapsed time uses `time.perf_counter_ns` (monotonic). Network bandwidth, clock-sync offset, and filesystem page-cache state remain null/unobserved and were **not** manufactured.

## 8. Scientific metrics coverage

Per run and analytical interface (`clickhouse`, `iceberg`, `trino`, `starrocks`): TP, FP, TN, FN, precision, recall, F1, invalid exposure during processing, invalid exposure after processing, valid-data continuity, quarantine completeness, incorrect quarantine, replay correctness, unintended duplicate effects, total duration, validation overhead, successful-ingestion throughput, CPU, memory, and persistent storage. Unobserved values (e.g., replay metrics on case-level runs, undefined ratios, bandwidth, clock sync) are preserved as `null`. Absence of transient exposure is never inferred from final-state measurements alone.

## 9. Environment readiness

- `manifests/environment.correctness.json`: isolated data, documented configuration, independent expected outcomes, and traceable observations — **ready for correctness**.
- `manifests/environment.performance.json`: process-level CPU/RSS, fresh workspace per repetition, declared measurement boundaries, cold-cache/fsync policy, monotonic clock; no dedicated CPU quota or memory limit asserted; no network bandwidth or clock-sync claim — **ready with caveats**.

## 10. Safety compliance

No production modification; no container restart/recreation; no protected business records; no destructive SQL outside isolated local files; no credentials or unrestricted rendered configurations exported; no historical Stage 5.3.A result overwritten; no unimplemented mechanism reported as passing; no fabricated observation. Sanitization scan status: **clean** (0 findings).

## 11. Artifacts and reproduction

Required artifacts in `contract_stage53b/`: `implementation_a0_manifest.json`, `implementation_a1_manifest.json`, `contract_specification.json`, `contract_validation_results.json`, `quarantine_replay_results.json`, `publication_boundary_results.json`, `validation_overhead_results.json`, `cross_tier_consistency_results.json`, raw per-run observations (115 files), independent oracles, executable scripts, environment manifests, `ARCHITECTURE_DIFF.md`, `EXPERIMENT_REPORT.md`, `REPRODUCIBILITY.md`, `LIMITATIONS.md`, `SHA256SUMS`.

Sanitized package: `contract_stage53b_results.zip` (7.2 MB, 744 files). `SHA256SUMS` entries match the zip exactly with 0 mismatches. Reproduction:

```bash
cd ~/Dockers/LakeHouse/contract_stage53b
python3 oracle_build.py
python3 runner.py --phase smoke
python3 runner.py --phase diagnostic --reps 5
python3 runner.py --phase proportion --reps 5 --proportion-count 5000
python3 runner.py --phase scenarios
python3 write_docs.py
python3 build_reports.py
python3 -m unittest -v test_experiment
```

## 12. Inherited, new, and unverified — and conclusion

- **Inherited from the original architecture:** Kafka Connect JSON envelope, permissive parsing, customer-level Silver dedup, post-write quality gate, Confluent Schema Registry configuration, analytical interfaces, Kafka offset re-read capability.
- **Newly implemented in A1:** versioned contract, structural validation, semantic validation, dataset integrity, pre-publication boundary, quarantine, corrected replay, idempotency, visibility control, cross-tier reconciliation.
- **Unverified or absent:** live-service integration, Apicurio (not introduced), dbt tests, StarRocks Iceberg catalog, DSET_003 batch-sum rule, distributed atomicity (not claimed), statistical significance of five pilot repetitions.

The executed pipelines performed real validation and publication operations and produced distinguishable, independently scored outcomes from A0 under identical inputs. This is a mechanism-level pilot result — **not** a claim of broad scientific or production-readiness validation, and execution without errors is not treated as proof of correctness.
