# Stage 5.3.A — Contract, Quarantine and Publication Validation Report

> Generated: 2026-12-01T15:29:18+00:00 · Observation interval: 2026-12-01T15:26:58+00:00 → 2026-12-01T15:27:00+00:00

## 1. Executive result

**No controlled experiment was executed.** The supplied `contract_benchmark_kit` (`inputs.jsonl`, `oracle.jsonl`, `score.py`) was not present on the filesystem. All fixture-dependent configurations and scenarios are reported as **blocked**, with null metrics, not as failed tests. Step 1 (inspection of actual enforcement) was completed read-only and is the only executed stage.

| Stage | Status | Executed? | Evidence |
|---|---|---|---|
| 1. Inspect actual enforcement | COMPLETED | yes | results/enforcement_inspection.json |
| 2. Integrate supplied fixture | BLOCKED | no | results/fixture-status.json |
| 3. C0/C1/C2 comparison | BLOCKED | no | results/contract_validation_results.json |
| 4. Publication bypass | NOT IMPLEMENTED / NOT OBSERVED | no | results/publication_boundary_results.json |
| 5. Quarantine and replay | BLOCKED | no | results/quarantine_replay_results.json |
| 6. Overhead measurement | NOT MEASURED | no | results/inspection_timings.json |
| 7. Preserve evidence | COMPLETED | yes | this package |


## 2. Actual enforcement classification

This classification is based on the deployed compose files, job scripts and read-only runtime queries. Missing mechanisms are recorded as `not_implemented` rather than replaced by newly created ones.

| Item | Status | Evidence / note |
|---|---|---|
| supplied_fixture | blocked_missing_fixture | No inputs.jsonl / oracle.jsonl / score.py found on the filesystem. |
| C0 | blocked | No controlled input, oracle or scorer; no run executed. |
| C1 | blocked | No controlled input, oracle or scorer; no run executed. |
| C2 | blocked | No controlled input, oracle or scorer; no run executed. |
| apicurio | not_implemented | Apicurio is absent from the deployed architecture. |
| confluent_schema_registry | configured_but_unused_by_cdc | BACKWARD compatibility is configured globally, but no subjects are registered and Debezium uses JsonConverter (not Avro/Protobuf), so it does not enforce CDC payload schemas. |
| debezium_converter | observed | JSON converter with schemas.enable=true; no transforms/SMT keys present. |
| kafka_auto_create_topics | observed | Topics are auto-created; no topic-level schema contract enforcement is configured. |
| spark_bronze_from_json | permissive_not_contract_validation | Malformed records become null fields rather than being rejected or quarantined; no contract decision is recorded. |
| spark_silver_dedup | implemented_dedup_not_quarantine | Deduplicates latest state; does not route invalid or duplicate identities to quarantine. |
| great_expectations_gate | implemented_post_processing_only | Runs after silver is written; it gates dbt but does not prevent bronze/silver publication and has no quarantine. |
| dq_gate_trigger | observed | DQ executes after upstream tasks regardless of their state; failing DQ raises, so downstream dbt is not run by default trigger rule. |
| dbt_tests | not_implemented | No schema.yml / generic tests found; dbt only transforms staging and marts. |
| quarantine_routing | not_implemented | No quarantine topic/table/path is configured in the deployed architecture. |
| direct_kafka_to_clickhouse | not_currently_implemented | The direct path was a temporary benchmark mechanism; no persistent Kafka-engine consumer exists now. |
| replay | partial_capability_not_procedure | Kafka retention enables re-read, but no documented replay procedure, checkpoint contract, or corrected-event replay path exists. |
| analytical_interfaces_validated | validated_by_stage_52_functional_suite | These are current functional checks, not proof of historical benchmark participation. |
| starrocks_iceberg_catalog | not_implemented | No Iceberg external catalog registered in StarRocks FE. |
| trino_opa_acl | validated_by_stage_52_functional_suite | Access control is enforced for Trino; it is not a data contract validator. |
| iceberg_schema_evolution | capability_without_policy | Format supports evolution; no contract policy or enforcement is configured. |


### Enforcement points by question

| Question | Finding |
|---|---|
| Runtime structural validation points | Confluent Schema Registry has BACKWARD compatibility configured but zero subjects; Debezium uses JsonConverter with schemas.enable and no SMTs; Spark `from_json` is permissive. |
| Semantic validation points | Great Expectations checks non-null id/name/email and email regex on silver after it is written; dbt has no tests. |
| Schema compatibility policies | Schema Registry global BACKWARD compatibility exists but is not used by the CDC path; Iceberg supports evolution but has no compatibility policy. |
| Actual quarantine routing | Not implemented: no quarantine topic, table, DLQ or routing code was found in processing/ingestion/storage/catalog/serving/ops/scripts. |
| Direct Kafka-to-ClickHouse ingestion | No Kafka-engine table and no benchcdc topic currently exist; benchmarks/phase2_cdc_ingestion.py used a temporary Kafka-engine consumer and referenced bench.cdc_orders, which is not present now. |
| Validated analytical interfaces | Stage 5.2 functional suite passed for ClickHouse, Iceberg REST, Trino reads, StarRocks table I/O and OPA decisions; these validate the current deployment, not historical benchmark participation. |
| Provisional analytical interfaces | StarRocks Iceberg external catalog (not registered), Schema Registry contract store (no subjects), direct Kafka-to-ClickHouse (not currently implemented). |
| Existing replay procedures | Bronze filters kafka_offset > max stored offset, enabling idempotent re-read; no documented replay procedure, checkpoint contract or corrected-event replay exists. |


```mermaid
flowchart LR
  M[MSSQL CDC] --> D[Debezium<br/>JsonConverter + schemas] --> K[Kafka topic<br/>auto-created]
  K --> S[Spark bronze<br/>permissive from_json] --> B[(Iceberg bronze)] --> SV[Silver dedup] --> GX[Great Expectations<br/>post-write gate] --> DB[dbt marts]
  K -. temporary benchmark only .-> CH[(ClickHouse Kafka engine<br/>NOT PRESENT NOW)]
  B --> T[Trino / Iceberg REST]
  SV --> SR[StarRocks<br/>external catalog NOT REGISTERED]
  Q[Quarantine / DLQ]:::missing
  classDef missing stroke-dasharray: 5 5,fill:#fff0f0
```

## 3. Fixture and configuration comparison

| Item | Value |
|---|---|
| Fixture directory | not found |
| inputs.jsonl | not found |
| oracle.jsonl | not found (kept separate by design) |
| score.py | not found |
| Input manifest SHA-256 | unavailable |


| Configuration | Definition | Status | Pilot runs | Metrics |
|---|---|---|---|---|
| C0 | mandatory decoding constraints only | blocked | 0 | null |
| C1 | structural validation | blocked | 0 | null |
| C2 | structural and semantic validation | blocked | 0 | null |

No equivalent input records were processed, so no validation decisions, analytical visibility outcomes or per-interface scores exist. Each observation JSONL is empty and each scoring JSON contains `runs: []` with status `blocked`.

## 4. Publication boundary

| Interface | Observed | Reason |
|---|---|---|
| clickhouse | False | no Kafka-engine table present; no fixture run |
| iceberg | False | no controlled input run |
| trino | False | no controlled input run |
| starrocks | False | no Iceberg external catalog and no controlled input run |


The direct Kafka-to-ClickHouse path is classified as `not_currently_implemented`. Invalid-record visibility during ingestion and after processing is **null** — not false. Absence from a final table is not treated as evidence that a record was never exposed.

## 5. Quarantine and replay scenarios

| Scenario | Status | Pilot runs | Metrics |
|---|---|---|---|
| mixed_valid_invalid | blocked | 0 | all null |
| duplicate_event_identity | blocked | 0 | all null |
| referential_integrity_failure | blocked | 0 | all null |
| dataset_level_integrity_failure | blocked | 0 | all null |
| compatible_schema_evolution | blocked | 0 | all null |
| incompatible_schema_evolution | blocked | 0 | all null |
| corrected_event_replay | blocked | 0 | all null |


Comparison of whole-batch rejection versus selective quarantine was not executed. Selective quarantine is `not_implemented_in_deployed_architecture`; whole-batch rejection was `not_executed` because no controlled batch was supplied.

## 6. Overhead

Only the read-only inspection was timed: 2.0 s (2026-12-01T15:26:58+00:00 → 2026-12-01T15:27:00+00:00). No total processing duration, validation-only duration, ingest throughput, CPU, memory, quarantine storage or replay overhead was measured, because no C0/C1/C2 run or scenario run occurred. No component of processing latency is attributed to validation.

## 7. Experiment manifest validation

| Level | Status |
|---|---|
| Structural completeness | passed |
| Artifact integrity | passed |
| Experiment readiness | not_ready |
| Overall | PASS |


The prospective experiment manifest is structurally valid and its packaged artifact hashes verify. It is explicitly **not ready** because the budget is not enforced and essential measurements (baseline, bandwidth, cache policy, clock sync) remain unknown. This is reported separately and is not hidden by the structural pass.

## 8. Evidence inventory

- `results/enforcement_inspection.json` — 20 classified findings
- `results/fixture-status.json` — fixture availability
- `results/contract_validation_results.json` — C0/C1/C2 blocked
- `results/quarantine_replay_results.json` — 7 blocked scenarios
- `results/publication_boundary_results.json` — not implemented / not observed
- `results/observations/*.jsonl` — zero records (no runs)
- `scoring/*_scores.json` — per-interface blocked scoring records
- `manifests/environment.contract-experiment.json` — experiment-specific manifest
- `results/inspection_timings.json`, `results/experiment_manifest_validation.json`
- `scripts/*.py` — actual scripts executed for inspection/reporting
- `preserved_baseline.sha256` and root `SHA256SUMS`

## 9. Reproduction

```bash
cd ~/Dockers/LakeHouse
python3 contract_stage53/scripts/inspect_enforcement.py   # exit 2 while fixture is absent
python3 contract_stage53/scripts/run_blocked_experiments.py
python3 contract_stage53/scripts/make_experiment_manifest.py
python3 contract_stage53/scripts/make_reports.py
python3 contract_stage53/scripts/package_evidence.py
```

## 10. Sanitized package

The sanitized evidence archive is `contract_scientific_validation.zip` in the repo root. The pre-export scan status is `clean` with 0 findings across 27 files; the current archive SHA-256 is recorded in `results/package_scan.json`.
