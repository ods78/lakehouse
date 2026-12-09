# Stage 5.3.B — Architecture Diff (A0 vs A1)

> Generated 2026-12-02T06:33:07.976807+00:00 · implementation version stage53b-impl-v1.0.0

This extension did **not** alter the live production pipeline. A0 is an isolated
reimplementation of the preserved existing behaviour. A1 is newly implemented here.
Nothing in A1 should be read as a capability that existed before this research extension.

| Mechanism | Status before extension | Implemented in Stage 5.3.B | Where | Verification / note |
|---|---|---|---|---|
| Kafka Connect JSON serialization (schemas.enable=true) | Inherited (deployed Debezium JsonConverter) | Envelope mechanism reproduced with synthetic payloads | A0 + A1 | Wire format mirrored; no live Kafka contacted |
| Permissive Spark parsing | Inherited (from_json -> null fields) | C0 decoding constraint isolated; no field-type enforcement | A0, A1-C0 | Cannot reject missing/wrong-type fields |
| Silver dedup (latest per customer_id by offset) | Inherited (deployed silver_customers.py) | A0 reproduces; A1 uses contract event_id identity | A0 | Confound for publication-rate comparison; detection unaffected |
| Great Expectations post-write gate | Inherited (deployed dq_checks.py, TriggerRule.ALL_DONE) | A0 records post-write findings without retraction | A0 | No quarantine, no pre-publication prevention |
| Confluent Schema Registry 7.7.1 BACKWARD | Configured but unused by CDC (zero subjects) | Preserved; not replaced by Apicurio | both | No live subject registered in this offline package |
| Analytical publication (Iceberg/Trino/StarRocks/ClickHouse) | Inherited interfaces (functional suite 5.2) | Offline validated projections emulating interfaces | both | No live engine write; serving tier emulated |
| Re-read / retention capability | Partial capability (bronze offset filter) | No production replay procedure existed | A0 | Not a corrected-event replay mechanism |
| Versioned data contract | Not present before this extension | contract_specification.json v1.0.0 with all required sections | A1 | Newly implemented |
| Runtime structural validation | Not present before this extension | STRUCT_* / DECODE_* / SCHEMA_* rules | A1-C1,C2 | Newly implemented |
| Semantic record-level validation | Only post-write GX, not pre-publication | NUM_001, DOM_001, REF_001 before commit | A1-C2 | Newly implemented as pre-publication boundary |
| Dataset-level integrity validation | Not present | DSET_001 identity, DSET_002 group balance, DSET_003 batch sum | A1-C2, Q0, Q1 | DSET_001/DSET_002 exercised; DSET_003 declared but unverified |
| Pre-publication validation boundary | Not present (GX runs after silver) | Checkpoint before Silver/serving writes | A1 | Newly implemented |
| Quarantine routing with full provenance | Not implemented in deployed architecture | quarantine.jsonl with 12 required fields | A1 | Newly implemented |
| Corrected-event replay | Not implemented | correction_version identity + replay ledger | A1 | Newly implemented |
| Idempotent publication | Partial (offset re-read only) | upsert by event_id; repeated corrections ignored | A1 | Newly implemented |
| Explicit analytical visibility control | Not implemented | visibility flag gates serving interface | A1 | Newly implemented |
| Cross-tier state reconciliation | Not implemented | checksum comparison + repair; eventual consistency | A1 | Newly implemented; no atomicity claim |
| Apicurio registry | Absent; not adopted | Deliberately not introduced | none | Registry replacement was not required |
| dbt tests / StarRocks Iceberg catalog | Not implemented | Not implemented in this extension | none | Unverified / absent |
| Distributed atomic cross-tier publication | Never claimed | Not claimed; explicit synchronization protocol instead | A1 | Unverified by design |

## Classification summary

- **Inherited from original architecture:** Kafka Connect JSON envelope, permissive parsing,
  customer-level Silver dedup, post-write quality gate, Confluent Schema Registry configuration,
  analytical interfaces, Kafka offset re-read capability.
- **Newly implemented in A1:** versioned contract, structural validation, semantic validation,
  dataset integrity, pre-publication boundary, quarantine, corrected replay, idempotency,
  visibility control, cross-tier reconciliation.
- **Unverified or absent:** live-service integration, Apicurio (not introduced), dbt tests,
  StarRocks Iceberg catalog, distributed atomicity, statistical significance of pilot repetitions.
