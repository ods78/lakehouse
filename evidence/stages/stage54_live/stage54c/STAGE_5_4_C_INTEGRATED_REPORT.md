# Stage 5.4.C — Reconciliation, Publication Safety and Retention

> Generated 2026-12-05T07:27:29.780713+00:00 · passed 17 · failed 0 · blocked 0 · unsupported 0 · unexecuted 3

## Executed work

A new versioned implementation directory `stage54_live/stage54c/` was created. Existing
Stage 5.4.A/5.4.B and Stage 5.3 artifacts were not overwritten. The reused contract engine
and specification were copied into the package and hashed per run. Real Kafka, Spark,
Iceberg, Ceph, ClickHouse and Trino operations were performed in run-specific isolated
resources. No local JSONL file substituted for persistent or analytical storage.

## Defect corrections

- Kafka: initial end offsets are captured before production; only newly appended offset
  ranges, identities and payload fingerprints are accepted as evidence.
- Iceberg cleanup: every table created by a run is enumerated and deleted before namespace
  deletion; every response, including failures, is preserved under a strict ownership allowlist.
- Ceph: verification resolves the authoritative table metadata and current snapshot and
  checks readability of the referenced manifest list, manifests and data files, not merely
  the presence of metadata directory entries.
- DSET_003: explicitly exercised with valid, invalid, corrected and unsafe-partial cases.

## Publication and reconciliation

The durable ledger lives in ClickHouse outside process memory and records VALIDATED,
PERSISTED, STAGED, RECONCILED, PUBLISHED and BLOCKED transitions with failure history.
Serving uses a generation-specific staging table and a ClickHouse table exchange; the
currently published generation is never truncated while a replacement is prepared. Obsolete
writers are rejected by generation comparison. Full normalized Iceberg and ClickHouse
outputs are canonicalized and compared by SHA-256; discrepancies are classified as missing,
unexpected, duplicate or attribute-mismatched. No distributed atomicity is claimed.

| Scenario | Injected failure | Final generation | Publication status |
|---|---|---|---|
| REC-01 | none | g2 | PUBLISHED |
| REC-02 | before_iceberg | g1 | BLOCKED |
| REC-03 | after_iceberg_before_serving | g2 | PUBLISHED |
| REC-04 | partial_serving | g2 | PUBLISHED |
| REC-05 | after_serving_before_visibility | g2 | PUBLISHED |
| REC-06 | obsolete_writer | g1 | BLOCKED |
| REC-07 | none | g2 | PUBLISHED |

## Concurrent visibility

Independent reader subprocesses issued real SQL before and during publication. They used
the `lakehouse-dq` identity because the deployed OPA policy denies the analyst identity;
analyst authorization is therefore not claimed. Observations include generation transitions,
stale-generation sightings, errors and invalid-data exposure. The validated replacement
generation was not observable through either analytical interface before reconciliation and
the ClickHouse table exchange succeeded; the previously published generation remained
available throughout staging, so continuous availability did not require truncation. Stale
sightings during preparation are expected and are distinguished from unsafe partial or
invalid exposure. Zero observed exposure is bounded by the reader polling interval and is
not represented as proof that no exposure is possible.

## Retention

| Scenario | Decision | Serving rows after |
|---|---|---|
| RET-01 | remove | 0 |
| RET-02 | defer | 5 |
| RET-03 | defer | 5 |
| RET-04 | defer | 5 |
| RET-05 | defer | 5 |
| RET-06 | remove | 0 |

RET-06 reconstructed the expected analytical records from committed Iceberg state after
serving-data expiration. Physical part movement and permanent analytical removal are
reported separately using system.parts evidence.

## Stop condition

Large-scale performance tests, B1–B3 comparisons and StarRocks interoperability were not
executed and are reported as unexecuted, not as failures.

## Reproduction

```bash
cd ~/Dockers/LakeHouse/stage54_live/stage54c
python3 run_experiment.py
python3 build_reports.py
python3 -m unittest -v tests/test_stage54c.py
```

## Conclusion

Tests passed only where the corresponding service operation was actually executed and its
predeclared expectation verified. Failures, blocked cases and unexecuted work remain visible.

## Artifact index

- `prototype_dependency_manifest.json` — contract engine/spec hashes and source hashes.
- `kafka_offset_verification_results.json` — initial/final offsets, event fingerprints.
- `cleanup_verification_results.json` — ownership, actions and preserved failed responses.
- `dataset_integrity_supplement.json` — four DSET_003 cases.
- `publication_state_machine_results.json` — durable transitions and recovery actions.
- `live_reconciliation_results.json` — canonical digests and full normalized outputs.
- `live_visibility_results.json` — independent reader SQL observations.
- `live_retention_results.json` — expiration decisions and storage evidence.
- `recoverability_verification_results.json` — Iceberg-referenced object checks.
- `results/verification_stage54c.json` — closest independent pass/fail accounting.
