# Stage 5.4.D — Shared Iceberg Interoperability and Final Correctness Supplement

> Generated 2026-12-07T14:11:20.636013+00:00 · Spark/Trino SQL comparisons 58 passed, 0 failed · StarRocks unsupported in 3 states

## Scope

A new versioned directory `stage54_live/stage54d/` was created. Stage 5.3, 5.4.A, 5.4.B
and 5.4.C evidence, including the REC-06 cross-tier divergence, was preserved unchanged.
Only Parts A, B and C were executed. No performance suite or B1–B3 matrix was run.

## Part A — shared Iceberg interoperability

Isolated synthetic Iceberg tables were committed through the shared REST catalog and read
with real SQL in Spark and Trino for all ten tests, across three pinned states (v1, v2 schema
evolution, v3 update/delete). Snapshot identifiers were recorded from Spark, the REST catalog,
Trino and Ceph metadata. Full normalized outputs are under `normalized_query_outputs/`.
Engine versions: Spark /___/ .__/\_,_/_/ /_/\_\   version 3.5.1, Trino 476, StarRocks 5.1.0.

StarRocks external REST Iceberg catalog DDL succeeded, but query execution failed with the exact
error: External REST catalog DDL succeeds but queries fail: AWS SDK region provider unavailable in FE process; requires aws.region JVM/fe.conf setting, which would need a production service restart.
IT-02 and the StarRocks side of IT-03–IT-10 are therefore reported as **unsupported**, not failed.
No native StarRocks copy was created and none was needed for the Spark/Trino comparisons.

| State | Spark checks matching | Trino checks matching | StarRocks |
|---|---|---|---|
| v1 | 9 | 9 | unsupported |
| v2 | 10 | 10 | unsupported |
| v3 | 10 | 10 | unsupported |

## Part B — publication correctness supplement

Five targeted tests executed against real Kafka/Spark/Iceberg/ClickHouse/Trino resources:
mismatched staged recovery, obsolete generation recovery, multi-offset provenance, REC-06 with
the revised validated-view gate, and complete-state reader scoring. All five passed. The
revised REC-06 kept g1 in the validated Iceberg view and serving while the obsolete g0 attempt
was blocked. No distributed atomicity is claimed.

## Part C — retention reconstruction

After authorized serving-data removal, committed persistent records were retrieved through
Trino, compared with the independent expected dataset, used to rebuild an isolated ClickHouse
serving table, and read back through an independent client. Full identities, attributes and
multiplicities matched. Reconstruction duration: 31.885747385 seconds. Full object bytes
and SHA-256 digests were read for authoritative metadata and manifest list objects.

## Results accounting

Passed: 58 SQL checks + 5 supplement tests + reconstruction.
Failed: 0.
Unsupported: 3 StarRocks states (exact reason above).
Blocked: 0. Unexecuted: performance suite, B1–B3 matrix, native-table interoperability.

## Reproduction

```bash
cd ~/Dockers/LakeHouse/stage54_live/stage54d
python3 run_experiment.py
python3 build_reports.py
python3 -m unittest -v tests/test_stage54d.py
```

## Conclusion

Shared Iceberg state was verified across Spark and Trino for all ten operations. StarRocks
external catalog access remained unsupported for an exact, recorded technical reason. The
bounded publication corrections and retention reconstruction were executed and verified.
