# Stage 5.3.B — Limitations

## Emulation and isolation

1. All tier representations are durable local JSONL files. No live Kafka, Spark, Iceberg,
   ClickHouse, Trino or StarRocks service was contacted or modified. The ClickHouse serving
   tier is an offline emulated validated representation, not a live ClickHouse table.
2. The deployed Confluent Schema Registry 7.7.1 is preserved; no live subject was registered
   and schema metadata is represented locally. Apicurio was not introduced.
3. The synthetic fixture fields (event_id, customer_id, amount_cents) differ from production
   dbo.customers CDC fields; only the Kafka Connect envelope mechanism is mirrored.

## Architectural confounds

4. A0 deduplicates by customer_id (existing behaviour) while A1 uses event_id contract identity.
   Publication-rate comparisons are therefore confounded; detection metrics are not.
5. A0's post-write quality check logs findings but does not retract published rows, matching
   the deployed Great Expectations gate. It is not counted as pre-publication detection.

## Measurement limits

6. Five pilot repetitions per configuration are not a statistically justified sample size.
   No confidence intervals or significance claims are made.
7. CPU and memory are process-level; no container-level resource isolation was enforced.
8. Network bandwidth and clock synchronization were not measured and remain null.
9. Filesystem page-cache state between repetitions was not controlled; a cold workspace and
   fsynced writes are documented, but cache warmth is unobserved.
10. Transient exposure is observed at explicit checkpoint boundaries; sub-checkpoint windows
    are not continuously monitored.

## Unimplemented or unverified mechanisms

11. Distributed atomicity across Silver and serving is not implemented and is explicitly not
    claimed; only eventual consistency with reconciliation is implemented.
12. dbt tests, StarRocks Iceberg external catalog and a production corrected-event replay
    procedure remain absent, as documented in Stage 5.3.A.
13. The batch-scope integrity rule DSET_003 is declared in the contract but was not
    exercised by the scenario set; it remains unverified.
14. Earlier harness iterations with non-conforming synthetic event IDs were corrected;
    their superseded pilot runs were excluded from the reported aggregates and package.
15. No protected business records were used; no destructive SQL was executed; no historical
    Stage 5.3.A result was overwritten.
