# Stage 5.4.B — Limitations

1. The incoming prompt was truncated at the beginning; earlier requirements were inferred.
2. Single execution per configuration/phase; no repetitions and no statistical inference.
3. Spark ran with `local[2]`; cluster-level behavior and throughput were not evaluated.
4. Retention, distributed failure injection, large-scale benchmarks and B1–B3 comparisons
   were deliberately not executed (stop condition).
5. Runtime serialization is plain JSON; no Schema Registry enforcement is claimed.
6. Ceph listing is read-only against the bucket referenced by Iceberg metadata; no
   production object was modified.
7. Trino used the read-oriented `lakehouse-dq` identity because the deployed OPA policy
   denies the analyst identity for these statements.
8. Iceberg/S3 warehouse setting in Spark is advisory: the REST catalog determines the real
   table location, which is why verification reads the catalog metadata location.
9. Empty tables (Q0 batch rejection) legitimately have metadata objects but no data objects.
10. No historical Stage 5.3.A/5.3.B/5.4.A result was modified.
11. Isolated leftovers from superseded debugging iterations were removed under a strict
    s54b_/s54b- name guard; see evidence/results/legacy_cleanup.json.
