# Stage 5.4.D — Limitations

1. StarRocks 5.1.0 accepted the REST Iceberg external catalog DDL but could not execute queries:
   the AWS SDK region provider is unavailable in the FE process and setting it would require a
   production service restart, which is prohibited. Reported as unsupported.
2. SQL comparisons used Spark and Trino only; no native StarRocks table substituted for shared
   Iceberg access.
3. Null/decimal/duplicate handling was compared through canonicalized outputs, not byte-level
   engine serialization.
4. Reader scoring used sequentially sampled polling cycles, not simultaneous transactions.
5. No distributed atomicity claim; gate enforcement is at the serving/validated-view boundary.
6. Single execution per test; no statistical inference.
7. Historical Stage 5.3/5.4.A/5.4.B/5.4.C results were not modified.
